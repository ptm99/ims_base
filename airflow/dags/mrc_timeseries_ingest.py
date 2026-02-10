"""
MRC Time-Series Ingestion DAG
==============================
Reads active series from  ts.datasource / ts.series,
fetches measurements from the MRC Highcharts API,
and upserts them into the ts.measurement hypertable.

All configuration (URL template, headers, lookback window)
lives in the database — no hardcoded endpoints.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone

import psycopg2
import requests
from airflow.sdk import dag, task
from psycopg2.extras import execute_values

log = logging.getLogger(__name__)

_DEFAULT_SCHEDULE = "0 * * * *"


def _pg_conn():
    """Connect directly via psycopg2 using the compose-injected DSN."""
    dsn = os.environ.get(
        "AIRFLOW_CONN_POSTGRES_DEFAULT",
        "postgresql://app:app_password@db:5432/app",
    )
    # Strip SQLAlchemy dialect (+psycopg2) if present
    dsn = dsn.replace("+psycopg2", "")
    return psycopg2.connect(dsn)


def _get_schedule_cron() -> str:
    """Read schedule_cron from ts.datasource at DAG parse time."""
    try:
        conn = _pg_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT schedule_cron FROM ts.datasource "
                    "WHERE code = 'mrc' AND active = true"
                )
                row = cur.fetchone()
                return row[0] if row else _DEFAULT_SCHEDULE
        finally:
            conn.close()
    except Exception:
        return _DEFAULT_SCHEDULE


# ── helper functions (plain, not tasks) ─────────────────────────
def _get_active_series() -> list[dict]:
    """Query active MRC series and return their fetch config."""
    conn = _pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT s.ts_code,
                       s.data_end,
                       d.api_base_url,
                       d.lookback_days,
                       d.headers
                FROM   ts.series     s
                JOIN   ts.datasource d USING (datasource_id)
                WHERE  d.code   = 'mrc'
                  AND  d.active = true
                  AND  s.active = true
            """)
            return [
                dict(
                    ts_code=r[0],
                    data_end=r[1].isoformat() if r[1] else None,
                    api_base_url=r[2],
                    lookback_days=r[3],
                    headers=r[4] if r[4] else {},
                )
                for r in cur.fetchall()
            ]
    finally:
        conn.close()


def _fetch_and_load(series_info: dict) -> dict:
    """Fetch Highcharts data from MRC and upsert into ts.measurement.

    Uses data_end (high-water mark) as the start date so only newer
    data is requested.  Falls back to lookback_days on first run.
    """
    ts_code   = series_info["ts_code"]
    url_tpl   = series_info["api_base_url"]
    lookback  = series_info["lookback_days"]
    headers   = series_info["headers"]
    data_end  = series_info["data_end"]          # ISO string or None

    # Build time window — MRC expects ISO 8601:
    #   sd=2025-08-01T00:00:00.000Z&ed=2026-02-10T00:00:00.000Z
    now = datetime.now(tz=timezone.utc)
    ed  = now.strftime("%Y-%m-%dT00:00:00.000Z")

    if data_end:
        # Start from existing high-water mark
        sd = datetime.fromisoformat(data_end).strftime("%Y-%m-%dT00:00:00.000Z")
    else:
        # First run — use lookback window
        sd = (now - timedelta(days=lookback)).strftime("%Y-%m-%dT00:00:00.000Z")

    if sd >= ed:
        log.info("No new window for %s (data_end=%s >= ed=%s)", ts_code, sd, ed)
        return dict(ts_code=ts_code, fetched=0, upserted=0)

    url = url_tpl.format(ts_code=ts_code, startdate=sd, enddate=ed)

    log.info("GET %s", url)
    resp = requests.get(url, headers=headers, timeout=60)
    resp.raise_for_status()
    payload = resp.json()

    # MRC Highcharts response structure:
    #   { "series": [ { "uniqueId": "<ts_code>", "data": [[ms,v], ...] }, ... ] }
    points = []
    for s in payload.get("series", []):
        if s.get("uniqueId") == ts_code:
            points = s.get("data", [])
            break

    if not points:
        log.info("No data returned for %s", ts_code)
        return dict(ts_code=ts_code, fetched=0, upserted=0)

    # Build rows — skip nulls and rows older than data_end
    cutoff = datetime.fromisoformat(data_end) if data_end else None
    rows = []
    for p in points:
        if len(p) >= 2 and p[1] is not None:
            ts_val = datetime.fromtimestamp(p[0] / 1000, tz=timezone.utc)
            if cutoff and ts_val <= cutoff:
                continue
            rows.append((ts_val, ts_code, float(p[1]), 0))

    log.info("Fetched %d points for %s (%d new after data_end)",
             len(points), ts_code, len(rows))
    if not rows:
        return dict(ts_code=ts_code, fetched=len(points), upserted=0)

    # Bulk insert (new rows only — no upsert needed)
    conn = _pg_conn()
    try:
        with conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO ts.measurement (ts, ts_code, value, quality)
                VALUES %s
                ON CONFLICT (ts_code, ts) DO NOTHING
                """,
                rows,
                page_size=1000,
            )
            inserted = cur.rowcount

            # Update high-water mark on the series row
            cur.execute("""
                UPDATE ts.series
                   SET data_end = greatest(
                         data_end,
                         (SELECT max(ts) FROM ts.measurement
                           WHERE ts_code = %s)
                       )
                 WHERE ts_code = %s
            """, (ts_code, ts_code))

        conn.commit()
        log.info("Inserted %d new rows for %s", inserted, ts_code)
    finally:
        conn.close()

    return dict(ts_code=ts_code, fetched=len(points), inserted=inserted)


# ── DAG definition ──────────────────────────────────────────────
@dag(
    schedule=_get_schedule_cron(),
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["timeseries", "mrc"],
    doc_md=__doc__,
)
def mrc_timeseries_ingest():

    @task
    def ingest() -> list[dict]:
        """Fetch all active MRC series and ingest their data."""
        series_list = _get_active_series()
        log.info("Found %d active series", len(series_list))
        return [_fetch_and_load(s) for s in series_list]

    ingest()


mrc_timeseries_ingest()
