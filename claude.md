# System Blueprint - Information Management Platform
**Vue 3 + Leaflet + GeoServer + PostGIS/Timescale + MinIO + KoboToolbox + Airflow + Node.js API (Docker Compose)**
_Last updated: 2026-02-09_

This document is a buildable blueprint for a multilingual, role-based information management system supporting:
- Assets (registry, documents, photos)
- Spatial data (PostGIS + GeoServer; displayed in Leaflet)
- Time-series data (TimescaleDB hypertables; queried as charts/tables)
- Survey data (collected in KoboToolbox, synced to Postgres)
- ETL orchestration via Apache Airflow, which collect data via API url to PostGIS database and/or TimescaleDB separately
- Binary/object storage via MinIO
- Authorization enforced in the Node.js API (RBAC + scope filters)
- Deployment via Docker Compose

> Scope: This blueprint intentionally excludes operational workflows (approval chains, work orders). Data flows are handled through ETL + CRUD.

---

## 0) Glossary
- RBAC: Role-Based Access Control (what actions a user can do)
- Scope filters: Row-level access implemented in the API (which records a user can see)
- WMS/WFS: OGC services for map rendering (WMS) and vector features (WFS)
- GetFeatureInfo: WMS mechanism to query attributes at a clicked point
- Hypertable: TimescaleDB table optimized for time-series ingestion and querying

---

## 1) Locked technology choices (per your decisions)

### Frontend
- Vue 3 (Vite)
- Leaflet for maps
- Charts: Highcharts
- Tables: PrimeVue DataTable / AG Grid (if heavy) / TanStack Table

### Backend
- Node.js API (recommended: NestJS for structure; Express for minimalism)
- JWT authentication (option to migrate to Keycloak/OIDC later)

### Geospatial
- GeoServer backed by PostGIS
  - WMS rendering and GetFeatureInfo
  - WFS optional (feature browsing or editing)

### Data and storage
- PostgreSQL + PostGIS + TimescaleDB (single container via `timescale/timescaledb-ha` image)
- MinIO (S3-compatible)

### ETL and survey
- Apache Airflow for orchestration
- KoboToolbox for survey collection

---

## 2) Architecture overview (what talks to what)

### Visual overview (Mermaid)
```mermaid
flowchart LR
  subgraph Client
    U[User Browser]
  end
  subgraph Frontend
    FE[Vue 3 + Leaflet SPA]
  end
  subgraph Backend
    API[Node.js API (NestJS)]
  end
  subgraph Data
    DB[(Postgres / PostGIS / TimescaleDB)]
    MINIO[(MinIO S3)]
  end
  subgraph Geo
    GS[GeoServer]
  end
  subgraph ETL["ETL / Orchestration"]
    AF[Apache Airflow]
  end
  subgraph External
    KOBO[KoboToolbox API]
    PROVIDER[External Time-series Provider]
  end

  U -->|HTTPS| FE
  FE -->|REST/JSON| API
  FE -->|WMS / WFS / GetFeatureInfo| GS

  API -->|SQL| DB
  API -->|Presigned PUT/GET| MINIO
  API -->|Layer catalog / auth| FE
  API -->|Geoserver config| GS

  GS -->|Reads spatial tables| DB

  AF -->|Ingest submissions| DB
  AF -->|Store attachments/raw| MINIO
  AF -->|Publish series + measurements| DB

  KOBO -->|Submissions + media| AF
  PROVIDER -->|Time-series| AF
```

### Frontend navigation (scaffold)
- Home: overview and service endpoints
- Interactive Map: Leaflet canvas to connect with GeoServer WMS/WFS
- Data Collection: Kobo ingestion summary
- Documentation: link to system blueprint and API docs
- About: project description and localization notice

### Runtime services
1) Vue Web App
   - calls Node API for business data, security, configuration
   - consumes WMS (and optionally WFS) directly from GeoServer for maps
2) Node.js API
   - handles authentication and authorization
   - provides asset/survey/time-series APIs
   - serves layer catalog config used by Leaflet (opacity, z-index, GetFeatureInfo enabled, templates)
   - issues presigned URLs for uploads/downloads to MinIO
3) Postgres/Timescale
   - stores assets, survey submissions, configuration, user scopes
   - stores time-series in Timescale hypertables
4) GeoServer
   - reads from PostGIS and exposes WMS/WFS layers
5) Airflow
   - scheduled ingestion from KoboToolbox (submissions and attachments)
   - scheduled ingestion from external time-series providers
   - loads into Postgres/Timescale
   - stores raw payload snapshots (optional) in MinIO
6) MinIO
   - stores attachments and optional raw ETL snapshots/exports

---

## 3) Data model (starter schema you can implement immediately)

### 3.1 Assets (PostGIS)
core.asset
- asset_id uuid pk
- type_code text
- status_code text
- owner_org_id uuid
- created_at timestamptz, updated_at timestamptz
- tags text[] (or jsonb)
- meta jsonb (optional)

core.asset_geom
- asset_id uuid pk/fk -> core.asset
- geom geometry (use a consistent SRID; store original SRID if needed)
- srid int
- source text

core.asset_i18n
- asset_id uuid fk
- lang text (e.g., en, lo, vi)
- name text
- description text
- UNIQUE (asset_id, lang)

core.asset_document
- doc_id uuid pk
- asset_id uuid fk
- object_key text (MinIO path)
- filename text
- mime text, size bigint
- lang text (optional)
- created_at timestamptz

### 3.2 Survey (KoboToolbox synced)
Recommended approach: keep raw answer JSON plus extracted geometry/attachments.

survey.form
- form_id uuid pk
- kobo_form_uid text UNIQUE
- title text
- schema_json jsonb (optional snapshot)
- active boolean

survey.submission
- submission_id uuid pk
- form_id uuid fk
- kobo_submission_id text (unique per form)
- submitted_at timestamptz
- submitted_by text (if available)
- data jsonb (raw answers)
- UNIQUE (form_id, kobo_submission_id)

survey.submission_geom
- submission_id uuid pk/fk
- geom geometry
- srid int

survey.attachment
- attachment_id uuid pk
- submission_id uuid fk
- object_key text (MinIO)
- filename text
- mime text
- created_at timestamptz

### 3.3 Time-series (TimescaleDB)
ts.series
- series_id uuid pk
- provider text (e.g., providerA)
- provider_series_key text (unique per provider)
- name text
- unit text
- asset_id uuid NULL
- location_id uuid NULL (optional)
- meta jsonb
- UNIQUE (provider, provider_series_key)

ts.measurement (hypertable)
- ts timestamptz NOT NULL
- series_id uuid NOT NULL
- value double precision NOT NULL
- quality smallint NOT NULL DEFAULT 0
- source_record_id text NULL (for idempotency/dedup)
- inserted_at timestamptz NOT NULL DEFAULT now()

Recommended uniqueness/dedup strategy:
- If provider gives stable IDs: UNIQUE (series_id, source_record_id)
- Else: UNIQUE (series_id, ts) with an UPSERT policy (only if updates are rare)

Rollups (later):
- Continuous aggregates: hourly and daily
- Use in dashboards and to speed up large-range queries

---

## 4) Multilingual design (two-layer, explicit)

### 4.1 UI translation
- Vue i18n message bundles per locale (/frontend/src/locales/*.json)
- Locale-aware number/date formatting

### 4.2 Data translation
Use *_i18n tables for user-visible labels:
- asset names/descriptions
- reference labels (asset types/status)

Fallback rules (API and UI):
1) user locale
2) English (en)
3) and Khmer, Lao, Thai, Vietnamese

---

## 5) Authorization model (API enforced; simple but robust)

### 5.1 Roles (RBAC)
Define permissions per resource:
- asset: view, create, update, delete, export
- survey: view, export
- timeseries: view, export
- admin: manage users/scopes/reference/layers

### 5.2 Scope filters (row access)
Scopes define which records a user can access:
- org_id, region_id, project_id, asset_group_id (choose what you need)

Minimal tables:
- auth.user (user_id, email, password_hash, is_active, ...)
- auth.role (role_code, name)
- auth.user_role (user_id, role_code)
- auth.scope (scope_type, scope_id, name)
- auth.user_scope (user_id, scope_type, scope_id)

Enforcement rules (examples):
- Assets: filter by owner_org_id plus region/project mapping
- Surveys: filter by geography (submission geometry intersects permitted region) or by project linkage
- Time-series: filter via linked asset_id or location_id within allowed scope

Start with API-level enforcement; add Postgres RLS later only if needed.

---

## 6) GeoServer + Leaflet: practical mapping contract

### 6.1 Layer catalog (stored in DB; served by API)
Create a table like map.layer:
- layer_id uuid pk
- title text
- wms_base_url text
- layer_name text (GeoServer layer)
- opacity numeric
- z_index int
- visible_by_default boolean
- enable_feature_info boolean
- feature_info_fields jsonb (which attributes to show)
- feature_info_template text (optional, safer to use field mapping)
- min_zoom int NULL, max_zoom int NULL
- required_roles text[] (optional gating)

### 6.2 Leaflet behavior
- Render WMS layers from catalog
- Set z-index and opacity as configured
- Only trigger GetFeatureInfo for enable_feature_info=true
- Parse GetFeatureInfo to predefined tables (per layer field mapping)

### 6.3 GetFeatureInfo format
Prefer application/json or application/vnd.ogc.gml if configured; JSON is easier.
If GeoServer returns HTML by default, configure FeatureInfo output to JSON where possible.

---

## 7) KoboToolbox integration (extract strategy)

### 7.1 Authentication
- Kobo  uses token-based auth.
- Store tokens as secrets (Airflow connections/variables), never in code.

### 7.2 Common Kobo API extraction pattern
Your Airflow DAG should:
1) List forms/assets metadata (one-time or daily)
2) Pull new submissions incrementally per form
3) Pull/download attachments referenced by submissions
4) Load into Postgres + store attachments in MinIO

Maintain watermarks per form in etl.state (see Section 8.4).

Notes:
- Kobo endpoints differ by hosting (kobotoolbox.org vs self-hosted). Implement the connector with a small config object:
  - KOBO_BASE_URL
  - KOBO_TOKEN
  - FORM_UID
- Keep endpoint paths in one module.

---

## 8) Airflow ETL design (concrete, production-oriented)

### 8.1 DAGs (recommended set)
1) kobo_ingest_daily
   - schedule: hourly or daily (depending on field needs)
   - tasks:
     - extract_new_submissions
     - download_attachments_to_minio
     - load_submissions_to_postgres
     - upsert_geom
     - update_watermark
2) provider_timeseries_ingest
   - schedule: every 15 min / hourly (depends on provider)
   - tasks:
     - discover_series (metadata upsert into ts.series)
     - extract_measurements (paged/time-window)
     - transform_units_and_time
     - bulk_load_timescale
     - update_watermark
3) timescale_rollups_daily (optional later)
   - refresh continuous aggregates
   - run retention/compression policies if configured

### 8.2 Operator patterns
- Prefer TaskFlow API (@task) for readability
- Use hooks:
  - PostgresHook for DB
  - S3Hook configured for MinIO (S3-compatible endpoint)
- For large loads: write to temp CSV/Parquet then COPY into Postgres/Timescale

### 8.3 Idempotency rules (non-negotiable)
- Series metadata: UPSERT by (provider, provider_series_key)
- Measurements:
  - if stable record IDs exist: UPSERT by (series_id, source_record_id)
  - else: UPSERT by (series_id, ts) with a cautious last-write-wins strategy
- Kobo submissions: UNIQUE (form_id, kobo_submission_id)
- Attachments: content-hash or unique filename+submission constraint to avoid duplicates

### 8.4 ETL state (watermarks)
Create:
- etl.state (source text, key text, value text, updated_at timestamptz, PRIMARY KEY (source, key))

Examples:
- ('kobo', 'form:<uid>:last_submitted_at', '2026-02-09T00:00:00Z')
- ('providerA', 'series:<provider_series_key>:last_ts', '2026-02-09T00:00:00Z')

---

## 9) MinIO storage conventions (consistent and queryable)

Buckets:
- attachments (assets and surveys)
- raw (optional: raw API payload snapshots)
- exports (optional: user exports)

Object key conventions (examples):
- attachments/assets/<asset_id>/<yyyy>/<mm>/<filename>
- attachments/surveys/<form_uid>/<submission_id>/<filename>
- raw/kobo/<form_uid>/<yyyy>/<mm>/<dd>/<timestamp>.json
- raw/providerA/<series_key>/<yyyy>/<mm>/<dd>/<timestamp>.json

Presigned URL pattern:
- API issues presigned PUT/GET
- Frontend uploads/downloads directly to MinIO

---

## 10) Docker Compose - env-driven baseline

### Files
- `ims/.env.example` → copy to `ims/.env` and edit values
- `ims/.env` → actual config (gitignored)
- `ims/docker-compose.yml` → uses `${VAR}` placeholders resolved from `.env`
- `db/init/001_extensions_and_schemas.sql` → auto-runs on first DB start

### Database image
The `timescale/timescaledb-ha` image bundles PostgreSQL + PostGIS + TimescaleDB in one
container (tag `pg17-all`). The plain `timescale/timescaledb` image does NOT include
PostGIS — do not use it unless you add PostGIS via a custom Dockerfile.

### .env rules
Docker Compose `.env` files do NOT support self-referencing variables (e.g.,
`VITE_API_BASE_URL=http://localhost:${API_PORT}` will NOT work). All values must
be literal. If you change a port, update every variable that references it.

### Service → port mapping (defaults from .env)

| Service    | Container port | Host port (.env)  | URL (browser)                          |
|------------|---------------|-------------------|----------------------------------------|
| db         | 5432          | 5432              | `postgresql://localhost:5432`           |
| geoserver  | 8080          | 8088              | `http://localhost:8088/geoserver`       |
| minio API  | 9000          | 9000              | `http://localhost:9000`                 |
| minio web  | 9001          | 9001              | `http://localhost:9001`                 |
| api        | 3000          | 3003              | `http://localhost:3003`                 |
| frontend   | 8080          | 5173              | `http://localhost:5173`                 |
| airflow    | 8080          | 8081              | `http://localhost:8081`                 |

### Volume layout
All persistent data lives outside the containers under `sysdata/`:
```
sysdata/
  db/              # PostgreSQL data (PGDATA)
  geoserver/       # GeoServer data_dir
  minio/           # MinIO object storage
  airflow/logs/    # Airflow task logs (runtime only)
```
Version-controlled code is mounted directly from the repo:
- `airflow/dags/` → `/opt/airflow/dags`
- `airflow/plugins/` → `/opt/airflow/plugins`
- `db/init/` → `/docker-entrypoint-initdb.d` (read-only, runs once)

## 11) Repository layout (recommended)

```
repo/
  backend/                 # Node.js API (NestJS)
    src/
    migrations/            # DB schema migrations (core, survey, ts, auth, etl, map)
    Dockerfile
  frontend/                # Vue 3 app
    src/
    Dockerfile
  airflow/                 # version-controlled; mounted into container
    dags/
      kobo_ingest.py
      provider_timeseries_ingest.py
    plugins/
  db/
    init/                  # mounted as /docker-entrypoint-initdb.d (runs once)
      001_extensions_and_schemas.sql
  ims/
    docker-compose.yml
    .env.example
    .env                   # (gitignored) — copy from .env.example
  sysdata/                 # (gitignored) — all persistent runtime data
    db/
    geoserver/
    minio/
    airflow/logs/
  docs/
    system_blueprint.md
```

---

## 12) Performance and scaling guardrails

### Time-series ingestion
- Use bulk insert (COPY) for high-volume loads
- Index recommendations:
  - ts.measurement (series_id, ts DESC)
- Timescale settings to consider:
  - compression policy (later)
  - retention policy (if needed)
  - continuous aggregates for heavy dashboards

### Map performance
- WMS is acceptable for early stage; for heavy usage consider:
  - GeoWebCache (often bundled with GeoServer)
  - vector tiles later (optional upgrade path)

### API performance
- Cache layer catalog and reference tables (in-memory cache or Redis later)
- Paginate all list endpoints
- Strict request validation to prevent heavy queries

---

## 13) Security baseline (do these early)

- Never expose MinIO keys to the browser; use presigned URLs from API.
- Use HTTPS in production (reverse proxy + TLS).
- Store secrets in .env locally; in production use a secret manager.
- Rotate tokens (Kobo token, provider API keys) periodically.
- Audit logging (at least):
  - login events
  - data export events
  - admin changes

---

## 14) Implementation sequence (fast path)

1) Copy `ims/.env.example` → `ims/.env`, fill in secrets
2) Bring up db + minio + geoserver (`docker compose up db minio geoserver`)
   - `db/init/001_extensions_and_schemas.sql` auto-creates extensions + schemas on first run
3) Apply schema migrations (tables from sections 3 & 5-8)
4) Configure GeoServer:
   - add datastore to PostGIS
   - publish layers
   - verify WMS and GetFeatureInfo
5) Build Node API:
   - auth + RBAC + scopes
   - layer catalog endpoint
   - asset CRUD + presigned uploads
   - time-series query endpoint (raw + aggregated)
6) Build Vue UI:
   - i18n
   - map viewer from layer catalog
   - feature info panel with templates
   - time-series explorer
7) Add Airflow:
   - configure connections (Postgres + MinIO + Kobo + provider)
   - implement Kobo ingestion DAG
   - implement provider ingestion DAG
8) Hardening:
   - backups
   - monitoring
   - rate limiting

---

## 15) Definition of Done (MVP)

- [x] Multilingual UI (at least 2 locales) plus translated asset fields
- [x] RBAC + scope filters enforced by API
- [x] Asset registry CRUD + attachments in MinIO
- [x] Leaflet map consuming GeoServer WMS layers with controlled GetFeatureInfo
- [x] Time-series query: chart + table + CSV export
- [x] Airflow DAG: Kobo submissions + attachments ingested to Postgres/MinIO
- [x] Airflow DAG: provider time-series ingested to Timescale
- [x] Basic logging + backup plan

---

## 16) Upgrade path (optional, later)
- Keycloak/OIDC authentication
- Redis for caching and/or job queues (if you introduce non-Airflow async work)
- Vector tiles for map performance
- Full-text search for assets/documents
