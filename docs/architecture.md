# MOE Network Quality — Architecture (Ingestion + V1 Batch + V3 Real-Time)

Three layers share one GitHub repo and one SQL warehouse:

- **V1 (batch)** — seeded synthetic telemetry, written once as Delta tables, consumed by an AI/BI dashboard and a Streamlit app structured as a six-step operational data story (see below).
- **V3 (real-time; supersedes v2)** — a continuously running Lakeflow Spark Declarative Pipeline streams new synthetic events into a live streaming table, consumed by a second Streamlit app that auto-refreshes every 15 seconds and follows the same six-step story flow on a rolling live window; the pipeline also enriches every live event with asset lifecycle context (`telemetry_live_assets`, stream-static join to the Nexonius inventory).

### The app story flow (redesigned Dec 2026 per `docs/Data story flow for moe network quality app.docx`)

Both apps share one operational story — **1 Overview** (are services at risk?) → **2 Location** (where is the issue? site list, status, trend, freshness) → **3 Service impact** (service-desk incidents plus aggregate platform usage read as exposure, not confirmed impact) → **4 Investigation** (shared latency / loss / disconnect timeline around an incident, AP records with Nexonius lifecycle & warranty context, suggested owner = school IT admin) → **5 Priority** (ranked work queue with issue cards: last data update, site/zone, tickets, evidence, confidence, owner, next action; an ops lead may override) → **6 Outcome** (before / during / after remediation — close, continue monitoring, or escalate).

Rules baked into both apps: a freshness banner separates **current telemetry** from **delayed daily platform-usage reports**; **missing telemetry stays UNKNOWN** — never read as healthy or as a confirmed outage; status thresholds are scoped per app (poor/fair % of samples — batch review / watch / space 50 / 46 / 60; live 75 / 60 / 75); the priority score weighs incident impact (P1=3, P2=2, P3=1), poor/fair share, degraded APs and connected-client exposure.
- **Ingestion layer** — brings the five school / ICT sources into Databricks through a governed landing zone: a runnable **files + Auto Loader** lane (vendor-export generator job + `network-quality-ingest` pipeline landing the bronze `raw_network_telemetry_exports` table), plus code-ready templates for the ServiceNow managed connector and the Kafka/Kinesis/Pub/Sub bus lane. **Extended scope**: Microsoft 365, Google Workspace, AWS and Nexonious (see `src/ingestion/README.md`).

## Ingestion — getting school network & ICT data into Databricks

```mermaid
flowchart LR
    subgraph POC["Runnable today — files + Auto Loader lane"]
        GEN["Job: network-exports-generator<br/>nightly 02:30 SGT (paused in dev)<br/>simulates vendor export:<br/>per-day CSV, idempotent"]
        VOL[("UC volume network_exports/telemetry/<br/>30 day-folders, 259,200 rows")]
        ING["SDP pipeline: network-quality-ingest<br/>(serverless, triggered after export)<br/>Auto Loader: exactly-once, type inference,<br/>schema evolution, _rescued_data, _ingested_at"]
        BRZ[("raw_network_telemetry_exports<br/>bronze streaming table")]
    end

    NM["Network / wireless management exports<br/>(S3 / ADLS / GCS in production)"] -.->|"same pipeline, path swap"| ING
    SN["Service desk (ServiceNow)"] -.->|"Lakeflow Connect managed connector<br/>(DAB template: servicenow_connector.pipeline.yml)<br/>runnable POC lane: servicenow/<table>/<date>/ CSV<br/>→ raw_servicenow_{incidents,service_requests,kb_usage}_exports"| BRZ
    BUS["Probes / agents via Kafka / Kinesis / Pub/Sub<br/>(streaming-table template: kafka_ingest.py)"] -.->|"UC connection, no credentials in code"| BRZ
    FW["Firewall / gateway syslog<br/>(syslog collector push endpoint)"] -.->|"push ingestion"| BRZ

    subgraph EXT["Extended scope (added Dec 2026)"]
        M365["Microsoft 365<br/>(Teams, Outlook, Intune,<br/>device mgmt, Cloud PC)"]
        GW["Google Workspace<br/>(Workspace, Classroom, Gmail)"]
        AWS["AWS: ServiceNow ITSM,<br/>network telemetry, managed assets"]
        NEX["Nexonious<br/>(IT asset tracking &amp; lifecycle)"]
    end

    M365 -.->|"managed M365 connector (audit/DLP)<br/>+ Graph API pull (usage/performance)<br/>(templates: m365_connector.pipeline.yml, graph_usage_pull.py)"| LZ
    GW -.->|"managed Google Workspace + Gmail connectors<br/>(Beta; template: google_workspace_connector.pipeline.yml)"| LZ
    AWS -.->|"S3 exports via UC external location<br/>— same Auto Loader lane, path swap"| ING
    NEX -.->|"scheduled REST pull (graph_usage_pull.py shape)"| LZ

    LZ[("UC bronze landing zone<br/>(moe_network_raw · m365_raw · google_workspace_raw · nexonius_raw)")]
    LZ --> WH2

    GEN --> VOL
    VOL --> ING
    ING --> BRZ
    BRZ --> WH2["Serverless SQL Warehouse<br/>same warehouse, same consumers as v1 / v2 / v3"]
```

Key points:

- **Land raw first**: every lane writes append-only bronze tables; everything downstream is rebuildable. **The table shapes are the contract** — sources land in the existing `raw_network_*` shapes, so no consumer (dashboard, apps, alert) changes when a real source replaces a synthetic one.
- **Verified exactly-once**: two consecutive updates — the second landed zero new rows; per-school latency/loss/row-count reconciliation against `raw_network_telemetry` matched on all 15 schools with full 20-column parity (types are upgrades: real timestamp/date/int).
- **No new grants**: the bronze table lives in `moe_network_raw`, where the apps' service principals already hold schema-scoped SELECT — v1, v2 and v3 consumers can read it immediately.
- **Credentials never in code**: the connector and bus lanes authenticate through Unity Catalog connections; the push lane through a service principal.
- **Extended scope (Dec 2026)**: Microsoft 365 (managed connector for audit/DLP + Graph pull for Teams/Intune/Cloud PC usage & performance), Google Workspace (managed connector, Beta), AWS (S3 → the same Auto Loader lane via a UC external location; ServiceNow direct via connector), and Nexonious (custom REST pull). All four land through the same rules — see `src/ingestion/README.md`.

### End-to-end implementation (runnable POC, Dec 2026)

The extended scope is not just templates — it runs end to end on synthetic, school-keyed data generated by `src/ingestion/generate_extended_datasets.py` (seed 20261229, same 30-day window and school/site/AP universe as the network telemetry):

- **`m365_raw.raw_m365_*`** — Teams activity, Outlook usage, Intune device compliance (10,800 device-days), Cloud PC performance, Entra ID sign-ins (450 rows each daily table).
- **`google_workspace_raw.raw_gw_*`** — Classroom usage, Gmail usage, license activity.
- **`nexonius_raw`** — `raw_assets` (360 assets 1:1 with the AP universe) and `raw_asset_lifecycle` (1,348 events).
- **ServiceNow ITSM via the Auto Loader lane** — CSV day-folders in `network_exports/servicenow/` ingested by `network-quality-ingest` into `raw_servicenow_incidents_exports` (159), `raw_servicenow_service_requests_exports` (289) and `raw_servicenow_kb_usage_exports` (1,350), same exactly-once guarantees.
- **Live asset context** — the v2/v3 pipeline adds `telemetry_live_assets`: `telemetry_live` broadcast-joined to `raw_assets`, so every live event carries asset id, lifecycle stage and warranty status.
- **Consumers** — both apps' story flow consumes the extended scope: Step 3 (Service impact) reads Teams / Google Classroom usage as exposure against incidents; Step 4 (Investigation) enriches AP records with Nexonius `raw_assets` lifecycle stage and warranty end; Step 5 (Priority) ranks sites combining incident impact, degraded APs and connected-client exposure.

Deliberate correlations make the cross-platform story visible in the apps: all 19 `due_for_refresh` assets are degraded APs, ~45% of incidents land on aging assets, and device compliance dips on aging sites.

### Extended scope — analysis use cases

| Platform | Primary use cases | Example datasets | Data lands in |
| --- | --- | --- | --- |
| Azure / Microsoft 365 | End-user computing adoption, device health, Cloud PC performance, collaboration trends | Teams activity, Outlook/mailbox usage, Intune device compliance, Cloud PC inventory/performance, Entra ID sign-in logs | `m365_raw` (connector audit tables + Graph pull bronze) |
| Google Cloud / Google Workspace | Education platform adoption, usage patterns, support demand correlation | Classroom usage, Gmail usage, Workspace license/activity, teacher/student collaboration | `google_workspace_raw` |
| AWS (ServiceNow ITSM, network telemetry, assets) | Incident analytics, root-cause correlation, network service health, asset-to-incident mapping | Incidents, service requests, KB usage, network availability/latency/packet loss, AP status, asset inventory | `moe_network_raw` (`raw_network_*`, `raw_servicenow_*`) |
| Nexonius | Asset lifecycle, compliance, refresh planning, device-to-user / device-to-site mapping | Asset inventory, ownership, lifecycle stage, warranty, assignment, retirement | `nexonius_raw` (REST pull bronze) |

The cross-platform joins these enable — device-to-site (Nexonious + Intune + AP inventory), asset-to-incident (ServiceNow + lifecycle), root-cause correlation (incidents + telemetry, already shown by the apps' Investigation and Outcome steps), and support-demand vs platform usage — all run through the same warehouse, so the v1/v2/v3 consumers can pick them up without new integration work.

## Combined overview

```mermaid
flowchart TB
    subgraph REPO["GitHub: janewangncs/network-quality-app"]
        direction LR
        B1["DAB bundle 1: network_quality_app<br/>v1 app + v2 pipeline + continuous schedule<br/>+ ingest pipeline + exports generator job"]
        B2["DAB bundle 2: network_quality_rt<br/>v3 live app (one Git-backed app per bundle)"]
    end

    subgraph INGEST["Ingestion lane (files + Auto Loader)"]
        GENJOB["network-exports-generator job<br/>(nightly 02:30 SGT; export then ingest)"]
        VOL[(network_exports volume<br/>per-day CSV folders)]
        INGP["SDP pipeline network-quality-ingest<br/>(Auto Loader, exactly-once)"]
    end

    subgraph UC["Unity Catalog"]
        subgraph RAW["workspace.moe_network_raw — V1 batch + shared dimensions (APs, schools, incidents)"]
            TEL[(raw_network_telemetry)]
            BRZ[(raw_network_telemetry_exports)]
            SNB[(raw_servicenow_*_exports)]
            AP[(raw_network_access_points)]
            SCH[(raw_schools)]
            SITE[(raw_network_sites)]
            INC[(raw_service_incidents)]
        end
        subgraph RT["workspace.moe_network_rt — V3 streaming"]
            LIVE[(telemetry_live)]
            LIVEA[(telemetry_live_assets)]
        end
    end

    RATE["Spark rate source<br/>1 event/sec"]
    SDP["SDP pipeline network-quality-rt (serverless)<br/>stream-static joins + synthetic metrics"]
    JOB["Continuous schedule job (UNPAUSED)<br/>keeps pipeline running"]

    GENJOB --> VOL
    VOL --> INGP
    INGP --> BRZ

    RATE --> SDP
    AP --> SDP
    SCH --> SDP
    SDP --> LIVE
    SDP --> LIVEA
    NEXA[(nexonius_raw.raw_assets)] --> SDP
    JOB --> SDP

    WH["Serverless SQL Warehouse<br/>c6cca93f659e8186"]

    DASH["AI/BI Dashboard<br/>MOE Network Quality by School and Classroom"]
    APPV1["Streamlit App V1: moe-nq-jane-wang<br/>six-step story flow<br/>Overview → Location → Service impact →<br/>Investigation → Priority → Outcome"]
    APPV2["Streamlit App V3: moe-nq-rt-jane-wang<br/>15s live refresh, rolling windows,<br/>same six-step story flow<br/>(joins raw APs / schools / incidents / assets)"]

    RAW --> WH
    RT --> WH
    WH --> DASH
    WH --> APPV1
    WH --> APPV2

    B1 -.->|deploys| APPV1
    B1 -.->|deploys| SDP
    B1 -.->|deploys| JOB
    B1 -.->|deploys| INGP
    B1 -.->|deploys| GENJOB
    B2 -.->|deploys| APPV2
```

## V1 — Batch architecture

```mermaid
flowchart LR
    GEN["Synthetic data generation<br/>seed 2026: 15 schools, 360 sites,<br/>360 APs (26 degraded), 30 days hourly"]

    subgraph RAW["Unity Catalog: workspace.moe_network_raw (Delta tables)"]
        TEL[("raw_network_telemetry<br/>259,200 rows")]
        AP[("raw_network_access_points")]
        SCH[("raw_schools")]
        SITE[("raw_network_sites")]
    end

    WH["Serverless SQL Warehouse"]

    subgraph CONSUMERS["Consumers"]
        DASH["AI/BI Dashboard<br/>MOE Network Quality by School and Classroom"]
        APP["Streamlit App V1<br/>moe-nq-jane-wang (Databricks Apps)<br/>six-step story flow: Overview / Location /<br/>Service impact / Investigation / Priority / Outcome"]
    end

    SP1["App service principal<br/>(USE CATALOG + SELECT on moe_network_raw,<br/>CAN_USE warehouse)"]

    GEN -->|"one-time batch write"| TEL
    GEN --> AP
    GEN --> SCH
    GEN --> SITE

    TEL --> WH
    AP --> WH
    SCH --> WH
    SITE --> WH

    WH --> DASH
    APP -->|"statement_execution API"| WH
    WH --> APP
    SP1 -.->|"authenticates app queries"| APP
```

Key points:

- Data is **static**: generated once with fixed seeds, covering 2026-11-28 to 2026-12-27, school hours only.
- The dashboard and the v1 app both query the same four raw tables through one serverless SQL warehouse.
- The app joins telemetry to schools, sites and APs in SQL; filters cover school, zone, area type and date range.

## V3 — Real-time architecture (v2 streaming core + availability/capacity + incidents)

```mermaid
flowchart LR
    RATE["Spark rate source<br/>1 event/sec"]

    subgraph STATIC["Static dimensions (stream-static join)"]
        AP[("raw_network_access_points<br/>360 APs, is_degraded,<br/>max_theoretical_mbps")]
        SCH[("raw_schools<br/>names, zones, base latency")]
    end

    subgraph PIPE["SDP pipeline: network-quality-rt (serverless, continuous)"]
        SLIVE["@dp.table telemetry_live<br/>denormalized event: school_name, zone,<br/>latency / jitter / loss / quality label"]
    end

    JOB["Continuous schedule job<br/>(UNPAUSED, single pipeline task)"]
    LIVE[("Unity Catalog<br/>workspace.moe_network_rt.telemetry_live")]

    WH["Serverless SQL Warehouse"]
    INC[("raw_service_incidents<br/>ServiceNow-style incidents<br/>(last 7 days)")]
    APP["Streamlit App V3: moe-nq-rt-jane-wang<br/>streamlit-autorefresh 15s, cache ttl 10s,<br/>windows 5/15/30/60 min · six-step story:<br/>Overview / Location / Service impact /<br/>Investigation / Priority / Outcome"]
    SP2["App service principal<br/>(USE CATALOG + SELECT on moe_network_rt<br/>AND moe_network_raw, CAN_USE warehouse)"]

    RATE -->|"streaming append"| SLIVE
    AP -->|"broadcast static join"| SLIVE
    SCH -->|"broadcast static join"| SLIVE
    SLIVE --> LIVE
    JOB -->|"keeps running"| PIPE

    LIVE --> WH
    INC --> WH
    APP -->|"statement_execution API"| WH
    WH --> APP
    SP2 -.->|"authenticates app queries"| APP
```

Key points:

- The pipeline is a **streaming table** fed by a rate source; each event is joined (broadcast, stream-static) to the real v1 school/AP universe, so degraded APs and school base latencies carry over.
- Continuous execution is driven by a **continuous schedule job**, not by the legacy `continuous: true` spec field.
- The app reads **one denormalized table** (joins only `raw_schools` for the suggested owner, plus the incident and asset tables for the story steps), enabling fast rolling-window KPIs, a per-minute latency trend, worst spaces per site and a data-freshness banner separating live telemetry from delayed usage reports.
- **Story-step additions** — Step 4 (Investigation) joins `raw_service_incidents` + `raw_schools` (last-7-days incidents) and `nexonius_raw.raw_assets` for AP lifecycle / warranty evidence; Step 6 (Outcome) compares before / during / after telemetry around each resolved incident — all through the same warehouse and service-principal grants.

## Delivery and deployment

```mermaid
flowchart LR
    GH["GitHub repo<br/>janewangncs/network-quality-app"]
    subgraph DABS["Declarative Automation Bundles (DABs)"]
        B1["bundle: network_quality_app<br/>- v1 app (Git-backed)<br/>- v2 SDP pipeline<br/>- v2 continuous schedule job<br/>- ingest SDP pipeline<br/>- exports generator job"]
        B2["bundle: network_quality_rt<br/>- v3 live app (Git-backed)"]
    end
    APPS["Databricks Apps platform<br/>"]
    GW["Git folder<br/>"]
    GH --> GW
    GW --> B1
    GW --> B2
    B1 -->|"bundle deploy --target dev"| APPS
    B2 -->|"bundle deploy --target dev"| APPS
    APPS --> A1["moe-nq-jane-wang (RUNNING)"]
    APPS --> A2["moe-nq-rt-jane-wang (RUNNING)"]
```

Notes:

- Both apps are **Git-backed**: each app declares `git_repository` + `git_source` in its bundle, and deployments are cut from `main` (workspace policy: apps must deploy from Git; one Git-backed app per bundle — hence two bundles).
- The v1 app is intentionally untouched by v3; v3 layers on top of v1, reusing the v1 dimension tables (APs, schools, incidents).
- The ingestion pipeline and the exports generator job deploy from the same **bundle 1** (`bundle deploy --target dev`), so the whole ingestion lane is version-controlled with the rest of the stack.
