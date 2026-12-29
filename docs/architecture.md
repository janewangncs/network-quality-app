# MOE Network Quality — Architecture (V1 Batch + V3 Real-Time)

Two versions share one GitHub repo and one SQL warehouse:

- **V1 (batch)** — seeded synthetic telemetry, written once as Delta tables, consumed by an AI/BI dashboard and a Streamlit app.
- **V3 (real-time; supersedes v2)** — a continuously running Lakeflow Spark Declarative Pipeline streams new synthetic events into a live streaming table, consumed by a second Streamlit app that auto-refreshes every 15 seconds. V3 = the v2 live app plus **Availability & Capacity** and **Incidents** tabs, which additionally join the raw AP inventory, schools and service-desk incidents through the same warehouse.

## Combined overview

```mermaid
flowchart TB
    subgraph REPO["GitHub: janewangncs/network-quality-app"]
        direction LR
        B1["DAB bundle 1: network_quality_app<br/>v1 app + v2 pipeline + continuous schedule"]
        B2["DAB bundle 2: network_quality_rt<br/>v3 live app (one Git-backed app per bundle)"]
    end

    subgraph UC["Unity Catalog"]
        subgraph RAW["workspace.moe_network_raw — V1 batch + shared dimensions (APs, schools, incidents)"]
            TEL[(raw_network_telemetry)]
            AP[(raw_network_access_points)]
            SCH[(raw_schools)]
            SITE[(raw_network_sites)]
            INC[(raw_service_incidents)]
        end
        subgraph RT["workspace.moe_network_rt — V3 streaming"]
            LIVE[(telemetry_live)]
        end
    end

    RATE["Spark rate source<br/>1 event/sec"]
    SDP["SDP pipeline network-quality-rt (serverless)<br/>stream-static joins + synthetic metrics"]
    JOB["Continuous schedule job (UNPAUSED)<br/>keeps pipeline running"]

    RATE --> SDP
    AP --> SDP
    SCH --> SDP
    SDP --> LIVE
    JOB --> SDP

    WH["Serverless SQL Warehouse<br/>c6cca93f659e8186"]

    DASH["AI/BI Dashboard<br/>MOE Network Quality by School and Classroom"]
    APPV1["Streamlit App V1: moe-nq-jane-wang"]
    APPV2["Streamlit App V3: moe-nq-rt-jane-wang<br/>15s live refresh, rolling windows<br/>+ Availability & Capacity, Incidents tabs<br/>(joins raw APs / schools / incidents)"]

    RAW --> WH
    RT --> WH
    WH --> DASH
    WH --> APPV1
    WH --> APPV2

    B1 -.->|deploys| APPV1
    B1 -.->|deploys| SDP
    B1 -.->|deploys| JOB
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
        APP["Streamlit App V1<br/>moe-nq-jane-wang (Databricks Apps)<br/>Overview / Classrooms / AP Health tabs"]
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
    INC[("raw_service_incidents<br/>ServiceNow-style incidents<br/>(last 24 h)")]
    APP["Streamlit App V3: moe-nq-rt-jane-wang<br/>streamlit-autorefresh 15s, cache ttl 10s,<br/>windows 5/15/30/60 min · tabs:<br/>Overview / Zones / Classrooms /<br/>Availability & Capacity / Incidents / AP Health"]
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
- The app reads **one denormalized table** (no joins at query time), enabling fast rolling-window KPIs, a per-minute latency trend, worst schools/APs, a live event feed and a last-event liveness banner.
- **V3 additions** — the Availability & Capacity tab joins `raw_network_access_points` (utilisation vs theoretical max); the Incidents tab joins `raw_service_incidents` + `raw_schools` for last-24h incidents and around-incident telemetry — all through the same warehouse and service-principal grants.

## Delivery and deployment

```mermaid
flowchart LR
    GH["GitHub repo<br/>janewangncs/network-quality-app"]
    subgraph DABS["Declarative Automation Bundles (DABs)"]
        B1["bundle: network_quality_app<br/>- v1 app (Git-backed)<br/>- v2 SDP pipeline<br/>- v2 continuous schedule job"]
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
