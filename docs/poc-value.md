# MOE Network Quality — POC: Platform Value

## Premise

The most important step is bringing the data **into Databricks first**. Once approved data lands in Unity Catalog, every consumer — dashboards, apps, alerts, ML — reads the same governed tables through one interface (SQL on a shared warehouse). The platform becomes the integration point instead of point-to-point custom integrations.

## 1. Faster access to approved data

- Raw network telemetry lands as Delta tables in Unity Catalog (`workspace.moe_network_raw`) and is immediately queryable by any authorized consumer — no extracts, exports, or per-consumer copies.
- The V2 real-time stack (streaming pipeline → `telemetry_live` streaming table → live auto-refreshing app) was stood up end-to-end in under a day.
- Sharing approved data with a new consumer is a **grant, not a project**: one `GRANT SELECT` gave the app service principal governed read access in seconds.
- One serverless SQL warehouse serves the AI/BI dashboard, both Streamlit apps, and the SQL alert concurrently — compute is shared, not duplicated per integration.

## 2. Reduced custom integration effort

- **No bespoke ingestion middleware**: batch data loads once; the streaming feed is one declarative pipeline, not glue code.
- **No custom auth plumbing**: apps authenticate via Databricks OAuth with their own service principals; the Databricks SDK queries governed tables directly.
- **No bespoke monitoring code**: the health-rate alert is a native SQL alert — schedule, evaluation, and notification are platform features.
- **Reproducible delivery**: apps and the pipeline deploy from Git via Declarative Automation Bundles — environments rebuild with one command, not runbooks.
- **Consumers differ, integration doesn't**: dashboard, batch app, real-time app, and alert all use the same tables and warehouse — swapping or adding a consumer touches zero data plumbing.

## 3. Governed data layer

- **Unity Catalog is the single access point**: catalog → schema → table permissions, with least-privilege grants per app service principal (schema-scoped `SELECT`, `USE CATALOG` / `USE SCHEMA`, warehouse `CAN_USE`).
- **Lineage is automatic**: the Lineage tab shows the flow from raw tables through the pipeline to dashboards and apps — the impact of any schema change is visible before it is made.
- **Auditable**: access runs through platform authentication and is recorded in system tables; there is no ungoverned side door.
- **Consistent semantics**: V1 (batch) and V3 (real-time) expose the same school/classroom/AP model and the same six-step operational story flow (Overview → Location → Service impact → Investigation → Priority → Outcome), so consumers see one coherent data layer regardless of freshness.
- **Ops-ready answers, not raw charts**: both apps walk the same operational story — are services at risk → where → what may be affected → what changed at the same time → where to act first → did the action help — with evidence, confidence, suggested owner and next action on every issue card.
- **Governed delivery too**: apps are Git-backed with mandatory deploy from `main`, and deployment security scanning runs on every push.

## Evidence summary

| Claim | Evidence |
| --- | --- |
| Fast time-to-data | 30 days of hourly telemetry queryable by dashboard + app within hours of load; live stack built in a day |
| Cheap onboarding | New consumer = 1 grant (seconds), no data copy or custom pipeline |
| Low integration effort | 1 warehouse, 1 SDK pattern, native alerting, DAB-based deploys |
| Governance | UC grants per service principal, lineage source→consumer, audit via system tables, Git-governed deploys |

## Next: plugging in the real data source

The POC streams synthetic events; production value is proven when the real feed replaces it. The ingestion step (Lakeflow connector, Direct File Access, or push via SDK) swaps without changing any downstream consumer — dashboard, apps, and alert stay untouched. That is the core platform argument: **bring the data in once, govern it once, consume it everywhere.**
