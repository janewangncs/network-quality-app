# Ingestion - bringing school network & ICT infrastructure data into Databricks

This package implements the ingestion architecture from the POC deck:
nine school / ICT sources across five ingestion patterns, one governed
landing zone - the five original MOE network sources plus an extended data
scope (Microsoft 365, Google Workspace, AWS, Nexonious), each mapped to the
use cases it serves (see "Use cases the extended data scope unlocks").

## What runs today (POC)

| Piece | What it does |
| --- | --- |
| `generate_vendor_exports.py` | Simulates the network / wireless management system's scheduled export: slices the 30-day history into per-day CSV folders in the `network_exports` volume. Deployed as the `network_exports_generator` job. |
| `../pipelines/network_quality_ingest/raw_network_exports.py` | The **files + Auto Loader lane**: a streaming table (`raw_network_telemetry_exports`) that incrementally and exactly-once ingests those CSVs - real column types, schema evolution, rescued data, bronze expectations, `_ingested_at` audit column. Deployed as the `network_quality_ingest` pipeline. |

## The five patterns and where each lives

| Source | Pattern | Where in this repo |
| --- | --- | --- |
| Service desk (ServiceNow) | **Lakeflow Connect managed connector** - incremental, SCD type 2, schema evolution, DAB-deployable | `resources/servicenow_connector.pipeline.yml` (template - needs a UC connection) |
| Network & wireless management | **Files + Auto Loader** - vendor exports to S3/ADLS/GCS, incremental exactly-once ingestion | **Runnable today**: generator + `network_quality_ingest` pipeline |
| Performance probes / agents | **Message bus** (Kafka / Kinesis / Pub/Sub) → streaming table | `kafka_ingest.py` (template - needs a UC connection) |
| Firewall / gateway | **Push ingestion** (syslog collector → Zerobus Ingest endpoint) | Platform-side: create the push endpoint + service principal, land into the same landing schema |
| On-prem / legacy ICT | **Push or scheduled files** - no broker infrastructure needed | Same as the two lanes above, pointed at the on-prem bridge |
| Microsoft 365 (Teams, Outlook, Intune, device mgmt, Cloud PC) | **Lakeflow Connect managed M365 connector** (Entra ID / Exchange / SharePoint / general audit + DLP tables) + **custom Graph API pull** for usage & performance reports | `resources/m365_connector.pipeline.yml` + `graph_usage_pull.py` (templates) |
| Google Workspace (Workspace, Classroom, Gmail) | **Managed Google Workspace connector** - audit activity (Beta) + **Gmail connector** (Beta) | `resources/google_workspace_connector.pipeline.yml` (template) |
| AWS (ServiceNow ITSM exports, network telemetry, managed assets) | **Files + Auto Loader** from S3 via a UC external location - the same runnable lane, just a path swap; ServiceNow also reachable directly via the managed connector | `network_quality_ingest` pipeline (path swap) + `servicenow_connector.pipeline.yml` |
| Nexonious (IT asset tracking & lifecycle) | **Custom REST API pull** (no managed connector; check community connectors first) into bronze tables | Same pull-loop shape as `graph_usage_pull.py` |

## Design rules

1. **Land raw first.** Every lane writes append-only bronze tables in
   `workspace.moe_network_raw` / `moe_network_rt`; everything downstream is
   rebuildable.
2. **The table shapes are the contract.** Sources land in the existing
   `raw_network_*` / `telemetry_live` shapes, so no consumer (dashboard, both
   apps, the alert) changes when a real source replaces a synthetic one.
3. **Credentials never live in code.** Every external lane authenticates via
   a Unity Catalog connection (or a service credential); grants follow the
   same least-privilege SP model the apps use.

## Extended data scope (added December 2026)

Four more source systems join the original five. Each maps onto an existing
pattern, so the platform work stays the same - only connections change:

1. **Azure / Microsoft 365** - Teams, Outlook, Intune, device management and
   Cloud PC usage/performance. Managed connector covers audit + DLP tables
   (Entra ID, Exchange, SharePoint, general); a small Graph API pull job
   brings the usage & performance reports (Teams call records, Intune
   managed devices, Cloud PC reports) the audit tables do not.
2. **Google Cloud / Google Workspace** - Workspace, Classroom and Gmail for
   teachers and students. Managed Google Workspace connector (audit
   activity) and Gmail connector, both Beta (workspace preview must be
   enabled by an admin).
3. **AWS** - hosts ServiceNow ITSM data (incidents, service requests,
   knowledge base), network telemetry and managed asset data. Because the
   data already lands in S3, the **files + Auto Loader** lane consumes it
   with a UC external location - the exact pipeline that runs today, with a
   path swap. ServiceNow is also reachable directly through the managed
   ServiceNow connector template.
4. **Nexonious** - IT asset tracking and lifecycle management. No managed
   connector: a scheduled REST pull job (the `graph_usage_pull.py` shape)
   lands assets and lifecycle events as bronze tables, joining to the
   network model on school/site/device identifiers.

All four land through the same rules: raw-first bronze tables, Unity
Catalog connections for credentials, and consumers join them through the
shared warehouse without per-consumer integration work.

## Use cases the extended data scope unlocks

| Platform | Main data domains | Example datasets for analysis | Primary use cases |
| --- | --- | --- | --- |
| Azure / Microsoft 365 | Teams, Outlook, Intune, device management, Cloud PC, usage and performance | Teams activity, Outlook/mailbox usage, Intune device compliance, Windows 365 Cloud PC inventory/performance, Entra ID sign-in logs | End-user computing adoption, device health, Cloud PC performance, collaboration trends |
| Google Cloud / Google Workspace | Google Workspace, Google Classroom, Gmail | Classroom usage, Gmail usage, Workspace license/activity, teacher/student collaboration activity | Education platform adoption, usage patterns, support demand correlation |
| AWS | ServiceNow ITSM, network telemetry, managed asset data | Incidents, service requests, knowledge-base usage, network availability, latency, packet loss, AP status, managed asset inventory | Incident analytics, root-cause correlation, network service health, asset-to-incident mapping |
| Nexonius | IT asset tracking and lifecycle management | Asset inventory, ownership, lifecycle stage, warranty, assignment, retirement status | Asset lifecycle, compliance, refresh planning, device-to-user or device-to-site mapping |

### Where each example dataset lands

| Dataset | Ingestion route | Bronze landing |
| --- | --- | --- |
| Teams activity, Outlook/mailbox usage, Entra ID sign-in logs | Managed M365 connector (`audit_exchange`, `audit_azure_active_directory`, `audit_general`; sign-in logs also via the Microsoft Graph Logs connector) | `m365_raw.raw_m365_audit_*` |
| Intune device compliance, Cloud PC inventory/performance, Teams call quality | `graph_usage_pull.py` (Graph usage & performance pull) → Auto Loader lane | JSON lines → bronze via the same Auto Loader pattern |
| Classroom usage, Gmail usage, Workspace license/activity, collaboration | Managed Google Workspace connector (`classroom`, `gmail`, `user_accounts`, `login`, `groups`) | `google_workspace_raw.raw_gw_*` |
| Incidents, service requests, KB usage, network availability/latency/packet loss/AP status | S3 exports → files + Auto Loader (path swap); ServiceNow direct via managed connector | `moe_network_raw` (`raw_network_*`, `raw_servicenow_*`) |
| Managed asset inventory, network telemetry assets | S3 exports → files + Auto Loader (path swap) | `moe_network_raw` (`raw_network_sites`, `raw_network_access_points` shapes) |
| Asset inventory, ownership, lifecycle stage, warranty, assignment, retirement | Scheduled REST pull (`graph_usage_pull.py` shape) | `nexonius_raw.raw_assets`, `raw_asset_lifecycle` (created on activation) |

### Cross-platform joins the POC can demonstrate

- **Device-to-user / device-to-site** — Nexonious assets + Intune managed devices + the network site/AP inventory, keyed on device and site identifiers
- **Asset-to-incident mapping** — ServiceNow incidents + Nexonius asset lifecycle (was the failing asset under warranty? due for refresh?)
- **Root-cause correlation** — incidents + network telemetry (availability, latency, packet loss, AP status); the v3 app's Incidents / Availability tabs already demonstrate this pattern on the network side
- **Support demand correlation** — Workspace/Classroom/Gmail usage patterns vs service-desk incident volumes by school and time

## Swapping in real sources

- Replace the generator job with the vendor's real export schedule and point
  `EXPORT_PATH` at the UC external location - the pipeline is unchanged.
- Create the UC connections (`databricks connections create ...`), then
  uncomment the ServiceNow resource in `resources/servicenow_connector.pipeline.yml`
  and the Kafka lane in `kafka_ingest.py`.
- The `raw_network_telemetry_exports` bronze table exists so the file lane can
  be reconciled against `raw_network_telemetry` during the cutover.
