---
marp: true
paginate: true
---

# MOE Network Quality Monitoring

## One governed data layer for network service quality

**Proof of Concept on Databricks**

Jane Wang · NCS · December 2026

---

# The challenge today

Network and service data sit in **five disconnected systems**:

- Network monitoring, wireless management, performance probes, firewall/gateway, service desk

Each consumer builds its **own integration**; copies drift; there is no single source of truth.

Answering *"are the schools with the worst connectivity also the ones raising the most incidents?"* today means manual stitching — and it cannot be answered in real time.

---

# Business value

**Give IT teams clear visibility into school network quality and help them understand service quality issues more quickly.**

- One governed view across every school, classroom and AP — no stitching across five systems
- See degradation as it happens on a live 15-second view, not in tomorrow's report
- Correlate service-desk incidents with latency and loss around open & resolve times — understand what happened, where and when, in minutes instead of days
- Availability and capacity by school and AP show where to act first
- Same measures in batch (30-day trends) and live (operations) — one data layer, every time horizon

---

# The data sources

| Source | Example data | Possible analysis |
| --- | --- | --- |
| Network monitoring system | Device status, interface utilisation, errors | Availability and congestion trends |
| Wireless management system | AP status, connected device counts | Wireless coverage and capacity |
| Network performance probes | Latency, packet loss | Connectivity quality between locations |
| Firewall / gateway | Aggregate traffic volumes, connection events | Traffic patterns and unusual activity |
| Service desk (ServiceNow) | Incident time, affected site, resolution | Correlate incidents with network events |

---

# Target measures

- **Availability** — % of monitored intervals in which a device or link was reachable
- **Capacity** — interface utilisation trends by site and device
- **Connectivity quality** — latency and packet-loss trends
- **Incident correlation** — telemetry changes around service-desk incidents

---

# POC approach: data into the platform first

Bring the data **into Databricks first** — the platform becomes the integration point, not another point-to-point link.

- Synthetic telemetry in the exact target shape: 15 schools, 360 sites/APs, 30 days hourly (batch) + a live stream at ~1 event/sec
- Service-desk incidents in a ServiceNow-style table for correlation
- Same school / classroom / AP semantic model for every consumer

---

# Architecture

Data lands in **Unity Catalog** once:

- `workspace.moe_network_raw` — batch telemetry, sites, APs, schools, incidents
- `workspace.moe_network_rt.telemetry_live` — streaming table fed by a Spark Declarative Pipeline

One **serverless SQL warehouse** serves every consumer:

- AI/BI dashboard · V1 batch app · **V3 live app** (joins raw APs, schools and incidents) · SQL alerts

Full diagrams: `docs/architecture.md`

---

# What is running today

- **AI/BI dashboard** — MOE Network Quality by School and Classroom
- **V1 batch app** — 30-day history: Overview, Classrooms, Availability & Capacity, Incidents, AP Health + classroom drill-down
- **V3 live app** — the 15-second live stream, now with **Availability & Capacity** and **Incidents** tabs: rolling windows, shareable classroom links, AP utilisation, incident correlation
- **SQL alert** — health rate below 40% evaluated every 5 minutes
- **Incidents table** — ServiceNow-style incidents correlated in both apps

---

# The measures in the apps

- **Availability** — reachable-interval % overall and by school (no disconnects, no DNS failures)
- **Capacity** — utilisation vs theoretical max: top sites, hourly / per-minute trend, top-10 APs
- **Connectivity quality** — latency and packet-loss trends by school, area and classroom
- **Incident correlation** — pick an incident, see latency/loss around open & resolve times with markers, during-incident vs baseline KPIs

---

# Batch and live, one data layer

- **V1 (batch)** — 30-day hourly history for trends, reporting and analysis
- **V3 (live)** — the same interface on a rolling window, auto-refreshing every 15 seconds for operations, plus availability, capacity and incident correlation

Same governed tables, same measures, two time horizons.

---

# Platform value demonstrated

| Claim | Evidence |
| --- | --- |
| Faster access to approved data | New consumer = one grant, seconds; the whole live stack stood up in under a day |
| Reduced custom integration | One warehouse, one SDK pattern, declarative pipeline, Git-based deploys, native alerting |
| Governed data layer | Unity Catalog single access point, automatic lineage, audit via system tables, least-privilege service principals |

---

# Privacy & compliance by design

- **Approved, access-controlled data only** — every consumer reads through Unity Catalog grants
- **Pseudonymised identifiers** — sites and devices use codes (SCH-###, site IDs, AP-###), not names
- **No student or staff identifiers** are collected by any measure, unless separately authorised
- **Auditable** — access runs through platform authentication; queries are recorded in system tables

---

# From POC to production

- Swap the synthetic feeds for **real sources** — Lakeflow connectors, Direct File Access, or SDK push — downstream consumers stay untouched
- Add the remaining sources (firewall/gateway traffic events)
- Production hardening: retention policy, notification destinations, SSO, row/column policies if needed
- Full write-up: `docs/poc-value.md` · Architecture: `docs/architecture.md`

Thank you — questions welcome.
