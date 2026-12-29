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
- A ranked priority queue shows where to act first — incident impact, scope, severity and evidence in one work list with a suggested owner
- Same six-step operational story in batch (30-day trends) and live (operations) — one data layer, every time horizon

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

# The operational data story

Both apps follow one six-step flow, from risk to remediation:

1. **Overview** — are services at risk?
2. **Location** — where is the issue?
3. **Service impact** — incidents, plus aggregate platform usage read as exposure
4. **Investigation** — shared latency / loss / disconnect timeline, AP records with lifecycle context, suggested owner
5. **Priority** — ranked work queue with evidence, confidence, owner and next action
6. **Outcome** — before / during / after remediation: close, monitor or escalate

A freshness banner separates **current telemetry** from **delayed usage reports**; missing telemetry stays **unknown**.

---

# What is running today

- **AI/BI dashboard** — MOE Network Quality by School and Classroom
- **V1 batch app** — 30-day history structured as the six-step story: Overview, Location, Service impact, Investigation, Priority, Outcome
- **V3 live app** — the same story on a 15-second rolling live view: shared timelines, ranked priority queue, before/during/after outcomes
- **SQL alert** — health rate below 40% evaluated every 5 minutes
- **Incidents table** — ServiceNow-style incidents correlated in both apps

---

# The story in the apps

- **Status & freshness** — review-now / watch / OK per site, with a freshness banner separating current telemetry from delayed usage reports
- **Service impact** — incidents plus Teams / Classroom usage as exposure (usage = exposure, not confirmed impact)
- **Investigation** — pick an incident: latency / loss / disconnects around open & resolve times, during-incident vs baseline, APs with lifecycle and warranty context, suggested owner
- **Priority & outcome** — ranked work queue with issue cards (evidence, confidence, owner, next action); before / during / after availability, latency and loss

---

# Batch and live, one data layer

- **V1 (batch)** — 30-day hourly history for trends, reporting and analysis
- **V3 (live)** — the same six-step story on a rolling window, auto-refreshing every 15 seconds for operations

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
