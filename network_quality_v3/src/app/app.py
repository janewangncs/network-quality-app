"""MOE NetVision v3 - FastAPI backend for the React network quality dashboard.

Serves the built React frontend (dist/) and a JSON API over live school
network telemetry from Unity Catalog:
  - workspace.moe_network_rt.telemetry_live       (live streaming telemetry)
  - workspace.moe_network_raw.raw_schools         (school master data)
  - workspace.moe_network_raw.school_geo          (lat / lon per school)
  - workspace.moe_network_raw.raw_service_incidents
  - workspace.moe_network_raw.raw_network_access_points
  - workspace.moe_network_rt.school_actions       (operator actions, written)
"""
import os
import re
import time
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from databricks.sdk import WorkspaceClient

WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID", "c6cca93f659e8186")
RT = "workspace.moe_network_rt"
RAW = "workspace.moe_network_raw"
SGT = timezone(timedelta(hours=8))

VALID_ACTIONS = {"Acknowledged", "Escalated to Zone IT"}
CODE_RE = re.compile(r"^[A-Za-z0-9_.-]+$")

w = WorkspaceClient()
app = FastAPI(title="MOE NetVision v3")


def q(sql):
    resp = w.statement_execution.execute_statement(
        statement=sql, warehouse_id=WAREHOUSE_ID, wait_timeout="50s"
    )
    state = getattr(resp.status.state, "value", resp.status.state)
    # Keep polling past the 50s server-side wait cap (max allowed wait_timeout).
    deadline = time.monotonic() + 120
    while state in ("PENDING", "RUNNING") and time.monotonic() < deadline:
        time.sleep(2)
        resp = w.statement_execution.get_statement(resp.statement_id)
        state = getattr(resp.status.state, "value", resp.status.state)
    if state != "SUCCEEDED":
        raise RuntimeError(f"Query failed with state {state}")
    cols = [c.name for c in resp.manifest.schema.columns]
    return [dict(zip(cols, row)) for row in (resp.result.data_array or [])]


def fnum(v, default=0.0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return default


def to_ts(v):
    if not v:
        return None
    try:
        return datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    except ValueError:
        return None


def fmt_hms(v):
    ts = to_ts(v) if isinstance(v, str) else v
    return ts.astimezone(SGT).strftime("%H:%M:%S SGT") if ts else "\u2014"


def build_dashboard(range_minutes):
    range_minutes = max(15, min(int(range_minutes), 60 * 24 * 7))

    # --- 1. Last 15 minutes per school per minute (current state + sparklines)
    per_min_rows = q(
        f"""
        SELECT t.school_code,
               date_trunc('minute', t.event_ts) AS minute_ts,
               avg(t.avg_latency_ms) AS lat,
               avg(t.packet_loss_pct) AS loss,
               avg(t.jitter_ms) AS jit,
               sum(t.disconnect_count) AS disc,
               sum(t.dns_failure_count) AS dns,
               sum(CASE WHEN t.is_degraded THEN 1 ELSE 0 END) AS bad
        FROM {RT}.telemetry_live t
        WHERE t.event_ts >= current_timestamp() - INTERVAL 15 MINUTE
        GROUP BY 1, 2
        ORDER BY 1, 2
        """
    )
    minutes = {}
    for r in per_min_rows:
        code = r["school_code"]
        minutes.setdefault(code, []).append(
            {
                "ts": to_ts(r["minute_ts"]),
                "lat": fnum(r["lat"]),
                "loss": fnum(r["loss"]),
                "jit": fnum(r["jit"]),
                "disc": int(fnum(r["disc"])),
                "dns": int(fnum(r["dns"])),
                "bad": int(fnum(r["bad"])),
            }
        )

    # --- 2. School master + geo + AP counts
    school_rows = q(
        f"""
        SELECT s.school_code, s.school_name, s.school_type, s.cluster_zone, s.region,
               s.enrollment, s.it_admin, g.lat, g.lon,
               ap.total_aps, ap.degraded_aps
        FROM {RAW}.raw_schools s
        LEFT JOIN {RAW}.school_geo g ON g.school_code = s.school_code
        LEFT JOIN (
            SELECT school_code, count(*) AS total_aps,
                   sum(CASE WHEN is_degraded THEN 1 ELSE 0 END) AS degraded_aps
            FROM {RAW}.raw_network_access_points GROUP BY school_code
        ) ap ON ap.school_code = s.school_code
        """
    )

    # --- 3. Incidents (open, or opened within the last 7 days)
    incident_rows = q(
        f"""
        SELECT i.incident_id, i.school_code, i.category, i.priority,
               i.opened_at, i.resolved_at, i.location_label
        FROM {RAW}.raw_service_incidents i
        WHERE i.resolved_at IS NULL OR i.opened_at >= current_timestamp() - INTERVAL 7 DAY
        """
    )

    # --- 4. Zone / school x hour aggregates over the selected range (school hours)
    heat_rows = q(
        f"""
        SELECT s.cluster_zone AS zone, s.school_code, t.hour_of_day AS hour,
               count(*) AS events,
               sum(CASE WHEN t.is_degraded OR t.network_quality IN ('fair','poor')
                        THEN 1 ELSE 0 END) AS bad,
               avg(t.avg_latency_ms) AS lat, avg(t.packet_loss_pct) AS loss
        FROM {RT}.telemetry_live t
        JOIN {RAW}.raw_schools s ON s.school_code = t.school_code
        WHERE t.event_ts >= current_timestamp() - INTERVAL {range_minutes} MINUTE
          AND t.hour_of_day BETWEEN 7 AND 18
        GROUP BY 1, 2, 3
        """
    )

    # --- 5. Recent operator actions (best effort)
    try:
        action_rows = q(
            f"SELECT school_code, action, acted_at FROM {RT}.school_actions "
            f"WHERE acted_at >= current_timestamp() - INTERVAL 24 HOUR"
        )
    except Exception:
        action_rows = []
    last_action = {}
    for r in action_rows:
        t = to_ts(r["acted_at"])
        code = r["school_code"]
        if code not in last_action or (t and t > last_action[code][0]):
            last_action[code] = (t, r["action"])

    incidents_by_school = {}
    for r in incident_rows:
        incidents_by_school.setdefault(r["school_code"], []).append(r)

    now = datetime.now(timezone.utc)
    schools = []
    for s in school_rows:
        code = s["school_code"]
        series = minutes.get(code, [])
        recent = series[-5:]
        if recent:
            cur_lat = round(sum(m["lat"] for m in recent) / len(recent), 1)
            cur_loss = round(sum(m["loss"] for m in recent) / len(recent), 2)
            cur_jit = round(sum(m["jit"] for m in recent) / len(recent), 1)
            cur_disc = sum(m["disc"] for m in recent)
            cur_dns = sum(m["dns"] for m in recent)
        else:
            cur_lat = cur_loss = cur_jit = 0
            cur_disc = cur_dns = 0
        degraded_aps = int(fnum(s.get("degraded_aps")))
        total_aps = int(fnum(s.get("total_aps")))

        severity = "Healthy"
        if cur_loss >= 1.0 or cur_lat >= 45:
            severity = "Critical"
        elif cur_loss >= 0.2 or cur_lat >= 25 or cur_jit >= 5 or degraded_aps > 0:
            severity = "Degraded"

        if severity == "Healthy":
            issue_type = "None"
        elif cur_loss >= 0.2:
            issue_type = "Packet Loss"
        elif cur_disc >= 3:
            issue_type = "Wi-Fi Drop"
        elif cur_dns >= 3:
            issue_type = "DNS Failure"
        elif cur_jit >= 5:
            issue_type = "Jitter"
        else:
            issue_type = "High Latency"

        inc_any = incidents_by_school.get(code, [])
        open_inc = [i for i in inc_any if not i["resolved_at"]]

        surf_ts = None
        for m in series:
            if m["loss"] >= 0.2 or m["lat"] >= 25 or m["bad"] > 0:
                surf_ts = m["ts"]
                break
        if surf_ts is None:
            op = [to_ts(i["opened_at"]) for i in inc_any if i["opened_at"]]
            if op:
                surf_ts = min(op)
        duration = "\u2014"
        if surf_ts:
            mins = int((now - surf_ts).total_seconds() // 60)
            duration = f"{mins // 60}h {mins % 60}m" if mins >= 60 else f"{mins}m"

        if code in last_action:
            status = last_action[code][1]
        elif open_inc:
            status = "Investigating"
        elif severity != "Healthy":
            status = "Active"
        else:
            status = "Operational"

        timeline = []
        if surf_ts:
            timeline.append(
                {"time": surf_ts.astimezone(SGT).strftime("%H:%M:%S"),
                 "event": "Telemetry crossed the degraded threshold"}
            )
        for m in series:
            if m["loss"] >= 1.0:
                timeline.append(
                    {"time": m["ts"].astimezone(SGT).strftime("%H:%M:%S"),
                     "event": f"Packet loss at {m['loss']:.2f}% on school uplink"}
                )
            elif m["lat"] >= 45:
                timeline.append(
                    {"time": m["ts"].astimezone(SGT).strftime("%H:%M:%S"),
                     "event": f"Latency elevated at {m['lat']:.0f} ms"}
                )
        for i in inc_any:
            o = to_ts(i["opened_at"])
            if o:
                ev = f"Service desk incident {i['incident_id']} opened ({i['category']})"
                if i.get("location_label"):
                    ev += f" \u00b7 {i['location_label']}"
                timeline.append({"time": o.astimezone(SGT).strftime("%H:%M:%S"), "event": ev})
            rs = to_ts(i["resolved_at"])
            if rs:
                timeline.append(
                    {"time": rs.astimezone(SGT).strftime("%H:%M:%S"),
                     "event": f"Incident {i['incident_id']} resolved"}
                )
        seen = set()
        uniq = []
        for t in sorted(timeline, key=lambda x: x["time"]):
            k = (t["time"], t["event"])
            if k not in seen:
                seen.add(k)
                uniq.append(t)
        timeline = uniq[-6:]
        if not timeline:
            timeline = [{"time": "\u2014", "event": "No threshold crossings in the current window"}]

        if cur_dns >= 3:
            root_cause = (
                f"Elevated DNS failure counts ({cur_dns} in the last 15 minutes) indicate local "
                "resolver degradation; consider failover to the central MOE DNS cluster."
            )
        elif cur_disc >= 3:
            root_cause = (
                f"Repeated client disconnects ({cur_disc} in the last 15 minutes) point to Wi-Fi "
                "instability or controller load in high-density blocks."
            )
        elif degraded_aps > 0:
            root_cause = (
                f"{degraded_aps} of {total_aps} access points are flagged degraded; site-level "
                "Wi-Fi capacity is likely the constraint."
            )
        elif cur_loss >= 0.2:
            root_cause = (
                f"Sustained packet loss ({cur_loss:.2f}% avg over the last 15 minutes) suggests WAN "
                "uplink congestion or interface errors on the primary link."
            )
        elif cur_lat >= 25:
            root_cause = (
                f"Elevated round-trip latency ({cur_lat:.0f} ms avg) consistent with upstream "
                "routing or ISP-side congestion."
            )
        else:
            root_cause = "All monitored links and access points are operating within SLA thresholds."

        schools.append(
            {
                "id": code,
                "code": code,
                "name": s["school_name"],
                "level": s["school_type"],
                "zone": s["cluster_zone"],
                "area": s["region"],
                "lat": float(s["lat"]) if s.get("lat") else None,
                "lon": float(s["lon"]) if s.get("lon") else None,
                "enrollment": int(fnum(s.get("enrollment"))),
                "itOwner": s.get("it_admin") or "\u2014",
                "totalAps": total_aps,
                "degradedAps": degraded_aps,
                "severity": severity,
                "issueType": issue_type,
                "latency": cur_lat,
                "loss": cur_loss,
                "jitter": cur_jit,
                "disconnects": cur_disc,
                "dnsFailures": cur_dns,
                "surfacedAt": fmt_hms(surf_ts) if surf_ts else "\u2014",
                "duration": duration,
                "status": status,
                "rootCause": root_cause,
                "timeline": timeline,
                "incidents": [
                    {
                        "id": i["incident_id"],
                        "category": i["category"],
                        "priority": i["priority"],
                        "openedAt": fmt_hms(i["opened_at"]),
                        "resolvedAt": fmt_hms(i["resolved_at"]),
                    }
                    for i in inc_any
                ],
                "history": [round(m["lat"], 1) for m in series[-12:]],
                "lossHistory": [round(m["loss"], 2) for m in series[-12:]],
            }
        )

    # --- Zone stats, heatmap and KPIs
    zone_totals = {}
    zone_areas = {}
    for s in school_rows:
        z = s["cluster_zone"]
        zone_totals.setdefault(z, {"total": 0})
        zone_totals[z]["total"] += 1
        zone_areas.setdefault(z, set()).add(s["region"])

    heat_cells = {}
    school_hour_bad = {}
    for r in heat_rows:
        hr = int(fnum(r["hour"]))
        key = (r["zone"], hr)
        cell = heat_cells.setdefault(key, {"bad": 0, "events": 0, "lat": [], "loss": []})
        b = int(fnum(r["bad"]))
        cell["bad"] += b
        cell["events"] += int(fnum(r["events"]))
        if r.get("lat") is not None:
            cell["lat"].append(fnum(r["lat"]))
        if r.get("loss") is not None:
            cell["loss"].append(fnum(r["loss"]))
        sh = (r["school_code"], hr)
        school_hour_bad[sh] = school_hour_bad.get(sh, 0) + b

    hours_data = {}
    for (z, hr), c in heat_cells.items():
        level = 0 if c["bad"] == 0 else (1 if c["bad"] <= 2 else (2 if c["bad"] <= 3 else 3))
        lat = round(sum(c["lat"]) / len(c["lat"]), 1) if c["lat"] else 0
        loss = round(sum(c["loss"]) / len(c["loss"]), 2) if c["loss"] else 0
        cause = (
            f"avg {lat:.0f} ms \u00b7 {loss:.2f}% loss over {c['events']} events"
            if c["events"]
            else "Nominal"
        )
        hours_data.setdefault(z, {})[f"{hr:02d}:00"] = {
            "count": c["bad"], "level": level, "cause": cause
        }

    hour_bad_totals = {}
    for (z, hr), c in heat_cells.items():
        hour_bad_totals[hr] = hour_bad_totals.get(hr, 0) + c["bad"]
    peak_hour = max(hour_bad_totals, key=hour_bad_totals.get) if hour_bad_totals else None
    spark = [hour_bad_totals.get(h, 0) for h in sorted(hour_bad_totals)[-8:]] or [0]

    zones = sorted(zone_totals)
    zone_stats = []
    for z in zones:
        zs = [x for x in schools if x["zone"] == z]
        crit = sum(1 for x in zs if x["severity"] == "Critical")
        deg = sum(1 for x in zs if x["severity"] == "Degraded")
        affected = crit + deg
        lat_avg = [x["latency"] for x in zs if x["severity"] != "Healthy"]
        zone_stats.append(
            {
                "zone": z,
                "total": len(zs),
                "crit": crit,
                "deg": deg,
                "affected": affected,
                "avgLat": round(sum(lat_avg) / len(lat_avg), 1) if lat_avg else 0,
                "avgLoss": round(
                    sum(x["loss"] for x in zs if x["severity"] != "Healthy") / max(affected, 1), 2
                ),
            }
        )

    impacted = sum(1 for x in schools if x["severity"] != "Healthy")
    crit_count = sum(1 for x in schools if x["severity"] == "Critical")
    deg_count = sum(1 for x in schools if x["severity"] == "Degraded")
    worst = (
        max(zone_stats, key=lambda z: (z["crit"], z["affected"], z["avgLat"]))
        if zone_stats
        else None
    )
    loss_alerts = sum(1 for x in schools if x["loss"] > 0.4)

    return {
        "generatedAt": now.astimezone(SGT).isoformat(),
        "rangeMinutes": range_minutes,
        "zones": zones,
        "zoneToAreas": {z: sorted(zone_areas[z]) for z in zones},
        "schools": schools,
        "zoneStats": zone_stats,
        "hoursData": hours_data,
        "schoolHourBad": {f"{c}|{h}": v for (c, h), v in school_hour_bad.items()},
        "kpis": {
            "impacted": impacted,
            "crit": crit_count,
            "deg": deg_count,
            "total": len(schools),
            "worstZone": worst,
            "peakWindow": (
                f"{peak_hour:02d}:00 \u2013 {(peak_hour + 1) % 24:02d}:00 SGT"
                if peak_hour is not None
                else "\u2014"
            ),
            "packetLossAlerts": loss_alerts,
            "alertsSpark": spark,
        },
    }


@app.get("/api/dashboard")
def dashboard(range: int = 60):
    try:
        return build_dashboard(range)
    except Exception as e:  # surface backend errors to the UI
        return {"error": str(e)}


class Action(BaseModel):
    school_code: str
    action: str


@app.post("/api/actions")
def record_action(payload: Action):
    if payload.action not in VALID_ACTIONS or not CODE_RE.match(payload.school_code):
        return {"ok": False, "error": "invalid payload"}
    sql = (
        f"INSERT INTO {RT}.school_actions (school_code, action, acted_at) "
        f"VALUES ('{payload.school_code}', '{payload.action}', current_timestamp())"
    )
    q(sql)
    return {"ok": True}


static_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dist")
if os.path.isdir(static_dir):
    app.mount("/", StaticFiles(directory=static_dir, html=True), name="static")
