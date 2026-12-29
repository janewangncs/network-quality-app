"""Generate the extended-scope synthetic datasets for the MOE POC.

Simulates what the extended ingestion lanes would land (see README.md,
"Use cases the extended data scope unlocks"):

  - workspace.m365_raw.raw_m365_{teams_activity, outlook_usage,
    intune_compliance, cloudpc_performance, entra_signins}
    (simulating the managed M365 connector + Graph usage pull)
  - workspace.google_workspace_raw.raw_gw_{classroom_usage, gmail_usage,
    license_activity} (simulating the managed Google Workspace connector)
  - workspace.nexonius_raw.{raw_assets, raw_asset_lifecycle}
    (simulating the scheduled REST pull lane)
  - ServiceNow ITSM CSV day-folders in the network_exports volume
    (incidents, service_requests, kb_usage) for the files + Auto Loader
    lane, ingested by the network_quality_ingest pipeline.

All datasets are keyed on the real MOE school/site/AP universe from
moe_network_raw (15 schools, 360 sites, 360 APs) and cover the same 30-day
window as the network telemetry. Seeded (numpy seed 20261229) and idempotent:
existing tables / export days are skipped, so reruns are cheap.

Deliberate correlations baked in (the POC's cross-platform story):
  - ~20 of the 26 degraded APs sit on assets flagged due_for_refresh /
    end_of_life with expired / expiring warranty (aging hardware story)
  - incident likelihood is elevated on those same assets (asset-to-incident)
  - device compliance dips on degraded-AP sites (device health)
"""

import numpy as np
from pyspark.sql import functions as F

SOURCE_SCHEMA = "workspace.moe_network_raw"
EXPORT_ROOT = "/Volumes/workspace/moe_network_raw/network_exports/servicenow"
SEED = 20261229
N_DAYS = 30
END_DATE = np.datetime64("2026-12-27")


def main() -> None:
    rng = np.random.default_rng(SEED)
    dates = [str(END_DATE - np.timedelta64(i, "D")) for i in range(N_DAYS)][::-1]

    schools = (
        spark.read.table(f"{SOURCE_SCHEMA}.raw_schools")
        .select("school_code", "school_name", "cluster_zone")
        .orderBy("school_code")
    ).toPandas()
    aps = (
        spark.read.table(f"{SOURCE_SCHEMA}.raw_network_access_points")
        .select("ap_id", "school_code", "site_id", "is_degraded")
        .orderBy("ap_id")
    ).toPandas()

    # ------------------------------------------------------------------
    # Nexonius: asset inventory 1:1 with the AP universe + lifecycle events
    # ------------------------------------------------------------------
    n = len(aps)
    degraded_idx = aps.index[aps["is_degraded"]].tolist()
    # aging assets: all 10 end_of_life + 20 of the 26 degraded are due_for_refresh
    eol_idx = set(rng.choice(n, size=10, replace=False).tolist())
    refresh_idx = set(rng.choice(degraded_idx, size=min(20, len(degraded_idx)), replace=False).tolist())

    stages, warranties, purchases, models, types = [], [], [], [], []
    type_choices = ["wireless_ap", "switch", "router"]
    model_by_type = {
        "wireless_ap": ["AP-6300", "AP-5400", "AP-4300"],
        "switch": ["SW-9300", "SW-7200"],
        "router": ["RT-4000"],
    }
    for i in range(n):
        t = type_choices[i % 5 == 0 and 2 or (i % 3 == 0 and 1 or 0)]
        types.append(t)
        models.append(str(rng.choice(model_by_type[t])))
        purchases.append(str(END_DATE - np.timedelta64(int(rng.integers(900, 2200)), "D")))
        if i in eol_idx:
            stages.append("end_of_life")
            warranties.append(str(END_DATE - np.timedelta64(int(rng.integers(200, 700)), "D")))
        elif i in refresh_idx:
            stages.append("due_for_refresh")
            warranties.append(str(END_DATE - np.timedelta64(int(rng.integers(10, 120)), "D")))
        else:
            stages.append("active")
            warranties.append(str(END_DATE + np.timedelta64(int(rng.integers(120, 1100)), "D")))

    import pandas as pd

    assets = pd.DataFrame(
        {
            "asset_id": [f"AST-{1000 + i}" for i in range(n)],
            "school_code": aps["school_code"].values,
            "site_id": aps["site_id"].values,
            "ap_id": aps["ap_id"].values,
            "asset_type": types,
            "model": models,
            "purchase_date": purchases,
            "warranty_end": warranties,
            "lifecycle_stage": stages,
            "assigned_role": [str(rng.choice(["IT support", "School ops", "Shared pool"])) for _ in range(n)],
            "status": ["retired" if s == "end_of_life" else "in_service" for s in stages],
        }
    )
    assets["replacement_due"] = (
        (assets["lifecycle_stage"] != "active")
        | (pd.to_datetime(assets["warranty_end"]) < pd.Timestamp(str(END_DATE)))
    )
    write_table(spark.createDataFrame(assets), "workspace.nexonius_raw.raw_assets")

    ev_rows = []
    for _, a in assets.iterrows():
        events = ["purchase", "assigned"]
        events += ["audit"] * int(rng.integers(1, 3))
        if a["lifecycle_stage"] == "due_for_refresh":
            events.append("flagged_for_refresh")
        if a["lifecycle_stage"] == "end_of_life":
            events += ["flagged_for_refresh", "retired"]
        if rng.random() < 0.15:
            events.append("repair")
        for j, ev in enumerate(events):
            ev_rows.append(
                {
                    "event_id": f"EVT-{100000 + len(ev_rows)}",
                    "asset_id": a["asset_id"],
                    "event_date": str(
                        pd.Timestamp(a["purchase_date"])
                        + pd.Timedelta(days=int(rng.integers(10, 900)))
                    )[:10],
                    "event_type": ev,
                    "notes": f"{ev.replace('_', ' ')} recorded by Nexonius sync",
                }
            )
    write_table(
        spark.createDataFrame(pd.DataFrame(ev_rows)),
        "workspace.nexonius_raw.raw_asset_lifecycle",
    )

    # ------------------------------------------------------------------
    # M365 + Google Workspace: daily per-school usage tables
    # ------------------------------------------------------------------
    aging_sites = set(aps.loc[[i in eol_idx or i in refresh_idx for i in range(n)], "site_id"])
    school_codes = schools["school_code"].tolist()
    base_users = {sc: int(rng.integers(35, 85)) for sc in school_codes}

    teams, outlook, intune, cloudpc, entra, classroom, gmail, license = (
        [], [], [], [], [], [], [], []
    )
    ep_map = [  # 1 endpoint device per site (Intune-managed)
        {"device_id": f"EP-{10000 + i}", "school_code": aps.iloc[i]["school_code"],
         "site_id": aps.iloc[i]["site_id"], "os_version": str(rng.choice(
             ["Windows 11 23H2", "Windows 11 24H2", "Windows 10 22H2"]))}
        for i in range(n)
    ]
    cloud_pcs = [
        {"cloud_pc_id": f"CPC-{100 + j}", "school_code": school_codes[j // 4]}
        for j in range(len(school_codes) * 4)
    ]

    for d in dates:
        weekday = pd.Timestamp(d).dayofweek < 5
        factor = 1.0 if weekday else 0.25
        for sc in school_codes:
            users = int(base_users[sc] * factor * rng.uniform(0.7, 1.1))
            teams.append({"date": d, "school_code": sc,
                          "active_users": users,
                          "meetings": int(users * rng.uniform(0.4, 0.9) * factor + 0.5),
                          "call_minutes": int(users * rng.uniform(4, 12) * factor + 0.5),
                          "avg_call_quality_score": round(float(rng.uniform(3.3, 4.8)), 2)})
            outlook.append({"date": d, "school_code": sc,
                            "active_mailboxes": int(users * rng.uniform(0.5, 0.8) + 0.5),
                            "emails_sent": int(users * rng.uniform(3, 9) * factor + 0.5),
                            "avg_mailbox_gb": round(float(rng.uniform(3, 18)), 1)})
            entra.append({"date": d, "school_code": sc,
                          "successful_signins": int(users * rng.uniform(4, 10) * factor + 0.5),
                          "failed_signins": int(users * rng.uniform(0.05, 0.45) * factor + 0.5),
                          "mfa_challenges": int(users * rng.uniform(0.3, 1.2) * factor + 0.5)})
            classroom.append({"date": d, "school_code": sc,
                               "active_classes": int(12 + rng.integers(0, 15) * factor),
                               "assignments_created": int(20 * rng.uniform(0.2, 1.2) * factor + 0.5),
                               "assignments_submitted": int(60 * rng.uniform(0.2, 1.3) * factor + 0.5),
                               "active_teachers": int(18 * factor * rng.uniform(0.6, 1.2) + 0.5),
                               "active_students": int(650 * factor * rng.uniform(0.5, 1.1) + 0.5)})
            gmail.append({"date": d, "school_code": sc,
                          "active_users": int(users * rng.uniform(0.6, 1.0) + 0.5),
                          "emails_sent": int(users * rng.uniform(2, 7) * factor + 0.5),
                          "emails_received": int(users * rng.uniform(4, 14) * factor + 0.5)})
            license.append({"date": d, "school_code": sc,
                            "teacher_licenses": int(rng.integers(20, 30)),
                            "student_licenses": int(rng.integers(600, 900)),
                            "active_licenses": 0})
            license[-1]["active_licenses"] = int(
                (license[-1]["teacher_licenses"] + license[-1]["student_licenses"])
                * rng.uniform(0.55, 0.9) * factor + 0.5
            )
        for ep in ep_map:
            p_compliant = 0.94 if ep["site_id"] not in aging_sites else 0.72
            intune.append({"date": d, "device_id": ep["device_id"],
                            "school_code": ep["school_code"], "site_id": ep["site_id"],
                            "os_version": ep["os_version"],
                            "compliance_state": "compliant" if rng.random() < p_compliant else "non_compliant",
                            "last_checkin_hours": round(float(rng.uniform(0.2, 22.0)), 1)})
        for cpc in cloud_pcs:
            rt = float(rng.uniform(18, 85))
            si = float(rng.uniform(6, 42))
            q = "good" if rt < 55 and si < 25 else ("fair" if rt < 70 else "poor")
            cloudpc.append({"date": d, "cloud_pc_id": cpc["cloud_pc_id"],
                            "school_code": cpc["school_code"],
                            "round_trip_ms": round(rt, 1), "sign_in_time_sec": round(si, 1),
                            "connection_quality": q,
                            "reconnects": int(rng.integers(0, 4) * factor + 0.5)})

    write_table(spark.createDataFrame(pd.DataFrame(teams)), "workspace.m365_raw.raw_m365_teams_activity")
    write_table(spark.createDataFrame(pd.DataFrame(outlook)), "workspace.m365_raw.raw_m365_outlook_usage")
    write_table(spark.createDataFrame(pd.DataFrame(intune)), "workspace.m365_raw.raw_m365_intune_compliance")
    write_table(spark.createDataFrame(pd.DataFrame(cloudpc)), "workspace.m365_raw.raw_m365_cloudpc_performance")
    write_table(spark.createDataFrame(pd.DataFrame(entra)), "workspace.m365_raw.raw_m365_entra_signins")
    write_table(spark.createDataFrame(pd.DataFrame(classroom)), "workspace.google_workspace_raw.raw_gw_classroom_usage")
    write_table(spark.createDataFrame(pd.DataFrame(gmail)), "workspace.google_workspace_raw.raw_gw_gmail_usage")
    write_table(spark.createDataFrame(pd.DataFrame(license)), "workspace.google_workspace_raw.raw_gw_license_activity")

    # ------------------------------------------------------------------
    # AWS / ServiceNow ITSM: CSV day-folders for the files + Auto Loader lane
    # ------------------------------------------------------------------
    incidents, requests, kb = [], [], []
    for di, d in enumerate(dates):
        for _ in range(int(rng.integers(3, 8))):
            # 45% of incidents land on an aging asset (asset-to-incident story)
            if rng.random() < 0.45 and (eol_idx or refresh_idx):
                ai = int(rng.choice(sorted(eol_idx | refresh_idx)))
            else:
                ai = int(rng.integers(0, n))
            ap = aps.iloc[ai]
            opened_h = int(rng.integers(7, 17))
            opened_m = int(rng.integers(0, 60))
            opened = f"{d}T{opened_h:02d}:{opened_m:02d}:00Z"
            res_min = int(rng.integers(20, 300))
            resolved = str(np.datetime64(opened.replace('Z', '')) + np.timedelta64(res_min, "m")) + "Z"
            incidents.append({
                "incident_id": f"INC-{2000 + len(incidents)}",
                "opened_at": opened, "resolved_at": resolved,
                "resolution_minutes": res_min,
                "school_code": ap["school_code"], "site_id": ap["site_id"], "ap_id": ap["ap_id"],
                "category": str(rng.choice(["Wireless AP fault", "Network outage", "Device hardware",
                                             "Account & access", "Software"])),
                "priority": str(rng.choice(["P1", "P2", "P2", "P3", "P3", "P4"], p=[.06, .18, .18, .26, .26, .06])),
                "state": "Resolved" if rng.random() < 0.85 else ("Closed" if rng.random() < 0.7 else "In Progress"),
            })
        for _ in range(int(rng.integers(6, 14))):
            sc = str(rng.choice(school_codes))
            requests.append({
                "request_id": f"REQ-{3000 + len(requests)}",
                "opened_at": f"{d}T{int(rng.integers(7, 17)):02d}:{int(rng.integers(0, 60)):02d}:00Z",
                "school_code": sc,
                "request_type": str(rng.choice(["New laptop", "Software install", "Access request",
                                                 "Peripheral", "Cloud PC provision"])),
                "state": str(rng.choice(["Fulfilled", "Fulfilled", "Pending", "Cancelled"])),
                "priority": str(rng.choice(["P3", "P4"]))})
        for sc in school_codes:
            for k in rng.choice([f"KB-{100 + j}" for j in range(10)], size=3, replace=False):
                kb.append({"date": d, "school_code": sc, "kb_article_id": str(k),
                           "views": int(rng.integers(1, 25) * (1.5 if weekday else 0.3) + 0.5)})

    for name, rows in [("incidents", incidents), ("service_requests", requests), ("kb_usage", kb)]:
        df = pd.DataFrame(rows)
        for d in df["date"].unique() if "date" in df.columns else sorted({r["opened_at"][:10] for r in rows}):
            out = f"{EXPORT_ROOT}/{name}/{d}"
            try:
                spark.read.format("csv").option("header", True).load(out).limit(1).collect()
                continue  # already exported
            except Exception:
                pass
            day_df = df[(df["date"] == d)] if "date" in df.columns else df[df["opened_at"].str[:10] == d]
            spark.createDataFrame(day_df).write.option("header", True).csv(out)

    print("extended datasets generated")


def write_table(df, name: str) -> None:
    if spark.catalog.tableExists(name):
        print(f"{name}: exists, skipped")
    else:
        df.write.option("comment", f"Extended-scope POC synthetic data ({SEED})").saveAsTable(name)
        print(f"{name}: created ({df.count()} rows)")


if __name__ == "__main__":
    main()
