"""MOE Network Quality — from network signals to action (live).

Operational story app following the MOE data-story flow:
Are services at risk? → Where is the issue? → Which services may be
affected? → What changed at the same time? → Where do we act first? →
Did the action help?

Served by Databricks Apps over the live `telemetry_live` streaming table,
auto-refreshing every 15 seconds over a rolling window, with ServiceNow
incidents, aggregate platform usage and asset context.
"""

import os
from urllib.parse import urlencode

import pandas as pd
import plotly.express as px
import streamlit as st
from databricks.sdk import WorkspaceClient
from streamlit_autorefresh import st_autorefresh

st.set_page_config(page_title="MOE Network Quality (Live)", page_icon="📡", layout="wide")

REFRESH_SECONDS = 15
st_autorefresh(interval=REFRESH_SECONDS * 1000, key="live-refresh")

WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID", "")
CATALOG = os.environ.get("DATABRICKS_CATALOG", "workspace")
SCHEMA = os.environ.get("DATABRICKS_SCHEMA", "moe_network_rt")

TELEMETRY = f"{CATALOG}.{SCHEMA}.telemetry_live"
SCHOOLS = f"{CATALOG}.moe_network_raw.raw_schools"
APS = f"{CATALOG}.moe_network_raw.raw_network_access_points"
INCIDENTS = f"{CATALOG}.moe_network_raw.raw_service_incidents"
TEAMS = f"{CATALOG}.m365_raw.raw_m365_teams_activity"
GW_CLASSROOM = f"{CATALOG}.google_workspace_raw.raw_gw_classroom_usage"
ASSETS = f"{CATALOG}.nexonius_raw.raw_assets"

# Live telemetry carries school / zone / space context on every event;
# raw_schools is joined only for the IT admin (suggested owner).
JOIN = f"FROM {TELEMETRY} t JOIN {SCHOOLS} s ON s.school_code = t.school_code"

POOR_FAIR = "SUM(CASE WHEN t.network_quality IN ('poor', 'fair') THEN 1 ELSE 0 END)"
REACHABLE = "CASE WHEN t.disconnect_count = 0 AND t.dns_failure_count = 0 THEN 1 ELSE 0 END"
INC_JOIN = f"FROM {INCIDENTS} i JOIN {SCHOOLS} s ON s.school_code = i.school_code"
PRIORITY_PTS = "SUM(CASE i.priority WHEN 'P1' THEN 3 WHEN 'P2' THEN 2 ELSE 1 END)"
INC_WINDOW = "i.opened_at >= CURRENT_TIMESTAMP() - INTERVAL 7 DAY"

# Story thresholds for the live rolling window — short slices rate sites
# more harshly than batch school-hours averages, so they sit higher than v1.
REVIEW_PCT = 75.0
WATCH_PCT = 60.0
SPACE_PCT = 75.0


@st.cache_resource
def get_client() -> WorkspaceClient:
    return WorkspaceClient()


@st.cache_data(ttl=10)
def run_query(sql: str) -> pd.DataFrame:
    """Run SQL on the Databricks SQL warehouse and return a DataFrame."""
    if not WAREHOUSE_ID:
        raise RuntimeError("DATABRICKS_WAREHOUSE_ID is not configured in app.yaml.")
    response = get_client().statement_execution.execute_statement(
        sql, warehouse_id=WAREHOUSE_ID, wait_timeout="50s"
    )
    status = response.status
    if status.error:
        raise RuntimeError(status.error.message)
    state = getattr(status.state, "value", status.state)
    if state != "SUCCEEDED":
        raise RuntimeError(f"Statement ended in state {state}.")
    manifest = response.manifest
    columns = (
        [c.name for c in manifest.schema.columns]
        if manifest and manifest.schema
        else []
    )
    result = response.result
    rows = [list(r) for r in result.data_array] if result and result.data_array else []
    df = pd.DataFrame(rows, columns=columns)
    for col in df.columns:  # statement results arrive as strings
        numeric = pd.to_numeric(df[col], errors="coerce")
        if not df.empty and df[col].notna().eq(numeric.notna()).all():
            df[col] = numeric
    return df


def quote(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def in_list(values: list[str]) -> str:
    return "(" + ", ".join(quote(v) for v in values) + ")"


def build_where(schools, zones, areas, window_min) -> str:
    conds = [f"t.event_ts >= CURRENT_TIMESTAMP() - INTERVAL {window_min} MINUTES"]
    if schools:
        conds.append(f"t.school_name IN {in_list(schools)}")
    if zones:
        conds.append(f"t.cluster_zone IN {in_list(zones)}")
    if areas:
        conds.append(f"t.area_type IN {in_list(areas)}")
    return " AND ".join(conds)


def site_status(pct, degraded, incidents):
    """Operational status of a site (Steps 1-2 of the story)."""
    if pct >= REVIEW_PCT or degraded >= 3 or (incidents > 0 and pct >= WATCH_PCT):
        return "🔴 Review now"
    if pct >= WATCH_PCT or degraded >= 2 or incidents > 0:
        return "🟠 Watch"
    return "🟢 OK"


def evidence_confidence(samples, incidents, pct, degraded):
    """Evidence and confidence rule — unknown stays unknown."""
    if not samples:
        return "Needs verification"
    if incidents > 0 and (pct >= WATCH_PCT or degraded > 0):
        return "High"
    if incidents > 0 or pct >= WATCH_PCT or degraded > 0:
        return "Medium"
    return "Low"


def suggested_action(samples, incidents, pct, degraded):
    """Suggested next action for the priority queue."""
    if not samples:
        return "Check monitoring coverage; contact the site if needed."
    if incidents > 0 and (pct >= WATCH_PCT or degraded > 0):
        return "Investigate link and Wi-Fi at the affected space; confirm impact with the site."
    if pct >= WATCH_PCT or degraded > 0:
        return "Monitor and review historical patterns."
    return "No action — continue routine monitoring."


# -----------------------------------------------------------------------------
# Sidebar filters (rolling live window instead of dates)
# -----------------------------------------------------------------------------
with st.sidebar:
    st.header("Filters")
    options = run_query(
        f"SELECT DISTINCT school_name, cluster_zone, area_type "
        f"FROM {TELEMETRY} ORDER BY 1, 2, 3"
    )

    schools = st.multiselect(
        "School", sorted(options["school_name"].unique()), placeholder="All schools"
    )
    zones = st.multiselect(
        "Zone", sorted(options["cluster_zone"].unique()), placeholder="All zones"
    )
    areas = st.multiselect(
        "Area type", sorted(options["area_type"].unique()), placeholder="All area types"
    )
    qp_window = st.query_params.get("window")
    try:
        window_default = (
            int(qp_window) if qp_window and int(qp_window) in [5, 15, 30, 60] else 15
        )
    except (TypeError, ValueError):
        window_default = 15
    window_min = st.select_slider(
        "Live window (minutes)", options=[5, 15, 30, 60], value=window_default
    )

    st.caption(
        f"Live telemetry — auto-refreshes every {REFRESH_SECONDS}s "
        f"over a rolling {window_min}-minute window."
    )

WHERE = build_where(schools, zones, areas, window_min)

# -----------------------------------------------------------------------------
# Header + data-freshness banner
# -----------------------------------------------------------------------------
st.title("📡 MOE Network Quality — Live: From Signals to Action")
st.caption(
    "Operational story on live telemetry: What is happening? → Where? → "
    "Which services may be affected? → What should we investigate? → "
    "Where do we act first? (synthetic MOE network telemetry)"
)

try:
    fresh_live = run_query(
        f"SELECT MAX(t.event_ts) AS last_event FROM {TELEMETRY} t"
    ).iloc[0]["last_event"]
    fresh_inc = run_query(
        f"SELECT MAX(i.opened_at) AS last_open FROM {INCIDENTS} i"
    ).iloc[0]["last_open"]
    fresh_use = run_query(
        f"SELECT MAX(u.date) AS dmax FROM {GW_CLASSROOM} u"
    ).iloc[0]["dmax"]
    st.info(
        f"🕰️ Data freshness — live telemetry (current): **{str(fresh_live)[:19]}** · "
        f"incidents: **{str(fresh_inc)[:16]}** · "
        f"platform usage (delayed daily aggregate): **{fresh_use}**"
    )

    # ------------------------------------------------------------------
    # Story dataset: one row per school with live telemetry, incident and
    # scope factors (feeds Steps 1, 2 and 5).
    # ------------------------------------------------------------------
    school_df = run_query(
        f"SELECT t.school_name, t.cluster_zone, s.it_admin, "
        f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
        f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
        f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair, "
        f"COUNT(DISTINCT CASE WHEN t.is_degraded THEN t.ap_id END) AS degraded_aps, "
        f"AVG(t.connected_clients) AS avg_clients, "
        f"COUNT(1) AS samples, MAX(t.event_ts) AS last_update "
        f"{JOIN} WHERE {WHERE} "
        f"GROUP BY t.school_name, t.cluster_zone, s.it_admin"
    )
    inc_df = run_query(
        f"SELECT i.incident_id, i.opened_at, i.resolved_at, i.resolution_minutes, "
        f"i.category, i.priority, i.location_label, s.school_name, s.cluster_zone, s.it_admin "
        f"{INC_JOIN} WHERE {INC_WINDOW} ORDER BY i.opened_at DESC"
    )
    inc_by_school = run_query(
        f"SELECT s.school_name, COUNT(1) AS incidents, {PRIORITY_PTS} AS impact_pts "
        f"{INC_JOIN} WHERE {INC_WINDOW} GROUP BY s.school_name"
    )
    scope_df = run_query(
        f"SELECT school_name, COUNT(1) AS affected_spaces FROM ( "
        f"SELECT t.school_name AS school_name, 100.0 * {POOR_FAIR} / COUNT(1) AS pct "
        f"FROM {TELEMETRY} t WHERE {WHERE} "
        f"GROUP BY t.school_name, t.site_id, t.location_label "
        f") WHERE pct >= {SPACE_PCT} GROUP BY school_name"
    )
    if not school_df.empty:
        school_df = school_df.merge(inc_by_school, on="school_name", how="left")
        school_df = school_df.merge(scope_df, on="school_name", how="left")
        for col in ["incidents", "impact_pts", "affected_spaces"]:
            school_df[col] = school_df[col].fillna(0)
        school_df["status"] = school_df.apply(
            lambda r: site_status(
                float(r["pct_poor_fair"]), int(r["degraded_aps"]), int(r["incidents"])
            ),
            axis=1,
        )
        school_df["score"] = (
            3.0 * school_df["impact_pts"]
            + 0.5 * school_df["pct_poor_fair"]
            + 5.0 * school_df["degraded_aps"]
            + 0.3 * school_df["avg_clients"].clip(upper=30)
        )
        school_df = school_df.sort_values("score", ascending=False).reset_index(drop=True)
        school_df["rank"] = school_df.index + 1
        if not inc_df.empty:
            inc_df["label"] = inc_df.apply(
                lambda r: (
                    f"{r['incident_id']} · {r['school_name']} · "
                    f"{str(r['opened_at'])[:16]} · {r['category']} ({r['priority']})"
                ),
                axis=1,
            )

    tab1, tab2, tab3, tab4, tab5, tab6 = st.tabs(
        [
            "1 · Overview",
            "2 · Location",
            "3 · Service impact",
            "4 · Investigation",
            "5 · Priority",
            "6 · Outcome",
        ]
    )

    if school_df.empty:
        st.warning("No live events in the current window — widen the window or relax the filters.")
    else:

        # ----------------------------------------------------------------
        # Step 1 · Overview — Are services at risk?
        # ----------------------------------------------------------------
        with tab1:
            st.subheader("Step 1 · Overview — Are services at risk?")
            review = school_df[school_df["status"] == "🔴 Review now"]
            watch = school_df[school_df["status"] == "🟠 Watch"]
            k1, k2, k3, k4 = st.columns(4)
            k1.metric("Sites needing review now", len(review))
            k2.metric("Sites on watch", len(watch))
            k3.metric("Network incidents (7 days)", int(school_df["incidents"].sum()))
            k4.metric(
                "Sites with degraded telemetry",
                int((school_df["pct_poor_fair"] >= REVIEW_PCT).sum()),
            )
            st.caption(
                "Decide which sites need review now — status combines degraded "
                "live telemetry, degraded APs and reported incidents."
            )

            left, right = st.columns([3, 2])
            with left:
                fig = px.bar(
                    school_df.sort_values("pct_poor_fair", ascending=False),
                    x="school_name",
                    y="pct_poor_fair",
                    color="status",
                    title="Poor / fair live samples by site (%)",
                )
                fig.update_xaxes(tickangle=-30)
                st.plotly_chart(fig, use_container_width=True)
            with right:
                quality_df = run_query(
                    f"SELECT t.network_quality, COUNT(1) AS samples "
                    f"FROM {TELEMETRY} t WHERE {WHERE} GROUP BY t.network_quality"
                )
                fig = px.pie(
                    quality_df,
                    names="network_quality",
                    values="samples",
                    title="Network quality mix (live)",
                    hole=0.4,
                )
                st.plotly_chart(fig, use_container_width=True)

            st.markdown("**Affected sites — which sites need review now?**")
            affected = school_df[school_df["status"] != "🟢 OK"][
                [
                    "rank", "school_name", "cluster_zone", "status", "pct_poor_fair",
                    "avg_latency_ms", "degraded_aps", "incidents", "affected_spaces",
                    "last_update",
                ]
            ].copy()
            for col in ["pct_poor_fair", "avg_latency_ms"]:
                affected[col] = affected[col].map(lambda v: f"{v:.1f}")
            st.dataframe(affected, use_container_width=True, hide_index=True)

        # ----------------------------------------------------------------
        # Step 2 · Location — Where is the issue?
        # ----------------------------------------------------------------
        with tab2:
            st.subheader("Step 2 · Location — Where is the issue?")
            st.caption(
                "Assign investigation to the appropriate network team — select a site "
                "to see its status, trend, spaces and data freshness."
            )

            loc_display = school_df[
                [
                    "school_name", "cluster_zone", "status", "pct_poor_fair",
                    "avg_latency_ms", "degraded_aps", "incidents", "last_update",
                ]
            ].copy()
            for col in ["pct_poor_fair", "avg_latency_ms"]:
                loc_display[col] = loc_display[col].map(lambda v: f"{v:.1f}")
            st.dataframe(loc_display, use_container_width=True, hide_index=True)

            st.divider()
            school_options = ["(pick a site)"] + school_df["school_name"].tolist()
            qp = st.query_params
            site_default = qp.get("site")
            site_index = (
                school_options.index(site_default) if site_default in school_options else 0
            )
            dd_school = st.selectbox("Site", school_options, index=site_index)
            if dd_school != "(pick a site)":
                qp.update(site=dd_school, window=str(window_min))
                row = school_df[school_df["school_name"] == dd_school].iloc[0]
                st.write(
                    f"**{dd_school}** — zone {row['cluster_zone']} · "
                    f"IT admin / suggested owner: **{row['it_admin']}** · "
                    f"last telemetry update {str(row['last_update'])[:19]}"
                )
                DD_WHERE = f"{WHERE} AND t.school_name = {quote(dd_school)}"

                c1, c2, c3, c4, c5 = st.columns(5)
                c1.metric("Avg latency (ms)", f"{row['avg_latency_ms']:.1f}")
                c2.metric("Poor / fair", f"{row['pct_poor_fair']:.1f}%")
                c3.metric("Degraded APs", int(row["degraded_aps"]))
                c4.metric("Incidents (7 days)", int(row["incidents"]))
                c5.metric(
                    f"Spaces ≥{SPACE_PCT:.0f}% poor/fair", int(row["affected_spaces"])
                )

                trend = run_query(
                    f"SELECT date_trunc('minute', t.event_ts) AS minute, "
                    f"AVG(t.avg_latency_ms) AS avg_latency_ms "
                    f"FROM {TELEMETRY} t WHERE {DD_WHERE} GROUP BY 1 ORDER BY 1"
                )
                if not trend.empty:
                    fig = px.line(
                        trend,
                        x="minute",
                        y="avg_latency_ms",
                        markers=True,
                        title=f"Latency at {dd_school} per minute (ms)",
                    )
                    st.plotly_chart(fig, use_container_width=True)

                spaces = run_query(
                    f"SELECT t.location_label, t.area_type, "
                    f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                    f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                    f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair "
                    f"FROM {TELEMETRY} t WHERE {DD_WHERE} "
                    f"GROUP BY t.site_id, t.location_label, t.area_type "
                    f"ORDER BY avg_packet_loss_pct DESC LIMIT 10"
                )
                st.markdown("**Worst spaces at this site (rolling window)**")
                st.dataframe(spaces, use_container_width=True, hide_index=True)

                try:
                    base_url = st.context.url.split("?")[0]
                except Exception:
                    base_url = ""
                if base_url:
                    st.code(
                        base_url + "?" + urlencode({"site": dd_school, "window": window_min}),
                        language=None,
                    )
                    st.caption("🔗 Shareable — this link opens straight to this site and window.")

        # ----------------------------------------------------------------
        # Step 3 · Service impact — What may be affected?
        # ----------------------------------------------------------------
        with tab3:
            st.subheader("Step 3 · Service impact — What may be affected?")
            st.caption(
                "Aggregate platform usage shows potential exposure — it does not "
                "prove users experienced a network problem. Usage is a delayed daily "
                "aggregate; live telemetry is current."
            )

            if inc_df.empty:
                st.caption("No reported incidents in the last 7 days.")
            else:
                st.markdown("**Reported issues (last 7 days)**")
                st.dataframe(
                    inc_df[
                        [
                            "incident_id", "school_name", "location_label", "category",
                            "priority", "opened_at", "resolved_at", "resolution_minutes",
                        ]
                    ],
                    use_container_width=True,
                    hide_index=True,
                )

            u_conds = []
            if schools:
                u_conds.append(f"s.school_name IN {in_list(schools)}")
            if zones:
                u_conds.append(f"s.cluster_zone IN {in_list(zones)}")
            U_WHERE = (" WHERE " + " AND ".join(u_conds)) if u_conds else ""

            usage = run_query(
                f"SELECT s.school_name, "
                f"AVG(u.active_classes) AS avg_daily_classes, "
                f"AVG(u.active_students) AS avg_daily_students "
                f"FROM {GW_CLASSROOM} u JOIN {SCHOOLS} s ON s.school_code = u.school_code"
                f"{U_WHERE} GROUP BY 1"
            )
            teams_kpi = run_query(
                f"SELECT AVG(u.active_users) AS avg_users "
                f"FROM {TEAMS} u JOIN {SCHOOLS} s ON s.school_code = u.school_code"
                f"{U_WHERE}"
            ).iloc[0]
            k1, k2, k3 = st.columns(3)
            k1.metric("Teams active users / day", f"{teams_kpi['avg_users']:.0f}")
            k2.metric(
                "Classroom active classes / day",
                f"{usage['avg_daily_classes'].mean():.0f}" if not usage.empty else "n/a",
            )
            k3.metric(
                "Classroom active students / day",
                f"{usage['avg_daily_students'].mean():.0f}" if not usage.empty else "n/a",
            )

            if not usage.empty and not inc_df.empty:
                exposure = usage.merge(
                    inc_df.groupby("school_name")
                    .agg(incidents=("incident_id", "count"))
                    .reset_index(),
                    on="school_name",
                    how="left",
                ).fillna({"incidents": 0})
                fig = px.scatter(
                    exposure,
                    x="avg_daily_students",
                    y="incidents",
                    hover_name="school_name",
                    size="avg_daily_classes",
                    title="Reported issues vs Classroom usage per site "
                          "(usage = exposure, not confirmed impact)",
                )
                st.plotly_chart(fig, use_container_width=True)
            st.caption(
                f"Platform usage last refreshed {fresh_use} — slower than live telemetry "
                f"({str(fresh_live)[:19]}). Confirm impact with the service desk and site."
            )

        # ----------------------------------------------------------------
        # Step 4 · Investigation — What changed at the same time?
        # ----------------------------------------------------------------
        with tab4:
            st.subheader("Step 4 · Investigation — What changed at the same time?")
            if inc_df.empty:
                st.caption("No incidents in the last 7 days to investigate.")
            else:
                sel = st.selectbox("Issue (last 7 days)", inc_df["label"].tolist())
                row = inc_df[inc_df["label"] == sel].iloc[0]
                opened = pd.to_datetime(row["opened_at"])
                resolved = pd.to_datetime(row["resolved_at"])
                st.write(
                    f"**{row['category']}** at **{row['school_name']}** — "
                    f"{row['location_label']} · priority {row['priority']} · "
                    f"resolved in {int(row['resolution_minutes'])} min · "
                    f"suggested owner: **{row['it_admin']}**"
                )

                lo = opened - pd.Timedelta(minutes=15)
                hi = resolved + pd.Timedelta(minutes=15)
                timeline = run_query(
                    f"SELECT date_trunc('minute', t.event_ts) AS minute, "
                    f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                    f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                    f"SUM(t.disconnect_count) AS disconnects "
                    f"FROM {TELEMETRY} t WHERE t.school_name = {quote(row['school_name'])} "
                    f"AND t.location_label = {quote(row['location_label'])} "
                    f"AND t.event_ts BETWEEN {quote(str(lo))} AND {quote(str(hi))} "
                    f"GROUP BY 1 ORDER BY 1"
                )
                if timeline.empty:
                    st.caption(
                        "Live history does not cover this incident's time — the stream "
                        "starts when the pipeline started."
                    )
                else:
                    tr_l, tr_r = st.columns(2)
                    with tr_l:
                        fig = px.line(
                            timeline, x="minute", y="avg_latency_ms", markers=True,
                            title="Latency around the incident (ms)",
                        )
                        fig.add_vline(x=opened, line_dash="dash", annotation_text="opened")
                        if pd.notna(resolved):
                            fig.add_vline(x=resolved, line_dash="dot", annotation_text="resolved")
                        st.plotly_chart(fig, use_container_width=True)
                    with tr_r:
                        fig = px.line(
                            timeline, x="minute", y="avg_packet_loss_pct", markers=True,
                            title="Packet loss around the incident (%)",
                        )
                        fig.add_vline(x=opened, line_dash="dash", annotation_text="opened")
                        if pd.notna(resolved):
                            fig.add_vline(x=resolved, line_dash="dot", annotation_text="resolved")
                        st.plotly_chart(fig, use_container_width=True)
                    fig = px.bar(
                        timeline, x="minute", y="disconnects",
                        title="Disconnects around the incident",
                    )
                    st.plotly_chart(fig, use_container_width=True)

                during = run_query(
                    f"SELECT AVG(t.avg_latency_ms) AS lat, AVG(t.packet_loss_pct) AS loss "
                    f"FROM {TELEMETRY} t WHERE t.school_name = {quote(row['school_name'])} "
                    f"AND t.location_label = {quote(row['location_label'])} "
                    f"AND t.event_ts BETWEEN {quote(str(opened))} AND {quote(str(resolved))}"
                ).iloc[0]
                baseline = run_query(
                    f"SELECT AVG(t.avg_latency_ms) AS lat, AVG(t.packet_loss_pct) AS loss "
                    f"FROM {TELEMETRY} t WHERE {WHERE} AND t.school_name = {quote(row['school_name'])} "
                    f"AND t.location_label = {quote(row['location_label'])}"
                ).iloc[0]
                m1, m2, m3, m4 = st.columns(4)
                m1.metric(
                    "Latency during incident",
                    f"{during['lat']:.1f} ms" if pd.notna(during["lat"]) else "n/a",
                )
                m2.metric(
                    "Loss during incident",
                    f"{during['loss']:.2f}%" if pd.notna(during["loss"]) else "n/a",
                )
                m3.metric(
                    "Baseline latency (window)",
                    f"{baseline['lat']:.1f} ms" if pd.notna(baseline["lat"]) else "n/a",
                )
                m4.metric(
                    "Baseline loss (window)",
                    f"{baseline['loss']:.2f}%" if pd.notna(baseline["loss"]) else "n/a",
                )

                st.markdown("**Assets serving this space (what to inspect)**")
                ev_aps = run_query(
                    f"SELECT a.ap_id, a.ap_model, a.is_degraded, "
                    f"ast.lifecycle_stage, ast.warranty_end, "
                    f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                    f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                    f"SUM(t.disconnect_count) AS disconnects, COUNT(1) AS samples "
                    f"FROM {TELEMETRY} t JOIN {APS} a ON a.ap_id = t.ap_id "
                    f"LEFT JOIN {ASSETS} ast ON ast.ap_id = a.ap_id "
                    f"WHERE t.school_name = {quote(row['school_name'])} "
                    f"AND t.location_label = {quote(row['location_label'])} "
                    f"GROUP BY 1, 2, 3, 4, 5 ORDER BY avg_latency_ms DESC"
                )
                st.dataframe(ev_aps, use_container_width=True, hide_index=True)
                st.caption(
                    "Overlapping network and service signals do not by themselves "
                    "prove the network caused the service issue — test likely "
                    "causes and rule out alternatives."
                )

        # ----------------------------------------------------------------
        # Step 5 · Priority — Where do we act first?
        # ----------------------------------------------------------------
        with tab5:
            st.subheader("Step 5 · Priority — Where do we act first?")
            st.caption(
                "Ranked work queue over the live window and last 7 days of incidents. "
                "An operations lead may override the ranking when context requires it. "
                "Missing telemetry stays unknown — never read as healthy or as a "
                "confirmed outage."
            )
            queue = school_df[school_df["status"] != "🟢 OK"].copy()
            if queue.empty:
                st.success("No sites need review in the current window.")
            else:
                q_display = queue[
                    [
                        "rank", "school_name", "cluster_zone", "status", "score",
                        "incidents", "pct_poor_fair", "degraded_aps",
                        "affected_spaces", "avg_clients", "last_update",
                    ]
                ].copy()
                q_display["score"] = q_display["score"].map(lambda v: f"{v:.0f}")
                q_display["pct_poor_fair"] = q_display["pct_poor_fair"].map(lambda v: f"{v:.1f}")
                q_display["avg_clients"] = q_display["avg_clients"].map(lambda v: f"{v:.1f}")
                q_display["last_update"] = q_display["last_update"].map(lambda v: str(v)[:19])
                st.dataframe(q_display, use_container_width=True, hide_index=True)

                st.markdown("**Issue cards**")
                for _, r in queue.head(10).iterrows():
                    samples = int(r["samples"])
                    incidents = int(r["incidents"])
                    pct = float(r["pct_poor_fair"])
                    degraded = int(r["degraded_aps"])
                    conf = evidence_confidence(samples, incidents, pct, degraded)
                    act = suggested_action(samples, incidents, pct, degraded)
                    tickets = "none"
                    if incidents > 0:
                        ids = inc_df[inc_df["school_name"] == r["school_name"]]["incident_id"].tolist()
                        tickets = ", ".join(ids[:3]) + ("…" if len(ids) > 3 else "")
                    with st.expander(
                        f"#{int(r['rank'])} {r['school_name']} ({r['cluster_zone']}) — "
                        f"{r['status']} · confidence {conf}"
                    ):
                        st.markdown(
                            f"- Last data update: **{str(r['last_update'])[:19]}**  \n"
                            f"- Affected site / zone: **{r['school_name']}** / {r['cluster_zone']}  \n"
                            f"- Related tickets: {tickets}  \n"
                            f"- Evidence: poor/fair {pct:.1f}% of live samples in window · "
                            f"{degraded} degraded AP(s) · "
                            f"{int(r['affected_spaces'])} space(s) ≥{SPACE_PCT:.0f}% poor/fair · "
                            f"{incidents} incident(s) in last 7 days  \n"
                            f"- Exposure: avg {r['avg_clients']:.0f} connected clients "
                            f"in window  \n"
                            f"- Owner (suggested): **{r['it_admin']}**  \n"
                            f"- Next action: **{act}**"
                        )

        # ----------------------------------------------------------------
        # Step 6 · Outcome — Did the action help?
        # ----------------------------------------------------------------
        with tab6:
            st.subheader("Step 6 · Outcome — Did the action help?")
            st.caption(
                "Compare agreed measures before and after remediation — then close, "
                "continue monitoring or escalate."
            )
            if inc_df.empty:
                st.caption("No resolved incidents in the last 7 days.")
            else:
                sel = st.selectbox("Resolved incident (last 7 days)", inc_df["label"].tolist(), key="outcome")
                row = inc_df[inc_df["label"] == sel].iloc[0]
                opened = pd.to_datetime(row["opened_at"])
                resolved = pd.to_datetime(row["resolved_at"])
                st.write(
                    f"**{row['category']}** at **{row['school_name']}** — "
                    f"{row['location_label']} · {int(row['resolution_minutes'])} min to resolve"
                )

                before_lo = str(opened - pd.Timedelta(minutes=30))
                after_hi = str(resolved + pd.Timedelta(minutes=30))
                phases = []
                for phase, cond in [
                    ("Before", f"t.event_ts >= {quote(before_lo)} AND t.event_ts < {quote(str(opened))}"),
                    ("During", f"t.event_ts BETWEEN {quote(str(opened))} AND {quote(str(resolved))}"),
                    ("After", f"t.event_ts > {quote(str(resolved))} AND t.event_ts <= {quote(after_hi)}"),
                ]:
                    ph = run_query(
                        f"SELECT COUNT(1) AS samples, "
                        f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                        f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                        f"100.0 * SUM({REACHABLE}) / COUNT(1) AS availability_pct "
                        f"FROM {TELEMETRY} t WHERE t.school_name = {quote(row['school_name'])} "
                        f"AND t.location_label = {quote(row['location_label'])} AND {cond}"
                    ).iloc[0]
                    ph["phase"] = phase
                    phases.append(ph)
                out = pd.DataFrame(phases)[
                    ["phase", "samples", "avg_latency_ms", "avg_packet_loss_pct", "availability_pct"]
                ]
                out_display = out.copy()
                for col in ["avg_latency_ms", "avg_packet_loss_pct", "availability_pct"]:
                    out_display[col] = out_display[col].map(
                        lambda v: f"{v:.1f}" if pd.notna(v) else "n/a"
                    )
                st.dataframe(out_display, use_container_width=True, hide_index=True)
                st.caption(
                    "Before / during / after compare live telemetry ±30 minutes around "
                    "the incident at the affected space — live history starts when the "
                    "pipeline started, so empty phases show n/a."
                )

                m1, m2 = st.columns(2)
                res_kpi = run_query(
                    f"SELECT AVG(i.resolution_minutes) AS avg_min {INC_JOIN} WHERE {INC_WINDOW}"
                ).iloc[0]
                m1.metric(
                    "Avg resolution time (7 days)",
                    f"{res_kpi['avg_min']:.0f} min" if pd.notna(res_kpi["avg_min"]) else "n/a",
                )
                recurring = run_query(
                    f"SELECT s.school_name, COUNT(1) AS incidents "
                    f"{INC_JOIN} WHERE {INC_WINDOW} GROUP BY 1 ORDER BY incidents DESC LIMIT 10"
                )
                m2.metric(
                    "Site with most incidents (7 days)",
                    recurring.iloc[0]["school_name"] if not recurring.empty else "n/a",
                )

                tr_l, tr_r = st.columns(2)
                with tr_l:
                    minute_lat = run_query(
                        f"SELECT date_trunc('minute', t.event_ts) AS minute, "
                        f"AVG(t.avg_latency_ms) AS avg_latency_ms "
                        f"FROM {TELEMETRY} t WHERE {WHERE} GROUP BY 1 ORDER BY 1"
                    )
                    fig = px.line(
                        minute_lat, x="minute", y="avg_latency_ms", markers=True,
                        title="Ongoing monitoring — latency per minute (ms)",
                    )
                    st.plotly_chart(fig, use_container_width=True)
                with tr_r:
                    minute_loss = run_query(
                        f"SELECT date_trunc('minute', t.event_ts) AS minute, "
                        f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct "
                        f"FROM {TELEMETRY} t WHERE {WHERE} GROUP BY 1 ORDER BY 1"
                    )
                    fig = px.line(
                        minute_loss, x="minute", y="avg_packet_loss_pct", markers=True,
                        title="Ongoing monitoring — packet loss per minute (%)",
                    )
                    st.plotly_chart(fig, use_container_width=True)

except Exception as exc:  # noqa: BLE001
    st.error(f"Query failed: {exc}")
