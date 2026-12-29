"""MOE Network Quality Explorer v2 — real-time.

Same interface as v1 (sidebar filters and Overview / Classrooms / AP Health
tabs) over the live `telemetry_live` streaming table, auto-refreshing every
15 seconds over a rolling time window.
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
APS = f"{CATALOG}.moe_network_raw.raw_network_access_points"

POOR_FAIR = "SUM(CASE WHEN t.network_quality IN ('poor', 'fair') THEN 1 ELSE 0 END)"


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


# -----------------------------------------------------------------------------
# Sidebar filters (same as v1, with a rolling live window instead of dates)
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
# Header + live banner + KPIs
# -----------------------------------------------------------------------------
st.title("📡 MOE Network Quality — Live")
st.caption(
    "Same view as the v1 explorer, updated in real time from the streaming "
    "pipeline (synthetic MOE network telemetry)."
)

try:
    liveness = run_query(
        f"SELECT MAX(t.event_ts) AS last_event, COUNT(1) AS events "
        f"FROM {TELEMETRY} t WHERE {WHERE}"
    ).iloc[0]
    st.success(
        f"🟢 Live — last event **{liveness['last_event']}** · "
        f"{int(liveness['events'])} events in the last {window_min} min"
    )

    kpis = run_query(
        f"SELECT AVG(t.avg_latency_ms) AS avg_latency_ms, "
        f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
        f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair, "
        f"COUNT(DISTINCT CASE WHEN t.is_degraded THEN t.ap_id END) AS degraded_aps "
        f"FROM {TELEMETRY} t WHERE {WHERE}"
    ).iloc[0]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Avg latency (ms)", f"{kpis['avg_latency_ms']:.1f}")
    c2.metric("Avg packet loss", f"{kpis['avg_packet_loss_pct']:.2f}%")
    c3.metric("Poor / fair samples", f"{kpis['pct_poor_fair']:.1f}%")
    c4.metric("Degraded APs", int(kpis["degraded_aps"]))

    tab_overview, tab_zones, tab_classrooms, tab_avail, tab_inc, tab_aps, tab_ict = st.tabs(
        ["Overview", "Zones", "Classrooms", "Availability & Capacity", "Incidents", "AP Health",
         "ICT & Cloud Services"]
    )

    # ------------------------------------------------------------------------
    # Overview tab (same layout as v1)
    # ------------------------------------------------------------------------
    with tab_overview:
        left, right = st.columns([3, 2])

        with left:
            school_df = run_query(
                f"SELECT t.school_name, t.cluster_zone, AVG(t.avg_latency_ms) AS avg_latency_ms "
                f"FROM {TELEMETRY} t WHERE {WHERE} "
                f"GROUP BY t.school_name, t.cluster_zone ORDER BY avg_latency_ms DESC"
            )
            fig = px.bar(
                school_df,
                x="school_name",
                y="avg_latency_ms",
                color="cluster_zone",
                title="Avg latency by school (ms)",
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
                title="Network quality mix",
                hole=0.4,
            )
            st.plotly_chart(fig, use_container_width=True)

        minute_df = run_query(
            f"SELECT date_trunc('minute', t.event_ts) AS minute, "
            f"AVG(t.avg_latency_ms) AS avg_latency_ms "
            f"FROM {TELEMETRY} t WHERE {WHERE} GROUP BY 1 ORDER BY 1"
        )
        fig = px.line(
            minute_df,
            x="minute",
            y="avg_latency_ms",
            markers=True,
            title="Avg latency per minute (ms)",
        )
        st.plotly_chart(fig, use_container_width=True)

        col_a, col_b = st.columns(2)
        with col_a:
            area_df = run_query(
                f"SELECT t.area_type, AVG(t.avg_latency_ms) AS avg_latency_ms "
                f"FROM {TELEMETRY} t WHERE {WHERE} GROUP BY t.area_type ORDER BY avg_latency_ms DESC"
            )
            fig = px.bar(area_df, x="area_type", y="avg_latency_ms", title="Avg latency by area type (ms)")
            fig.update_xaxes(tickangle=-20)
            st.plotly_chart(fig, use_container_width=True)
        with col_b:
            loss_df = run_query(
                f"SELECT t.area_type, AVG(t.packet_loss_pct) AS avg_packet_loss_pct "
                f"FROM {TELEMETRY} t WHERE {WHERE} GROUP BY t.area_type ORDER BY avg_packet_loss_pct DESC"
            )
            fig = px.bar(loss_df, x="area_type", y="avg_packet_loss_pct", title="Avg packet loss by area type (%)")
            fig.update_xaxes(tickangle=-20)
            st.plotly_chart(fig, use_container_width=True)

    # ------------------------------------------------------------------------
    # Zones tab (zone-level view of network quality)
    with tab_zones:
        zone_left, zone_right = st.columns([3, 2])

        with zone_left:
            zone_df = run_query(
                f"SELECT t.cluster_zone, COUNT(DISTINCT t.school_name) AS schools, "
                f"COUNT(DISTINCT t.location_label) AS spaces, "
                f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair, "
                f"COUNT(DISTINCT CASE WHEN t.is_degraded THEN t.ap_id END) AS degraded_aps "
                f"FROM {TELEMETRY} t WHERE {WHERE} "
                f"GROUP BY t.cluster_zone ORDER BY avg_latency_ms DESC"
            )
            fig = px.bar(
                zone_df,
                x="cluster_zone",
                y="avg_latency_ms",
                color="pct_poor_fair",
                title="Avg latency by zone (ms)",
            )
            fig.update_xaxes(tickangle=-20)
            st.plotly_chart(fig, use_container_width=True)
            zdisplay = zone_df.copy()
            for col in ["avg_latency_ms", "avg_packet_loss_pct", "pct_poor_fair"]:
                zdisplay[col] = zdisplay[col].map(lambda v: f"{v:.2f}")
            st.dataframe(zdisplay, use_container_width=True, hide_index=True)

        with zone_right:
            zoneq_df = run_query(
                f"SELECT t.cluster_zone, t.network_quality, COUNT(1) AS samples "
                f"FROM {TELEMETRY} t WHERE {WHERE} "
                f"GROUP BY t.cluster_zone, t.network_quality"
            )
            fig = px.bar(
                zoneq_df,
                x="cluster_zone",
                y="samples",
                color="network_quality",
                title="Quality mix by zone",
            )
            fig.update_xaxes(tickangle=-20)
            st.plotly_chart(fig, use_container_width=True)

        ztrend_df = run_query(
            f"SELECT date_trunc('minute', t.event_ts) AS minute, t.cluster_zone, "
            f"AVG(t.avg_latency_ms) AS avg_latency_ms "
            f"FROM {TELEMETRY} t WHERE {WHERE} GROUP BY 1, 2 ORDER BY 1"
        )
        fig = px.line(
            ztrend_df,
            x="minute",
            y="avg_latency_ms",
            color="cluster_zone",
            markers=True,
            title="Avg latency per minute by zone (ms)",
        )
        st.plotly_chart(fig, use_container_width=True)

        # ------------------------------------------------------------------
        # Per-zone drill-down: schools in the selected zone
        # ------------------------------------------------------------------
        st.divider()
        st.subheader("Drill down: a specific zone")

        zone_list = run_query(
            f"SELECT DISTINCT t.cluster_zone FROM {TELEMETRY} t WHERE {WHERE} ORDER BY 1"
        )["cluster_zone"].tolist()
        if not zone_list:
            st.caption("No events in the current window — widen the live window or filters.")
        else:
            dd_zone = st.selectbox("Zone", zone_list)
            zone_schools = run_query(
                f"SELECT t.school_name, t.region, "
                f"COUNT(DISTINCT t.location_label) AS spaces, "
                f"COUNT(DISTINCT t.ap_id) AS aps, "
                f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair, "
                f"COUNT(DISTINCT CASE WHEN t.is_degraded THEN t.ap_id END) AS degraded_aps "
                f"FROM {TELEMETRY} t WHERE {WHERE} AND t.cluster_zone = {quote(dd_zone)} "
                f"GROUP BY t.school_name, t.region ORDER BY avg_latency_ms DESC"
            )
            zs_display = zone_schools.copy()
            for col in ["avg_latency_ms", "avg_packet_loss_pct", "pct_poor_fair"]:
                zs_display[col] = zs_display[col].map(lambda v: f"{v:.2f}")
            st.dataframe(zs_display, use_container_width=True, hide_index=True)
            st.caption(f"Schools in zone {dd_zone} over the selected live window.")

    # ------------------------------------------------------------------------
    # Classrooms tab (same as v1)
    # ------------------------------------------------------------------------
    with tab_classrooms:
        top_n = st.slider("Show top N worst classrooms by packet loss", 5, 50, 10)
        classroom_df = run_query(
            f"SELECT t.school_name, t.location_label, t.area_type, "
            f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
            f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
            f"AVG(t.avg_signal_strength_dbm) AS avg_signal_dbm, "
            f"SUM(t.disconnect_count) AS disconnects, "
            f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair "
            f"FROM {TELEMETRY} t WHERE {WHERE} "
            f"GROUP BY t.school_name, t.site_id, t.location_label, t.area_type "
            f"ORDER BY avg_packet_loss_pct DESC LIMIT {top_n}"
        )
        display = classroom_df.copy()
        for col in ["avg_latency_ms", "avg_packet_loss_pct", "avg_signal_dbm", "pct_poor_fair"]:
            display[col] = display[col].map(lambda v: f"{v:.2f}")
        st.dataframe(display, use_container_width=True, hide_index=True)
        st.caption("Worst classrooms by average packet loss over the selected live window.")

        # --------------------------------------------------------------------
        # Per-classroom drill-down (live)
        # --------------------------------------------------------------------
        st.divider()
        st.subheader("Drill down: a specific classroom or space")

        school_list = run_query(
            f"SELECT DISTINCT t.school_name FROM {TELEMETRY} t WHERE {WHERE} ORDER BY 1"
        )["school_name"].tolist()
        if not school_list:
            st.caption("No events in the current window — widen the live window or filters.")
        else:
            qp = st.query_params
            school_options = ["(pick a school)"] + school_list
            school_default = qp.get("school")
            school_index = (
                school_options.index(school_default)
                if school_default in school_options
                else 0
            )
            dd_school = st.selectbox("School", school_options, index=school_index)
            if dd_school != "(pick a school)":
                st.query_params.update(school=dd_school, window=str(window_min))
                loc_df = run_query(
                    f"SELECT DISTINCT t.location_label, t.area_type "
                    f"FROM {TELEMETRY} t WHERE {WHERE} AND t.school_name = {quote(dd_school)} "
                    f"ORDER BY 1"
                )
                loc_labels = dict(zip(loc_df["location_label"], loc_df["area_type"]))
                loc_options = list(loc_labels)
                loc_default = st.query_params.get("space")
                loc_index = (
                    loc_options.index(loc_default) if loc_default in loc_options else 0
                )
                dd_loc = st.selectbox(
                    "Classroom / space",
                    loc_options,
                    index=loc_index,
                    format_func=lambda v: f"{v} ({loc_labels[v]})",
                )
                st.query_params.update(space=dd_loc, window=str(window_min))

                try:
                    base_url = st.context.url.split("?")[0]
                except Exception:
                    base_url = ""
                if base_url:
                    share_url = base_url + "?" + urlencode(
                        {"school": dd_school, "space": dd_loc, "window": window_min}
                    )
                    st.code(share_url, language=None)
                st.caption(
                    "🔗 Shareable — this link opens straight to the selected school, "
                    "classroom and live window."
                )
                DD_WHERE = (
                    f"{WHERE} AND t.school_name = {quote(dd_school)} "
                    f"AND t.location_label = {quote(dd_loc)}"
                )

                d_kpis = run_query(
                    f"SELECT AVG(t.avg_latency_ms) AS avg_latency_ms, "
                    f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                    f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair, "
                    f"AVG(t.connected_clients) AS avg_clients, "
                    f"SUM(t.disconnect_count) AS disconnects, "
                    f"COUNT(DISTINCT t.ap_id) AS aps "
                    f"FROM {TELEMETRY} t WHERE {DD_WHERE}"
                ).iloc[0]

                r1, r2 = st.columns(3), st.columns(3)
                r1[0].metric("Avg latency (ms)", f"{d_kpis['avg_latency_ms']:.1f}")
                r1[1].metric("Avg packet loss", f"{d_kpis['avg_packet_loss_pct']:.2f}%")
                r1[2].metric("Poor / fair samples", f"{d_kpis['pct_poor_fair']:.1f}%")
                r2[0].metric("Avg connected clients", f"{d_kpis['avg_clients']:.1f}")
                r2[1].metric("Disconnects (window)", int(d_kpis["disconnects"]))
                r2[2].metric("APs seen", int(d_kpis["aps"]))

                d_trend = run_query(
                    f"SELECT date_trunc('minute', t.event_ts) AS minute, "
                    f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                    f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                    f"AVG(t.jitter_ms) AS avg_jitter_ms, "
                    f"AVG(t.connected_clients) AS avg_clients "
                    f"FROM {TELEMETRY} t WHERE {DD_WHERE} GROUP BY 1 ORDER BY 1"
                )
                tr_left, tr_right = st.columns(2)
                with tr_left:
                    fig = px.line(
                        d_trend, x="minute", y="avg_latency_ms", markers=True,
                        title="Avg latency per minute (ms)",
                    )
                    st.plotly_chart(fig, use_container_width=True)
                with tr_right:
                    fig = px.line(
                        d_trend, x="minute", y="avg_packet_loss_pct", markers=True,
                        title="Avg packet loss per minute (%)",
                    )
                    st.plotly_chart(fig, use_container_width=True)
                fig = px.line(
                    d_trend, x="minute", y="avg_clients", markers=True,
                    title="Avg connected clients per minute",
                )
                st.plotly_chart(fig, use_container_width=True)

                ap_left, ap_right = st.columns(2)
                with ap_left:
                    st.markdown("**APs serving this space**")
                    d_aps = run_query(
                        f"SELECT a.ap_id, a.ap_model, a.is_degraded, "
                        f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                        f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                        f"SUM(t.disconnect_count) AS disconnects, COUNT(1) AS samples "
                        f"FROM {TELEMETRY} t JOIN {APS} a ON a.ap_id = t.ap_id "
                        f"WHERE {DD_WHERE} GROUP BY 1, 2, 3 ORDER BY avg_latency_ms DESC"
                    )
                    st.dataframe(d_aps, use_container_width=True, hide_index=True)
                with ap_right:
                    st.markdown("**Latest events in this space**")
                    d_feed = run_query(
                        f"SELECT t.telemetry_timestamp, t.ap_id, t.avg_latency_ms, "
                        f"t.jitter_ms, t.packet_loss_pct, t.network_quality, t.connected_clients "
                        f"FROM {TELEMETRY} t WHERE {DD_WHERE} "
                        f"ORDER BY t.event_ts DESC LIMIT 10"
                    )
                    st.dataframe(d_feed, use_container_width=True, hide_index=True)

    # ------------------------------------------------------------------------
    # Availability & Capacity tab (live)
    # ------------------------------------------------------------------------
    with tab_avail:
        REACH = "CASE WHEN t.disconnect_count = 0 AND t.dns_failure_count = 0 THEN 1 ELSE 0 END"
        avail = run_query(
            f"SELECT 100.0 * SUM({REACH}) / COUNT(1) AS availability_pct "
            f"FROM {TELEMETRY} t WHERE {WHERE}"
        ).iloc[0]
        st.metric("Availability (rolling window)", f"{avail['availability_pct']:.1f}%")
        st.caption("An event is reachable when it has no disconnects and no DNS failures.")

        avail_school = run_query(
            f"SELECT t.school_name, 100.0 * SUM({REACH}) / COUNT(1) AS availability_pct "
            f"FROM {TELEMETRY} t WHERE {WHERE} GROUP BY t.school_name ORDER BY availability_pct ASC"
        )
        fig = px.bar(
            avail_school, x="school_name", y="availability_pct",
            title="Availability by school (rolling window)",
        )
        fig.update_xaxes(tickangle=-30)
        st.plotly_chart(fig, use_container_width=True)

        st.divider()
        st.subheader("Capacity — AP utilisation")
        util_min = run_query(
            f"SELECT date_trunc('minute', t.event_ts) AS minute, "
            f"AVG(100.0 * t.download_mbps / a.max_theoretical_mbps) AS util_pct "
            f"FROM {TELEMETRY} t JOIN {APS} a ON a.ap_id = t.ap_id "
            f"WHERE {WHERE} GROUP BY 1 ORDER BY 1"
        )
        fig = px.line(
            util_min, x="minute", y="util_pct", markers=True,
            title="Avg AP utilisation per minute (% of theoretical max)",
        )
        st.plotly_chart(fig, use_container_width=True)

        util_ap = run_query(
            f"SELECT a.ap_id, t.school_name, t.location_label, a.ap_model, "
            f"AVG(100.0 * t.download_mbps / a.max_theoretical_mbps) AS util_pct, "
            f"AVG(t.connected_clients) AS avg_clients "
            f"FROM {TELEMETRY} t JOIN {APS} a ON a.ap_id = t.ap_id "
            f"WHERE {WHERE} GROUP BY 1, 2, 3, 4 ORDER BY util_pct DESC LIMIT 10"
        )
        st.dataframe(util_ap, use_container_width=True, hide_index=True)

    # ------------------------------------------------------------------------
    # Incidents tab (live correlation)
    # ------------------------------------------------------------------------
    with tab_inc:
        inc_df = run_query(
            f"SELECT i.incident_id, i.opened_at, s.school_name, i.location_label, "
            f"i.category, i.priority, i.resolved_at, i.resolution_minutes "
            f"FROM {CATALOG}.moe_network_raw.raw_service_incidents i "
            f"JOIN {CATALOG}.moe_network_raw.raw_schools s ON s.school_code = i.school_code "
            f"WHERE i.opened_at >= CURRENT_TIMESTAMP() - INTERVAL 24 HOURS "
            f"ORDER BY i.opened_at DESC"
        )
        if inc_df.empty:
            st.caption("No service-desk incidents in the last 24 hours.")
        else:
            inc_df["label"] = inc_df.apply(
                lambda r: f"{r['incident_id']} · {r['school_name']} · {str(r['opened_at'])[:16]} · {r['category']} ({r['priority']})",
                axis=1,
            )
            sel = st.selectbox("Service-desk incident (last 24 h)", inc_df["label"].tolist())
            row = inc_df[inc_df["label"] == sel].iloc[0]
            st.write(
                f"**{row['category']}** at **{row['school_name']}** — {row['location_label']} · "
                f"priority {row['priority']} · resolved in {int(row['resolution_minutes'])} min"
            )

            opened = pd.to_datetime(row["opened_at"])
            resolved = pd.to_datetime(row["resolved_at"])
            lo, hi = opened - pd.Timedelta(minutes=15), resolved + pd.Timedelta(minutes=15)
            around = run_query(
                f"SELECT date_trunc('minute', t.event_ts) AS minute, "
                f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct "
                f"FROM {TELEMETRY} t WHERE t.school_name = {quote(row['school_name'])} "
                f"AND t.location_label = {quote(row['location_label'])} "
                f"AND t.event_ts BETWEEN {quote(str(lo))} AND {quote(str(hi))} "
                f"GROUP BY 1 ORDER BY 1"
            )
            if around.empty:
                st.caption("The live stream does not cover this incident's time yet — history starts when the pipeline started.")
            else:
                fig = px.line(around, x="minute", y="avg_latency_ms", markers=True,
                              title="Avg latency around the incident (ms)")
                fig.add_vline(x=opened, line_dash="dash", annotation_text="opened")
                fig.add_vline(x=resolved, line_dash="dot", annotation_text="resolved")
                st.plotly_chart(fig, use_container_width=True)
                fig = px.line(around, x="minute", y="avg_packet_loss_pct", markers=True,
                              title="Avg packet loss around the incident (%)")
                fig.add_vline(x=opened, line_dash="dash")
                fig.add_vline(x=resolved, line_dash="dot")
                st.plotly_chart(fig, use_container_width=True)

            dur = run_query(
                f"SELECT AVG(t.avg_latency_ms) AS lat, AVG(t.packet_loss_pct) AS loss "
                f"FROM {TELEMETRY} t WHERE t.school_name = {quote(row['school_name'])} "
                f"AND t.location_label = {quote(row['location_label'])} "
                f"AND t.event_ts BETWEEN {quote(str(opened))} AND {quote(str(resolved))}"
            )
            base = run_query(
                f"SELECT AVG(t.avg_latency_ms) AS lat, AVG(t.packet_loss_pct) AS loss "
                f"FROM {TELEMETRY} t WHERE {WHERE} AND t.school_name = {quote(row['school_name'])} "
                f"AND t.location_label = {quote(row['location_label'])}"
            ).iloc[0]
            m1, m2, m3, m4 = st.columns(4)
            d_lat = f"{dur.iloc[0]['lat']:.1f} ms" if len(dur) and pd.notna(dur.iloc[0]["lat"]) else "n/a"
            d_loss = f"{dur.iloc[0]['loss']:.2f}%" if len(dur) and pd.notna(dur.iloc[0]["loss"]) else "n/a"
            m1.metric("Latency during incident", d_lat)
            m2.metric("Loss during incident", d_loss)
            m3.metric("Baseline latency (window)", f"{base['lat']:.1f} ms")
            m4.metric("Baseline loss (window)", f"{base['loss']:.2f}%")

    # ------------------------------------------------------------------------
    # AP Health tab (same as v1; joins the AP inventory for ap_model)
    # ------------------------------------------------------------------------
    with tab_aps:
        degraded_df = run_query(
            f"SELECT a.ap_id, t.school_name, t.location_label, t.area_type, a.ap_model, "
            f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
            f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
            f"SUM(t.disconnect_count) AS disconnects "
            f"FROM {TELEMETRY} t JOIN {APS} a ON a.ap_id = t.ap_id "
            f"WHERE {WHERE} AND a.is_degraded = true "
            f"GROUP BY a.ap_id, t.school_name, t.location_label, t.area_type, a.ap_model "
            f"ORDER BY avg_latency_ms DESC"
        )
        st.caption(
            f"{len(degraded_df)} access point(s) flagged as degraded in the inventory."
        )
        display = degraded_df.copy()
        for col in ["avg_latency_ms", "avg_packet_loss_pct"]:
            display[col] = display[col].map(lambda v: f"{v:.2f}")
        st.dataframe(display, use_container_width=True, hide_index=True)

    # ------------------------------------------------------------------------
    # ICT & Cloud Services tab (live, extended scope): live events with
    # asset lifecycle context, device compliance, identity health and
    # support-demand correlation.
    # ------------------------------------------------------------------------
    with tab_ict:
        TLAS = f"{CATALOG}.{SCHEMA}.telemetry_live_assets"
        TEAMS = f"{CATALOG}.m365_raw.raw_m365_teams_activity"
        INTUNE = f"{CATALOG}.m365_raw.raw_m365_intune_compliance"
        ENTRA = f"{CATALOG}.m365_raw.raw_m365_entra_signins"
        GW_CLASSROOM = f"{CATALOG}.google_workspace_raw.raw_gw_classroom_usage"
        INC = f"{CATALOG}.moe_network_raw.raw_servicenow_incidents_exports"
        SCHOOL_J = f" JOIN {CATALOG}.moe_network_raw.raw_schools s ON s.school_code = u.school_code"

        st.subheader("Live quality on aging assets (Nexonius context)")
        stage_live = run_query(
            f"SELECT t.lifecycle_stage, COUNT(1) AS events, "
            f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
            f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
            f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair, "
            f"100.0 * AVG(CASE WHEN t.under_warranty THEN 1.0 ELSE 0.0 END) AS pct_warranty "
            f"FROM {TLAS} t WHERE {WHERE} GROUP BY t.lifecycle_stage ORDER BY avg_latency_ms DESC"
        )
        if stage_live.empty:
            st.caption("No live events with asset context in the window yet.")
        else:
            fig = px.bar(
                stage_live, x="lifecycle_stage", y="avg_latency_ms",
                color="pct_poor_fair",
                title="Avg live latency by asset lifecycle stage (rolling window)",
            )
            st.plotly_chart(fig, use_container_width=True)
            sl_display = stage_live.copy()
            for col in ["avg_latency_ms", "avg_packet_loss_pct", "pct_poor_fair", "pct_warranty"]:
                sl_display[col] = sl_display[col].map(lambda v: f"{v:.2f}")
            st.dataframe(sl_display, use_container_width=True, hide_index=True)
            st.caption(
                "Every live event carries its asset lifecycle context (stream-static "
                "join to the Nexonius inventory) — aging assets visibly drag quality."
            )

        warranty_kpis = run_query(
            f"SELECT COUNT(1) AS events, "
            f"100.0 * AVG(CASE WHEN t.under_warranty THEN 1.0 ELSE 0.0 END) AS pct_warranty, "
            f"AVG(CASE WHEN t.under_warranty THEN t.avg_latency_ms END) AS lat_warranty, "
            f"AVG(CASE WHEN NOT t.under_warranty THEN t.avg_latency_ms END) AS lat_oow "
            f"FROM {TLAS} t WHERE {WHERE}"
        ).iloc[0]
        w1, w2, w3 = st.columns(3)
        w1.metric("Events on in-warranty assets", f"{warranty_kpis['pct_warranty']:.1f}%")
        w2.metric("Latency — in warranty", f"{warranty_kpis['lat_warranty']:.1f} ms")
        w3.metric("Latency — out of warranty", f"{warranty_kpis['lat_oow']:.1f} ms")

        st.subheader("Device compliance & identity health (latest day)")
        ci_left, ci_right = st.columns(2)
        with ci_left:
            comp_school = run_query(
                f"SELECT s.school_name, "
                f"100.0 * AVG(CASE WHEN u.compliance_state = 'compliant' THEN 1.0 ELSE 0.0 END) AS pct_compliant "
                f"FROM {INTUNE} u{SCHOOL_J} "
                f"WHERE u.date = (SELECT MAX(date) FROM {INTUNE}) "
                f"GROUP BY s.school_name ORDER BY pct_compliant"
            )
            fig = px.bar(comp_school, x="school_name", y="pct_compliant",
                         title="Device compliance by school (latest snapshot, %)")
            fig.update_xaxes(tickangle=-30)
            st.plotly_chart(fig, use_container_width=True)
        with ci_right:
            entra_school = run_query(
                f"SELECT s.school_name, "
                f"100.0 * SUM(u.failed_signins) / NULLIF(SUM(u.successful_signins + u.failed_signins), 0) AS pct_fail "
                f"FROM {ENTRA} u{SCHOOL_J} "
                f"WHERE u.date >= (SELECT MAX(date) - INTERVAL 6 DAY FROM {ENTRA}) "
                f"GROUP BY s.school_name ORDER BY pct_fail DESC"
            )
            fig = px.bar(entra_school, x="school_name", y="pct_fail",
                         title="Failed sign-in rate by school (last 7 days, %)")
            fig.update_xaxes(tickangle=-30)
            st.plotly_chart(fig, use_container_width=True)

        st.subheader("Support demand vs platform usage (last 14 days)")
        try:
            demand = run_query(
                f"SELECT s.school_name, COUNT(1) AS incidents, "
                f"AVG(g.active_classes) AS avg_daily_classes, AVG(g.active_students) AS avg_daily_students "
                f"FROM {INC} i "
                f"JOIN {CATALOG}.moe_network_raw.raw_schools s ON s.school_code = i.school_code "
                f"JOIN {GW_CLASSROOM} g ON g.school_code = i.school_code "
                f"  AND g.date BETWEEN TO_DATE(i.opened_at) - INTERVAL 14 DAY AND TO_DATE(i.opened_at) "
                f"WHERE i.opened_at >= CURRENT_TIMESTAMP() - INTERVAL 14 DAY "
                f"GROUP BY s.school_name ORDER BY incidents DESC"
            )
            if demand.empty:
                st.caption("No incidents in the last 14 days to correlate.")
            else:
                ci1, ci2 = st.columns(2)
                with ci1:
                    fig = px.scatter(demand, x="avg_daily_students", y="incidents",
                                     hover_name="school_name", size="avg_daily_classes",
                                     title="Incidents vs Classroom usage per school (14 days)")
                    st.plotly_chart(fig, use_container_width=True)
                with ci2:
                    trend = run_query(
                        f"SELECT TO_DATE(i.opened_at) AS day, COUNT(1) AS incidents "
                        f"FROM {INC} i WHERE i.opened_at >= CURRENT_TIMESTAMP() - INTERVAL 14 DAY "
                        f"GROUP BY 1 ORDER BY 1"
                    )
                    fig = px.bar(trend, x="day", y="incidents", title="Incidents per day (14 days)")
                    st.plotly_chart(fig, use_container_width=True)
                st.caption(
                    "Cross-platform join: ServiceNow support demand vs Google Workspace "
                    "classroom usage — spot schools where weak service drives tickets."
                )
        except Exception as exc:  # noqa: BLE001
            st.caption(f"ServiceNow incident exports not ingested yet: {exc}")

except Exception as exc:  # noqa: BLE001
    st.error(f"Query failed: {exc}")
