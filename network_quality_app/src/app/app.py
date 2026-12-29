"""MOE Network Quality Explorer.

Interactive Streamlit app served by Databricks Apps, exploring
school-hours network quality across MOE schools and classrooms from the
`workspace.moe_network_raw` telemetry tables.
"""

import os
from urllib.parse import urlencode

import pandas as pd
import plotly.express as px
import streamlit as st
from databricks.sdk import WorkspaceClient

st.set_page_config(page_title="MOE Network Quality", page_icon="🏫", layout="wide")

WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID", "")
CATALOG = os.environ.get("DATABRICKS_CATALOG", "workspace")
SCHEMA = os.environ.get("DATABRICKS_SCHEMA", "moe_network_raw")

TELEMETRY = f"{CATALOG}.{SCHEMA}.raw_network_telemetry"
SCHOOLS = f"{CATALOG}.{SCHEMA}.raw_schools"
SITES = f"{CATALOG}.{SCHEMA}.raw_network_sites"
APS = f"{CATALOG}.{SCHEMA}.raw_network_access_points"

JOIN = (
    f"FROM {TELEMETRY} t "
    f"JOIN {SCHOOLS} s ON s.school_code = t.school_code "
    f"JOIN {SITES} st ON st.site_id = t.site_id "
    f"JOIN {APS} a ON a.ap_id = t.ap_id"
)

POOR_FAIR = "SUM(CASE WHEN t.network_quality IN ('poor', 'fair') THEN 1 ELSE 0 END)"


@st.cache_resource
def get_client() -> WorkspaceClient:
    return WorkspaceClient()


@st.cache_data(ttl=300)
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


def build_where(schools, zones, areas, date_from, date_to) -> str:
    conds = ["t.is_school_day = true"]
    if schools:
        conds.append(f"s.school_name IN {in_list(schools)}")
    if zones:
        conds.append(f"s.cluster_zone IN {in_list(zones)}")
    if areas:
        conds.append(f"t.area_type IN {in_list(areas)}")
    if date_from:
        conds.append(f"t.date >= {quote(date_from)}")
    if date_to:
        conds.append(f"t.date <= {quote(date_to)}")
    return " AND ".join(conds)


# -----------------------------------------------------------------------------
# Sidebar filters
# -----------------------------------------------------------------------------
with st.sidebar:
    st.header("Filters")
    options = run_query(
        f"SELECT DISTINCT s.school_name, s.cluster_zone, t.area_type "
        f"{JOIN} WHERE t.is_school_day = true ORDER BY 1, 2, 3"
    )
    bounds = run_query(
        f"SELECT MIN(t.date) AS dmin, MAX(t.date) AS dmax "
        f"{JOIN} WHERE t.is_school_day = true"
    ).iloc[0]

    schools = st.multiselect(
        "School", sorted(options["school_name"].unique()), placeholder="All schools"
    )
    zones = st.multiselect(
        "Zone", sorted(options["cluster_zone"].unique()), placeholder="All zones"
    )
    areas = st.multiselect(
        "Area type", sorted(options["area_type"].unique()), placeholder="All area types"
    )
    dmin = pd.to_datetime(bounds["dmin"]).date()
    dmax = pd.to_datetime(bounds["dmax"]).date()
    dates = st.date_input("Date range", (dmin, dmax), dmin, dmax)
    date_from = dates[0] if dates else None
    date_to = dates[1] if len(dates) == 2 else None

    st.caption("Telemetry covers school hours (weekdays 07:00–17:00) only.")

WHERE = build_where(schools, zones, areas, date_from, date_to)

# -----------------------------------------------------------------------------
# Header + KPIs
# -----------------------------------------------------------------------------
st.title("🏫 MOE Network Quality Explorer")
st.caption(
    "Interactive school-hours network quality by school and classroom "
    "(synthetic MOE network telemetry)."
)

try:
    coverage = run_query(
        f"SELECT COUNT(1) AS samples, MIN(t.date) AS dmin, MAX(t.date) AS dmax "
        f"{JOIN} WHERE {WHERE}"
    ).iloc[0]
    st.success(
        f"📊 Batch data — {int(coverage['samples']):,} samples "
        f"({coverage['dmin']} → {coverage['dmax']}) in the current selection"
    )

    kpis = run_query(
        f"SELECT AVG(t.avg_latency_ms) AS avg_latency_ms, "
        f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
        f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair, "
        f"COUNT(DISTINCT CASE WHEN a.is_degraded THEN a.ap_id END) AS degraded_aps "
        f"{JOIN} WHERE {WHERE}"
    ).iloc[0]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Avg latency (ms)", f"{kpis['avg_latency_ms']:.1f}")
    c2.metric("Avg packet loss", f"{kpis['avg_packet_loss_pct']:.2f}%")
    c3.metric("Poor / fair samples", f"{kpis['pct_poor_fair']:.1f}%")
    c4.metric("Degraded APs", int(kpis["degraded_aps"]))

    tab_overview, tab_classrooms, tab_aps = st.tabs(["Overview", "Classrooms", "AP Health"])

    # ------------------------------------------------------------------------
    # Overview tab
    # ------------------------------------------------------------------------
    with tab_overview:
        left, right = st.columns([3, 2])

        with left:
            school_df = run_query(
                f"SELECT s.school_name, s.cluster_zone, AVG(t.avg_latency_ms) AS avg_latency_ms "
                f"{JOIN} WHERE {WHERE} "
                f"GROUP BY s.school_name, s.cluster_zone ORDER BY avg_latency_ms DESC"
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
                f"{JOIN} WHERE {WHERE} GROUP BY t.network_quality"
            )
            fig = px.pie(
                quality_df,
                names="network_quality",
                values="samples",
                title="Network quality mix",
                hole=0.4,
            )
            st.plotly_chart(fig, use_container_width=True)

        hour_df = run_query(
            f"SELECT t.hour_of_day, AVG(t.avg_latency_ms) AS avg_latency_ms "
            f"{JOIN} WHERE {WHERE} GROUP BY t.hour_of_day ORDER BY t.hour_of_day"
        )
        fig = px.line(
            hour_df,
            x="hour_of_day",
            y="avg_latency_ms",
            markers=True,
            title="Avg latency by hour of day (ms)",
        )
        st.plotly_chart(fig, use_container_width=True)

        col_a, col_b = st.columns(2)
        with col_a:
            area_df = run_query(
                f"SELECT t.area_type, AVG(t.avg_latency_ms) AS avg_latency_ms "
                f"{JOIN} WHERE {WHERE} GROUP BY t.area_type ORDER BY avg_latency_ms DESC"
            )
            fig = px.bar(area_df, x="area_type", y="avg_latency_ms", title="Avg latency by area type (ms)")
            fig.update_xaxes(tickangle=-20)
            st.plotly_chart(fig, use_container_width=True)
        with col_b:
            loss_df = run_query(
                f"SELECT t.area_type, AVG(t.packet_loss_pct) AS avg_packet_loss_pct "
                f"{JOIN} WHERE {WHERE} GROUP BY t.area_type ORDER BY avg_packet_loss_pct DESC"
            )
            fig = px.bar(loss_df, x="area_type", y="avg_packet_loss_pct", title="Avg packet loss by area type (%)")
            fig.update_xaxes(tickangle=-20)
            st.plotly_chart(fig, use_container_width=True)

    # ------------------------------------------------------------------------
    # Classrooms tab
    # ------------------------------------------------------------------------
    with tab_classrooms:
        top_n = st.slider("Show top N worst classrooms by packet loss", 5, 50, 10)
        classroom_df = run_query(
            f"SELECT s.school_name, st.location_label, t.area_type, "
            f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
            f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
            f"AVG(t.avg_signal_strength_dbm) AS avg_signal_dbm, "
            f"SUM(t.disconnect_count) AS disconnects, "
            f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair "
            f"{JOIN} WHERE {WHERE} "
            f"GROUP BY s.school_name, st.site_id, st.location_label, t.area_type "
            f"ORDER BY avg_packet_loss_pct DESC LIMIT {top_n}"
        )
        display = classroom_df.copy()
        for col in ["avg_latency_ms", "avg_packet_loss_pct", "avg_signal_dbm", "pct_poor_fair"]:
            display[col] = display[col].map(lambda v: f"{v:.2f}")
        st.dataframe(display, use_container_width=True, hide_index=True)
        st.caption("Worst classrooms by average packet loss over the selected filters.")

        # --------------------------------------------------------------------
        # Per-classroom drill-down (batch, same UX as v2)
        # --------------------------------------------------------------------
        st.divider()
        st.subheader("Drill down: a specific classroom or space")

        school_list = run_query(
            f"SELECT DISTINCT s.school_name {JOIN} WHERE {WHERE} ORDER BY 1"
        )["school_name"].tolist()
        if not school_list:
            st.caption("No samples in the current selection — relax the filters or date range.")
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
                st.query_params.update(school=dd_school)
                loc_df = run_query(
                    f"SELECT DISTINCT t.location_label, t.area_type "
                    f"{JOIN} WHERE {WHERE} AND s.school_name = {quote(dd_school)} "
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
                st.query_params.update(space=dd_loc)

                try:
                    base_url = st.context.url.split("?")[0]
                except Exception:
                    base_url = ""
                if base_url:
                    share_url = base_url + "?" + urlencode(
                        {"school": dd_school, "space": dd_loc}
                    )
                    st.code(share_url, language=None)
                st.caption(
                    "🔗 Shareable — this link opens straight to the selected "
                    "school and classroom."
                )
                DD_WHERE = (
                    f"{WHERE} AND s.school_name = {quote(dd_school)} "
                    f"AND t.location_label = {quote(dd_loc)}"
                )

                d_kpis = run_query(
                    f"SELECT AVG(t.avg_latency_ms) AS avg_latency_ms, "
                    f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                    f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair, "
                    f"AVG(t.connected_clients) AS avg_clients, "
                    f"SUM(t.disconnect_count) AS disconnects, "
                    f"COUNT(DISTINCT t.ap_id) AS aps "
                    f"{JOIN} WHERE {DD_WHERE}"
                ).iloc[0]

                r1, r2 = st.columns(3), st.columns(3)
                r1[0].metric("Avg latency (ms)", f"{d_kpis['avg_latency_ms']:.1f}")
                r1[1].metric("Avg packet loss", f"{d_kpis['avg_packet_loss_pct']:.2f}%")
                r1[2].metric("Poor / fair samples", f"{d_kpis['pct_poor_fair']:.1f}%")
                r2[0].metric("Avg connected clients", f"{d_kpis['avg_clients']:.1f}")
                r2[1].metric("Disconnects (selected)", int(d_kpis["disconnects"]))
                r2[2].metric("APs seen", int(d_kpis["aps"]))

                d_trend = run_query(
                    f"SELECT t.date, t.hour_of_day, "
                    f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                    f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                    f"AVG(t.jitter_ms) AS avg_jitter_ms, "
                    f"AVG(t.connected_clients) AS avg_clients "
                    f"{JOIN} WHERE {DD_WHERE} GROUP BY 1, 2 ORDER BY 1, 2"
                )
                d_trend["hour_start"] = (
                    d_trend["date"].astype(str)
                    + " "
                    + d_trend["hour_of_day"].astype(int).map("{:02d}:00".format)
                )
                tr_left, tr_right = st.columns(2)
                with tr_left:
                    fig = px.line(
                        d_trend, x="hour_start", y="avg_latency_ms", markers=True,
                        title="Avg latency by hour (ms)",
                    )
                    st.plotly_chart(fig, use_container_width=True)
                with tr_right:
                    fig = px.line(
                        d_trend, x="hour_start", y="avg_packet_loss_pct", markers=True,
                        title="Avg packet loss by hour (%)",
                    )
                    st.plotly_chart(fig, use_container_width=True)
                fig = px.line(
                    d_trend, x="hour_start", y="avg_clients", markers=True,
                    title="Avg connected clients by hour",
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
                        f"{JOIN} WHERE {DD_WHERE} GROUP BY 1, 2, 3 ORDER BY avg_latency_ms DESC"
                    )
                    st.dataframe(d_aps, use_container_width=True, hide_index=True)
                with ap_right:
                    st.markdown("**Latest events in this space**")
                    d_feed = run_query(
                        f"SELECT t.telemetry_timestamp, t.ap_id, t.avg_latency_ms, "
                        f"t.jitter_ms, t.packet_loss_pct, t.network_quality, t.connected_clients "
                        f"{JOIN} WHERE {DD_WHERE} "
                        f"ORDER BY t.telemetry_timestamp DESC LIMIT 10"
                    )
                    st.dataframe(d_feed, use_container_width=True, hide_index=True)

    # ------------------------------------------------------------------------
    # AP Health tab
    # ------------------------------------------------------------------------
    with tab_aps:
        degraded_df = run_query(
            f"SELECT a.ap_id, s.school_name, st.location_label, t.area_type, a.ap_model, "
            f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
            f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
            f"SUM(t.disconnect_count) AS disconnects "
            f"{JOIN} WHERE {WHERE} AND a.is_degraded = true "
            f"GROUP BY a.ap_id, s.school_name, st.location_label, t.area_type, a.ap_model "
            f"ORDER BY avg_latency_ms DESC"
        )
        st.caption(
            f"{len(degraded_df)} access point(s) flagged as degraded in the inventory."
        )
        display = degraded_df.copy()
        for col in ["avg_latency_ms", "avg_packet_loss_pct"]:
            display[col] = display[col].map(lambda v: f"{v:.2f}")
        st.dataframe(display, use_container_width=True, hide_index=True)

except Exception as exc:  # noqa: BLE001
    st.error(f"Query failed: {exc}")
