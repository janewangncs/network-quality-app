"""MOE Network Quality Explorer v2 — real-time.

Same interface as v1 (sidebar filters and Overview / Classrooms / AP Health
tabs) over the live `telemetry_live` streaming table, auto-refreshing every
15 seconds over a rolling time window.
"""

import os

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
    window_min = st.select_slider(
        "Live window (minutes)", options=[5, 15, 30, 60], value=15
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

    tab_overview, tab_classrooms, tab_aps = st.tabs(["Overview", "Classrooms", "AP Health"])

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

except Exception as exc:  # noqa: BLE001
    st.error(f"Query failed: {exc}")
