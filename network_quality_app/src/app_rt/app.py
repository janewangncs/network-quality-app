"""MOE Network Quality Explorer v2 — real-time.

Streamlit app with auto-refresh over the `telemetry_live` streaming table,
continuously populated by the network_quality_rt pipeline. Shows rolling
windows of live network quality across MOE schools and classrooms.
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

POOR_FAIR = "SUM(CASE WHEN network_quality IN ('poor', 'fair') THEN 1 ELSE 0 END)"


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


# -----------------------------------------------------------------------------
# Sidebar filters
# -----------------------------------------------------------------------------
with st.sidebar:
    st.header("Live filters")
    schools_df = run_query(f"SELECT DISTINCT school_name FROM {TELEMETRY} ORDER BY 1")
    schools = st.multiselect(
        "School", schools_df["school_name"].tolist(), placeholder="All schools"
    )
    window_min = st.select_slider(
        "Window (minutes)", options=[5, 15, 30, 60], value=15
    )
    st.caption(f"Auto-refreshes every {REFRESH_SECONDS}s from the live stream.")

WHERE = f"event_ts >= CURRENT_TIMESTAMP() - INTERVAL {window_min} MINUTES"
if schools:
    WHERE += f" AND school_name IN {in_list(schools)}"

# -----------------------------------------------------------------------------
# Header + liveness
# -----------------------------------------------------------------------------
st.title("📡 MOE Network Quality — Live")
st.caption(
    "Real-time network quality from the streaming pipeline "
    "(synthetic telemetry over the MOE school/AP universe)."
)

try:
    liveness = run_query(
        f"SELECT MAX(event_ts) AS last_event, COUNT(1) AS events_in_window "
        f"FROM {TELEMETRY} WHERE {WHERE}"
    ).iloc[0]
    last_event = str(liveness["last_event"] or "—")
    st.success(f"🟢 Live — last event received **{last_event}** · "
               f"{int(liveness['events_in_window'])} events in the last {window_min} min")

    kpis = run_query(
        f"SELECT AVG(avg_latency_ms) AS avg_latency_ms, "
        f"AVG(packet_loss_pct) AS avg_packet_loss_pct, "
        f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair, "
        f"COUNT(1) / {window_min}.0 AS events_per_min "
        f"FROM {TELEMETRY} WHERE {WHERE}"
    ).iloc[0]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Avg latency (ms)", f"{kpis['avg_latency_ms']:.1f}")
    c2.metric("Avg packet loss", f"{kpis['avg_packet_loss_pct']:.2f}%")
    c3.metric("Poor / fair samples", f"{kpis['pct_poor_fair']:.1f}%")
    c4.metric("Events / min", f"{kpis['events_per_min']:.1f}")

    tab_trend, tab_schools, tab_feed = st.tabs(["Live trend", "Schools & APs", "Event feed"])

    # ------------------------------------------------------------------
    # Live trend: per-minute latency over the window
    # ------------------------------------------------------------------
    with tab_trend:
        trend_df = run_query(
            f"SELECT date_trunc('minute', event_ts) AS minute, "
            f"AVG(avg_latency_ms) AS avg_latency_ms, "
            f"AVG(packet_loss_pct) AS avg_packet_loss_pct "
            f"FROM {TELEMETRY} WHERE {WHERE} "
            f"GROUP BY 1 ORDER BY 1"
        )
        fig = px.line(
            trend_df,
            x="minute",
            y="avg_latency_ms",
            markers=True,
            title=f"Avg latency per minute — last {window_min} min (ms)",
        )
        st.plotly_chart(fig, use_container_width=True)
        fig = px.line(
            trend_df,
            x="minute",
            y="avg_packet_loss_pct",
            markers=True,
            title=f"Avg packet loss per minute — last {window_min} min (%)",
        )
        st.plotly_chart(fig, use_container_width=True)

    # ------------------------------------------------------------------
    # Schools & APs: current leaders/laggards in the window
    # ------------------------------------------------------------------
    with tab_schools:
        left, right = st.columns(2)
        with left:
            school_df = run_query(
                f"SELECT school_name, cluster_zone, AVG(avg_latency_ms) AS avg_latency_ms "
                f"FROM {TELEMETRY} WHERE {WHERE} "
                f"GROUP BY 1, 2 ORDER BY avg_latency_ms DESC"
            )
            fig = px.bar(
                school_df,
                x="school_name",
                y="avg_latency_ms",
                color="cluster_zone",
                title=f"Avg latency by school — last {window_min} min (ms)",
            )
            fig.update_xaxes(tickangle=-30)
            st.plotly_chart(fig, use_container_width=True)
        with right:
            worst_df = run_query(
                f"SELECT ap_id, school_name, location_label, area_type, "
                f"COUNT(1) AS samples, AVG(avg_latency_ms) AS avg_latency_ms, "
                f"AVG(packet_loss_pct) AS avg_packet_loss_pct "
                f"FROM {TELEMETRY} WHERE {WHERE} "
                f"GROUP BY 1, 2, 3, 4 ORDER BY avg_packet_loss_pct DESC, avg_latency_ms DESC "
                f"LIMIT 10"
            )
            st.dataframe(worst_df, use_container_width=True)

    # ------------------------------------------------------------------
    # Event feed: the newest raw events
    # ------------------------------------------------------------------
    with tab_feed:
        feed_df = run_query(
            f"SELECT telemetry_timestamp, school_name, location_label, area_type, "
            f"avg_latency_ms, jitter_ms, packet_loss_pct, network_quality, connected_clients "
            f"FROM {TELEMETRY} WHERE {WHERE} ORDER BY event_ts DESC LIMIT 20"
        )
        st.dataframe(feed_df, use_container_width=True)

except Exception as e:
    st.error(f"Query failed: {e}")
