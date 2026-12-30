"""MOE Network Quality — from network signals to action (batch).

Operational story app following the MOE data-story flow:
Are services at risk? → Where is the issue? → Which services may be
affected? → What changed at the same time? → Where do we act first? →
Did the action help?

Served by Databricks Apps over school-hours batch telemetry in
`workspace.moe_network_raw`, with ServiceNow incidents, aggregate
platform usage and asset context.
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
INCIDENTS = f"{CATALOG}.{SCHEMA}.raw_service_incidents"
TEAMS = f"{CATALOG}.m365_raw.raw_m365_teams_activity"
GW_CLASSROOM = f"{CATALOG}.google_workspace_raw.raw_gw_classroom_usage"
ASSETS = f"{CATALOG}.nexonius_raw.raw_assets"
GEO = f"{CATALOG}.{SCHEMA}.school_geo"

JOIN = (
    f"FROM {TELEMETRY} t "
    f"JOIN {SCHOOLS} s ON s.school_code = t.school_code "
    f"JOIN {SITES} st ON st.site_id = t.site_id "
    f"JOIN {APS} a ON a.ap_id = t.ap_id"
)

POOR_FAIR = "SUM(CASE WHEN t.network_quality IN ('poor', 'fair') THEN 1 ELSE 0 END)"
REACHABLE = "CASE WHEN t.disconnect_count = 0 AND t.dns_failure_count = 0 THEN 1 ELSE 0 END"
INC_JOIN = f"FROM {INCIDENTS} i JOIN {SCHOOLS} s ON s.school_code = i.school_code"
PRIORITY_PTS = "SUM(CASE i.priority WHEN 'P1' THEN 3 WHEN 'P2' THEN 2 ELSE 1 END)"

# Story thresholds: share of school-hours samples rated poor/fair that marks
# a site as needing review or watch, plus per-space scope threshold.
REVIEW_PCT = 50.0
WATCH_PCT = 46.0
SPACE_PCT = 60.0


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


def build_inc_where(schools, zones, date_from, date_to) -> str:
    conds = []
    if schools:
        conds.append(f"s.school_name IN {in_list(schools)}")
    if zones:
        conds.append(f"s.cluster_zone IN {in_list(zones)}")
    if date_from:
        conds.append(f"TO_DATE(i.opened_at) >= {quote(date_from)}")
    if date_to:
        conds.append(f"TO_DATE(i.opened_at) <= {quote(date_to)}")
    return (" WHERE " + " AND ".join(conds)) if conds else ""


def sanitize_map_traces(fig):
    """Replace array-valued map-trace properties with plain Python lists.

    Some plotly/streamlit combinations leave narwhals Series objects in
    px map traces; st.plotly_chart then rejects the figure with
    "Invalid value of type 'narwhals.stable.v1.Series'" (e.g. for
    scattermap.marker.size). Plain lists pass every renderer untouched.
    """
    import numbers

    def as_list(value, convert=None):
        if value is None or isinstance(value, (str, numbers.Number)):
            return None  # scalar or absent — nothing to sanitise
        if convert:
            return [convert(v) for v in value]
        return [v for v in value]

    for trace in fig.data:
        lat = as_list(trace.lat, float)
        if lat is not None:
            trace.lat = lat
        lon = as_list(trace.lon, float)
        if lon is not None:
            trace.lon = lon
        text = as_list(trace.text, str)
        if text is not None:
            trace.text = text
        customdata = as_list(trace.customdata)
        if customdata is not None:
            trace.customdata = [[v for v in row] for row in customdata]
        size = as_list(trace.marker.size, float)
        if size is not None:
            trace.marker.size = size
    return fig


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


def assumptions(points: list[str]) -> None:
    """Collapsible note listing the assumptions behind a story step."""
    with st.expander("ℹ️ Assumptions behind these numbers"):
        for p in points:
            st.markdown(f"- {p}")


# -----------------------------------------------------------------------------
# Sidebar filters (scope the whole story)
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
INC_WHERE = build_inc_where(schools, zones, date_from, date_to)

# -----------------------------------------------------------------------------
# Header + data-freshness banner
# -----------------------------------------------------------------------------
st.title("🏫 MOE Network Quality — From Signals to Action")
st.caption(
    "Operational story: What is happening? → Where? → Which services may be "
    "affected? → What should we investigate? → Where do we act first? "
    "(synthetic MOE network telemetry)"
)

try:
    fresh_tel = run_query(
        f"SELECT MAX(date) AS dmax FROM {TELEMETRY} WHERE is_school_day = true"
    ).iloc[0]["dmax"]
    fresh_inc = run_query(
        f"SELECT MAX(opened_at) AS last_open FROM {INCIDENTS}"
    ).iloc[0]["last_open"]
    fresh_use = run_query(
        f"SELECT MAX(date) AS dmax FROM {GW_CLASSROOM}"
    ).iloc[0]["dmax"]
    st.info(
        f"🕰️ Data freshness — telemetry (current): **{fresh_tel}** · "
        f"incidents: **{str(fresh_inc)[:16]}** · "
        f"platform usage (delayed daily aggregate): **{fresh_use}**"
    )

    # ---------------------------------------------------------------------
    # Story dataset: one row per school with telemetry, incident and scope
    # factors (feeds Steps 1, 2 and 5).
    # ---------------------------------------------------------------------
    school_df = run_query(
        f"SELECT s.school_name, s.cluster_zone, s.it_admin, "
        f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
        f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
        f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair, "
        f"COUNT(DISTINCT CASE WHEN a.is_degraded THEN a.ap_id END) AS degraded_aps, "
        f"AVG(t.connected_clients) AS avg_clients, "
        f"COUNT(1) AS samples, MAX(t.date) AS last_update "
        f"{JOIN} WHERE {WHERE} "
        f"GROUP BY s.school_name, s.cluster_zone, s.it_admin"
    )
    inc_df = run_query(
        f"SELECT i.incident_id, i.opened_at, i.resolved_at, i.resolution_minutes, "
        f"i.category, i.priority, i.location_label, s.school_name, s.cluster_zone, s.it_admin "
        f"{INC_JOIN}{INC_WHERE} ORDER BY i.opened_at DESC"
    )
    inc_by_school = run_query(
        f"SELECT s.school_name, COUNT(1) AS incidents, {PRIORITY_PTS} AS impact_pts "
        f"{INC_JOIN}{INC_WHERE} GROUP BY s.school_name"
    )
    scope_df = run_query(
        f"SELECT school_name, COUNT(1) AS affected_spaces FROM ( "
        f"SELECT s.school_name AS school_name, 100.0 * {POOR_FAIR} / COUNT(1) AS pct "
        f"{JOIN} WHERE {WHERE} "
        f"GROUP BY s.school_name, st.site_id, st.location_label "
        f") WHERE pct >= {SPACE_PCT} GROUP BY school_name"
    )
    geo_df = run_query(
        f"SELECT s.school_name, CAST(g.lat AS DOUBLE) AS lat, "
        f"CAST(g.lon AS DOUBLE) AS lon "
        f"FROM {SCHOOLS} s JOIN {GEO} g ON g.school_code = s.school_code"
    )
    if not school_df.empty:
        school_df = school_df.merge(inc_by_school, on="school_name", how="left")
        school_df = school_df.merge(scope_df, on="school_name", how="left")
        school_df = school_df.merge(geo_df, on="school_name", how="left")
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

    tab1, tab2, tab3, tab4, tab5, tab6, tab7 = st.tabs(
        [
            "1 · Overview",
            "🗺️ Geography",
            "2 · Location",
            "3 · Service impact",
            "4 · Investigation",
            "5 · Priority",
            "6 · Outcome",
        ]
    )

    if school_df.empty:
        st.warning("No telemetry in the current selection — relax the filters or date range.")
    else:

        # --------------------------------------------------------------------
        # Step 1 · Overview — Are services at risk?
        # --------------------------------------------------------------------
        with tab1:
            st.subheader("Step 1 · Overview — Are services at risk?")
            review = school_df[school_df["status"] == "🔴 Review now"]
            watch = school_df[school_df["status"] == "🟠 Watch"]
            k1, k2, k3, k4 = st.columns(4)
            k1.metric("Sites needing review now", len(review))
            k2.metric("Sites on watch", len(watch))
            k3.metric("Network incidents (period)", int(school_df["incidents"].sum()))
            k4.metric(
                "Sites with degraded telemetry",
                int((school_df["pct_poor_fair"] >= REVIEW_PCT).sum()),
            )
            st.caption(
                "Decide which sites need review now — status combines degraded "
                "school-hours telemetry, degraded APs and reported incidents."
            )
            assumptions(
                [
                    f"Status is derived, not measured — 🔴 Review now assumes "
                    f"poor/fair ≥ {REVIEW_PCT:.0f}% of school-hours samples or "
                    f"≥ 3 degraded APs, or any incident with poor/fair ≥ "
                    f"{WATCH_PCT:.0f}%; 🟠 Watch assumes poor/fair ≥ "
                    f"{WATCH_PCT:.0f}%, ≥ 2 degraded APs or any incident.",
                    "Quality ratings (poor / fair) come from latency and loss "
                    "thresholds applied upstream — not recomputed in this app.",
                    "Only school-hours samples on school days (weekdays "
                    "07:00–17:00) count; nights, weekends and holidays are "
                    "excluded by design.",
                ]
            )

            left, right = st.columns([3, 2])
            with left:
                fig = px.bar(
                    school_df.sort_values("pct_poor_fair", ascending=False),
                    x="school_name",
                    y="pct_poor_fair",
                    color="status",
                    title="Poor / fair school-hours samples by site (%)",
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

        # --------------------------------------------------------------------
        # Geography — map view of Step 2 (where is the issue?)
        # --------------------------------------------------------------------
        with tab2:
            st.subheader("🗺️ Geography — Where are the problem areas?")
            st.caption(
                "School-hours network quality by school on a Singapore map — the "
                "map view of Step 2. Bubble colour shows the selected metric's "
                "status, bubble size the severity; the zone strip below ranks "
                "zones so the worst geographic cluster stands out."
            )
            metric = st.radio(
                "Map metric",
                ["Poor-fair %", "Avg latency", "Incidents (period)"],
                horizontal=True,
                key="geo-metric",
            )
            assumptions(
                [
                    "School coordinates come from the school_geo lookup — "
                    "region-plausible synthetic positions, not surveyed addresses.",
                    "Poor-fair % uses the batch thresholds from Step 1 "
                    f"(Review ≥ {REVIEW_PCT:.0f}%, Watch ≥ {WATCH_PCT:.0f}%).",
                    "Latency status uses ≥ 40 ms (Watch) and ≥ 60 ms (Review); "
                    "incidents are those opened in the selected period.",
                    "The zone strip aggregates only schools in the current "
                    "selection (sidebar filters and date range).",
                ]
            )

            mapped = school_df[school_df["lat"].notna()].copy()
            if mapped.empty:
                st.caption("No mapped schools in the current selection.")
            else:
                if metric == "Poor-fair %":
                    mapped["map_status"] = mapped["pct_poor_fair"].map(
                        lambda v: "🔴 Review" if v >= REVIEW_PCT
                        else ("🟠 Watch" if v >= WATCH_PCT else "🟢 OK")
                    )
                    mapped["severity"] = mapped["pct_poor_fair"].clip(lower=1.0)
                elif metric == "Avg latency":
                    mapped["map_status"] = mapped["avg_latency_ms"].map(
                        lambda v: "🔴 Review" if v >= 60
                        else ("🟠 Watch" if v >= 40 else "🟢 OK")
                    )
                    mapped["severity"] = mapped["avg_latency_ms"].clip(lower=5.0)
                else:
                    mapped["map_status"] = mapped["incidents"].map(
                        lambda v: "🔴 Review" if v >= 3
                        else ("🟠 Watch" if v >= 1 else "🟢 OK")
                    )
                    mapped["severity"] = mapped["incidents"] + 1.0

                map_kwargs = dict(
                    lat="lat",
                    lon="lon",
                    color="map_status",
                    size="severity",
                    size_max=26,
                    zoom=10.5,
                    center={"lat": 1.33, "lon": 103.85},
                    hover_name="school_name",
                    hover_data={
                        "lat": False,
                        "lon": False,
                        "severity": False,
                        "map_status": False,
                        "cluster_zone": True,
                        "avg_latency_ms": ":.1f",
                        "avg_packet_loss_pct": ":.2f",
                        "pct_poor_fair": ":.1f",
                        "degraded_aps": True,
                        "incidents": True,
                    },
                    category_orders={"map_status": ["🔴 Review", "🟠 Watch", "🟢 OK"]},
                    color_discrete_map={
                        "🔴 Review": "#d62728",
                        "🟠 Watch": "#ff9f1c",
                        "🟢 OK": "#2ca02c",
                    },
                    title=(
                        f"School-hours network quality by school — {metric} "
                        f"(selected period)"
                    ),
                )
                if hasattr(px, "scatter_map"):  # plotly ≥ 5.24
                    fig = px.scatter_map(
                        mapped, map_style="open-street-map", **map_kwargs
                    )
                else:
                    fig = px.scatter_mapbox(
                        mapped, mapbox_style="open-street-map", **map_kwargs
                    )
                # Some plotly/streamlit combinations leave narwhals Series
                # objects in map traces, which st.plotly_chart rejects —
                # replace every array property with a plain Python list.
                fig = sanitize_map_traces(fig)
                st.plotly_chart(fig, use_container_width=True)

                zone_df = (
                    mapped.groupby("cluster_zone")
                    .agg(
                        schools=("school_name", "nunique"),
                        avg_latency_ms=("avg_latency_ms", "mean"),
                        avg_packet_loss_pct=("avg_packet_loss_pct", "mean"),
                        pct_poor_fair=("pct_poor_fair", "mean"),
                        degraded_aps=("degraded_aps", "sum"),
                        incidents=("incidents", "sum"),
                    )
                    .reset_index()
                    .sort_values("pct_poor_fair", ascending=False)
                )
                st.markdown(
                    "**Zone summary — worst zone first (over the current selection)**"
                )
                zcols = st.columns(len(zone_df))
                for zcol, (_, z) in zip(zcols, zone_df.iterrows()):
                    with zcol:
                        st.metric(
                            z["cluster_zone"],
                            f"{z['pct_poor_fair']:.0f}% poor/fair",
                            delta=int(z["incidents"]),
                            delta_color="inverse",
                        )
                        st.caption(
                            f"{int(z['schools'])} school(s) · "
                            f"{z['avg_latency_ms']:.1f} ms · "
                            f"{int(z['degraded_aps'])} degraded APs · "
                            "delta = incidents in period"
                        )
                st.dataframe(zone_df, use_container_width=True, hide_index=True)

        # --------------------------------------------------------------------
        # Step 2 · Location — Where is the issue?
        # --------------------------------------------------------------------
        with tab3:
            st.subheader("Step 2 · Location — Where is the issue?")
            st.caption(
                "Assign investigation to the appropriate network team — select a site "
                "to see its status, trend, spaces and data freshness."
            )
            assumptions(
                [
                    f"Status uses the same thresholds as Step 1 (Review ≥ "
                    f"{REVIEW_PCT:.0f}% poor/fair, Watch ≥ {WATCH_PCT:.0f}%).",
                    f"A space counts as affected when its poor/fair share "
                    f"reaches {SPACE_PCT:.0f}% — spaces just below the threshold "
                    "are not flagged.",
                    "Hourly trends average school-hours samples only; hours "
                    "with few samples can dominate the line.",
                ]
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
                qp.update(site=dd_school)
                row = school_df[school_df["school_name"] == dd_school].iloc[0]
                st.write(
                    f"**{dd_school}** — zone {row['cluster_zone']} · "
                    f"IT admin / suggested owner: **{row['it_admin']}** · "
                    f"last telemetry update {row['last_update']}"
                )
                DD_WHERE = f"{WHERE} AND s.school_name = {quote(dd_school)}"

                c1, c2, c3, c4, c5 = st.columns(5)
                c1.metric("Avg latency (ms)", f"{row['avg_latency_ms']:.1f}")
                c2.metric("Poor / fair", f"{row['pct_poor_fair']:.1f}%")
                c3.metric("Degraded APs", int(row["degraded_aps"]))
                c4.metric("Incidents (period)", int(row["incidents"]))
                c5.metric(
                    f"Spaces ≥{SPACE_PCT:.0f}% poor/fair", int(row["affected_spaces"])
                )

                trend = run_query(
                    f"SELECT TO_DATE(t.date) AS day, t.hour_of_day, "
                    f"AVG(t.avg_latency_ms) AS avg_latency_ms "
                    f"{JOIN} WHERE {DD_WHERE} GROUP BY 1, 2 ORDER BY 1, 2"
                )
                if not trend.empty:
                    trend["hour_start"] = pd.to_datetime(
                        trend["day"].astype(str)
                    ) + pd.to_timedelta(trend["hour_of_day"].astype(int), unit="h")
                    fig = px.line(
                        trend,
                        x="hour_start",
                        y="avg_latency_ms",
                        markers=True,
                        title=f"Latency at {dd_school} by hour (ms)",
                    )
                    st.plotly_chart(fig, use_container_width=True)

                spaces = run_query(
                    f"SELECT st.location_label, t.area_type, "
                    f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                    f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                    f"100.0 * {POOR_FAIR} / COUNT(1) AS pct_poor_fair "
                    f"{JOIN} WHERE {DD_WHERE} "
                    f"GROUP BY st.site_id, st.location_label, t.area_type "
                    f"ORDER BY avg_packet_loss_pct DESC LIMIT 10"
                )
                st.markdown("**Worst spaces at this site**")
                st.dataframe(spaces, use_container_width=True, hide_index=True)

                try:
                    base_url = st.context.url.split("?")[0]
                except Exception:
                    base_url = ""
                if base_url:
                    st.code(
                        base_url + "?" + urlencode({"site": dd_school}), language=None
                    )
                    st.caption("🔗 Shareable — this link opens straight to this site.")

        # --------------------------------------------------------------------
        # Step 3 · Service impact — What may be affected?
        # --------------------------------------------------------------------
        with tab4:
            st.subheader("Step 3 · Service impact — What may be affected?")
            st.caption(
                "Aggregate platform usage shows potential exposure — it does not "
                "prove users experienced a network problem. Usage is a delayed daily "
                "aggregate; telemetry is current."
            )
            assumptions(
                [
                    "Usage (Teams / Classroom) is a daily school-level aggregate "
                    "— treated as potential exposure, not confirmed user impact.",
                    "Usage refreshes daily, so it can lag telemetry and "
                    "incidents; incident-day usage may not be present yet.",
                    "The scatter assumes usage scale and incident counts are "
                    "comparable across sites over the selected period.",
                ]
            )

            if inc_df.empty:
                st.caption("No reported incidents in the selected period.")
            else:
                st.markdown("**Reported issues (service desk)**")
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
            if date_from:
                u_conds.append(f"u.date >= {quote(date_from)}")
            if date_to:
                u_conds.append(f"u.date <= {quote(date_to)}")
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
                f"Platform usage last refreshed {fresh_use} — slower than telemetry "
                f"({fresh_tel}). Confirm impact with the service desk and site."
            )

        # --------------------------------------------------------------------
        # Step 4 · Investigation — What changed at the same time?
        # --------------------------------------------------------------------
        with tab5:
            st.subheader("Step 4 · Investigation — What changed at the same time?")
            assumptions(
                [
                    "'During' approximates the incident as the school-day hours "
                    "between opened and resolved; time outside school hours is "
                    "not covered by the telemetry.",
                    "The baseline assumes the rest of the selected period at "
                    "the same space represents 'normal'.",
                    "Overlapping signals suggest what to test — they do not "
                    "prove the network caused the service issue.",
                ]
            )
            if inc_df.empty:
                st.caption("No incidents to investigate in the selected period.")
            else:
                sel = st.selectbox("Issue", inc_df["label"].tolist())
                row = inc_df[inc_df["label"] == sel].iloc[0]
                opened = pd.to_datetime(row["opened_at"])
                resolved = pd.to_datetime(row["resolved_at"])
                st.write(
                    f"**{row['category']}** at **{row['school_name']}** — "
                    f"{row['location_label']} · priority {row['priority']} · "
                    f"resolved in {int(row['resolution_minutes'])} min · "
                    f"suggested owner: **{row['it_admin']}**"
                )

                day = str(opened.date())
                oh = int(opened.hour)
                rh = int(resolved.hour) if pd.notna(resolved) else 23
                I_WHERE = (
                    f"{WHERE} AND s.school_name = {quote(row['school_name'])} "
                    f"AND t.location_label = {quote(row['location_label'])} "
                    f"AND TO_DATE(t.date) = {quote(day)}"
                )

                timeline = run_query(
                    f"SELECT t.hour_of_day, "
                    f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                    f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                    f"SUM(t.disconnect_count) AS disconnects "
                    f"{JOIN} WHERE {I_WHERE} GROUP BY 1 ORDER BY 1"
                )
                if timeline.empty:
                    st.caption("No telemetry for this space on the incident day.")
                else:
                    timeline["time"] = pd.to_datetime(day) + pd.to_timedelta(
                        timeline["hour_of_day"].astype(int), unit="h"
                    )
                    tr_l, tr_r = st.columns(2)
                    with tr_l:
                        fig = px.line(
                            timeline, x="time", y="avg_latency_ms", markers=True,
                            title="Latency on the incident day (ms)",
                        )
                        fig.add_vline(x=opened, line_dash="dash", annotation_text="opened")
                        if pd.notna(resolved):
                            fig.add_vline(x=resolved, line_dash="dot", annotation_text="resolved")
                        st.plotly_chart(fig, use_container_width=True)
                    with tr_r:
                        fig = px.line(
                            timeline, x="time", y="avg_packet_loss_pct", markers=True,
                            title="Packet loss on the incident day (%)",
                        )
                        fig.add_vline(x=opened, line_dash="dash", annotation_text="opened")
                        if pd.notna(resolved):
                            fig.add_vline(x=resolved, line_dash="dot", annotation_text="resolved")
                        st.plotly_chart(fig, use_container_width=True)
                    fig = px.bar(
                        timeline, x="time", y="disconnects",
                        title="Disconnects on the incident day",
                    )
                    st.plotly_chart(fig, use_container_width=True)

                during = run_query(
                    f"SELECT AVG(t.avg_latency_ms) AS lat, AVG(t.packet_loss_pct) AS loss "
                    f"{JOIN} WHERE {I_WHERE} AND t.hour_of_day BETWEEN {oh} AND {rh}"
                ).iloc[0]
                baseline = run_query(
                    f"SELECT AVG(t.avg_latency_ms) AS lat, AVG(t.packet_loss_pct) AS loss "
                    f"{JOIN} WHERE {WHERE} AND s.school_name = {quote(row['school_name'])} "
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
                    "Baseline latency (selection)",
                    f"{baseline['lat']:.1f} ms" if pd.notna(baseline["lat"]) else "n/a",
                )
                m4.metric(
                    "Baseline loss (selection)",
                    f"{baseline['loss']:.2f}%" if pd.notna(baseline["loss"]) else "n/a",
                )

                st.markdown("**Assets serving this space (what to inspect)**")
                ev_aps = run_query(
                    f"SELECT a.ap_id, a.ap_model, a.is_degraded, "
                    f"ast.lifecycle_stage, ast.warranty_end, "
                    f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                    f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                    f"SUM(t.disconnect_count) AS disconnects, COUNT(1) AS samples "
                    f"FROM {TELEMETRY} t JOIN {SCHOOLS} s ON s.school_code = t.school_code "
                    f"JOIN {APS} a ON a.ap_id = t.ap_id "
                    f"LEFT JOIN {ASSETS} ast ON ast.ap_id = a.ap_id "
                    f"WHERE {WHERE} AND s.school_name = {quote(row['school_name'])} "
                    f"AND t.location_label = {quote(row['location_label'])} "
                    f"GROUP BY 1, 2, 3, 4, 5 ORDER BY avg_latency_ms DESC"
                )
                st.dataframe(ev_aps, use_container_width=True, hide_index=True)
                st.caption(
                    "Overlapping network and service signals do not by themselves "
                    "prove the network caused the service issue — test likely "
                    "causes and rule out alternatives."
                )

        # --------------------------------------------------------------------
        # Step 5 · Priority — Where do we act first?
        # --------------------------------------------------------------------
        with tab6:
            st.subheader("Step 5 · Priority — Where do we act first?")
            st.caption(
                "Ranked work queue over the current selection (all telemetry is "
                "school-hours samples — the timing factor). An operations lead may "
                "override the ranking when context requires it. Missing telemetry "
                "stays unknown — never read as healthy or as a confirmed outage."
            )
            assumptions(
                [
                    "Priority score = 3 × impact points + 0.5 × poor/fair % + "
                    "5 × degraded APs + 0.3 × avg clients (capped at 30) — the "
                    "weights are heuristics, not fitted to outcomes.",
                    "Impact points assume P1 = 3, P2 = 2, all other priorities "
                    "= 1.",
                    "The ranking is advisory and can be overridden by an "
                    "operations lead.",
                ]
            )
            queue = school_df[school_df["status"] != "🟢 OK"].copy()
            if queue.empty:
                st.success("No sites need review in the current selection.")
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
                            f"- Last data update: **{r['last_update']}**  \n"
                            f"- Affected site / zone: **{r['school_name']}** / {r['cluster_zone']}  \n"
                            f"- Related tickets: {tickets}  \n"
                            f"- Evidence: poor/fair {pct:.1f}% of school-hours samples · "
                            f"{degraded} degraded AP(s) · "
                            f"{int(r['affected_spaces'])} space(s) ≥{SPACE_PCT:.0f}% poor/fair · "
                            f"{incidents} incident(s) in period  \n"
                            f"- Exposure: avg {r['avg_clients']:.0f} connected clients "
                            f"during school hours  \n"
                            f"- Owner (suggested): **{r['it_admin']}**  \n"
                            f"- Next action: **{act}**"
                        )

        # --------------------------------------------------------------------
        # Step 6 · Outcome — Did the action help?
        # --------------------------------------------------------------------
        with tab7:
            st.subheader("Step 6 · Outcome — Did the action help?")
            st.caption(
                "Compare agreed measures before and after remediation — then close, "
                "continue monitoring or escalate."
            )
            assumptions(
                [
                    "'Before / during / after' assumes the school-day hours "
                    "before the incident opened and after it resolved are a "
                    "fair comparison.",
                    "Availability assumes a sample is available when it has "
                    "no disconnects and no DNS failures — loss or latency "
                    "alone does not count as unavailable.",
                    "Incidents opening or resolving outside school hours are "
                    "approximated to the nearest covered hours.",
                ]
            )
            if inc_df.empty:
                st.caption("No resolved incidents in the selected period.")
            else:
                sel = st.selectbox("Resolved incident", inc_df["label"].tolist(), key="outcome")
                row = inc_df[inc_df["label"] == sel].iloc[0]
                opened = pd.to_datetime(row["opened_at"])
                resolved = pd.to_datetime(row["resolved_at"])
                st.write(
                    f"**{row['category']}** at **{row['school_name']}** — "
                    f"{row['location_label']} · {int(row['resolution_minutes'])} min to resolve"
                )

                day = str(opened.date())
                oh = int(opened.hour)
                rh = int(resolved.hour) if pd.notna(resolved) else 23
                base_where = (
                    f"{WHERE} AND s.school_name = {quote(row['school_name'])} "
                    f"AND t.location_label = {quote(row['location_label'])} "
                    f"AND TO_DATE(t.date) = {quote(day)}"
                )
                phases = []
                for phase, cond in [
                    ("Before", f"t.hour_of_day < {oh}"),
                    ("During", f"t.hour_of_day BETWEEN {oh} AND {rh}"),
                    ("After", f"t.hour_of_day > {rh}"),
                ]:
                    ph = run_query(
                        f"SELECT COUNT(1) AS samples, "
                        f"AVG(t.avg_latency_ms) AS avg_latency_ms, "
                        f"AVG(t.packet_loss_pct) AS avg_packet_loss_pct, "
                        f"100.0 * SUM({REACHABLE}) / COUNT(1) AS availability_pct "
                        f"{JOIN} WHERE {base_where} AND {cond}"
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
                    "Before / during / after compare school-hours samples on the "
                    "incident day at the affected space."
                )

                m1, m2 = st.columns(2)
                res_kpi = run_query(
                    f"SELECT AVG(i.resolution_minutes) AS avg_min {INC_JOIN}{INC_WHERE}"
                ).iloc[0]
                m1.metric(
                    "Avg resolution time (period)",
                    f"{res_kpi['avg_min']:.0f} min" if pd.notna(res_kpi["avg_min"]) else "n/a",
                )
                recurring = run_query(
                    f"SELECT s.school_name, COUNT(1) AS incidents "
                    f"{INC_JOIN}{INC_WHERE} GROUP BY 1 ORDER BY incidents DESC LIMIT 10"
                )
                m2.metric(
                    "Site with most incidents",
                    recurring.iloc[0]["school_name"] if not recurring.empty else "n/a",
                )

                tr_l, tr_r = st.columns(2)
                with tr_l:
                    daily = run_query(
                        f"SELECT TO_DATE(t.date) AS day, AVG(t.avg_latency_ms) AS avg_latency_ms "
                        f"{JOIN} WHERE {WHERE} GROUP BY 1 ORDER BY 1"
                    )
                    fig = px.line(
                        daily, x="day", y="avg_latency_ms", markers=True,
                        title="Ongoing monitoring — latency by day (ms)",
                    )
                    st.plotly_chart(fig, use_container_width=True)
                with tr_r:
                    daily_loss = run_query(
                        f"SELECT TO_DATE(t.date) AS day, AVG(t.packet_loss_pct) AS avg_packet_loss_pct "
                        f"{JOIN} WHERE {WHERE} GROUP BY 1 ORDER BY 1"
                    )
                    fig = px.line(
                        daily_loss, x="day", y="avg_packet_loss_pct", markers=True,
                        title="Ongoing monitoring — packet loss by day (%)",
                    )
                    st.plotly_chart(fig, use_container_width=True)

except Exception as exc:  # noqa: BLE001
    st.error(f"Query failed: {exc}")
