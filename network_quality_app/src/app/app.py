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

    tab_overview, tab_classrooms, tab_aps, tab_ict = st.tabs(
        ["Overview", "Classrooms", "AP Health", "ICT & Cloud Services"]
    )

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

    # ------------------------------------------------------------------------
    # ICT & Cloud Services tab (extended scope: M365, Google Workspace,
    # Nexonius asset lifecycle, ServiceNow ITSM)
    # ------------------------------------------------------------------------
    with tab_ict:
        TEAMS = f"{CATALOG}.m365_raw.raw_m365_teams_activity"
        OUTLOOK = f"{CATALOG}.m365_raw.raw_m365_outlook_usage"
        INTUNE = f"{CATALOG}.m365_raw.raw_m365_intune_compliance"
        CLOUDPC = f"{CATALOG}.m365_raw.raw_m365_cloudpc_performance"
        ENTRA = f"{CATALOG}.m365_raw.raw_m365_entra_signins"
        GW_CLASSROOM = f"{CATALOG}.google_workspace_raw.raw_gw_classroom_usage"
        GW_GMAIL = f"{CATALOG}.google_workspace_raw.raw_gw_gmail_usage"
        GW_LICENSE = f"{CATALOG}.google_workspace_raw.raw_gw_license_activity"
        ASSETS = f"{CATALOG}.nexonius_raw.raw_assets"
        INC = f"{CATALOG}.moe_network_raw.raw_servicenow_incidents_exports"
        SCHOOL_J = f" JOIN {CATALOG}.moe_network_raw.raw_schools s ON s.school_code = u.school_code"

        # Usage tables carry a date; the asset inventory does not.
        u_conds = []
        if schools:
            u_conds.append(f"s.school_name IN {in_list(schools)}")
        if date_from:
            u_conds.append(f"u.date >= {quote(date_from)}")
        if date_to:
            u_conds.append(f"u.date <= {quote(date_to)}")
        U_WHERE = (" WHERE " + " AND ".join(u_conds)) if u_conds else ""

        a_conds = ["u.replacement_due"]
        if schools:
            a_conds.append(f"s.school_name IN {in_list(schools)}")
        A_WHERE = " WHERE " + " AND ".join(a_conds)

        i_conds = []
        if schools:
            i_conds.append(f"s.school_name IN {in_list(schools)}")
        if date_from:
            i_conds.append(f"TO_DATE(i.opened_at) >= {quote(date_from)}")
        if date_to:
            i_conds.append(f"TO_DATE(i.opened_at) <= {quote(date_to)}")
        I_WHERE = (" WHERE " + " AND ".join(i_conds)) if i_conds else ""

        teams_kpi = run_query(
            f"SELECT AVG(u.active_users) AS users, AVG(u.avg_call_quality_score) AS qscore "
            f"FROM {TEAMS} u{SCHOOL_J}{U_WHERE}"
        ).iloc[0]
        gw_kpi = run_query(
            f"SELECT AVG(u.active_classes) AS classes, AVG(u.active_students) AS students "
            f"FROM {GW_CLASSROOM} u{SCHOOL_J}{U_WHERE}"
        ).iloc[0]
        comp_kpi = run_query(
            f"SELECT 100.0 * AVG(CASE WHEN u.compliance_state = 'compliant' THEN 1.0 ELSE 0.0 END) AS pct "
            f"FROM {INTUNE} u{SCHOOL_J}{U_WHERE}"
        ).iloc[0]
        asset_kpi = run_query(
            f"SELECT COUNT(1) AS total, SUM(CASE WHEN u.replacement_due THEN 1 ELSE 0 END) AS due "
            f"FROM {ASSETS} u{SCHOOL_J.replace('u.school_code', 'u.school_code')}"
        ).iloc[0]
        k1, k2, k3, k4 = st.columns(4)
        k1.metric("Teams active users / day", f"{teams_kpi['users']:.0f}")
        k2.metric("Classroom active classes / day", f"{gw_kpi['classes']:.0f}")
        k3.metric("Device compliance", f"{comp_kpi['pct']:.1f}%")
        k4.metric("Assets due for refresh", f"{int(asset_kpi['due'])} / {int(asset_kpi['total'])}")

        st.subheader("Platform adoption (M365 + Google Workspace)")
        adopt_left, adopt_right = st.columns(2)
        with adopt_left:
            adopt = run_query(
                f"SELECT u.date, 'Teams' AS platform, SUM(u.active_users) AS active_users "
                f"FROM {TEAMS} u{SCHOOL_J}{U_WHERE} GROUP BY u.date "
                f"UNION ALL "
                f"SELECT u.date, 'Gmail' AS platform, SUM(u.active_users) AS active_users "
                f"FROM {GW_GMAIL} u{SCHOOL_J}{U_WHERE} GROUP BY u.date ORDER BY 1"
            )
            fig = px.line(adopt, x="date", y="active_users", color="platform", markers=True,
                          title="Active users per day")
            st.plotly_chart(fig, use_container_width=True)
        with adopt_right:
            cls = run_query(
                f"SELECT u.date, SUM(u.active_classes) AS active_classes, "
                f"SUM(u.assignments_submitted) AS submissions "
                f"FROM {GW_CLASSROOM} u{SCHOOL_J}{U_WHERE} GROUP BY u.date ORDER BY 1"
            )
            fig = px.line(cls, x="date", y=["active_classes", "submissions"], markers=True,
                          title="Google Classroom activity per day")
            st.plotly_chart(fig, use_container_width=True)
        lic = run_query(
            f"SELECT u.date, SUM(u.active_licenses) AS active_licenses, "
            f"SUM(u.teacher_licenses + u.student_licenses) AS total_licenses "
            f"FROM {GW_LICENSE} u{SCHOOL_J}{U_WHERE} GROUP BY u.date ORDER BY 1"
        )
        lic["utilization_pct"] = 100.0 * lic["active_licenses"] / lic["total_licenses"]
        fig = px.line(lic, x="date", y="utilization_pct", markers=True,
                      title="License utilization (% of provisioned)")
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Device health (Intune) & Cloud PC performance")
        dh_left, dh_right = st.columns(2)
        with dh_left:
            comp_school = run_query(
                f"SELECT s.school_name, "
                f"100.0 * AVG(CASE WHEN u.compliance_state = 'compliant' THEN 1.0 ELSE 0.0 END) AS pct_compliant "
                f"FROM {INTUNE} u{SCHOOL_J}{U_WHERE} GROUP BY s.school_name ORDER BY pct_compliant"
            )
            fig = px.bar(comp_school, x="school_name", y="pct_compliant",
                         title="Device compliance by school (%)")
            fig.update_xaxes(tickangle=-30)
            st.plotly_chart(fig, use_container_width=True)
        with dh_right:
            cpc = run_query(
                f"SELECT s.school_name, AVG(u.round_trip_ms) AS avg_rt, "
                f"AVG(u.sign_in_time_sec) AS avg_signin "
                f"FROM {CLOUDPC} u{SCHOOL_J}{U_WHERE} GROUP BY s.school_name ORDER BY avg_rt DESC"
            )
            fig = px.bar(cpc, x="school_name", y="avg_rt", title="Cloud PC avg round trip by school (ms)")
            fig.update_xaxes(tickangle=-30)
            st.plotly_chart(fig, use_container_width=True)
        os_mix = run_query(
            f"SELECT u.os_version, "
            f"100.0 * AVG(CASE WHEN u.compliance_state = 'compliant' THEN 1.0 ELSE 0.0 END) AS pct_compliant, "
            f"COUNT(1) AS samples "
            f"FROM {INTUNE} u{SCHOOL_J}{U_WHERE} GROUP BY u.os_version ORDER BY 1"
        )
        st.dataframe(os_mix, use_container_width=True, hide_index=True)

        st.subheader("Identity health (Entra ID)")
        entra_df = run_query(
            f"SELECT u.date, "
            f"100.0 * SUM(u.failed_signins) / NULLIF(SUM(u.successful_signins + u.failed_signins), 0) AS pct_fail "
            f"FROM {ENTRA} u{SCHOOL_J}{U_WHERE} GROUP BY u.date ORDER BY 1"
        )
        fig = px.line(entra_df, x="date", y="pct_fail", markers=True,
                      title="Failed sign-in rate per day (%)")
        st.plotly_chart(fig, use_container_width=True)

        st.subheader("Asset lifecycle (Nexonius)")
        al_left, al_right = st.columns(2)
        with al_left:
            stage_df = run_query(
                f"SELECT u.lifecycle_stage, COUNT(1) AS assets "
                f"FROM {ASSETS} u{SCHOOL_J} GROUP BY u.lifecycle_stage"
            )
            fig = px.pie(stage_df, names="lifecycle_stage", values="assets", hole=0.4,
                         title="Assets by lifecycle stage")
            st.plotly_chart(fig, use_container_width=True)
        with al_right:
            refresh_df = run_query(
                f"SELECT s.school_name, u.asset_id, u.asset_type, u.model, "
                f"u.lifecycle_stage, u.warranty_end "
                f"FROM {ASSETS} u{SCHOOL_J}{A_WHERE} "
                f"ORDER BY u.warranty_end LIMIT 30"
            )
            st.caption(f"{len(refresh_df)} assets due for refresh (warranty ended / ending).")
            st.dataframe(refresh_df, use_container_width=True, hide_index=True)

        st.subheader("Asset-to-incident mapping (ServiceNow)")
        try:
            INC_ASSET_J = (
                f"FROM {INC} i JOIN {ASSETS} a ON a.ap_id = i.ap_id "
                f"JOIN {CATALOG}.moe_network_raw.raw_schools s ON s.school_code = i.school_code"
            )
            inc_kpi = run_query(
                f"SELECT COUNT(1) AS total, "
                f"100.0 * SUM(CASE WHEN a.lifecycle_stage != 'active' THEN 1 ELSE 0 END) / COUNT(1) AS pct_aging "
                f"{INC_ASSET_J}{I_WHERE}"
            ).iloc[0]
            m1, m2, m3 = st.columns(3)
            m1.metric("Incidents (selected range)", int(inc_kpi["total"]))
            m2.metric("On aging assets", f"{inc_kpi['pct_aging']:.0f}%")
            m3.metric("Avg resolution (min)", "n/a")
            res = run_query(
                f"SELECT AVG(i.resolution_minutes) AS avg_min {INC_ASSET_J}{I_WHERE}"
            ).iloc[0]
            if pd.notna(res["avg_min"]):
                m3.metric("Avg resolution (min)", f"{res['avg_min']:.0f}")
            recent = run_query(
                f"SELECT i.incident_id, s.school_name, i.category, i.priority, i.state, "
                f"i.resolution_minutes, a.asset_id, a.lifecycle_stage, a.warranty_end "
                f"{INC_ASSET_J}{I_WHERE} ORDER BY i.opened_at DESC LIMIT 15"
            )
            st.dataframe(recent, use_container_width=True, hide_index=True)
            st.caption(
                "Incidents are enriched with Nexonius asset lifecycle context — "
                "see how aging hardware drives service-desk demand."
            )
        except Exception as exc:  # noqa: BLE001
            st.caption(f"ServiceNow incident exports not ingested yet: {exc}")

except Exception as exc:  # noqa: BLE001
    st.error(f"Query failed: {exc}")
