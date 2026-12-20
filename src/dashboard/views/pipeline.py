"""Data pipeline and quality checks."""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.ui import heading, insight

from src.dashboard.common import NEUTRAL, SERIES, coll_sizes, collection, style

STATUS_COLORS = {"valid": "#1baf7a", "suspect": "#eda100", "invalid": "#e34948"}   # reserved status roles
STATUS_LABEL = {"valid": "Valid", "suspect": "Suspect", "invalid": "Invalid"}


def fmt(n):
    n = float(n or 0)
    for div, unit, dec in ((1e9, " billion", 2), (1e6, " million", 1), (1e3, " thousand", 1)):
        if abs(n) >= div:
            return f"{n / div:.{dec}f}" + unit
    return f"{n:.0f}"


def render():
    heading("Data quality and pipeline", "Processing history", "How do raw sensor readings become station-level AQI?")
    st.caption("Bronze stores source files. Silver validates and deduplicates readings. "
               "Gold aggregates station-hours and calculates AQI. MongoDB serves the dashboard.")

    runs = collection("pipeline_runs", sort="order")
    monthly = collection("pipeline_monthly", sort="month")
    if runs.empty or monthly.empty:
        st.warning("No summaries found. Run `python3 src/serving/load_dashboard_summaries.py`.")
        return
    # Older MongoDB snapshots store localized stage names. Keep the source records intact.
    runs = runs.copy()
    runs["stage"] = runs["stage"].replace({
        "Đo nạp 1 tháng toàn cầu theo giờ": "Global hourly load benchmark",
        "Nạp MongoDB": "MongoDB load",
        "Kiểm định Gold": "Gold validation",
        "Gold lượt 1 (station_hourly)": "Gold pass 1 (station hours)",
        "Gold lượt 2 (AQI, bảng ngày)": "Gold pass 2 (AQI and daily tables)",
    })
    nums = {r["stage"]: r["numbers"] for _, r in runs.iterrows()}
    silver = next((v for name, v in nums.items() if name.startswith("Silver v")), {})
    # Gold has several runs (2020-11.. rebuilt with WAQI / OpenWeather): totals from the per-month table,
    # where each month already comes from its latest run
    gold = monthly[["station_hours", "station_hourly_aqi", "station_daily_aqi"]].fillna(0).sum()

    k = st.columns(5)
    k[0].metric("Silver input rows", fmt(silver.get("compact_rows", 0)))
    k[1].metric("Silver rows", fmt(silver.get("silver_rows", 0)),
                help=f"Removed {fmt(silver.get('dedup_removed', 0))} duplicates")
    k[2].metric("Gold station-hours", fmt(gold["station_hours"]))
    k[3].metric("Hourly AQI rows", fmt(gold["station_hourly_aqi"]),
                help=f"Daily AQI rows: {fmt(gold['station_daily_aqi'])}")
    sizes = coll_sizes()
    k[4].metric("MongoDB documents", fmt(sizes["documents"].sum()) if len(sizes) else "—")

    if "dedup_removed" in silver:
        insight("Data transformation", f"Silver removed {silver['dedup_removed']:,} duplicate readings. "
                "Gold groups the eligible measurements by station and hour.")
    if "duplicate_conflict" in silver:
        st.caption(f"R13 excludes {fmt(silver['duplicate_conflict'])} conflicting keys from Gold. "
                   f"R15 flagged {fmt(silver.get('value_missing'))} missing values, "
                   f"{fmt(silver.get('value_not_numeric'))} malformed values and "
                   f"{fmt(silver.get('value_nonfinite'))} non-finite values in Silver.")
    sections = st.tabs(['Data quality', 'Sources', 'Pipeline runs', 'Late data', 'Storage'])
    with sections[2]:
        st.subheader("Pipeline runs")
        st.caption("Archive · OpenAQ → Bronze → Near-Silver → Silver → Gold → MongoDB. "
                   "Stream · API → Kafka → Spark Structured Streaming → latest readings and Silver.")
        tab = runs[["stage", "run_id", "ok", "finished_utc"]].copy()
        tab["ok"] = tab["ok"].map({True: "Passed", False: "Failed", None: "—"})
        tab.columns = ["Stage", "Run", "Validation", "Completed (UTC)"]
        st.dataframe(tab, hide_index=True, use_container_width=True)

    with sections[1]:
        # ---- Vietnam Gold hours by source (WAQI / OpenWeather fill the hours OpenAQ lacks)
        has = monthly["source_station_hours"].fillna(0) > 0 if "source_station_hours" in monthly else []
        src = monthly[has] if len(has) else monthly.iloc[:0]
        if len(src):
            st.subheader("Gold station-hours in Vietnam by source")
            first = pd.to_datetime(src["month"]).min()
            v = monthly[pd.to_datetime(monthly["month"]) >= first].fillna(0)
            parts = {"OpenAQ (observed)": v["vn_station_hours"] - v["source_station_hours"],
                     "WAQI": v["source_station_hours"] - v["openweather_station_hours"],
                     "OpenWeather (modeled)": v["openweather_station_hours"]}
            fig = go.Figure()
            for (name, y), color in zip(parts.items(), [SERIES[0], SERIES[2], SERIES[3]]):
                fig.add_trace(go.Bar(x=pd.to_datetime(v["month"]), y=y, name=name, marker_color=color,
                                     marker_line_width=0,
                                     hovertemplate="%{x|%m/%Y}: %{y:,.0f}<extra>" + name + "</extra>"))
            style(fig, height=300, barmode="stack", bargap=0.1, legend=dict(orientation="h", y=1.15),
                  yaxis_title="Station-hours")
            st.plotly_chart(fig, use_container_width=True)
            tot = {k: float(y.sum()) for k, y in parts.items()}
            st.caption(f"OpenWeather fills gaps of up to 6 hours between OpenAQ readings "
                       f"({tot['OpenWeather (modeled)'] / max(sum(tot.values()), 1):.1%} of station-hours in Vietnam). "
                       f"WAQI uses a station within 2 km or a separate station. OpenWeather estimates are uncalibrated.")

    with sections[0]:
        # ---- Silver quality over time
        monthly["month"] = pd.to_datetime(monthly["month"])
        st.subheader("Monthly Silver quality")
        mode = st.radio("Show", ["Row count", "Percentage"], horizontal=True)
        m = monthly.assign(suspect=monthly["suspect_allowed"] + monthly["suspect_excluded"])
        fig = go.Figure()
        for s in ("valid", "suspect", "invalid"):
            y = m[s] / m["silver_rows"] * 100 if mode == "Percentage" else m[s] / 1e6
            fig.add_trace(go.Bar(x=m["month"], y=y, name=STATUS_LABEL[s], marker_color=STATUS_COLORS[s], marker_line_width=0,
                                 hovertemplate="%{x|%m/%Y}: %{y:.2f}" + ("%" if mode == "Percentage" else " million") +
                                               "<extra>" + STATUS_LABEL[s] + "</extra>"))
        style(fig, height=340, barmode="stack", bargap=0.1, legend=dict(orientation="h", y=1.12),
              yaxis_title="% of rows" if mode == "Percentage" else "Million rows")
        st.plotly_chart(fig, use_container_width=True)
        st.caption("Suspect rows carry soft flags for units or temporal outliers. Gold accepts valid rows and permits two soft flags "
                   "(`unit_relabeled`, `negative_small`).")

        a, b = st.columns(2)
        with a:
            st.subheader("Silver quality by pollutant")
            ps = collection("parameter_status")
            top = ps.groupby("parameter")["rows"].sum().sort_values(ascending=False).head(14).index
            ps = ps[ps["parameter"].isin(top)]
            piv = ps.pivot_table(index="parameter", columns="dq_status", values="rows", aggfunc="sum", fill_value=0)
            piv = piv.loc[top[::-1]]
            pct = piv.div(piv.sum(axis=1), axis=0) * 100
            fig = go.Figure()
            for s in ("valid", "suspect", "invalid"):
                if s in pct:
                    fig.add_trace(go.Bar(y=pct.index, x=pct[s], orientation="h", name=STATUS_LABEL[s],
                                         marker_color=STATUS_COLORS[s], marker_line_width=0, customdata=piv[s],
                                         hovertemplate="%{y}: %{x:.1f}% (%{customdata:,} rows)<extra>" + STATUS_LABEL[s] + "</extra>"))
            style(fig, height=420, barmode="stack", xaxis=dict(title="% of rows", range=[0, 100]),
                  legend=dict(orientation="h", y=1.08))
            st.plotly_chart(fig, use_container_width=True)
        with b:
            st.subheader("Monthly Gold station-hours")
            fig = go.Figure(go.Bar(x=monthly["month"], y=monthly["station_hours"] / 1e6, marker_color=NEUTRAL,
                                   marker_line_width=0, hovertemplate="%{x|%m/%Y}: %{y:.1f} million<extra></extra>"))
            style(fig, height=200, yaxis_title="Million station-hours")
            st.plotly_chart(fig, use_container_width=True)
            st.subheader("Gold station-hours in Vietnam")
            fig = go.Figure(go.Bar(x=monthly["month"], y=monthly["vn_station_hours"], marker_color=SERIES[1],
                                   marker_line_width=0, hovertemplate="%{x|%m/%Y}: %{y:,}<extra></extra>"))
            style(fig, height=200, yaxis_title="Station-hours")
            st.plotly_chart(fig, use_container_width=True)

    with sections[3]:
        late_data_section()

    with sections[4]:
        st.subheader("MongoDB serving")
        if len(sizes):
            s = sizes.copy()
            s["Type"] = s.pop("time_series").map({True: "time series", False: "Regular"})
            for c in ("bson_mb", "disk_mb", "index_mb"):
                s[c] = s[c].round(1)
            s.columns = ["Collection", "Documents", "BSON (MB)", "Disk usage (MB)", "Index (MB)", "Type"]
            st.dataframe(s, hide_index=True, use_container_width=True)
        bench = nums.get("Global hourly load benchmark")
        if bench:
            c = st.columns(4)
            c[0].metric("One month of global hourly data", f"{bench['seconds']:.0f} seconds",
                        help=f"{fmt(bench['rows'])} documents (2024-11)")
            c[1].metric("Throughput", f"{bench['docs_per_second'] / 1000:.0f}k doc/s")
            c[2].metric("Parquet → MongoDB on disk", f"{bench['parquet_bytes'] / 1e6:.0f} → {bench['mongo_disk_bytes'] / 1e6:.0f} MB")
            c[3].metric("Regular → time series (Vietnam hourly)",
                        f"{bench['regular_vn_disk_index_bytes'] / 1e6:.1f} → {bench['timeseries_vn_disk_index_bytes'] / 1e6:.1f} MB")

ARCHIVE_STATUS = {"late_new": ("Late files for existing days", SERIES[3]), "changed": ("Replaced files", SERIES[2]),
                  "new_day": ("New days", SERIES[0])}
LAYER_LABEL = {"near_silver": "Near-Silver", "silver": "Silver", "silver_quarantine": "Silver quarantine",
            "silver_conflicts": "Silver R13",
            "gold_hourly": "Hourly Gold", "aqi_hourly": "Hourly AQI", "daily": "Daily data", "daily_aqi": "Daily AQI"}


def late_data_section():
    """Late arrivals, data versions and MongoDB backups."""
    late = collection("late_data")
    versions = collection("data_versions")
    backups = collection("mongo_backups")
    if late.empty and versions.empty and backups.empty:
        return
    st.subheader("Late arrivals and data versions")
    summary = late[late["kind"] == "archive_summary"] if len(late) else late
    if len(summary):
        a = summary.iloc[0]
        stream = late[late["kind"] == "stream_source"].set_index("source") if "source" in late else pd.DataFrame()
        c = st.columns(4)
        c[0].metric("Median S3 file delay", f"{a['lateness_hours']['p50']:.0f} hours",
                    help="Time from the end of the UTC day to the last OpenAQ update (LastModified)")
        c[1].metric("S3 file delay (p95)", f"{a['lateness_hours']['p95']:.0f} hours")
        sc = a["status_counts"]
        c[2].metric("Late or replaced files", f"{sc['late_new'] + sc['changed']:,}",
                    help=f"Compared with the listing at {str(a['previous_listed_utc'])[:16]} UTC. New days: {sc['new_day']:,}")
        if "openaq" in stream.index:
            c[3].metric("OpenAQ stream delay (p95)", f"{stream.loc['openaq', 'lag_hours']['p95']:.1f} hours",
                        help="Kafka message ingestion time minus event time")
        months = late[late["kind"] == "archive_month"].sort_values("month")
        fig = go.Figure()
        for k, (name, color) in ARCHIVE_STATUS.items():
            fig.add_trace(go.Bar(x=pd.to_datetime(months["month"]), y=months[k], name=name, marker_color=color,
                                 marker_line_width=0, hovertemplate="%{x|%m/%Y}: %{y:,} file<extra>" + name + "</extra>"))
        style(fig, height=260, barmode="stack", legend=dict(orientation="h", y=1.2), yaxis_title="S3 files",
              xaxis=dict(dtick="M1", tickformat="%m/%Y"))
        st.plotly_chart(fig, use_container_width=True)
    plan = late[late["kind"] == "plan"] if len(late) else late
    if len(plan):
        layers = plan.iloc[0]["layers"]
        st.caption("Incremental rebuild for affected months only: " + "; ".join(
            f"{k}: {', '.join(v) or '—'}" for k, v in layers.items()))
    if len(versions):
        cur = versions.sort_values("version").groupby(["layer", "month"]).tail(1)
        prev = versions.set_index(["layer", "month", "version"])["rows"]
        cur = cur[cur["version"] > 1].copy()
        if len(cur):
            cur["Row change"] = [r["rows"] - prev.get((r["layer"], r["month"], r["parent"]), r["rows"])
                             if r["parent"] else 0 for _, r in cur.iterrows()]
            t = cur.assign(layer=cur["layer"].map(LAYER_LABEL))[["layer", "month", "version", "action", "run_id",
                                                               "rows", "Row change"]]
            t.columns = ["Layer", "Month", "Version", "Type", "Run", "Rows", "Row change"]
            st.dataframe(t.sort_values(["Month", "Layer"]), hide_index=True, use_container_width=True)
            st.caption("Hard links in `_versions/` preserve each previous monthly version. Restore with "
                       "`lake_versions.py restore` or `rollback-run`.")
    if len(backups):
        b = backups.sort_values("backup").iloc[-1]
        c = st.columns(4)
        c[0].metric("Latest MongoDB backup", str(b["backup"])[:16].replace("T", " "))
        c[1].metric("Dump size and duration", f"{b['archive_bytes'] / 1e9:.1f} GB · {b['dump_seconds'] / 60:.0f} minutes")
        ok = b.get("drill_ok")
        c[2].metric("Restore test", "Passed" if ok else ("Failed" if ok is False else "Not tested"))
        if pd.notna(b.get("rto_seconds")):
            c[3].metric("Recovery time", f"{b['rto_seconds'] / 60:.0f} minutes")
