"""Dữ liệu & pipeline: how the numbers on the other pages were produced, and their quality."""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.common import NEUTRAL, SERIES, coll_sizes, collection, style

STATUS_COLORS = {"valid": "#1baf7a", "suspect": "#eda100", "invalid": "#e34948"}   # reserved status roles
STATUS_VI = {"valid": "Hợp lệ", "suspect": "Nghi vấn", "invalid": "Không hợp lệ"}


def fmt(n):
    n = float(n or 0)
    for div, unit, dec in ((1e9, " tỷ", 2), (1e6, " triệu", 1), (1e3, " nghìn", 1)):
        if abs(n) >= div:
            return f"{n / div:.{dec}f}".replace(".", ",") + unit
    return f"{n:.0f}"


def render():
    st.title("Dữ liệu & pipeline")
    st.markdown(
        "**Luồng dữ liệu (Lambda):** OpenAQ S3 (lịch sử) → Bronze → Near-Silver → **Silver** (sensor × thời điểm, "
        "luật R01–R14) → **Gold** (trạm × giờ, AQI, bảng ngày) → **MongoDB** (serving) → dashboard. "
        "Speed layer: API → Kafka → Spark Structured Streaming → `latest_readings` + Silver stream.")

    runs = collection("pipeline_runs", sort="order")
    monthly = collection("pipeline_monthly", sort="month")
    if runs.empty or monthly.empty:
        st.warning("Chưa có collection tổng hợp: chạy `python3 src/serving/load_dashboard_summaries.py`.")
        return
    nums = {r["stage"]: r["numbers"] for _, r in runs.iterrows()}
    silver = next((v for name, v in nums.items() if name.startswith("Silver v")), {})
    # Gold has several runs (2020-11.. rebuilt with WAQI / OpenWeather): totals from the per-month table,
    # where each month already comes from its latest run
    gold = monthly[["station_hours", "station_hourly_aqi", "station_daily_aqi"]].fillna(0).sum()

    k = st.columns(5)
    k[0].metric("Dòng compact (đầu vào Silver)", fmt(silver.get("compact_rows", 0)))
    k[1].metric("Dòng Silver", fmt(silver.get("silver_rows", 0)),
                help=f"Đã loại {fmt(silver.get('dedup_removed', 0))} dòng trùng")
    k[2].metric("Gold station_hourly", fmt(gold["station_hours"]))
    k[3].metric("Gold AQI giờ", fmt(gold["station_hourly_aqi"]),
                help=f"AQI ngày: {fmt(gold['station_daily_aqi'])}")
    sizes = coll_sizes()
    k[4].metric("Document trong MongoDB", fmt(sizes["documents"].sum()) if len(sizes) else "—")

    if "duplicate_conflict" in silver:
        st.caption(f"R13 loại {fmt(silver['duplicate_conflict'])} khóa xung đột khỏi Gold. "
                   f"R15 ghi nhận {fmt(silver.get('value_missing'))} giá trị thiếu, "
                   f"{fmt(silver.get('value_not_numeric'))} giá trị sai định dạng và "
                   f"{fmt(silver.get('value_nonfinite'))} giá trị không hữu hạn trên các dòng Silver.")
    st.subheader("Các bước đã chạy")
    tab = runs[["stage", "run_id", "ok", "finished_utc"]].copy()
    tab["ok"] = tab["ok"].map({True: "Đạt", False: "Không đạt", None: "—"})
    tab.columns = ["Bước", "Run", "Kiểm định", "Xong lúc (UTC)"]
    st.dataframe(tab, hide_index=True, use_container_width=True)

    # ---- Vietnam Gold hours by source (WAQI / OpenWeather fill the hours OpenAQ lacks)
    has = monthly["source_station_hours"].fillna(0) > 0 if "source_station_hours" in monthly else []
    src = monthly[has] if len(has) else monthly.iloc[:0]
    if len(src):
        st.subheader("Việt Nam: trạm-giờ trong Gold theo nguồn")
        first = pd.to_datetime(src["month"]).min()
        v = monthly[pd.to_datetime(monthly["month"]) >= first].fillna(0)
        parts = {"OpenAQ (đo thật)": v["vn_station_hours"] - v["source_station_hours"],
                 "WAQI": v["source_station_hours"] - v["openweather_station_hours"],
                 "OpenWeather (mô hình)": v["openweather_station_hours"]}
        fig = go.Figure()
        for (name, y), color in zip(parts.items(), [SERIES[0], SERIES[2], SERIES[3]]):
            fig.add_trace(go.Bar(x=pd.to_datetime(v["month"]), y=y, name=name, marker_color=color,
                                 marker_line_width=0,
                                 hovertemplate="%{x|%m/%Y}: %{y:,.0f}<extra>" + name + "</extra>"))
        style(fig, height=300, barmode="stack", bargap=0.1, legend=dict(orientation="h", y=1.15),
              yaxis_title="Trạm-giờ")
        st.plotly_chart(fig, use_container_width=True)
        tot = {k: float(y.sum()) for k, y in parts.items()}
        st.caption(f"OpenWeather chỉ lấp khoảng trống ≤ 6 giờ giữa hai giờ có OpenAQ "
                   f"({tot['OpenWeather (mô hình)'] / max(sum(tot.values()), 1):.1%} số trạm-giờ VN); "
                   f"WAQI dùng trạm trong bán kính 2 km hoặc trạm riêng. Giá trị OpenWeather chưa hiệu chỉnh.")

    # ---- Silver quality over time
    monthly["month"] = pd.to_datetime(monthly["month"])
    st.subheader("Silver theo tháng: dòng hợp lệ / nghi vấn / không hợp lệ")
    mode = st.radio("Hiển thị", ["Số dòng", "Tỷ lệ %"], horizontal=True)
    m = monthly.assign(suspect=monthly["suspect_allowed"] + monthly["suspect_excluded"])
    fig = go.Figure()
    for s in ("valid", "suspect", "invalid"):
        y = m[s] / m["silver_rows"] * 100 if mode == "Tỷ lệ %" else m[s] / 1e6
        fig.add_trace(go.Bar(x=m["month"], y=y, name=STATUS_VI[s], marker_color=STATUS_COLORS[s], marker_line_width=0,
                             hovertemplate="%{x|%m/%Y}: %{y:.2f}" + ("%" if mode == "Tỷ lệ %" else " triệu") +
                                           "<extra>" + STATUS_VI[s] + "</extra>"))
    style(fig, height=340, barmode="stack", bargap=0.1, legend=dict(orientation="h", y=1.12),
          yaxis_title="% dòng" if mode == "Tỷ lệ %" else "Triệu dòng")
    st.plotly_chart(fig, use_container_width=True)
    st.caption("Nghi vấn = cờ mềm (đơn vị, outlier theo thời gian R14…). Gold chỉ dùng hợp lệ + 2 cờ được phép "
               "(`unit_relabeled`, `negative_small`).")

    a, b = st.columns(2)
    with a:
        st.subheader("Chất lượng theo chất (Silver)")
        ps = collection("parameter_status")
        top = ps.groupby("parameter")["rows"].sum().sort_values(ascending=False).head(14).index
        ps = ps[ps["parameter"].isin(top)]
        piv = ps.pivot_table(index="parameter", columns="dq_status", values="rows", aggfunc="sum", fill_value=0)
        piv = piv.loc[top[::-1]]
        pct = piv.div(piv.sum(axis=1), axis=0) * 100
        fig = go.Figure()
        for s in ("valid", "suspect", "invalid"):
            if s in pct:
                fig.add_trace(go.Bar(y=pct.index, x=pct[s], orientation="h", name=STATUS_VI[s],
                                     marker_color=STATUS_COLORS[s], marker_line_width=0, customdata=piv[s],
                                     hovertemplate="%{y}: %{x:.1f}% (%{customdata:,} dòng)<extra>" + STATUS_VI[s] + "</extra>"))
        style(fig, height=420, barmode="stack", xaxis=dict(title="% dòng", range=[0, 100]),
              legend=dict(orientation="h", y=1.08))
        st.plotly_chart(fig, use_container_width=True)
    with b:
        st.subheader("Gold: trạm-giờ mỗi tháng")
        fig = go.Figure(go.Bar(x=monthly["month"], y=monthly["station_hours"] / 1e6, marker_color=NEUTRAL,
                               marker_line_width=0, hovertemplate="%{x|%m/%Y}: %{y:.1f} triệu<extra></extra>"))
        style(fig, height=200, yaxis_title="Triệu trạm-giờ")
        st.plotly_chart(fig, use_container_width=True)
        st.subheader("Gold: trạm-giờ của Việt Nam")
        fig = go.Figure(go.Bar(x=monthly["month"], y=monthly["vn_station_hours"], marker_color=SERIES[1],
                               marker_line_width=0, hovertemplate="%{x|%m/%Y}: %{y:,}<extra></extra>"))
        style(fig, height=200, yaxis_title="Trạm-giờ")
        st.plotly_chart(fig, use_container_width=True)

    late_data_section()

    st.subheader("MongoDB serving")
    if len(sizes):
        s = sizes.copy()
        s["Loại"] = s.pop("time_series").map({True: "time series", False: "thường"})
        for c in ("bson_mb", "disk_mb", "index_mb"):
            s[c] = s[c].round(1)
        s.columns = ["Collection", "Document", "BSON (MB)", "Trên đĩa (MB)", "Index (MB)", "Loại"]
        st.dataframe(s, hide_index=True, use_container_width=True)
    bench = nums.get("Đo nạp 1 tháng toàn cầu theo giờ")
    if bench:
        c = st.columns(4)
        c[0].metric("Nạp 1 tháng toàn cầu theo giờ", f"{bench['seconds']:.0f} giây",
                    help=f"{fmt(bench['rows'])} document (2024-11)")
        c[1].metric("Tốc độ", f"{bench['docs_per_second'] / 1000:.0f}k doc/s")
        c[2].metric("Parquet → Mongo trên đĩa", f"{bench['parquet_bytes'] / 1e6:.0f} → {bench['mongo_disk_bytes'] / 1e6:.0f} MB")
        c[3].metric("Thường → time series (VN giờ)",
                    f"{bench['regular_vn_disk_index_bytes'] / 1e6:.1f} → {bench['timeseries_vn_disk_index_bytes'] / 1e6:.1f} MB")


ARCHIVE_STATUS = {"late_new": ("File đến muộn (ngày đã có)", SERIES[3]), "changed": ("File bị ghi lại", SERIES[2]),
                  "new_day": ("Ngày mới", SERIES[0])}
LAYER_VI = {"near_silver": "Near-Silver", "silver": "Silver", "silver_quarantine": "Silver quarantine",
            "silver_conflicts": "Silver R13",
            "gold_hourly": "Gold giờ", "aqi_hourly": "AQI giờ", "daily": "Bảng ngày", "daily_aqi": "AQI ngày"}


def late_data_section():
    """Late-arriving data, versions of the lake's months, MongoDB backups (gói D + F)."""
    late = collection("late_data")
    versions = collection("data_versions")
    backups = collection("mongo_backups")
    if late.empty and versions.empty and backups.empty:
        return
    st.subheader("Dữ liệu đến muộn & phiên bản")
    summary = late[late["kind"] == "archive_summary"] if len(late) else late
    if len(summary):
        a = summary.iloc[0]
        stream = late[late["kind"] == "stream_source"].set_index("source") if "source" in late else pd.DataFrame()
        c = st.columns(4)
        c[0].metric("Độ trễ file S3 (p50)", f"{a['lateness_hours']['p50']:.0f} giờ",
                    help="Từ cuối ngày UTC của file tới lúc OpenAQ ghi bản cuối (LastModified)")
        c[1].metric("Độ trễ file S3 (p95)", f"{a['lateness_hours']['p95']:.0f} giờ")
        sc = a["status_counts"]
        c[2].metric("File đến muộn / bị ghi lại", f"{sc['late_new'] + sc['changed']:,}".replace(",", "."),
                    help=f"so với lần liệt kê {str(a['previous_listed_utc'])[:16]} UTC; ngày mới: {sc['new_day']:,}")
        if "openaq" in stream.index:
            c[3].metric("Stream OpenAQ: trễ p95", f"{stream.loc['openaq', 'lag_hours']['p95']:.1f} giờ",
                        help="ingested_at − event_time của bản tin Kafka")
        months = late[late["kind"] == "archive_month"].sort_values("month")
        fig = go.Figure()
        for k, (name, color) in ARCHIVE_STATUS.items():
            fig.add_trace(go.Bar(x=pd.to_datetime(months["month"]), y=months[k], name=name, marker_color=color,
                                 marker_line_width=0, hovertemplate="%{x|%m/%Y}: %{y:,} file<extra>" + name + "</extra>"))
        style(fig, height=260, barmode="stack", legend=dict(orientation="h", y=1.2), yaxis_title="File S3",
              xaxis=dict(dtick="M1", tickformat="%m/%Y"))
        st.plotly_chart(fig, use_container_width=True)
    plan = late[late["kind"] == "plan"] if len(late) else late
    if len(plan):
        layers = plan.iloc[0]["layers"]
        st.caption("Build lại tăng dần (chỉ tháng bị ảnh hưởng): " + "; ".join(
            f"{k}: {', '.join(v) or '—'}" for k, v in layers.items()))
    if len(versions):
        cur = versions.sort_values("version").groupby(["layer", "month"]).tail(1)
        prev = versions.set_index(["layer", "month", "version"])["rows"]
        cur = cur[cur["version"] > 1].copy()
        if len(cur):
            cur["Δ dòng"] = [r["rows"] - prev.get((r["layer"], r["month"], r["parent"]), r["rows"])
                             if r["parent"] else 0 for _, r in cur.iterrows()]
            t = cur.assign(layer=cur["layer"].map(LAYER_VI))[["layer", "month", "version", "action", "run_id",
                                                               "rows", "Δ dòng"]]
            t.columns = ["Tầng", "Tháng", "Version", "Loại", "Run", "Dòng", "Δ dòng"]
            st.dataframe(t.sort_values(["Tháng", "Tầng"]), hide_index=True, use_container_width=True)
            st.caption("Bản cũ của mỗi tháng giữ bằng hardlink trong `_versions/`; quay lại bằng "
                       "`lake_versions.py restore` hoặc `rollback-run`.")
    if len(backups):
        b = backups.sort_values("backup").iloc[-1]
        c = st.columns(4)
        c[0].metric("Backup MongoDB gần nhất", str(b["backup"])[:16].replace("T", " "))
        c[1].metric("Dung lượng / thời gian dump", f"{b['archive_bytes'] / 1e9:.1f} GB · {b['dump_seconds'] / 60:.0f} phút")
        ok = b.get("drill_ok")
        c[2].metric("Thử khôi phục", "Đạt" if ok else ("Không đạt" if ok is False else "Chưa thử"))
        if pd.notna(b.get("rto_seconds")):
            c[3].metric("RTO (khôi phục dữ liệu)", f"{b['rto_seconds'] / 60:.0f} phút")
