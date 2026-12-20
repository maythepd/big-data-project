"""AQI forecasts and early warnings for the next 24 hours."""

import math

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

from src.dashboard.ui import heading, insight

from src.dashboard.common import (BANDS, BASEMAP_LAYERS, NEUTRAL, SERIES, band, band_colors, band_names,
                                  ml_frame, ml_metrics, stations, std_state, style)

RUN_CMD = ("docker compose -f docker-compose.spark.yml run --rm spark-lake \\\n"
           "    /opt/spark/bin/spark-submit --driver-memory 4g src/ml/aqi_forecast.py\n"
           "python -m src.serving.load_ml")
FEATURE_LABEL = {"lag": "AQI {} hours earlier", "mean6": "Mean over the past 6 hours", "mean24": "Mean over the past 24 hours", "min24": "Minimum over the past 24 hours",
              "max24": "Maximum over the past 24 hours", "d3": "Change over 3 hours", "d24": "Change over 24 hours",
              "pm25_1h": "PM2.5", "pm10_1h": "PM10", "o3_1h": "O₃", "no2_1h": "NO₂", "co_1h": "CO", "so2_1h": "SO₂",
              "hour_local": "Hour of day", "target_hour_local": "Forecast hour", "dow": "Day of week",
              "lat": "Latitude", "lon": "Longitude", "h": "Hours ahead"}
LEVELS = ["▲ Alert", "△ Watch", "Normal"]


def feature_label(name, std):
    if name == f"aqi_{std}":
        return "AQI at issue time"
    key = name.removeprefix(f"{std}_")
    if key.startswith("lag"):
        return FEATURE_LABEL["lag"].format(key[3:])
    return FEATURE_LABEL.get(key, name)


def level(p, thr):
    return LEVELS[0] if p >= thr else LEVELS[1] if p >= thr / 2 else LEVELS[2]


def fmt_pct(v):
    return "—" if v is None or (isinstance(v, float) and math.isnan(v)) else f"{v:.0%}"


def band_backdrop(fig, std, top, row=None):
    """Faint AQI band stripes behind a chart, up to `top`."""
    lo = 0
    for hi, _, color in BANDS[std]:
        if lo >= top:
            break
        fig.add_hrect(y0=lo, y1=min(hi, top), fillcolor=color, opacity=0.08, line_width=0, layer="below",
                      **({"row": row, "col": 1} if row else {}))
        lo = hi


def station_map(per, std):
    fig = go.Figure()
    colors = band_colors(std)
    for name in band_names(std):
        part = per[per["band"] == name]
        if part.empty:
            continue
        size = part["level"].map({LEVELS[0]: 20, LEVELS[1]: 16}).fillna(13)
        fig.add_trace(go.Scattermapbox(lat=part["lat"], lon=part["lon"], mode="markers", showlegend=False,
                                       hoverinfo="skip", marker=dict(size=size + 4, color="#333333", opacity=0.9)))
        fig.add_trace(go.Scattermapbox(
            lat=part["lat"], lon=part["lon"], mode="markers", name=name, marker=dict(size=size, color=colors[name]),
            customdata=list(zip(part["name"], part["peak"].round(0), part["peak_vn"].dt.strftime("%H:%M %d/%m/%Y"),
                                part["p_warn"].map(fmt_pct), part["level"])),
            hovertemplate="<b>%{customdata[0]}</b><br>24-hour peak AQI: %{customdata[1]} at %{customdata[2]}"
                          "<br>Probability of exceeding the threshold: %{customdata[3]} · %{customdata[4]}<extra></extra>"))
    fig.update_layout(mapbox=dict(style="white-bg", layers=BASEMAP_LAYERS, center=dict(lat=16, lon=106), zoom=4.4),
                      height=470, margin=dict(l=0, r=0, t=0, b=0), paper_bgcolor="rgba(0,0,0,0)",
                      legend=dict(title="Peak forecast AQI", orientation="h", y=-0.02))
    return fig


def render():
    std, aqi_col, _, std_label = std_state()
    heading("Forecasts and early warnings", "Historical forecasts", f"{std_label} · Each 24-hour forecast starts at that station’s last reading.", standard=std)
    mt = ml_metrics()
    if std not in mt:
        st.info("No model results in MongoDB yet. Train the models with Spark and load the results into MongoDB.")
        st.code(RUN_CMD, language="bash")
        return
    run, m = mt["run"], mt[std]
    risk, thr, above = m["risk"], m["risk"]["threshold"], m["risk"]["warn_above"]
    d, sp = run["data"], run["split"]
    fc, wn = ml_frame("ml_forecast", std), ml_frame("ml_warning", std)
    names = stations().set_index("location_id")
    peak = fc.loc[fc.groupby("location_id")["pred"].idxmax(), ["location_id", "pred", "target_vn"]]
    per = (wn.merge(peak.rename(columns={"pred": "peak", "target_vn": "peak_vn"}), on="location_id")
             .join(names[["name", "lat", "lon"]], on="location_id"))
    per["name"] = per["name"].fillna(per["location_id"].astype(str))
    per["band"] = [band(v, std)[0] for v in per["peak"]]
    per["level"] = [level(p, thr) for p in per["p_warn"]]
    per = per.sort_values(["p_warn", "peak"], ascending=False)

    # ---------------------------------------------------------------- 1. all stations
    issued = per["issued_vn"]
    k = st.columns(4)
    k[0].metric("Stations on alert", int((per["level"] == LEVELS[0]).sum()), help=f"Probability that AQI exceeds {above} ≥ {thr:.0%}")
    k[1].metric("Stations on watch", int((per["level"] == LEVELS[1]).sum()), help=f"Probability ≥ {thr / 2:.0%}")
    top = per.sort_values("peak", ascending=False).iloc[0]
    k[2].metric("Peak forecast AQI", f"{top['peak']:.0f}", help=f"{top['name']}, {top['peak_vn']:%H:%M %d/%m/%Y}")
    k[3].metric("Latest issue time", f"{per['issued_vn'].max():%H:%M %d/%m/%Y}")
    insight("Highest forecast", f"The model predicted AQI {top['peak']:.0f} at {top['name']} "
            f"({top['band']}) for {top['peak_vn']:%H:%M on %d %b %Y}. "
            f"Issue times vary across {len(per)} stations. These are archived predictions.",
            band(top['peak'], std)[1])
    st.caption(f"Alert if the chance of exceeding AQI {above} is at least {thr:.0%}. "
               f"Watch starts at {thr / 2:.0%}. All times are UTC+7.")
    sections = st.tabs(['Alert map', 'Station forecast', 'Model performance', 'Compare models'])
    with sections[0]:
        c1, c2 = st.columns([3, 2])
        with c1:
            st.plotly_chart(station_map(per, std), use_container_width=True)
            st.caption("Colors show the highest forecast AQI band over the next 24 hours. Larger markers indicate an alert or watch at issue time.")
        with c2:
            table = per.assign(issued=per["issued_vn"].dt.strftime("%H:%M %d/%m/%Y"))[
                ["name", "level", "p_warn", "aqi_now", "peak", "band", "issued"]]
            st.dataframe(table, hide_index=True, use_container_width=True, height=470, column_config={
                "name": "Station", "level": "Alert",
                "p_warn": st.column_config.ProgressColumn(f"P(AQI > {above})", min_value=0, max_value=1, format="percent"),
                "aqi_now": st.column_config.NumberColumn("AQI at issue", format="%.0f"),
                "peak": st.column_config.NumberColumn("Forecast peak", format="%.0f"),
                "band": "Band", "issued": "Issued at"})

    with sections[1]:
        # ---------------------------------------------------------------- 2. one station
        st.subheader("Choose a station to inspect its forecast")
        sel = st.selectbox("Station", per["location_id"].tolist(), format_func=lambda i: per.set_index("location_id").at[i, "name"])
        row = per.set_index("location_id").loc[sel]
        st.caption(f"Station forecast issued (UTC+7) · {row['issued_vn']:%H:%M %d/%m/%Y}")
        f = fc[fc["location_id"] == sel].sort_values("h")
        k = st.columns(3)
        k[0].metric("AQI at issue", f"{row['aqi_now']:.0f}", help=band(row["aqi_now"], std)[0])
        k[1].metric("24-hour peak", f"{row['peak']:.0f}", help=f"{row['band']} at {row['peak_vn']:%H:%M %d/%m/%Y}")
        k[2].metric(f"Probability above {above}", fmt_pct(row["p_warn"]), help=row["level"])
        a, b = st.columns([3, 2])
        with a:
            st.subheader(f"{std_label}: past 48 hours and next 24 hours")
            h = ml_frame("ml_recent", std)
            h = h[h["location_id"] == sel].sort_values("hour_vn").rename(columns={"aqi": aqi_col})
            fig = go.Figure()
            x_band = pd.concat([f["target_vn"], f["target_vn"][::-1]])
            fig.add_trace(go.Scatter(x=x_band, y=pd.concat([f["hi"], f["lo"][::-1]]), fill="toself", line_width=0,
                                     fillcolor="rgba(42,120,214,0.18)", name="10th–90th percentile", hoverinfo="skip"))
            fig.add_trace(go.Scatter(x=h["hour_vn"], y=h[aqi_col], mode="lines", name="Observed",
                                     line=dict(width=2, color=NEUTRAL), hovertemplate="%{x|%H:%M %d/%m}: AQI %{y:.0f}<extra></extra>"))
            fig.add_trace(go.Scatter(x=[row["issued_vn"]] + f["target_vn"].tolist(), y=[row["aqi_now"]] + f["pred"].tolist(),
                                     mode="lines+markers", name="Forecast", line=dict(width=2, color=SERIES[0], dash="dash"),
                                     marker=dict(size=6), hovertemplate="%{x|%d %b %H:%M}: forecast %{y:.0f}<extra></extra>"))
            top_y = max(f["hi"].max(), h[aqi_col].max() if len(h) else 0, 60) * 1.1
            band_backdrop(fig, std, top_y)
            fig.add_vline(x=row["issued_vn"], line=dict(width=1, color="#8c8c8c", dash="dot"))
            style(fig, height=360, yaxis=dict(title="AQI", range=[0, top_y]), legend=dict(orientation="h", y=1.12))
            st.plotly_chart(fig, use_container_width=True)
            st.caption("The interval reflects the 10th to 90th percentiles of test errors at this forecast horizon. Background colors show AQI bands.")
        with b:
            st.subheader("Peak AQI band over the next 24 hours")
            probs = list(row["band_probs"]) + [0.0] * (len(BANDS[std]) - len(row["band_probs"]))
            fig = go.Figure(go.Bar(x=band_names(std), y=probs, marker_color=[c for _, _, c in BANDS[std]],
                                   marker_line=dict(width=1, color="#555555"),
                                   hovertemplate="%{x}: %{y:.0%}<extra></extra>"))
            style(fig, height=360, yaxis=dict(title="Probability", tickformat=".0%", range=[0, 1]))
            st.plotly_chart(fig, use_container_width=True)
            st.caption(f"The random forest predicts the highest AQI band in the next 24 hours. An alert is issued when the combined probability of bands "
                       f"above {above} ≥ {thr:.0%} (threshold tuned on validation data to reduce missed alerts).")

    with sections[2]:
        # ---------------------------------------------------------------- 3. evaluation
        st.subheader("How accurate were the forecasts?")
        st.caption("MAE is the average absolute error in AQI points. Lower is better. "
                   "The persistence baseline assumes AQI stays at its last observed value.")
        st.caption(f"Spark MLlib run `{run['run_id']}`. Trained on {d['rows']:,} station-hours from "
                   f"{d['stations']:,} stations worldwide ({d['vn_stations']} in Vietnam), {d['first_hour'][:10]} → "
                   f"{d['last_hour'][:10]}. Testing uses previously unseen observations from {sp['test_start'][:10]} onward. "
                   "Each forecast starts at the last observation for that station.")
        scope = st.radio("Evaluation sample", ["vn", "all"], horizontal=True,
                         format_func=lambda s: "Stations in Vietnam" if s == "vn" else "All sampled stations")
        bh = pd.DataFrame(m["forecast"]["by_h"])
        bh = bh[bh["scope"] == scope].sort_values("h")
        c1, c2 = st.columns(2)
        with c1:
            st.subheader("Forecast error by horizon")
            fig = go.Figure()
            for col, label, color, dash in [("mae", "GBT model", SERIES[0], "solid"),
                                            ("mae_persistence", "Persistence", SERIES[1], "dot"),
                                            ("mae_mean24", "Previous 24-hour mean", SERIES[2], "dash")]:
                fig.add_trace(go.Scatter(x=bh["h"], y=bh[col], name=label, mode="lines+markers",
                                         line=dict(width=2, color=color, dash=dash), marker=dict(size=6),
                                         hovertemplate="%{x} hours ahead: error %{y:.1f}<extra>" + label + "</extra>"))
            style(fig, height=340, xaxis=dict(title="Hours ahead", dtick=3),
                  yaxis=dict(title="Mean absolute error (AQI points)", rangemode="tozero"), legend=dict(orientation="h", y=1.15))
            st.plotly_chart(fig, use_container_width=True)
            if len(bh):
                last = bh.iloc[-1]
                gain = 1 - last["mae"] / last["mae_persistence"] if last["mae_persistence"] else 0
                st.caption(f"At {int(last['h'])} hours ahead, MAE is {last['mae']:.1f} vs. {last['mae_persistence']:.1f} "
                           f"for persistence ({'lower' if gain >= 0 else 'higher'} by {abs(gain):.0%}), "
                           f"across {int(last['n']):,} forecasts.")
        with c2:
            st.subheader("Forecasts vs. observations on the test set")
            bt = ml_frame("ml_backtest", std)
            hsel = st.radio("Forecast horizon", [1, 6, 24], index=1, horizontal=True, format_func=lambda v: f"+{v}h")
            bt = bt[(bt["location_id"] == sel) & (bt["h"] == hsel)].sort_values("target_vn")
            fig = go.Figure()
            fig.add_trace(go.Scatter(x=bt["target_vn"], y=bt["actual"], name="Observed", mode="lines",
                                     line=dict(width=2, color=NEUTRAL), hovertemplate="%{x|%d %b %H:%M}: %{y:.0f}<extra>Observed</extra>"))
            fig.add_trace(go.Scatter(x=bt["target_vn"], y=bt["pred"], name=f"Forecast (+{hsel}h)", mode="lines",
                                     line=dict(width=2, color=SERIES[0]),
                                     hovertemplate="%{x|%d %b %H:%M}: %{y:.0f}<extra>Forecast</extra>"))
            style(fig, height=340, yaxis=dict(title="AQI", rangemode="tozero"), legend=dict(orientation="h", y=1.15))
            st.plotly_chart(fig, use_container_width=True)
            st.caption(f"{row['name']}. These hours were held out of training." if len(bt)
                       else "This station has no observations in the test period.")

        st.subheader(f"Early warning · AQI above {above} in the next 24 hours")
        w, base, lead = risk["warning"].get(scope, {}), risk["baseline"].get(scope, {}), risk["lead"]
        rows = [dict(cach="Random forest", precision=w.get("precision"), recall=w.get("recall"), f1=w.get("f1")),
                dict(cach=f"Baseline: previous 24-hour peak above {above}", precision=base.get("precision"), recall=base.get("recall"),
                     f1=base.get("f1"))]
        if scope == "vn":
            for r, key in zip(rows, ("model", "baseline")):
                r["episodes"] = f"{lead[key]['warned']}/{lead[key]['episodes']}"
                r["lead"] = lead[key]["median_lead_h"]
        c1, c2 = st.columns([3, 2])
        with c1:
            st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True, column_config={
                "cach": "Alert method",
                "precision": st.column_config.NumberColumn("Precision", format="percent", help="precision"),
                "recall": st.column_config.NumberColumn("Recall", format="percent", help="Share of hours with a future exceedance that triggered an alert"),
                "f1": st.column_config.NumberColumn("F1", format="%.2f"),
                "episodes": st.column_config.TextColumn("Episodes predicted", help="An episode starts when AQI exceeds the threshold"),
                "lead": st.column_config.NumberColumn("Median lead time (hours)", format="%.0f")})
            st.caption(f"Probability threshold {thr:.0%}, selected on three validation days ({'stations in Vietnam' if risk.get('threshold_scope') == 'vn' else 'all stations'}) "
                       "using F2, which gives more weight to missed events than to false alarms.")
        with c2:
            cv = pd.DataFrame(risk["curve"].get(scope, []))
            fig = go.Figure()
            for col, label, color in [("precision", "Precision", SERIES[0]), ("recall", "Recall", SERIES[1])]:
                if col in cv:
                    fig.add_trace(go.Scatter(x=cv["threshold"], y=cv[col], name=label, mode="lines",
                                             line=dict(width=2, color=color),
                                             hovertemplate="Threshold %{x:.0%}: %{y:.0%}<extra>" + label + "</extra>"))
            fig.add_vline(x=thr, line=dict(width=1, color="#8c8c8c", dash="dot"))
            style(fig, height=280, xaxis=dict(title="Probability threshold", tickformat=".0%"),
                  yaxis=dict(tickformat=".0%", range=[0, 1]), legend=dict(orientation="h", y=1.2))
            st.plotly_chart(fig, use_container_width=True)

        wb = ml_frame("ml_warning_backtest", std)
        wb = wb[wb["location_id"] == sel].sort_values("hour_vn")
        if len(wb):
            fig = make_subplots(rows=2, cols=1, shared_xaxes=True, row_heights=[0.6, 0.4], vertical_spacing=0.06)
            fig.add_trace(go.Scatter(x=wb["hour_vn"], y=wb["aqi"], name="Observed AQI", mode="lines",
                                     line=dict(width=2, color=NEUTRAL), hovertemplate="%{x|%H:%M %d/%m}: AQI %{y:.0f}<extra></extra>"),
                          row=1, col=1)
            fig.add_hline(y=above, line=dict(width=1, color="#ff0000", dash="dash"), row=1, col=1)
            fig.add_trace(go.Scatter(x=wb["hour_vn"], y=wb["p_warn"], name="Exceedance probability", mode="lines",
                                     line=dict(width=2, color=SERIES[0]), hovertemplate="%{x|%H:%M %d/%m}: %{y:.0%}<extra></extra>"),
                          row=2, col=1)
            on = wb[wb["warn"].astype(bool)]
            fig.add_trace(go.Scatter(x=on["hour_vn"], y=on["p_warn"], name="Alert issued", mode="markers",
                                     marker=dict(size=8, color=SERIES[1], symbol="triangle-up"),
                                     hovertemplate="%{x|%d %b %H:%M}: alert<extra></extra>"), row=2, col=1)
            fig.add_hline(y=thr, line=dict(width=1, color="#8c8c8c", dash="dot"), row=2, col=1)
            style(fig, height=380, legend=dict(orientation="h", y=1.1))
            fig.update_yaxes(title_text="AQI", rangemode="tozero", row=1, col=1)
            fig.update_yaxes(title_text="Probability", tickformat=".0%", range=[0, 1], row=2, col=1)
            st.plotly_chart(fig, use_container_width=True)
            st.caption(f"Test period for the selected station. The upper chart shows observed AQI and the threshold of {above}. The lower chart shows the hourly probability "
                       "of exceeding that threshold in the next 24 hours. A timely warning precedes the crossing.")

        c1, c2, c3 = st.columns(3)
        conf = risk["confusion"].get(scope)
        with c1:
            st.subheader("Predicted vs. observed bands")
            if conf:
                mat = pd.DataFrame(conf, index=band_names(std), columns=band_names(std))
                keep = mat.sum(axis=1) > 0
                pct = mat.div(mat.sum(axis=1).where(keep), axis=0).loc[keep]
                fig = go.Figure(go.Heatmap(z=pct.values, x=pct.columns, y=pct.index, colorscale="Blues", zmin=0, zmax=1,
                                           text=mat.loc[keep].values, xgap=2, ygap=2, showscale=False,
                                           hovertemplate="Observed %{y}, predicted %{x}: %{z:.0%} (%{text})<extra></extra>"))
                style(fig, height=320, xaxis=dict(title="Predicted", showgrid=False),
                      yaxis=dict(title="Observed", autorange="reversed", showgrid=False))
                st.plotly_chart(fig, use_container_width=True)
                sc = risk["bands"][scope]
                st.caption(f"Band accuracy {sc['accuracy']:.0%}, macro F1 {sc['macro_f1']:.2f} "
                           f"({sc['n']:,} hours). Each row sums to 100%.")
        for col, (title, imp) in zip((c2, c3), [("Forecast drivers", m["forecast"]["importances"]),
                                                ("Alert drivers", risk["importances"])]):
            with col:
                st.subheader(title)
                top = pd.DataFrame(imp[:10], columns=["f", "v"])[::-1]
                fig = go.Figure(go.Bar(x=top["v"], y=[feature_label(n, std) for n in top["f"]], orientation="h",
                                       marker_color=NEUTRAL, marker_line_width=0,
                                       hovertemplate="%{y}: %{x:.1%}<extra></extra>"))
                style(fig, height=320, xaxis=dict(title="Importance", tickformat=".0%"))
                st.plotly_chart(fig, use_container_width=True)

    with sections[3]:
        comparison_block(mt.get("comparison"), std, above)

MODELS = [("spark", "Spark MLlib (GBT / random forest)", SERIES[0]), ("xgboost", "XGBoost (GPU)", SERIES[1]),
          ("lstm", "Lightweight LSTM (GPU)", SERIES[2])]


def comparison_block(cmp, std, above):
    """Spark models next to XGBoost and an LSTM on the same Vietnam test hours (src/ml/compare_models.py)."""
    st.header("Comparison with XGBoost and LSTM")
    if not cmp or std not in cmp.get("std", {}):
        st.info("No comparison available. Run `python -m src.ml.compare_models` after training, then reload "
                "`python -m src.serving.load_ml`.")
        return
    r = cmp["std"][std]
    st.caption("The models use the same data and time split. The LSTM reads the previous 24 hours directly. "
               f"Evaluation uses test hours from stations in Vietnam. XGBoost and LSTM ran on GPU ({cmp['device']}).")
    c1, c2 = st.columns([3, 2])
    with c1:
        fig = go.Figure()
        first = None
        for key, label, color in MODELS:
            if key not in r:
                continue
            f = r[key]["forecast"] if key != "lstm" else r[key]
            bh = pd.DataFrame(f["by_h"]).sort_values("h")
            first = bh if first is None else first
            fig.add_trace(go.Scatter(x=bh["h"], y=bh["mae"], name=label, mode="lines+markers",
                                     line=dict(width=2, color=color), marker=dict(size=6),
                                     hovertemplate="%{x} hours ahead: %{y:.1f}<extra>" + label + "</extra>"))
        if first is not None:
            fig.add_trace(go.Scatter(x=first["h"], y=first["mae_persistence"], name="Persistence",
                                     mode="lines", line=dict(width=2, color="#8c8c8c", dash="dot"),
                                     hovertemplate="%{x} hours ahead: %{y:.1f}<extra>Persistence</extra>"))
        style(fig, height=340, xaxis=dict(title="Hours ahead", dtick=3),
              yaxis=dict(title="Mean absolute error (AQI points)", rangemode="tozero"), legend=dict(orientation="h", y=1.15))
        st.plotly_chart(fig, use_container_width=True)
    with c2:
        rows = []
        for key, label, _ in MODELS:
            if key not in r:
                continue
            f = r[key]["forecast"] if key != "lstm" else r[key]
            bh = {b["h"]: b["mae"] for b in f["by_h"]}
            w = r[key]["warning"]
            ld = w.get("lead") or {}
            rows.append(dict(model=label, h1=bh.get(1), h6=bh.get(6), h24=bh.get(24),
                             f1=(w.get("vn") or {}).get("f1"), recall=(w.get("vn") or {}).get("recall"),
                             episodes=f"{ld.get('warned', '—')}/{ld.get('episodes', '—')}",
                             seconds=f.get("seconds")))
        base = r["spark"].get("baseline_warning", {})
        rows.append(dict(model=f"Baseline: previous 24-hour peak above {above}", f1=(base.get("vn") or {}).get("f1"),
                         recall=(base.get("vn") or {}).get("recall"),
                         episodes=f"{(base.get('lead') or {}).get('warned', '—')}/{(base.get('lead') or {}).get('episodes', '—')}"))
        st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True, column_config={
            "model": "Model",
            "h1": st.column_config.NumberColumn("1-hour MAE", format="%.1f"),
            "h6": st.column_config.NumberColumn("6-hour MAE", format="%.1f"),
            "h24": st.column_config.NumberColumn("24-hour MAE", format="%.1f"),
            "f1": st.column_config.NumberColumn("Alert F1", format="%.2f"),
            "recall": st.column_config.NumberColumn("Recall", format="percent"),
            "episodes": st.column_config.TextColumn("Episodes predicted"),
            "seconds": st.column_config.NumberColumn("Training time (s)", format="%d")})
        st.caption("The LSTM raises an alert if its highest forecast for the next 24 hours exceeds the threshold. Training times "
                   "differ by hardware. Spark used CPU, while XGBoost and LSTM used GPU.")
