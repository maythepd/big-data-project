"""VN_AQI vs US EPA: the same day scored by both standards."""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.ui import heading, insight

from src.dashboard.common import (BANDS, NEUTRAL, POLLUTANT_LABEL, POLLUTANTS, band, style,
                                  vn_daily_aqi)


def render():
    heading("VN vs. US AQI", "Same readings", "How often do the two standards assign different air quality bands?")
    st.caption("The same daily concentrations are evaluated against Vietnam’s Decision 1459 (Table 2, µg/m³) "
               "and the EPA Technical Assistance Document of May 2026 (Table 6). Overall VN_AQI requires PM2.5 or PM10.")
    d = vn_daily_aqi()
    both = d[d["aqi_vn"].notna() & d["aqi_us"].notna()]

    k = st.columns(4)
    k[0].metric("Matched station-days", f"{len(both):,}")
    k[1].metric("Median US − VN", f"{(both['aqi_us'] - both['aqi_vn']).median():+.0f}")
    same = sum(band(u, "us")[0] == dict(zip([n for _, n, _ in BANDS['vn']], [n for _, n, _ in BANDS['us']]))
               .get(band(v, "vn")[0]) for u, v in zip(both["aqi_us"], both["aqi_vn"]))
    k[2].metric("Same band (1–6)", f"{100 * same / max(len(both), 1):.0f}%")
    k[3].metric("Same dominant pollutant", f"{100 * (both['aqi_us_main'] == both['aqi_vn_main']).mean():.0f}%")

    if both.empty:
        st.info("No dates with both standards available.")
        return
    insight("Different bands", f"The standards disagree on {len(both)-same:,} of {len(both):,} "
            f"station-days ({1 - same / len(both):.1%}). Each station counts once per day.")
    sections = st.tabs(['Daily comparison', 'Pollutant differences'])
    with sections[0]:
        a, b = st.columns(2)
        with a:
            st.subheader("Daily AQI comparison")
            fig = go.Figure(go.Scattergl(x=both["aqi_vn"], y=both["aqi_us"], mode="markers",
                                         marker=dict(size=5, color=NEUTRAL, opacity=0.35),
                                         customdata=list(zip(both["name"], both["date"].dt.strftime("%d/%m/%Y"))),
                                         hovertemplate="%{customdata[0]} %{customdata[1]}<br>VN %{x} · US %{y}<extra></extra>"))
            top = float(max(both["aqi_vn"].max(), both["aqi_us"].max()))
            fig.add_trace(go.Scatter(x=[0, top], y=[0, top], mode="lines", line=dict(width=1, dash="dot", color="#8c8c8c"),
                                     hoverinfo="skip", showlegend=False))
            style(fig, height=420, xaxis=dict(title="VN_AQI", range=[0, 520]),
                  yaxis=dict(title="US EPA AQI", range=[0, 520]), showlegend=False)
            st.plotly_chart(fig, use_container_width=True)
            over = int((both["aqi_us"] > 520).sum())
            st.caption("The dotted line marks equal values. Above it, US AQI is higher. "
                       f"The axis stops at 520. {over} station-days exceed 520 on the US scale. The US scale extrapolates above 500, while VN_AQI stops at 500.")
        with b:
            st.subheader("VN bands (rows) vs. US bands (columns)")
            vn_names = [n for _, n, _ in BANDS["vn"]]
            us_names = [n for _, n, _ in BANDS["us"]]
            m = pd.crosstab(pd.Categorical([band(v, "vn")[0] for v in both["aqi_vn"]], categories=vn_names),
                            pd.Categorical([band(v, "us")[0] for v in both["aqi_us"]], categories=us_names), dropna=False)
            fig = go.Figure(go.Heatmap(z=m.values, x=[f"{i + 1}. {n}" for i, n in enumerate(us_names)],
                                       y=[f"{i + 1}. {n}" for i, n in enumerate(vn_names)], colorscale="Blues",
                                       text=m.values, texttemplate="%{text}", xgap=2, ygap=2, showscale=False,
                                       hovertemplate="VN %{y} · US %{x}: %{z} station-days<extra></extra>"))
            style(fig, height=420, yaxis=dict(autorange="reversed", showgrid=False), xaxis=dict(showgrid=False, tickangle=-25))
            st.plotly_chart(fig, use_container_width=True)
            st.caption("The diagonal shows agreement. To its right, the US standard assigns a more severe band.")

    with sections[1]:
        st.subheader("Median US − VN difference by pollutant")
        rows = []
        for p in POLLUTANTS:
            pair = d[[f"aqi_us_{p}", f"aqi_vn_{p}"]].dropna()
            if len(pair):
                diff = pair[f"aqi_us_{p}"] - pair[f"aqi_vn_{p}"]
                rows.append({"Pollutant": POLLUTANT_LABEL[p], "Station-days": len(pair), "Median US AQI": pair[f"aqi_us_{p}"].median(),
                             "Median VN AQI": pair[f"aqi_vn_{p}"].median(), "Median US − VN": diff.median(),
                             "% US > VN": round(100 * (diff > 0).mean(), 1)})
        st.dataframe(pd.DataFrame(rows), hide_index=True, use_container_width=True)
        st.caption("At AQI 50, the US PM2.5 breakpoint is 9 µg/m³ following the 2024 revision, compared with 25 µg/m³ in Vietnam. "
                   "This can yield a higher US AQI for the same concentration.")
