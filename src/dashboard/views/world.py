"""Global daily measurements and a comparison with Vietnam."""

from datetime import date

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.ui import heading, insight

from src.dashboard.common import (POLLUTANT_LABEL, SERIES, UNIT_NOTE, collection, locations, style,
                                  world_day, world_days)

from src.serving.tiered_read import around, hourly_series

# sequential scale (one hue, light -> dark) for magnitude on the world map
SEQ = [[0, "#fde9c9"], [0.35, "#f6a35c"], [0.7, "#d4512b"], [1, "#7a1d12"]]
TIER_LABEL = {"hot": "Hot storage (MongoDB)", "cold": "Cold storage (Gold Parquet)"}


@st.cache_data(ttl=600, show_spinner="Loading hourly measurements…")
def hourly_around(location_id, parameter, day):
    """±3 days of hourly values, from whichever tier holds them."""
    return hourly_series(location_id, parameter, *around(day))


def render():
    heading("Global air quality", "Historical observations", "How do daily concentrations in Vietnam compare with reporting stations worldwide?")
    c1, c2 = st.columns([1, 3])
    param = c1.selectbox("Pollutant", ["pm25", "pm10", "o3", "no2", "so2", "co"], format_func=POLLUTANT_LABEL.get)
    first, last = world_days(param)
    day = c2.date_input("Date", value=min(last, date(2025, 1, 15)), min_value=first, max_value=last,
                        format="DD/MM/YYYY")

    global_sample = (param, day) == ("pm25", date(2025, 1, 15))
    if not global_sample:
        st.info("This local snapshot includes worldwide daily readings only for PM2.5 on 15 Jan 2025. "
                "Other selections cover only the available Vietnamese stations.")
    d = world_day(param, day)
    if d.empty:
        st.info("No measurements available for this date.")
        return
    d = d.merge(locations().drop(columns=["is_vn"]), on="location_id", how="inner")
    v = d["value_mean"]
    cap = float(np.nanpercentile(v, 98)) if len(v) else 1.0

    unit = "µg/m³" if param in ("pm25", "pm10") else "ppm"
    k = st.columns(4)
    k[0].metric("Reporting locations", f"{len(d):,}")
    k[1].metric("Global median", f"{v.median():.3g}" if global_sample else "—")
    vn = d[d["is_vn"]]
    k[2].metric("Vietnam median", f"{vn['value_mean'].median():.3g}" if len(vn) else "—", help=f"{len(vn)} stations in Vietnam")
    k[3].metric("Map color limit", f"{cap:.3g}")

    summary = f"The median daily {POLLUTANT_LABEL[param]} concentration was {v.median():.3g} {unit}"
    if global_sample:
        summary += " worldwide"
        if len(vn):
            summary += f" and {vn['value_mean'].median():.3g} {unit} in Vietnam"
    else:
        summary += " at the available stations in Vietnam"
    insight(f"{day:%d %b %Y}", summary + ".")
    sections = st.tabs(['Station map', 'Distribution and ranking', 'Hourly data', 'Monthly PM2.5'])
    with sections[0]:
        fig = go.Figure(go.Scattergeo(
            lat=d["lat"], lon=d["lon"], mode="markers",
            marker=dict(size=4, color=v.clip(upper=cap), colorscale=SEQ, cmin=0, cmax=cap, opacity=0.85,
                        colorbar=dict(title=POLLUTANT_LABEL[param], thickness=10)),
            customdata=list(zip(d["name"], v.round(2))),
            hovertemplate="%{customdata[0]}: %{customdata[1]}<extra></extra>"))
        fig.update_geos(projection_type="natural earth", showcountries=True, countrycolor="rgba(128,128,128,0.5)",
                        showland=True, landcolor="rgba(200,200,200,0.15)", showocean=False, bgcolor="rgba(0,0,0,0)")
        fig.update_layout(height=520, margin=dict(l=0, r=0, t=0, b=0), paper_bgcolor="rgba(0,0,0,0)")
        st.plotly_chart(fig, use_container_width=True)
        st.caption(UNIT_NOTE + f" The last histogram bin includes values above the 98th percentile ({cap:.1f}). The color scale stops there to preserve contrast.")

    with sections[1]:
        a, b = st.columns(2)
        with a:
            st.subheader("Daily distribution")
            fig = go.Figure()
            fig.add_trace(go.Histogram(x=d.loc[~d["is_vn"], "value_mean"].clip(upper=cap), name="Outside Vietnam",
                                       histnorm="percent", marker_color=SERIES[0], opacity=0.75,
                                       xbins=dict(start=0, end=cap * 1.001, size=cap / 40)))
            if len(vn):
                fig.add_trace(go.Histogram(x=vn["value_mean"].clip(upper=cap), name="Vietnam", histnorm="percent",
                                           marker_color=SERIES[1], opacity=0.75,
                                           xbins=dict(start=0, end=cap * 1.001, size=cap / 40)))
            style(fig, height=320, barmode="overlay", xaxis_title=POLLUTANT_LABEL[param], yaxis_title="% of locations",
                  legend=dict(orientation="h", y=1.12))
            st.plotly_chart(fig, use_container_width=True)
        with b:
            st.subheader("Highest values of the day")
            top = d.sort_values("value_mean", ascending=False).head(15)[["name", "value_mean", "hours"]]
            top.columns = ["Location", "Daily mean", "Hours"]
            top["Daily mean"] = top["Daily mean"].round(2)
            st.dataframe(top, hide_index=True, use_container_width=True, height=320)
            st.caption("Exceptionally high daily concentrations may indicate sensor errors that passed the Silver checks. "
                       "Investigate these readings before drawing conclusions.")

    with sections[2]:
        st.subheader("Hourly measurements around the selected date")
        pool = pd.concat([d.sort_values("value_mean", ascending=False).head(15), vn]).drop_duplicates("location_id")
        names = dict(zip(pool["location_id"], pool["name"]))
        pick = st.selectbox("Location (top 15 in this sample and stations in Vietnam)", list(names), format_func=names.get)
        s, info = hourly_around(int(pick), param, day)
        if s.empty:
            st.info("No hourly data for this location around the selected date.")
        else:
            fig = go.Figure()
            for i, tier in enumerate(["cold", "hot"]):
                p = s[s["tier"] == tier]
                if len(p):
                    fig.add_trace(go.Scatter(x=p["hour_utc"], y=p["value_mean"], mode="lines", name=TIER_LABEL[tier],
                                             line=dict(width=1.5, color=SERIES[i])))
            style(fig, height=300, yaxis_title=POLLUTANT_LABEL[param], legend=dict(orientation="h", y=1.15))
            st.plotly_chart(fig, use_container_width=True)
        st.caption("MongoDB stores the latest 12 months of global hourly data. Older records come "
                   "from the relevant monthly Gold Parquet partitions. This query read "
                   + "; ".join(f"{TIER_LABEL[i['tier']]} {i['rows']} hours, {i['ms']} ms" for i in info) + ".")

    with sections[3]:
        st.subheader("Monthly PM2.5 in Vietnam and the rest of the world")
        m = collection("pm25_monthly", sort="month")
        if not m.empty:
            m["month"] = pd.to_datetime(m["month"])
            fig = go.Figure()
            for i, (flag, label) in enumerate([(False, "Rest of the world"), (True, "Vietnam")]):
                s = m[m["is_vn"] == flag]
                fig.add_trace(go.Scatter(x=s["month"], y=s["median"], mode="lines", name=label,
                                         line=dict(width=2, color=SERIES[i]), customdata=s["stations"],
                                         hovertemplate="%{x|%m/%Y}: median %{y:.1f} µg/m³ (%{customdata} stations)<extra>" + label + "</extra>"))
            style(fig, height=340, yaxis_title="Median daily PM2.5 (µg/m³)", hovermode="x unified",
                  legend=dict(orientation="h", y=1.12))
            st.plotly_chart(fig, use_container_width=True)
            st.caption("The `pm25_monthly` summary uses valid Gold station-days and excludes days flagged by sensor quality checks. "
                       "Few stations in Vietnam reported before 2024.")
