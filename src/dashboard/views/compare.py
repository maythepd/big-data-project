"""Compare daily concentrations, monthly AQI and days in each band."""

from datetime import date

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.ui import heading, insight

from src.dashboard.common import (BANDS, POLLUTANT_LABEL, SERIES, band, band_names, stations,
                                  std_state, style, vn_daily, vn_daily_aqi)


def render():
    std, aqi_col, _, std_label = std_state()
    heading("Station comparison", "Historical observations", "Which stations recorded the highest concentrations over the selected period?", standard=std)
    daily = vn_daily_aqi()
    with_aqi = daily[daily[aqi_col].notna()]
    days_per = with_aqi.groupby("location_id").size().sort_values(ascending=False)
    names = stations().set_index("location_id")["name"].to_dict()

    c1, c2, c3 = st.columns([3, 1, 2])
    lo, hi = with_aqi["date"].min().date(), with_aqi["date"].max().date()
    rng = c3.date_input("Date range", value=(max(lo, date(2024, 1, 1)), min(hi, date(2025, 3, 31))),
                        min_value=lo, max_value=hi, format="DD/MM/YYYY")
    if isinstance(rng, tuple) and len(rng) == 2:      # default stations: most days inside the range
        inside = with_aqi[(with_aqi["date"] >= pd.Timestamp(rng[0])) & (with_aqi["date"] <= pd.Timestamp(rng[1]))]
        default = inside.groupby("location_id").size().sort_values(ascending=False).index[:4].tolist()
    else:
        default = days_per.index[:4].tolist()
    pick = c1.multiselect("Stations (up to 5)", days_per.index.tolist(), default=default,
                          max_selections=5, format_func=lambda i: str(names.get(i, i)))
    param = c2.selectbox("Pollutant", ["pm25", "pm10", "o3", "no2", "co", "so2"], format_func=POLLUTANT_LABEL.get)
    if not pick or not isinstance(rng, tuple) or len(rng) != 2:
        st.info("Select at least one station and a date range.")
        return
    start, end = (pd.Timestamp(x) for x in rng)

    sections = st.tabs(['Pollutant concentrations', 'Overall AQI'])
    with sections[0]:
        conc = vn_daily(param)
        conc = conc[conc["location_id"].isin(pick) & (conc["date"] >= start) & (conc["date"] <= end) & conc["day_valid"]]

        unit = "µg/m³" if param in ("pm25", "pm10") else "ppm"
        conc = conc.dropna(subset=["value_mean"])
        if not conc.empty:
            averages = conc.groupby("location_id")["value_mean"].mean()
            high, low = averages.idxmax(), averages.idxmin()
            peak = conc.loc[conc["value_mean"].idxmax()]
            days = (end - start).days + 1
            valid = len(conc.drop_duplicates(["location_id", "date"]))
            total = days * len(pick)
            k = st.columns(4)
            for col, label, sid in zip(k, ("Highest mean", "Lowest mean"), (high, low)):
                col.metric(label, f"{averages[sid]:.3g} {unit}")
                col.caption(str(names.get(sid, sid)))
            k[2].metric("Highest daily mean", f"{peak['value_mean']:.3g} {unit}")
            k[2].caption(str(names.get(peak['location_id'], peak['location_id'])))
            k[3].metric("Data coverage", f"{valid / total:.1%}")
            k[3].caption(f"{valid:,} of {total:,} station-days")
            insight("Daily peak", f"{names.get(peak['location_id'], peak['location_id'])} recorded "
                    f"{peak['value_mean']:.3g} {unit} of {POLLUTANT_LABEL[param]} on {peak['date']:%d %b %Y}. "
                    f"Data available for {len(averages)} of {len(pick)} selected stations.")
        else:
            st.info("No valid daily concentrations. Try a different pollutant, date range or station.")

        chart, control = st.columns([3, 2])
        chart.subheader(f"{POLLUTANT_LABEL[param]} over time")
        smooth = (end - start).days >= 3 and control.toggle("Show 7-day moving average", value=True,
                           help="Only the chart is smoothed. The cards use daily means.")
        if smooth:
            st.caption("The line averages 7 days, so it can hide daily peaks. Turn off smoothing to match the cards.")
        fig = go.Figure()
        plotted = False
        for i, sid in enumerate(pick):                       # colour follows the station's slot in the pick
            s = conc[conc["location_id"] == sid].set_index("date")["value_mean"].sort_index()
            if s.empty:
                continue
            s = s.asfreq("D")
            y = s.rolling(7, min_periods=4).mean() if smooth else s
            plotted |= bool(y.notna().any())
            fig.add_trace(go.Scatter(x=y.index, y=y, mode="lines+markers" if y.count() < 2 else "lines", name=names.get(sid, sid),
                                     line=dict(width=2, color=SERIES[i]), connectgaps=False,
                                     hovertemplate="%{x|%d/%m/%Y}: %{y:.3~g}<extra>" + str(names.get(sid, sid)) + "</extra>"))
        style(fig, height=380, yaxis_title=f"{POLLUTANT_LABEL[param]} ({unit})", hovermode="x unified",
              legend=dict(orientation="h", y=1.12))
        if smooth and not plotted and not conc.empty:
            st.info("Too few valid days for a weekly average. Turn off smoothing to see daily values.")
        if plotted:
            st.plotly_chart(fig, use_container_width=True)
        st.caption("Each line represents one station. Gaps indicate insufficient coverage.")
        with st.expander("How is this calculated?"):
            st.write("A daily mean requires at least 18 hours of data. Each station average uses its valid days, "
                     "which may differ between stations. Coverage divides valid station-days by all selected "
                     "station-days. The moving average requires at least 4 valid days out of 7. "
                     "Changing the AQI standard only affects the AQI tab.")

    with sections[1]:
        # ---- station x month heatmap of median AQI
        st.subheader(f"Monthly median {std_label} at selected stations")
        d = with_aqi[(with_aqi["date"] >= start) & (with_aqi["date"] <= end)]
        d = d[d["location_id"].isin(pick)]
        if d.empty:
            st.info("No daily AQI for these stations and dates.")
            return
        st.caption("Overall AQI combines pollutants. The pollutant selector only affects the concentration tab.")
        hm = d.assign(month=d["date"].dt.to_period("M").astype(str)).pivot_table(
            index="name", columns="month", values=aqi_col, aggfunc="median")
        hm = hm.loc[hm.notna().sum(axis=1).sort_values(ascending=False).index]
        edges = [0, 50, 100, 150, 200, 300, 500]
        cs = []
        for i, (_, _, col) in enumerate(BANDS[std]):
            cs += [[edges[i] / 500, col], [edges[i + 1] / 500, col]]
        fig = go.Figure(go.Heatmap(z=hm.values, x=hm.columns, y=hm.index, zmin=0, zmax=500, colorscale=cs,
                                   xgap=1, ygap=1, showscale=False,
                                   hovertemplate="%{y} · %{x}: median %{z:.0f}<extra></extra>"))
        style(fig, height=max(300, 18 * len(hm) + 80), yaxis=dict(autorange="reversed", showgrid=False),
              xaxis=dict(showgrid=False))
        st.plotly_chart(fig, use_container_width=True)
        st.caption("Colors follow the selected AQI standard. A blank cell means the station had no valid days that month.")

        # ---- days per band, per station
        st.subheader("Days in each AQI band over the selected period")
        tab = (d.assign(Band=[band(v, std)[0] for v in d[aqi_col]]).pivot_table(
            index="name", columns="Band", values=aqi_col, aggfunc="size", fill_value=0)
            .reindex(columns=band_names(std), fill_value=0))
        tab["Total days"] = tab.sum(axis=1)
        tab["% of days above 100"] = (100 * tab[band_names(std)[2:]].sum(axis=1) / tab["Total days"]).round(1)
        tab.index.name = "Station"
        st.dataframe(tab.sort_values("Total days", ascending=False), use_container_width=True)
