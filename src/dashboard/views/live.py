"""Live readings from the streaming consumer."""

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from src.dashboard.ui import heading, insight

from src.dashboard.common import BASEMAP_LAYERS, POLLUTANT_LABEL, latest


@st.fragment(run_every=60)
def live_block(streaming=False, focus=None):
    lt = latest()
    if lt.empty:
        st.info("Send a reading to populate the map." if streaming else "No saved observations available.")
        return
    lt["event_time"] = pd.to_datetime(lt["event_time"], utc=True).dt.tz_convert("Asia/Ho_Chi_Minh")
    now = pd.Timestamp.now(tz="Asia/Ho_Chi_Minh")
    lt["Age (minutes)"] = ((now - lt["event_time"]).dt.total_seconds() / 60).round(0)
    k = st.columns([1.1, 1, 1.5, 1])
    k[0].metric("Station–pollutant pairs", len(lt))
    k[1].metric("Source", ", ".join(sorted(lt["source"].unique())))
    k[2].metric("Latest observation", f"{lt['event_time'].max():%H:%M · %d %b}")
    k[3].metric("Within last 2 hours", f"{(lt['Age (minutes)'] <= 120).sum()} / {len(lt)}")
    p = st.selectbox("Pollutant", sorted(lt["parameter"].unique()), format_func=lambda v: POLLUTANT_LABEL.get(v, v))
    selected = lt[lt["parameter"] == p]
    sub = selected.dropna(subset=["lat", "lon"])
    insight("Last recorded", f"{selected['event_time'].max():%H:%M:%S on %d %b %Y} · "
            f"{selected['station_id'].nunique()} stations reported {POLLUTANT_LABEL.get(p, p)}. "
            f"{len(sub)} readings have map coordinates.")
    st.caption("The cards cover all pollutants. The map and table follow the selected pollutant.")

    sections = st.tabs(['Station map', 'Reading details'])
    with sections[0]:
        fig = go.Figure(go.Scattermapbox(lat=sub["lat"], lon=sub["lon"], mode="markers",
                                         marker=dict(size=12, color=sub["value"], colorscale="YlOrRd", showscale=True),
                                         customdata=list(zip(sub["station_id"], sub["value"], sub["event_time"].dt.strftime("%H:%M %d/%m"))),
                                         hovertemplate="%{customdata[0]}: %{customdata[1]} (%{customdata[2]})<extra></extra>"))
        if streaming and not sub.empty:
            chosen = sub[sub.station_id == focus] if focus else sub.iloc[:1]
            if not chosen.empty:
                point = chosen.iloc[0]
                st.caption(f"Orange ring · {point.station_id} · {point.value} {point.unit} · {point.event_time:%H:%M:%S}")
                for size, color in [(34, "#ff842a"), (23, "#fffaf2"), (15, "#007d79")]:
                    fig.add_scattermapbox(lat=[point.lat], lon=[point.lon], mode="markers",
                                          marker=dict(size=size, color=color), showlegend=False,
                                          hovertemplate=f"{point.station_id} · {point.value} {point.unit}<extra></extra>")
        fig.update_layout(showlegend=False, mapbox=dict(style="white-bg", layers=BASEMAP_LAYERS, center=dict(lat=21.03, lon=105.85) if streaming else dict(lat=16, lon=106), zoom=10 if streaming else 4.6), height=480,
                          margin=dict(l=0, r=0, t=0, b=0))
        st.plotly_chart(fig, use_container_width=True)

    with sections[1]:
        st.dataframe(selected[["source", "station_id", "parameter", "value", "unit", "event_time", "Age (minutes)"]].rename(columns={
                         "source": "Source", "station_id": "Station ID", "parameter": "Pollutant",
                         "value": "Value", "unit": "Unit", "event_time": "Event time (UTC+7)"}),
                     hide_index=True, use_container_width=True)

def render(streaming=False, focus=None):
    if streaming:
        st.subheader("Live station readings")
        st.caption("Up to 500 latest station and pollutant pairs. The map refreshes every minute.")
    else:
        heading("Latest readings", "Historical snapshot",
                "Saved observations only. For live Kafka events, use the streaming demo on port 18502. Vietnam time (UTC+7).")
    live_block(streaming, focus)
