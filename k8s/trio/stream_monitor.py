"""Render the observed pipeline independently of the synthetic event clock."""
from datetime import datetime
from html import escape
import subprocess

import plotly.graph_objects as go
import streamlit as st
from pymongo.errors import PyMongoError

from event_demo import VN, kafka_offsets, offset_gap, snapshot
from src.dashboard.common import db

PROBE_ERRORS = (RuntimeError, ValueError, OSError, subprocess.SubprocessError, PyMongoError)


def probe(fn):
    try:
        return fn()
    except PROBE_ERRORS:
        return None


def draw_flow(slot, end, checkpoint, mongo, phase, sent, total):
    offsets = checkpoint.get("offsets", {})
    gap = offset_gap(end, offsets)
    color = "#11a99d"
    cards = [
        ("Producer", f"{sent} / {total} sent" if total else "Ready", "Kafka acknowledgements", color),
        ("Kafka", f"{sum(end.values())} offsets" if end else "Unavailable",
         "Offsets readable" if end else "Check failed", color if end else "#ea8547"),
        ("Spark", phase, f"Batch {checkpoint.get('batch', '—')} · Checkpoint readable"
         if offsets and phase not in ("Stopped", "Recovering") else "Last known checkpoint",
         color if phase == "Running" else "#ea8547"),
        ("MongoDB", mongo, "Latest per station", color if mongo != "Unavailable" else "#ea8547"),
    ]
    parts = []
    for label, value, note, tone in cards:
        parts.append(f'<div style="flex:1;min-width:126px;border:1px solid #8495aa55;border-top:3px solid {tone};'
                     f'border-radius:10px;padding:10px 14px;background:#8295ac0b">'
                     f'<small>{label}</small><div style="font-size:1.18rem;font-weight:650">{escape(value)}</div>'
                     f'<small style="opacity:.78">{note}</small></div>')
    arrow = '<span style="color:#15aa9e;font-size:1.4rem">→</span>'
    lag = "—" if gap is None else str(gap)
    slot.html('<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">' + arrow.join(parts) +
              f'</div><div style="margin-top:10px"><b>Kafka lag &nbsp; {lag}</b> &nbsp; · &nbsp; '
              f'Topic end minus last committed Spark offsets &nbsp; · &nbsp; {datetime.now(VN):%H:%M:%S}</div>')


@st.fragment(run_every=10)
def idle_flow(sent=0, total=0):
    checkpoint = probe(snapshot) or {}
    end = probe(kafka_offsets)
    mongo = probe(lambda: db().latest_readings.count_documents({}, limit=1))
    draw_flow(st.empty(), end, checkpoint, "Read access" if mongo is not None else "Unavailable",
              "Running" if checkpoint.get("offsets") else "Unavailable", sent, total)


def plot_signal(slot, rows, confirmed):
    points = [r for r in rows if r["value"] is not None and r["datetime"] != "bad-date"]
    if not points:
        return
    times = [datetime.fromisoformat(r["datetime"].replace("Z", "+00:00")).astimezone(VN).strftime("%H:%M:%S")
             for r in points]
    fig = go.Figure(go.Scatter(x=times, y=[r["value"] for r in points],
                    mode="lines+markers", line=dict(color="#0bb5a5", width=3),
                    marker=dict(size=9), name="Producer · PM2.5", hovertemplate="%{x} · %{y} µg/m³<extra></extra>"))
    if confirmed:
        fig.add_scatter(x=times[-1:], y=[confirmed["value"]], name="MongoDB verified",
                        mode="markers", marker=dict(size=15, symbol="diamond", color="#ff9348"))
    fig.update_layout(height=235, margin=dict(t=4, r=15, b=10, l=5), showlegend=True,
                      legend=dict(orientation="h", y=-0.24, yanchor="top"),
                      yaxis_title="PM2.5 (µg/m³)", xaxis_type="category")
    step = max(1, (len(times) + 4) // 5)
    fig.update_xaxes(tickmode="array", tickvals=times[::step], tickangle=0,
                     ticktext=[t[:5] if len(times) == 24 else t for t in times[::step]])
    slot.plotly_chart(fig, use_container_width=True, key=f"signal-{len(points)}-{bool(confirmed)}")
