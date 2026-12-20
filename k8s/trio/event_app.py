"""Local operator console. Launch only through event_demo.py."""
from datetime import datetime, timedelta
from pathlib import Path
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from queue import Queue, Empty
import time
import fcntl
import json

import streamlit as st
from pymongo import MongoClient
from pymongo.errors import PyMongoError

sys.path.insert(0, str(Path(__file__).resolve().parent))
from event_demo import VN, exercise, readings, kafka_offsets, snapshot
from src.dashboard.common import latest
from stream_monitor import PROBE_ERRORS, draw_flow, idle_flow, plot_signal, probe
from src.dashboard.ui import heading, theme, insight
from src.dashboard.views.live import render

st.set_page_config(page_title="Live streaming · OpenAQ", layout="wide")
theme()
heading("Live streaming", "Simulated PM2.5 · Hanoi",
        "Kafka → Validator → Spark → MongoDB · Vietnam time (UTC+7)")
if not os.environ.get("MONGODB_URI", "").startswith("mongodb://live-reader:"):
    st.error("Use the Live launcher to connect to the isolated demo.")
    st.stop()

health = st.empty()


def run_trial(trial, chart, timeline):
    events = Queue()
    def report(label, data):
        events.put(dict(step=label, at=datetime.now(VN).isoformat(), **data))

    def work():
        with open(Path.home() / ".openaq-live-demo.lock", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with MongoClient(os.environ["MONGODB_URI"], tz_aware=True,
                             serverSelectionTimeoutMS=8000) as client:
                options = {"series": trial["series"]} if trial["series"] else {}
                exercise(client.airquality.latest_readings, trial["rows"], trial["expected"],
                         trial["restart"], report, **options)

    phase, mongo = "Checking", "Checking"
    checkpoint, end, points = {}, None, []
    states = []
    next_sample = time.monotonic() + 4
    with ThreadPoolExecutor(max_workers=1) as executor:
        task = executor.submit(work)
        while not task.done() or not events.empty():
            try:
                data = events.get(timeout=0.4)
            except Empty:
                if time.monotonic() < next_sample:
                    continue
                if phase == "Running" and trial["series"]:
                    checkpoint = probe(snapshot) or {}
                end = probe(kafka_offsets)
                next_sample = time.monotonic() + 4
            else:
                trial["evidence"].append(data)
                step = data["step"]
                if step == "Initial checkpoint":
                    checkpoint, phase, mongo = data, "Running", "Awaiting write"
                elif step == "Spark stopped":
                    phase = "Stopped"
                elif step == "Producer acknowledged":
                    trial["sent"] = data["count"]
                    if "reading" in data:
                        points.append(data["reading"])
                        plot_signal(chart, points, None)
                    else:
                        plot_signal(chart, trial["rows"][:trial["clean"]], None)
                elif step == "Kafka offsets after validation":
                    end = {k: v for k, v in data.items() if k not in ("step", "at")}
                elif step == "MongoDB while Spark is stopped":
                    mongo = f'{data["documents"]} records'
                elif step == "Spark recovering":
                    phase = "Recovering"
                elif step in ("Waiting for Spark", "Committed checkpoint"):
                    checkpoint = data
                    if step == "Committed checkpoint":
                        phase = "Running"
                elif step == "MongoDB write verified":
                    mongo = "Verified"
                if not states or states[-1] != phase:
                    states.append(phase)
                timeline.caption("Spark   ·   " + "   →   ".join(states) + "     |     " + step)
            observed = "Unavailable" if phase == "Running" and not checkpoint else phase
            draw_flow(health, end, checkpoint, mongo, observed, trial["sent"], trial["total"])
        task.result()
    trial["states"] = states


controls, preview = st.columns([1, 1.22], gap="large")
with controls:
    mode = st.radio("Observation time", ["Now", "Auto stream", "Replay"], horizontal=True)
    yesterday = datetime.now(VN).date() - timedelta(days=1)
    with st.form("events"):
        day, hour, full = None, 0, False
        series = None
        if mode == "Auto stream":
            c, a, b = st.columns([1.2, 1, 1])
            series = (a.slider("Readings", 3, 12, 6), b.selectbox("Interval (seconds)", [3, 5, 10]))
            st.caption("One simulated station. Each point appears when Kafka acknowledges the send. The sequence ends automatically.")
        elif mode == "Replay":
            a, b, c = st.columns(3)
            day = a.date_input("Observation date", yesterday, max_value=yesterday)
            hour = b.number_input("Hour for a single reading", 0, 23, 9)
            full = st.checkbox("Replay 24 hours from midnight, increasing PM2.5 by 1 µg/m³ each hour")
        else:
            c = st
            st.caption("Use the time you press Send. Each trial creates a new station.")
        value = c.number_input("Initial PM2.5 (µg/m³)", 0.0, 500.0, 23.4, step=0.1)
        faults = False if series else st.checkbox("Add a duplicate, an older reading, a null value and an invalid timestamp")
        restart = False if series else st.checkbox("Stop Spark, send while offline and restart automatically")
        st.caption("Keep this tab open. Spark checks for new events every minute.")
        submit = st.form_submit_button("Send through Kafka", type="primary")

if submit:
    rows, expected = readings(day, hour, value, full, faults)
    st.session_state.trial = dict(series=series, sent=0, total=series[0] if series else len(rows),
                                  clean=series[0] if series else (24 if full else 1), mode=mode, rows=rows, expected=expected, restart=restart, evidence=[], ok=False)
trial = st.session_state.get("trial")
if trial:
    expected = trial["expected"]
    preview.subheader(f"Trial · {trial['mode']}")
    preview.caption(f'{expected["station_id"]} · {trial["total"]} input events · Synthetic fault cases excluded from the plot')
    timeline = preview.empty()
    chart = preview.empty()
    if submit:
        try:
            with st.spinner("Following the stream…"):
                run_trial(trial, chart, timeline)
            latest.clear()
            trial["ok"] = True
        except BlockingIOError:
            st.warning("Another trial is running.")
        except PROBE_ERRORS as exc:
            st.error(str(exc) if isinstance(exc, (RuntimeError, TimeoutError)) else
                     f"{type(exc).__name__}. Check the terminal, pods and connection.")
            if restart:
                st.warning("Check the consumer replica count in the demo cluster before retrying.")
    if trial.get("states"):
        timeline.caption("Spark   ·   " + "   →   ".join(trial["states"]))
    if trial["ok"]:
        plot_signal(chart, trial["rows"][:trial["clean"]], trial["evidence"][-1])
    with st.expander("Kafka payload and checkpoint evidence"):
        st.json(trial["evidence"])
        st.json(trial["rows"])
    if trial["ok"]:
        record = trial["evidence"][-1]
        def local_time(key):
            return datetime.fromisoformat(record[key]).strftime("%H:%M:%S · %d %b") if record.get(key) else "Unavailable"

        insight("Verified in MongoDB", f"{expected['value']} µg/m³ · {local_time('event_time')} · One latest record")
        a, b, c = st.columns(3)
        a.metric("Send started", local_time("send_started"))
        b.metric("MongoDB written", local_time("written_at"))
        ms = record.get("send_to_write_ms")
        c.metric("Send to write", f"{ms / 1000:.3f} s" if ms is not None else "Unavailable")
        st.caption("Measured from the final send call, including producer startup and any consumer recovery.")
        st.download_button("Download trial JSON", json.dumps(trial, ensure_ascii=False, indent=2),
                           expected["station_id"] + ".json", "application/json")
else:
    preview.subheader("Follow one station")
    with preview:
        insight("1   ·   Send", "Choose Auto stream for a sequence or Replay to test recovery.")
        insight("2   ·   Watch", "The line tracks acknowledged readings. Lag counts offsets still awaiting a Spark commit.")
        insight("3   ·   Verify", "The orange diamond marks the final MongoDB reading. Find the same station on the map.")
with health.container():
    if trial:
        idle_flow(trial["sent"], trial["total"])
    else:
        idle_flow()
st.divider()
try:
    render(streaming=True, focus=trial["expected"]["station_id"] if trial and trial["ok"] else None)
except PyMongoError:
    st.error("Could not read the Live collection. Check the MongoDB connection.")
