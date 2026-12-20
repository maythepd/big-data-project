"""Rehearse the real Streamlit form against the already deployed demo cluster."""
from pathlib import Path
import json
from access import demo_connection
from streamlit.testing.v1 import AppTest


def rehearse():
    app = AppTest.from_file(str(Path(__file__).with_name("event_app.py")))
    app.run(timeout=45)
    if app.exception or app.error:
        raise RuntimeError("Live failed to open")
    for scenario in (False, True):
        if scenario:
            app.radio[0].set_value("Replay").run(timeout=45)
        for check in app.checkbox:
            check.set_value(scenario)
        app.button[0].click().run(timeout=720)
        trial = app.session_state["trial"]
        print(json.dumps(trial, ensure_ascii=False), flush=True)
        if app.exception or app.error or not trial["ok"] or not app.dataframe:
            raise RuntimeError("Streamlit verification failed")
        if len(trial["rows"]) != (28 if scenario else 1):
            raise RuntimeError("Unexpected event count")
        table = app.dataframe[-1].value
        expected = trial["expected"]
        sample = table[(table["Station ID"] == expected["station_id"]) & (table["Pollutant"] == "pm25")]
        if len(sample) != 1 or sample.iloc[0]["Value"] != expected["value"]:
            raise RuntimeError("Missing or incorrect Live reading")
        if sample.iloc[0]["Event time (UTC+7)"].isoformat() != trial["evidence"][-1]["event_time"]:
            raise RuntimeError("Unexpected Live timestamp")
        print("PASS", "day with faults and recovery" if scenario else "single reading", flush=True)


if __name__ == "__main__":
    with demo_connection():
        rehearse()
