"""R14 (flatline, spike) on a stream: per-sensor state for applyInPandasWithState.

Same thresholds as the batch rules (src/silver/rules.py); spike only sees the 3 hours before.
"""
from statistics import median

import pandas as pd
from pyspark.sql.types import (ArrayType, DoubleType, LongType, StringType, StructField, StructType,
                               TimestampType)

HOUR_MS = 3600 * 1000
TIMEOUT_MS = 3 * HOUR_MS          # a sensor silent this long (event time) is closed and forgotten

STATE_SCHEMA = StructType([
    StructField("station_id", StringType()),
    StructField("run_value", DoubleType()), StructField("run_start", LongType()),
    StructField("run_last", LongType()), StructField("run_n", LongType()),
    StructField("run_kind", StringType()),
    StructField("last_time", LongType()), StructField("skipped", LongType()),
    StructField("hour", LongType()), StructField("hour_times", ArrayType(LongType())),
    StructField("hour_values", ArrayType(DoubleType())),
    StructField("prev_hours", ArrayType(LongType())), StructField("prev_medians", ArrayType(DoubleType())),
])
OUTPUT_SCHEMA = StructType([
    StructField("sensors_id", LongType()), StructField("parameter", StringType()),
    StructField("station_id", StringType()), StructField("flag", StringType()),
    StructField("kind", StringType()), StructField("event", StringType()),
    StructField("start", TimestampType()), StructField("end", TimestampType()),
    StructField("readings", LongType()), StructField("value", DoubleType()),
])
FIELDS = [f.name for f in STATE_SCHEMA]


def flatline_kind(value, hours, n, parameter, rules):
    """Kind of an equal-value run, as rules.flatline_kind decides it for the whole run."""
    fl = rules["soft_outliers"]["flatline"]
    if parameter not in fl["parameters"] or n < fl["min_readings"]:
        return None
    if value < 0:
        if "negative_small_min" in rules["bounds"].get(parameter, {}):
            return "negative" if hours >= fl["negative_min_hours"] else None
        return "held" if hours >= fl["min_hours"] else None
    floor = fl["floor"].get(parameter)
    if floor is not None and value <= floor:
        return "at_floor" if hours >= fl["floor_min_hours"] else None
    return "held" if hours >= fl["min_hours"] else None


def far(x, ref, parameter, rules):
    sp = rules["soft_outliers"]["spike"]
    min_diff = sp["min_diff"].get(parameter)
    if min_diff is None or ref is None:
        return False
    if parameter in sp["diff_only"]:
        return abs(x - ref) >= min_diff
    return x >= sp["ratio"] * ref and x - ref >= min_diff


class SensorFlags:
    """One sensor's state; rows must be fed in event-time order."""

    def __init__(self, key, saved, rules):
        self.sensors_id, self.parameter = int(key[0]), key[1]
        self.rules = rules
        self.s = dict(zip(FIELDS, saved)) if saved else dict.fromkeys(FIELDS)
        for k in ("hour_times", "hour_values", "prev_hours", "prev_medians"):
            self.s[k] = list(self.s[k] or [])
        self.s["skipped"] = self.s["skipped"] or 0
        self.out, self.run_changed = [], False

    def row(self, flag, kind, event, start, end, readings, value):
        self.out.append({"sensors_id": self.sensors_id, "parameter": self.parameter,
                         "station_id": self.s["station_id"], "flag": flag, "kind": kind, "event": event,
                         "start": pd.Timestamp(start, unit="ms", tz="UTC"), "end": pd.Timestamp(end, unit="ms", tz="UTC"),
                         "readings": readings, "value": value})

    def add(self, t, value, station_id):
        s = self.s
        s["station_id"] = station_id
        if s["last_time"] is not None and t <= s["last_time"]:
            s["skipped"] += 1           # behind what this sensor already processed
            return
        s["last_time"] = t
        hour = t - t % HOUR_MS
        if s["hour"] is not None and hour != s["hour"]:
            self.close_hour()
        s["hour"] = hour
        s["hour_times"].append(t)
        s["hour_values"].append(value)
        if s["run_value"] is None or value != s["run_value"]:
            self.close_run()
            s.update(run_value=value, run_start=t, run_last=t, run_n=1, run_kind=None)
            return
        s["run_last"], s["run_n"] = t, s["run_n"] + 1
        kind = flatline_kind(value, (t - s["run_start"]) / HOUR_MS, s["run_n"], self.parameter, self.rules)
        if kind:
            self.run_changed = True
            s["run_kind"] = kind

    def close_run(self):
        s = self.s
        if s["run_kind"]:
            self.row("flatline", s["run_kind"], "close", s["run_start"], s["run_last"], s["run_n"], s["run_value"])
        s["run_kind"], self.run_changed = None, False

    def close_hour(self):
        """Spike check of the finished hour: each reading vs the hour median, the hour vs the 3 before."""
        s, sp = self.s, self.rules["soft_outliers"]["spike"]
        values, times, hour = s["hour_values"], s["hour_times"], s["hour"]
        if not values:
            return
        m = median(values)
        nb = [v for h, v in zip(s["prev_hours"], s["prev_medians"]) if hour - 3 * HOUR_MS <= h < hour]
        hour_far = len(nb) >= 3 and far(m, median(nb), self.parameter, self.rules)
        for t, x in zip(times, values):
            if len(values) >= sp["min_hour_readings"] and far(x, m, self.parameter, self.rules):
                self.row("spike", "reading", "hour", t, t, 1, x)
            elif hour_far:
                self.row("spike", "hour", "hour", t, t, 1, x)
        keep = [(h, v) for h, v in zip(s["prev_hours"], s["prev_medians"]) if h > hour - 3 * HOUR_MS]
        s["prev_hours"] = [h for h, _ in keep] + [hour]
        s["prev_medians"] = [v for _, v in keep] + [m]
        s["hour_times"], s["hour_values"] = [], []

    def end_batch(self):
        """An open flagged run is reported once per batch with its end so far."""
        s = self.s
        if s["run_kind"] and self.run_changed:
            self.row("flatline", s["run_kind"], "open", s["run_start"], s["run_last"], s["run_n"], s["run_value"])
        self.run_changed = False

    def finish(self):
        self.close_hour()
        self.close_run()

    def saved(self):
        return tuple(self.s[k] for k in FIELDS)


def epoch_ms(s):
    """Epoch milliseconds of a timestamp column, whatever its unit (Spark sends microseconds)."""
    return (pd.to_datetime(s, utc=True) - pd.Timestamp(0, tz="UTC")) // pd.Timedelta(milliseconds=1)


def make_flagger(rules):
    """The function for groupBy("sensors_id", "parameter").applyInPandasWithState(...)."""

    def flag(key, frames, state):
        f = SensorFlags(key, state.get if state.exists else None, rules)
        if state.hasTimedOut:
            f.finish()
            state.remove()
        else:
            pdf = pd.concat(list(frames), ignore_index=True)
            pdf = pdf.sort_values("event_time", kind="stable")
            times = epoch_ms(pdf["event_time"]).tolist()
            for t, v, st in zip(times, pdf["value"].tolist(), pdf["station_id"].tolist()):
                f.add(int(t), float(v), st)
            f.end_batch()
            state.update(f.saved())
            wm = state.getCurrentWatermarkMs()
            state.setTimeoutTimestamp(max(f.s["last_time"] + TIMEOUT_MS, wm + 1))
        if f.out:
            yield pd.DataFrame(f.out, columns=[c.name for c in OUTPUT_SCHEMA])

    return flag
