"""Quarantined days out of the serving layer (src/serving/mongo_quarantine.py, load_dashboard_summaries.py)."""

from datetime import date, datetime, timedelta

import pyarrow as pa

from src.serving import load_dashboard_summaries as lds
from src.serving import mongo_quarantine as mq

P = {"location_id": 7, "parameter": "pm25", "start_date": date(2026, 3, 10), "end_date": date(2026, 3, 11)}


def test_local_day_follows_gold_labels():
    # UTC+7: local 00:00 of 10/03 is 17:00 UTC on 09/03 and is labelled hour 24 of 09/03
    assert mq.local_day(datetime(2026, 3, 9, 17), 420) == date(2026, 3, 9)
    assert mq.local_day(datetime(2026, 3, 9, 18), 420) == date(2026, 3, 10)
    assert mq.local_day(datetime(2026, 3, 11, 17), 420) == date(2026, 3, 11)


def test_hourly_query_is_wide_and_the_day_filter_exact():
    q = mq.query("hour_utc", P)
    assert q["hour_utc"]["$gte"] <= datetime(2026, 3, 9, 10) and q["hour_utc"]["$lt"] >= datetime(2026, 3, 12, 14)
    hours = [datetime(2026, 3, 8) + timedelta(hours=h) for h in range(6 * 24)]
    for offset in (-600, 0, 420, 840):
        kept = [h for h in hours if mq.in_period({"hour_utc": h, "utc_offset_min": offset}, "hour_utc", P)]
        assert len(kept) == 48                           # two local days, whatever the offset
        assert all(q["hour_utc"]["$gte"] <= h < q["hour_utc"]["$lt"] for h in kept)


def test_daily_query_is_exact():
    q = mq.query("date", P)
    assert q["date"] == {"$gte": datetime(2026, 3, 10), "$lt": datetime(2026, 3, 12)}
    assert q["meta.location_id"] == 7 and q["meta.parameter"] == "pm25"


def test_summary_drops_only_quarantined_station_days():
    t = pa.table({"location_id": pa.array([7, 7, 8], pa.int64()),
                  "local_date": pa.array([date(2026, 3, 10), date(2026, 3, 12), date(2026, 3, 10)]),
                  "value_mean": [900.0, 20.0, 30.0]})
    kept = lds.drop_days(t, {(7, date(2026, 3, 10).toordinal())})
    assert kept.column("value_mean").to_pylist() == [20.0, 30.0]
    assert lds.drop_days(t, set()).num_rows == 3
    empty = t.slice(0, 0)                                  # one empty chunk, as a month with no valid day
    assert lds.drop_days(empty, {(7, 1)}).num_rows == 0


def test_delete_filter_uses_the_index_fields_and_exact_hours():
    docs = [{"hour_utc": datetime(2026, 3, 10, 1)}, {"hour_utc": datetime(2026, 3, 9, 18)}]
    f = mq.delete_filter("hour_utc", P, docs)
    assert f == {"meta.location_id": 7, "meta.parameter": "pm25",
                 "hour_utc": {"$in": [datetime(2026, 3, 9, 18), datetime(2026, 3, 10, 1)]}}
    assert "_id" not in f
