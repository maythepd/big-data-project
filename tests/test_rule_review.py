"""Regression checks for monitoring proposals. Silver outputs stay frozen."""
import pytest
from pyspark.sql import functions as F, Row

from src.bench.rule_review import replay, swap_candidate
from src.bench.scale_review import fold_change, measure


def test_swap_requires_strong_fixed_reference(spark):
    rows = [(1, "fixed", .95, 21., 80.), (2, "mobile", 1., 21., 80.),
            (3, "fixed", .949, 21., 80.), (4, "fixed", 1., 21., None),
            (5, "fixed", 1., 21., 80.00001), (6, "fixed", 1., 21., 80.000005)]
    df = spark.createDataFrame(rows, "id int, location_kind string, ref_share double, lat_ref double, lon_ref double")
    assert [r.id for r in df.filter(swap_candidate(F.lit(80.), F.lit(21.))).orderBy("id").collect()] == [1, 6]
    assert not df.filter(swap_candidate(F.lit(21.), F.lit(80.))).take(1)


def test_history_separates_control_and_intervention():
    values = [10.]*19 + [20.]*6
    assert fold_change(values, 1.) == 2.
    assert fold_change(values, .001) == 500.
    assert measure([values])["control_ge_100"] == 0
    with pytest.raises(ValueError):
        fold_change(values[:-1], 1.)


def test_gap_sensitivity(silver_rules):
    series = [Row(sensor=1, parameter="pm25", t=i*3600000, value=10.) for i in range(0, 25, 4)]
    assert len(replay(series, silver_rules, False)["flatline"]) == 7
    assert not replay(series, silver_rules, True)["flatline"]


@pytest.mark.parametrize("text, status", [
    ("0", "canonical"), ("-9223372036854775808", "canonical"), ("9223372036854775808", "overflow"),
    ("0007", "normalized"), ("31.8", "fractional"), ("+1", "normalized"), ("no", "malformed"),
])
def test_key_screen(text, status):
    from src.bench.identity_review import classify
    assert classify(text) == status
