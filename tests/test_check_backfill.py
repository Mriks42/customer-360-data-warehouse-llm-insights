"""The pure parts of scripts/check_backfill.py: comparing fingerprints, reading run dates."""

from datetime import date

from scripts.check_backfill import business_day, differences, snowflake_kind


def test_identical_fingerprints_have_no_differences():
    fp = {"raw.orders": {"rows": 10, "price:sum": 99.5}}
    assert differences(fp, {"raw.orders": dict(fp["raw.orders"])}) == []


def test_a_changed_measure_names_table_and_measure():
    a = {"marts.fct_orders": {"rows": 10, "price:sum": 99.5}}
    b = {"marts.fct_orders": {"rows": 11, "price:sum": 99.5}}
    assert differences(a, b) == ["marts.fct_orders rows: 10 -> 11"]


def test_a_table_missing_on_one_side_is_a_difference():
    assert differences({"raw.a": {"rows": 1}}, {}) == ["raw.a: only in one fingerprint"]


def test_float_sums_compare_with_tolerance():
    # Same rows summed in a different order can differ in the last bits.
    a = {"t": {"x:sum": 0.1 + 0.2 + 0.3}}
    b = {"t": {"x:sum": 0.3 + 0.2 + 0.1}}
    assert differences(a, b) == []


def test_business_day_of_a_logical_date():
    # Runs start at São Paulo midnight: 03:00 UTC (standard time) or 02:00 UTC (DST).
    assert business_day("2017-10-14T03:00:00+00:00") == date(2017, 10, 14)
    assert business_day("2017-10-16T02:00:00+00:00") == date(2017, 10, 16)


def test_snowflake_types_map_to_fingerprint_kinds():
    assert snowflake_kind("NUMBER") == "number"
    assert snowflake_kind("TIMESTAMP_TZ") == "time"
    assert snowflake_kind("DATE") == "time"
    assert snowflake_kind("BOOLEAN") == "boolean"
    assert snowflake_kind("VARIANT") == "skip"
    assert snowflake_kind("TEXT") == "text"
