from datetime import date, datetime

import pytest

from ingestion.windows import Window, simulated_history


def test_half_open_bounds():
    w = Window(date(2017, 5, 10), date(2017, 5, 11))
    assert w.start_ts == datetime(2017, 5, 10)
    assert w.end_ts == datetime(2017, 5, 11)
    assert list(w.days()) == [date(2017, 5, 10)]


def test_empty_or_reversed_window_is_rejected():
    with pytest.raises(ValueError):
        Window(date(2017, 5, 10), date(2017, 5, 10))
    with pytest.raises(ValueError):
        Window(date(2017, 5, 11), date(2017, 5, 10))


@pytest.mark.parametrize("size", ["day", "month", "all"])
def test_chunks_tile_the_window_without_gaps_or_overlaps(size):
    w = Window(date(2016, 9, 15), date(2017, 3, 2))
    chunks = w.chunks(size)
    assert chunks[0].start == w.start
    assert chunks[-1].end == w.end
    for a, b in zip(chunks, chunks[1:], strict=False):
        assert a.end == b.start
    assert sum(len(list(c.days())) for c in chunks) == len(list(w.days()))


def test_month_chunks_follow_calendar_months_including_february():
    w = Window(date(2017, 1, 20), date(2017, 3, 5))
    assert w.chunks("month") == [
        Window(date(2017, 1, 20), date(2017, 2, 1)),
        Window(date(2017, 2, 1), date(2017, 3, 1)),
        Window(date(2017, 3, 1), date(2017, 3, 5)),
    ]


def test_simulated_history_matches_generator_window():
    w = simulated_history()
    assert (w.start, w.end) == (date(2016, 9, 1), date(2018, 11, 1))
    assert len(list(w.days())) == 791  # one landing folder per day
