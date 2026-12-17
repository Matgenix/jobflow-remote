import pytest


def test_get_past_time_rounded():
    from datetime import datetime

    from jobflow_remote.utils.data import get_past_time_rounded

    ref_date = datetime.fromisoformat("2024-09-16T16:53:36.414174")

    past = get_past_time_rounded(interval="hours", num_intervals=2, reference=ref_date)
    assert ref_date.replace(hour=15, minute=0, second=0, microsecond=0) == past

    past = get_past_time_rounded(interval="days", num_intervals=1, reference=ref_date)
    assert ref_date.replace(day=16, hour=0, minute=0, second=0, microsecond=0) == past

    past = get_past_time_rounded(interval="days", num_intervals=5, reference=ref_date)
    assert ref_date.replace(day=12, hour=0, minute=0, second=0, microsecond=0) == past

    past = get_past_time_rounded(interval="weeks", num_intervals=1, reference=ref_date)
    assert ref_date.replace(day=16, hour=0, minute=0, second=0, microsecond=0) == past

    past = get_past_time_rounded(interval="weeks", num_intervals=3, reference=ref_date)
    assert ref_date.replace(day=2, hour=0, minute=0, second=0, microsecond=0) == past

    past = get_past_time_rounded(interval="months", num_intervals=1, reference=ref_date)
    assert (
        ref_date.replace(month=9, day=1, hour=0, minute=0, second=0, microsecond=0)
        == past
    )

    past = get_past_time_rounded(interval="months", num_intervals=3, reference=ref_date)
    assert (
        ref_date.replace(month=7, day=1, hour=0, minute=0, second=0, microsecond=0)
        == past
    )

    past = get_past_time_rounded(interval="years", num_intervals=1, reference=ref_date)
    assert (
        ref_date.replace(
            year=2024, month=1, day=1, hour=0, minute=0, second=0, microsecond=0
        )
        == past
    )

    past = get_past_time_rounded(interval="years", num_intervals=4, reference=ref_date)
    assert (
        ref_date.replace(
            year=2021, month=1, day=1, hour=0, minute=0, second=0, microsecond=0
        )
        == past
    )


def test_get_trend_bounds():
    from datetime import datetime, timedelta, timezone
    from itertools import pairwise

    from dateutil.tz import gettz

    from jobflow_remote.utils.data import get_trend_bounds

    rome = gettz("Europe/Rome")
    utc = timezone.utc

    def local_times(bounds, tz=rome):
        return [b.astimezone(tz).replace(tzinfo=None) for b in bounds]

    # days across the night when the clocks go back (25 October 2026): local
    # midnights, with a day of 25 hours
    bounds = get_trend_bounds(
        "days", 3, "Europe/Rome", now=datetime(2026, 10, 26, 12, tzinfo=rome)
    )
    assert all(b.tzinfo is utc for b in bounds)
    assert local_times(bounds) == [datetime(2026, 10, d) for d in (24, 25, 26, 27)]
    assert [b2 - b1 for b1, b2 in pairwise(bounds)] == [
        timedelta(hours=24),
        timedelta(hours=25),
        timedelta(hours=24),
    ]

    # days across the night when the clocks go forward (29 March 2026): a day
    # of 23 hours
    bounds = get_trend_bounds(
        "days", 2, "Europe/Rome", now=datetime(2026, 3, 29, 12, tzinfo=rome)
    )
    assert local_times(bounds) == [datetime(2026, 3, d) for d in (28, 29, 30)]
    assert bounds[2] - bounds[1] == timedelta(hours=23)

    # hours are real hours, also on the night when the clocks go back. Now is
    # 02:30 for the second time in the night (01:30 UTC).
    bounds = get_trend_bounds(
        "hours", 4, "Europe/Rome", now=datetime(2026, 10, 25, 1, 30, tzinfo=utc)
    )
    assert bounds == [
        datetime(2026, 10, 24, 22, tzinfo=utc) + timedelta(hours=i) for i in range(5)
    ]

    # hours start at the local hour, also in a zone offset by half an hour
    bounds = get_trend_bounds(
        "hours", 2, "Asia/Kolkata", now=datetime(2026, 12, 15, 10, 10, tzinfo=utc)
    )
    assert bounds == [datetime(2026, 12, 15, h, 30, tzinfo=utc) for h in (8, 9, 10)]

    # weeks start on Monday
    bounds = get_trend_bounds(
        "weeks", 2, "Europe/Rome", now=datetime(2026, 11, 4, tzinfo=rome)
    )
    assert local_times(bounds) == [
        datetime(2026, 10, 26),
        datetime(2026, 11, 2),
        datetime(2026, 11, 9),
    ]

    # months across the change of year
    bounds = get_trend_bounds(
        "months", 4, "Europe/Rome", now=datetime(2027, 2, 10, tzinfo=rome)
    )
    assert local_times(bounds) == [
        datetime(2026, 11, 1),
        datetime(2026, 12, 1),
        datetime(2027, 1, 1),
        datetime(2027, 2, 1),
        datetime(2027, 3, 1),
    ]

    # years, in UTC by default
    bounds = get_trend_bounds("years", 2, now=datetime(2026, 12, 15, tzinfo=utc))
    assert bounds == [datetime(y, 1, 1, tzinfo=utc) for y in (2025, 2026, 2027)]

    with pytest.raises(ValueError, match="Unknown interval 'minutes'"):
        get_trend_bounds("minutes", 2)
    with pytest.raises(ValueError, match="num_intervals should be at least 1"):
        get_trend_bounds("days", 0)
    with pytest.raises(ValueError, match="Could not determine the timezone for XXX"):
        get_trend_bounds("days", 2, "XXX")


def test_get_utc_offset():
    from jobflow_remote.utils.data import get_utc_offset

    assert get_utc_offset("America/Buenos_Aires") == "-03:00"
    assert get_utc_offset("Europe/Moscow") == "+03:00"
    assert get_utc_offset("UTC") == "+00:00"
    assert get_utc_offset("Asia/Shanghai") == "+08:00"
    with pytest.raises(ValueError, match="Could not determine the timezone for XXX"):
        get_utc_offset("XXX")


def test_check_valid_uuid():
    from jobflow_remote.utils.data import check_valid_uuid

    assert check_valid_uuid("3140") is False
    assert check_valid_uuid("abc-3140") is False
    assert check_valid_uuid("bb4ab187-9b4b-470e-a0f2-483e2e0c0332") is True
    assert check_valid_uuid("d0c2274c-ad5a-45e2-b5ae-0524a107f7b7") is True
