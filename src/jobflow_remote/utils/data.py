from __future__ import annotations

import contextlib
import os
import uuid
from collections.abc import Mapping, MutableMapping
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from typing import Any, TypeVar
from uuid import UUID

import maggma.stores  # required to enable subclass searching
from dateutil.relativedelta import relativedelta
from dateutil.tz import gettz
from maggma.core.store import Store
from monty.json import MontyDecoder

M = TypeVar("M", bound=MutableMapping)


def deep_merge_dict(
    d1: M,
    d2: Mapping,
    path: list[str] | None = None,
    raise_on_conflicts: bool = True,
    inplace: bool = True,
) -> M:
    """
    Merge a dictionary d2 into a dictionary d1 recursively.

    Parameters
    ----------
    d1
    d2
    path
    raise_on_conflicts
    inplace

    Returns
    -------

    """
    if not inplace:
        d1 = deepcopy(d1)
    if path is None:
        path = []
    for key in d2:
        if key in d1:
            if isinstance(d1[key], Mapping) and isinstance(d2[key], Mapping):
                deep_merge_dict(d1[key], d2[key], [*path, str(key)])
            elif d1[key] == d2[key]:
                pass  # same leaf value
            elif raise_on_conflicts:
                raise ValueError(f"Conflict at {'.'.join([*path, str(key)])}")
            else:
                d1[key] = d2[key]
        else:
            d1[key] = d2[key]
    return d1


def remove_none(obj):
    if isinstance(obj, list | tuple | set):
        return type(obj)(remove_none(x) for x in obj if x is not None)
    if isinstance(obj, dict):
        return type(obj)(
            (remove_none(k), remove_none(v))
            for k, v in obj.items()
            if k is not None and v is not None
        )
    return obj


def check_dict_keywords(obj: Any, keywords: list[str]) -> bool:
    if isinstance(obj, list | tuple | set):
        return any(check_dict_keywords(x, keywords) for x in obj)
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(k, str) and any(k.startswith(kw) for kw in keywords):
                return True
            if check_dict_keywords(v, keywords):
                return True
    return False


def uuid_to_path(
    uuid: str, index: int | None = 1, num_subdirs: int = 3, subdir_len: int = 2
):
    u = UUID(uuid)
    u_hex = u.hex

    # Split the digest into groups of "subdir_len" characters
    subdirs = [
        u_hex[i : i + subdir_len]
        for i in range(0, num_subdirs * subdir_len, subdir_len)
    ]

    # add the index to the final dir name
    dir_name = f"{uuid}"
    if index is not None:
        dir_name += f"_{index}"

    # Combine root directory and subdirectories to form the final path
    return os.path.join(*subdirs, dir_name)


def store_from_dict(store_dict: dict) -> Store:
    if "@class" in store_dict and "@module" in store_dict:
        store = MontyDecoder().process_decoded(store_dict)
        if not isinstance(store, Store):
            raise ValueError(
                f"The converted object {store} is not an instance of a maggma Store"
            )
        return store

    def all_subclasses(cl):
        return set(cl.__subclasses__()).union(
            [s for c in cl.__subclasses__() for s in all_subclasses(c)]
        )

    all_stores = {s.__name__: s for s in all_subclasses(maggma.stores.Store)}
    return convert_store(store_dict, all_stores)


def convert_store(spec_dict: dict, valid_stores) -> Store:
    """
    Build a store based on the dict spec configuration from JobFlow
    TODO expose the methods from jobflow and don't duplicate the code.
    """
    _spec_dict = dict(spec_dict)
    store_type = _spec_dict.pop("type")
    for k, v in _spec_dict.items():
        if isinstance(v, dict) and "type" in v:
            _spec_dict[k] = convert_store(v, valid_stores)
    return valid_stores[store_type](**_spec_dict)


def convert_utc_time(datetime_value: datetime) -> datetime:
    """
    Convert a time in UTC (used in the DB) to the time zone of the
    system where the code is being executed.

    Parameters
    ----------
    datetime_value
        a datetime object in UTC

    Returns
    -------
        The datetime in the zone of the current system
    """
    return datetime_value.replace(tzinfo=timezone.utc).astimezone(tz=None)


def get_past_time_rounded(
    interval: str, num_intervals: int, reference: datetime | None = None
) -> datetime:
    """
    Return a datetime object that is the specified number of intervals in the
    past relative to the given reference datetime. The returned datetime is
    rounded to the nearest interval start time.

    Parameters
    ----------
    interval
        One of 'hours', 'days', 'weeks', 'months', 'years'
    num_intervals
        The number of intervals to go back in time
    reference
        The datetime to use as the reference for the calculation. If not
        specified, the current time is used.

    Returns
    -------
    datetime
        The datetime object that is the specified number of intervals in the
        past relative to the given reference datetime.
    """
    if not reference:
        reference = datetime.now(timezone.utc)
    past = reference - relativedelta(**{interval: num_intervals - 1})  # type: ignore[arg-type]

    # Define starting point modifications based on quantity type
    start_modifiers = {
        "hours": lambda dt: dt.replace(minute=0, second=0, microsecond=0),
        "days": lambda dt: dt.replace(hour=0, minute=0, second=0, microsecond=0),
        "weeks": lambda dt: dt.replace(hour=0, minute=0, second=0, microsecond=0)
        - relativedelta(days=dt.weekday()),
        "months": lambda dt: dt.replace(
            day=1, hour=0, minute=0, second=0, microsecond=0
        ),
        "years": lambda dt: dt.replace(
            month=1, day=1, hour=0, minute=0, second=0, microsecond=0
        ),
    }

    return start_modifiers[interval](past)


def get_trend_bounds(
    interval: str,
    num_intervals: int,
    interval_timezone: str = "UTC",
    now: datetime | None = None,
) -> list[datetime]:
    """
    Get the bounds of the latest hours, days, weeks, months or years in a time zone.

    The intervals follow the rules of the time zone date by date: a day is
    23 or 25 hours long on the days when daylight saving time starts or ends,
    while an hour is always a real hour. Weeks start on Monday, as in the ISO
    calendar.

    Parameters
    ----------
    interval
        One of 'hours', 'days', 'weeks', 'months', 'years'.
    num_intervals
        The number of intervals. The last one is the interval containing now.
    interval_timezone
        The time zone that sets the start of each interval, as accepted by
        dateutil's ``gettz``: e.g. a name ("Europe/Rome") or an abbreviation
        of the time zone of the local machine ("CET").
    now
        The reference time. A naive datetime is taken as local time.
        If None, the current time.

    Returns
    -------
    list[datetime]
        The num_intervals + 1 bounds, increasing, as timezone-aware datetimes
        in UTC: interval i goes from bounds[i] (included) to bounds[i + 1]
        (excluded). The last bound is the end of the current interval.
    """
    valid_intervals = ("hours", "days", "weeks", "months", "years")
    if interval not in valid_intervals:
        raise ValueError(
            f"Unknown interval {interval!r}. Use one of: {', '.join(valid_intervals)}"
        )
    if num_intervals < 1:
        raise ValueError(f"num_intervals should be at least 1, not {num_intervals}")
    tz = gettz(interval_timezone)
    if tz is None:
        raise ValueError(f"Could not determine the timezone for {interval_timezone}")
    local_now = (now or datetime.now(timezone.utc)).astimezone(tz)

    if interval == "hours":
        # Hours are steps of real time, 60 minutes each, so that every update
        # falls in exactly one of them. On the nights when the clocks change,
        # the local day then has 23 or 25 of them: when the clocks go back, two
        # of them start at the same clock time. The current hour starts at the
        # full hour of the local clock, as some zones are offset from UTC by a
        # fraction of an hour.
        current_utc = local_now.replace(minute=0, second=0, microsecond=0).astimezone(
            timezone.utc
        )
        return [current_utc + timedelta(hours=i) for i in range(1 - num_intervals, 2)]

    # Days, weeks, months and years start at midnight in the time zone. The
    # datetime arithmetic is done on the local time, whose offset from UTC is
    # then computed for each date.
    start = get_past_time_rounded(
        interval=interval, num_intervals=num_intervals, reference=local_now
    )
    return [
        (start + relativedelta(**{interval: i})).astimezone(timezone.utc)  # type: ignore[arg-type]
        for i in range(num_intervals + 1)
    ]


def get_utc_offset(timezone: str):
    # Get current time in the specified timezone
    """
    Return the UTC offset of the given timezone as a string.

    Parameters
    ----------
    timezone
        The timezone for which to get the UTC offset.

    Returns
    -------
    str
        The UTC offset as a string in the format +/-HH:MM.
    """
    tz_info_val = gettz(timezone)
    if not tz_info_val:
        raise ValueError(f"Could not determine the timezone for {timezone}")
    now = datetime.now(tz_info_val)

    # Get the UTC offset
    utc_offset = now.utcoffset()

    # Extract hours and minutes
    hours, minutes, _ = get_h_m_s(utc_offset.total_seconds())

    return f"{int(hours):+03d}:{int(minutes):02d}"


def get_h_m_s(
    total_seconds: float,
) -> tuple[float, float, float]:
    hours, remainder = divmod(total_seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    return hours, minutes, seconds


# TODO imported this from jobflow remote for backward compatibility.
# remove this in favor of suid in the next release
def suuid() -> str:
    """
    Generate a string UUID (universally unique identifier).

    Uses the UUID4 specification.

    Returns
    -------
    str
        A UUID.
    """
    from uuid import uuid4

    return str(uuid4())


def check_valid_uuid(uuid_str: str) -> bool:
    """
    Check if the given uuid is valid.

    Parameters
    ----------
    uuid_str
        The uuid string to check.

    Returns
    -------
    bool
        True if the given uuid is valid, False otherwise.
    """
    with contextlib.suppress(ValueError):
        uuid_obj = uuid.UUID(uuid_str)
        if str(uuid_obj) == uuid_str:
            return True
    return False
