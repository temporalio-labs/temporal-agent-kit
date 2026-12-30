"""When a schedule runs: the timings the console's form can set, read from and written to a Temporal
schedule spec, and the times a spec falls due.

Temporal keeps every calendar and cron expression as ranges and does not give a cron expression's
text back, so a spec is read as the simplest timing that says the same thing.
"""

from __future__ import annotations

import heapq
from collections.abc import Iterable, Iterator, Sequence
from datetime import date, datetime, time, timedelta, timezone
from typing import Annotated, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import BaseModel, ConfigDict, Field
from temporalio.client import (
    ScheduleCalendarSpec,
    ScheduleIntervalSpec,
    ScheduleRange,
    ScheduleSpec,
)

_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_ALL_DAYS = set(range(7))
_MONTHS = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]
_WEEKDAYS = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"]


class InvalidTiming(ValueError):
    """A timing, time zone or end that no schedule can have."""


class IntervalTiming(BaseModel):
    """Every so often, counted from the epoch as Temporal counts it."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["interval"] = "interval"
    every_seconds: int = Field(ge=1)
    offset_seconds: int = Field(default=0, ge=0)


class DaysTiming(BaseModel):
    """At one time of day, on some days of the week."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["days"] = "days"
    # 0 is Sunday.
    days: list[Annotated[int, Field(ge=0, le=6)]] = Field(min_length=1)
    # "HH:MM", on a 24-hour clock.
    time: str = Field(pattern=r"^([01]\d|2[0-3]):[0-5]\d$")


class CronTiming(BaseModel):
    """A cron expression of five fields. A day must match both its day fields."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["cron"] = "cron"
    expression: str


class OtherTiming(BaseModel):
    """A spec the form can't set, such as several calendars at once, or times to skip."""

    kind: Literal["other"] = "other"


FormTiming = Annotated[
    IntervalTiming | DaysTiming | CronTiming, Field(discriminator="kind")
]
Timing = Annotated[
    IntervalTiming | DaysTiming | CronTiming | OtherTiming, Field(discriminator="kind")
]


def zone(name: str | None) -> ZoneInfo:
    try:
        return ZoneInfo(name or "UTC")
    except (ZoneInfoNotFoundError, ValueError, OSError) as exc:
        raise InvalidTiming(f"{name!r} is not a time zone.") from exc


def end_of_day(day: date, time_zone: str) -> datetime:
    """The last second of ``day`` in ``time_zone``."""
    return datetime.combine(day, time(23, 59, 59), tzinfo=zone(time_zone)).astimezone(timezone.utc)


def timed_spec(timing: IntervalTiming | DaysTiming | CronTiming, time_zone: str) -> ScheduleSpec:
    """A spec that runs at ``timing``, with no end."""
    zone(time_zone)
    match timing:
        case IntervalTiming():
            if timing.offset_seconds >= timing.every_seconds:
                raise InvalidTiming("An interval's offset must be shorter than the interval.")
            interval = ScheduleIntervalSpec(
                every=timedelta(seconds=timing.every_seconds),
                offset=timedelta(seconds=timing.offset_seconds) or None,
            )
            return ScheduleSpec(intervals=[interval], time_zone_name=time_zone)
        case DaysTiming():
            hour, minute = timing.time.split(":")
            calendar = ScheduleCalendarSpec(
                minute=[ScheduleRange(int(minute))],
                hour=[ScheduleRange(int(hour))],
                day_of_week=_ranges(set(timing.days)),
            )
            return ScheduleSpec(calendars=[calendar], time_zone_name=time_zone)
        case CronTiming():
            return ScheduleSpec(
                calendars=[_parsed_cron(timing.expression)], time_zone_name=time_zone
            )


def timing_of(spec: ScheduleSpec) -> Timing:
    """``spec`` as the form would set it, or ``OtherTiming`` when the form can't."""
    if spec.skip or spec.cron_expressions or len(spec.calendars) + len(spec.intervals) != 1:
        return OtherTiming()
    if spec.intervals:
        (interval,) = spec.intervals
        every, offset = interval.every.total_seconds(), (interval.offset or timedelta()).total_seconds()
        if every < 1 or every % 1 or offset % 1:
            return OtherTiming()
        return IntervalTiming(every_seconds=int(every), offset_seconds=int(offset))
    (calendar,) = spec.calendars
    if calendar.year or _values(calendar.second) != {0}:
        return OtherTiming()
    minutes, hours = _values(calendar.minute), _values(calendar.hour)
    every_date = (
        _values(calendar.day_of_month) >= set(range(1, 32))
        and _values(calendar.month) >= set(range(1, 13))
    )
    days = _values(calendar.day_of_week)
    if every_date and days and len(minutes) == 1 and len(hours) == 1:
        return DaysTiming(days=sorted(days), time=f"{min(hours):02}:{min(minutes):02}")
    fields = [
        (calendar.minute, 0, 59),
        (calendar.hour, 0, 23),
        (calendar.day_of_month, 1, 31),
        (calendar.month, 1, 12),
        (calendar.day_of_week, 0, 6),
    ]
    return CronTiming(expression=" ".join(_cron_field(*field) for field in fields))


def due_times(spec: ScheduleSpec, after: datetime, until: datetime) -> Iterator[datetime]:
    """The times ``spec`` falls due after ``after``, up to and including ``until``, in order and
    without the spec's jitter. Raises :class:`InvalidTiming` for a time zone this machine lacks."""
    time_zone = zone(spec.time_zone_name)
    if spec.start_at is not None:
        after = max(after, spec.start_at - timedelta(microseconds=1))
    if spec.end_at is not None:
        until = min(until, spec.end_at)
    sources = [_interval_times(interval, after, until) for interval in spec.intervals]
    sources += [_calendar_times(calendar, time_zone, after, until) for calendar in spec.calendars]
    last = None
    for due in heapq.merge(*sources):
        if due != last and not any(_matches(skip, due.astimezone(time_zone)) for skip in spec.skip):
            yield due
        last = due


def _interval_times(
    interval: ScheduleIntervalSpec, after: datetime, until: datetime
) -> Iterator[datetime]:
    if interval.every <= timedelta():
        return
    base = _EPOCH + (interval.offset or timedelta())
    due = base + ((after - base) // interval.every + 1) * interval.every
    while due <= until:
        yield due
        due += interval.every


def _calendar_times(
    calendar: ScheduleCalendarSpec, time_zone: ZoneInfo, after: datetime, until: datetime
) -> Iterator[datetime]:
    seconds = sorted(_values(calendar.second))
    minutes = sorted(_values(calendar.minute))
    hours = sorted(_values(calendar.hour))
    day, last_day = after.astimezone(time_zone).date(), until.astimezone(time_zone).date()
    while day <= last_day:
        if _matches_day(calendar, day):
            for hour in hours:
                for minute in minutes:
                    for second in seconds:
                        local = datetime.combine(day, time(hour, minute, second), tzinfo=time_zone)
                        due = local.astimezone(timezone.utc)
                        # A time the clocks skip going forward does not happen that day.
                        exists = due.astimezone(time_zone).replace(tzinfo=None) == local.replace(tzinfo=None)
                        if exists and after < due <= until:
                            yield due
        day += timedelta(days=1)


def _matches_day(calendar: ScheduleCalendarSpec, day: date) -> bool:
    return (
        (not calendar.year or _includes(calendar.year, day.year))
        and _includes(calendar.month, day.month)
        and _includes(calendar.day_of_month, day.day)
        and _includes(calendar.day_of_week, day.isoweekday() % 7)
    )


def _matches(calendar: ScheduleCalendarSpec, local: datetime) -> bool:
    return (
        _matches_day(calendar, local.date())
        and _includes(calendar.hour, local.hour)
        and _includes(calendar.minute, local.minute)
        and _includes(calendar.second, local.second)
    )


def _bounds(range_: ScheduleRange) -> range:
    return range(range_.start, max(range_.start, range_.end) + 1, max(1, range_.step))


def _includes(ranges: Iterable[ScheduleRange], value: int) -> bool:
    return any(value in _bounds(range_) for range_ in ranges)


def _values(ranges: Iterable[ScheduleRange]) -> set[int]:
    return {value for range_ in ranges for value in _bounds(range_)}


def _ranges(values: set[int]) -> list[ScheduleRange]:
    """``values`` as the fewest runs of consecutive numbers."""
    runs: list[list[int]] = []
    for value in sorted(values):
        if runs and value == runs[-1][1] + 1:
            runs[-1][1] = value
        else:
            runs.append([value, value])
    return [ScheduleRange(start, end) for start, end in runs]


def _cron_field(ranges: Sequence[ScheduleRange], low: int, high: int) -> str:
    if _values(ranges) >= set(range(low, high + 1)):
        return "*"
    parts = []
    for range_ in ranges:
        start, end, step = range_.start, max(range_.start, range_.end), max(1, range_.step)
        if start == end:
            parts.append(str(start))
        else:
            span = "*" if (start, end) == (low, high) else f"{start}-{end}"
            parts.append(span if step == 1 else f"{span}/{step}")
    return ",".join(parts)


def _parsed_cron(expression: str) -> ScheduleCalendarSpec:
    fields = expression.split()
    if len(fields) != 5:
        raise InvalidTiming(
            "A cron expression has five fields: minute, hour, day of month, month and day of week."
        )
    minute, hour, day_of_month, month, day_of_week = fields
    # Sunday is 0 or 7.
    weekdays = {
        value % 7 for value in _values(_parsed_field(day_of_week, "day of week", 0, 7, _WEEKDAYS, 0))
    }
    return ScheduleCalendarSpec(
        minute=_parsed_field(minute, "minute", 0, 59),
        hour=_parsed_field(hour, "hour", 0, 23),
        day_of_month=_parsed_field(day_of_month, "day of month", 1, 31),
        month=_parsed_field(month, "month", 1, 12, _MONTHS, 1),
        day_of_week=[ScheduleRange(0, 6)] if weekdays == _ALL_DAYS else _ranges(weekdays),
    )


def _parsed_field(
    text: str, name: str, low: int, high: int, names: Sequence[str] = (), first: int = 0
) -> list[ScheduleRange]:
    def number(part: str) -> int:
        if part.lower() in names:
            return names.index(part.lower()) + first
        if not (part.isascii() and part.isdigit()):
            raise InvalidTiming(f"{part!r} is not a {name} in a cron expression.")
        return int(part)

    ranges = []
    for part in text.split(","):
        span, slash, step_text = part.partition("/")
        step = number(step_text) if slash else 1
        if span == "*":
            start, end = low, high
        else:
            start_text, dash, end_text = span.partition("-")
            start = number(start_text)
            end = number(end_text) if dash else high if slash else start
        if step < 1 or not low <= start <= end <= high:
            raise InvalidTiming(f"{part!r} is not a {name} in a cron expression.")
        ranges.append(ScheduleRange(start, end, step))
    return ranges
