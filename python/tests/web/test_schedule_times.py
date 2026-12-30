"""When a schedule runs, worked out here rather than by Temporal: reading and writing the form's
timings, and the times they fall due."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from itertools import islice

import pytest
from temporalio.client import (
    ScheduleCalendarSpec,
    ScheduleIntervalSpec,
    ScheduleRange,
    ScheduleSpec,
)

from temporal_agent_kit.web.schedule_times import (
    CronTiming,
    DaysTiming,
    IntervalTiming,
    InvalidTiming,
    OtherTiming,
    due_times,
    end_of_day,
    timed_spec,
    timing_of,
)

NOW = datetime(2026, 12, 30, 21, 8, tzinfo=timezone.utc)


def _next(spec: ScheduleSpec, count: int, after: datetime = NOW, days: int = 400) -> list[str]:
    times = islice(due_times(spec, after, after + timedelta(days=days)), count)
    return [due.strftime("%Y-%m-%d %H:%M") for due in times]


@pytest.mark.parametrize(
    "timing",
    [
        IntervalTiming(every_seconds=900),
        IntervalTiming(every_seconds=86400, offset_seconds=3600),
        DaysTiming(days=[1, 2, 3, 4, 5], time="09:10"),
        DaysTiming(days=[0, 3, 6], time="00:00"),
        CronTiming(expression="*/15 9-17 * * 1-5"),
        CronTiming(expression="0 0 1,15 */2 *"),
    ],
)
def test_a_timing_reads_back_as_it_was_set(timing) -> None:
    assert timing_of(timed_spec(timing, "America/New_York")) == timing


def test_cron_at_one_time_a_day_reads_as_days_and_time() -> None:
    spec = timed_spec(CronTiming(expression="10 9 * * mon-fri"), "UTC")
    assert timing_of(spec) == DaysTiming(days=[1, 2, 3, 4, 5], time="09:10")


def test_seven_is_sunday_in_cron() -> None:
    spec = timed_spec(CronTiming(expression="0 8 * * 5-7"), "UTC")
    assert timing_of(spec) == DaysTiming(days=[0, 5, 6], time="08:00")


@pytest.mark.parametrize(
    "spec",
    [
        ScheduleSpec(),
        ScheduleSpec(calendars=[ScheduleCalendarSpec(), ScheduleCalendarSpec(hour=[ScheduleRange(5)])]),
        ScheduleSpec(calendars=[ScheduleCalendarSpec(second=[ScheduleRange(30)])]),
        ScheduleSpec(calendars=[ScheduleCalendarSpec(year=[ScheduleRange(2027)])]),
        ScheduleSpec(calendars=[ScheduleCalendarSpec()], skip=[ScheduleCalendarSpec()]),
    ],
)
def test_a_spec_the_form_cannot_set_is_other(spec: ScheduleSpec) -> None:
    assert timing_of(spec) == OtherTiming()


@pytest.mark.parametrize(
    "expression",
    ["", "* * * *", "* * * * * *", "60 * * * *", "5-1 * * * *", "*/0 * * * *", "a * * * *", "* * 0 * *", "² * * * *"],
)
def test_a_cron_expression_that_means_nothing_is_refused(expression: str) -> None:
    with pytest.raises(InvalidTiming):
        timed_spec(CronTiming(expression=expression), "UTC")


def test_a_time_zone_that_does_not_exist_is_refused() -> None:
    with pytest.raises(InvalidTiming, match="Mars/Olympus"):
        timed_spec(IntervalTiming(every_seconds=60), "Mars/Olympus")


def test_intervals_count_from_the_epoch() -> None:
    spec = timed_spec(IntervalTiming(every_seconds=7200, offset_seconds=600), "UTC")
    assert _next(spec, 2) == ["2026-12-30 22:10", "2026-12-31 00:10"]
    on_time = datetime(2026, 12, 30, 22, 10, tzinfo=timezone.utc)
    assert _next(spec, 1, after=on_time) == ["2026-12-31 00:10"], "a run due now is not still to come"


def test_a_time_of_day_is_kept_across_a_clock_change() -> None:
    spec = timed_spec(DaysTiming(days=[0, 1], time="09:00"), "America/New_York")
    before_spring = datetime(2027, 3, 8, 20, tzinfo=timezone.utc)
    assert _next(spec, 2, after=before_spring) == ["2027-03-14 13:00", "2027-03-15 13:00"]
    before_autumn = datetime(2027, 11, 2, tzinfo=timezone.utc)
    assert _next(spec, 1, after=before_autumn) == ["2027-11-07 14:00"]


def test_a_time_the_clocks_skip_does_not_run_that_day() -> None:
    spec = timed_spec(DaysTiming(days=list(range(7)), time="02:30"), "America/New_York")
    saturday = datetime(2027, 3, 13, 12, tzinfo=timezone.utc)
    assert _next(spec, 1, after=saturday) == ["2027-03-15 06:30"]


def test_cron_needs_both_its_day_fields_to_match() -> None:
    spec = timed_spec(CronTiming(expression="0 0 13 * 5"), "UTC")
    assert _next(spec, 1) == ["2027-08-13 00:00"]


def test_times_stop_at_the_end_of_the_last_day() -> None:
    spec = timed_spec(DaysTiming(days=list(range(7)), time="23:30"), "America/Los_Angeles")
    spec.end_at = end_of_day(date(2026, 12, 31), "America/Los_Angeles")
    assert _next(spec, 5) == ["2026-12-31 07:30", "2027-01-01 07:30"]


def test_several_sources_merge_without_repeats_or_skipped_times() -> None:
    spec = ScheduleSpec(
        intervals=[ScheduleIntervalSpec(every=timedelta(hours=1))],
        calendars=[ScheduleCalendarSpec(hour=[ScheduleRange(23)]), ScheduleCalendarSpec(hour=[ScheduleRange(23)], minute=[ScheduleRange(30)])],
        skip=[ScheduleCalendarSpec(hour=[ScheduleRange(22)])],
    )
    assert _next(spec, 3) == ["2026-12-30 23:00", "2026-12-30 23:30", "2026-12-31 00:00"]
