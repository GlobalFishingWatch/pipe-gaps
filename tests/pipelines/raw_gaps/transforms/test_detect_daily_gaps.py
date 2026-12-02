from datetime import date, timedelta

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline as _TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from pipe_gaps.core import GapDetector
from pipe_gaps.pipelines.raw_gaps.fns.detect_day_gaps import KIND_GAP, KIND_OFF, KIND_ON
from pipe_gaps.pipelines.raw_gaps.transforms.detect_daily_gaps import DetectDailyGaps

from tests.conftest import create_message, utc_datetime


SSVID = "446013750"
DAY = date(2024, 1, 10)


def _at(hours, ssvid=SSVID):
    time = utc_datetime(DAY.year, DAY.month, DAY.day) + timedelta(hours=hours)
    return create_message(
        time=time, ssvid=ssvid, msgid=time.strftime("%Y-%m-%dT%H:%M"), lat=10.0, lon=20.0
    )


def _transform(date_range):
    gd = GapDetector(threshold=4, n_hours_before=12, normalize_output=True)
    return DetectDailyGaps(gd, date_range=date_range)


def test_fan_out_sends_each_message_to_neighbour_days_inside_the_range():
    transform = _transform((DAY, DAY + timedelta(days=1)))

    # Message on DAY: only DAY is in the range.
    assert [k for k, _ in transform._fan_out(_at(8))] == [(SSVID, "2024-01-10")]

    # Message on day - 1 and day + 1: needed by DAY as neighbours.
    assert [k for k, _ in transform._fan_out(_at(-2))] == [(SSVID, "2024-01-10")]
    assert [k for k, _ in transform._fan_out(_at(26))] == [(SSVID, "2024-01-10")]

    # Message two days away is not needed.
    assert list(transform._fan_out(_at(50))) == []


def test_fan_out_in_a_range_of_several_days():
    transform = _transform((DAY, DAY + timedelta(days=3)))

    # Day - 1 is outside the range, so the message goes to its own day and to day + 1.
    keys = sorted(k for k, _ in transform._fan_out(_at(8)))

    assert keys == [(SSVID, "2024-01-10"), (SSVID, "2024-01-11")]


def test_output_rows_for_one_day():
    # Gap 08:00 -> 14:00 (day D), dense until D+1 01:00, and a vessel with one message.
    messages = [_at(-2), _at(8), _at(14), _at(17), _at(20), _at(23), _at(25)]
    other = [_at(12, ssvid="999")]

    with _TestPipeline() as p:
        output = (
            p
            | beam.Create(messages + other)
            | _transform((DAY, DAY + timedelta(days=1)))
            | beam.Map(lambda r: (r["ssvid"], r["kind"], r["day"]))
        )

        assert_that(
            output,
            equal_to([
                (SSVID, KIND_GAP, "2024-01-10"),
                ("999", KIND_OFF, "2024-01-10"),
                ("999", KIND_ON, "2024-01-10"),
            ])
        )
