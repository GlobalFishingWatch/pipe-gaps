from datetime import date, timedelta

import pytest

from pipe_gaps.core import GapDetector
from pipe_gaps.pipelines.raw_gaps.fns.detect_day_gaps import (
    DetectDayGaps,
    KIND_OFF,
    KIND_ON,
    TAG_ENDPOINTS,
    TAG_GAPS,
)

from tests.conftest import create_message, utc_datetime


SSVID = "446013750"
DAY = date(2024, 1, 10)

# Gaps are longer than 4 hours. Filler messages use 3 hour steps so they never make a gap.
STEP_H = 3


@pytest.fixture
def fn():
    gd = GapDetector(threshold=4, n_hours_before=12, normalize_output=True)
    return DetectDayGaps(gd)


def _at(hours):
    """Message `hours` after the start of DAY (negative values are before it)."""
    time = utc_datetime(DAY.year, DAY.month, DAY.day) + timedelta(hours=hours)
    msgid = time.strftime("%Y-%m-%dT%H:%M")
    return create_message(time=time, ssvid=SSVID, msgid=msgid, lat=10.0, lon=20.0)


def _dense(first, last):
    """Messages from `first` to `last` hours, with no gap between them."""
    hours = list(range(first, last, STEP_H))
    hours.append(last)
    return [_at(h) for h in hours]


def _run(fn, messages, day=DAY):
    outputs = {TAG_GAPS: [], TAG_ENDPOINTS: []}
    for out in fn.process(((SSVID, day), messages)):
        outputs[out.tag].append(out.value)

    return outputs


def _within_day_messages():
    # Day - 1 22:00, then one 6h gap on DAY (08:00 -> 14:00), then dense until day + 1 01:00.
    return [_at(-2), _at(8), _at(14), *_dense(17, 25)]


def test_gap_within_day(fn):
    out = _run(fn, _within_day_messages())

    assert len(out[TAG_GAPS]) == 1
    gap = out[TAG_GAPS][0]
    assert gap["start_msgid"] == "2024-01-10T08:00"
    assert gap["end_msgid"] == "2024-01-10T14:00"
    assert gap["is_closed"] is True
    assert gap["day"] == DAY
    assert out[TAG_ENDPOINTS] == []


def test_gap_crossing_midnight_is_owned_by_off_day(fn):
    messages = [_at(-1), *_dense(1, 20), _at(32), _at(33)]

    out = _run(fn, messages)

    assert len(out[TAG_GAPS]) == 1
    gap = out[TAG_GAPS][0]
    assert gap["start_msgid"] == "2024-01-10T20:00"
    assert gap["end_msgid"] == "2024-01-11T08:00"
    assert out[TAG_ENDPOINTS] == []


def test_gap_owned_by_previous_day_is_skipped(fn):
    # Gaps -14 -> -4 and -4 -> 8 both start on day - 1.
    messages = [_at(-14), _at(-4), *_dense(8, 25)]

    out = _run(fn, messages)

    assert out[TAG_GAPS] == []
    assert out[TAG_ENDPOINTS] == []


def test_gap_owned_by_next_day_is_skipped(fn):
    # Gap 26 -> 36 starts on day + 1.
    messages = [_at(-1), *_dense(2, 26), _at(36), _at(37)]

    out = _run(fn, messages)

    assert out[TAG_GAPS] == []
    assert out[TAG_ENDPOINTS] == []


def test_gap_not_longer_than_threshold_is_ignored(fn):
    # 4h steps are exactly the threshold, which is not a gap.
    messages = [_at(-2), _at(1), _at(4), _at(8), _at(12), _at(15), _at(18), _at(21), _at(24)]

    out = _run(fn, messages)

    assert out[TAG_GAPS] == []
    assert out[TAG_ENDPOINTS] == []


def test_unresolved_off(fn):
    # Last message of the window is on DAY: the next message is at least two days away.
    messages = [_at(-2), _at(6), _at(9)]

    out = _run(fn, messages)

    assert out[TAG_GAPS] == []
    assert len(out[TAG_ENDPOINTS]) == 1
    off = out[TAG_ENDPOINTS][0]
    assert off["kind"] == KIND_OFF
    assert off["day"] == DAY
    assert off["is_closed"] is False
    assert off["start_msgid"] == "2024-01-10T09:00"
    assert off["end_msgid"] is None


def test_unresolved_off_counts_positions_before(fn):
    # Positions in the 12h before 09:00: 22:00 (day - 1) and 06:00, plus the OFF itself.
    messages = [_at(-2), _at(6), _at(9)]

    off = _run(fn, messages)[TAG_ENDPOINTS][0]

    assert off[GapDetector.KEY_HOURS_BEFORE] == 3


def test_unresolved_off_not_emitted_when_next_day_has_messages(fn):
    messages = [_at(6), _at(9), _at(25)]

    out = _run(fn, messages)

    assert [e for e in out[TAG_ENDPOINTS] if e["kind"] == KIND_OFF] == []
    assert len(out[TAG_GAPS]) == 1


def test_unresolved_on(fn):
    # First message of the window is on DAY: the previous message is at least two days away.
    messages = [_at(3), *_dense(5, 25)]

    out = _run(fn, messages)

    assert out[TAG_GAPS] == []
    assert len(out[TAG_ENDPOINTS]) == 1
    on = out[TAG_ENDPOINTS][0]
    assert on["kind"] == KIND_ON
    assert on["day"] == DAY
    assert on["ssvid"] == SSVID
    assert on["end_msgid"] == "2024-01-10T03:00"
    assert "start_msgid" not in on
    assert "end_ssvid" not in on


def test_unresolved_on_not_emitted_when_previous_day_has_messages(fn):
    messages = [_at(-1), _at(3), _at(5)]

    out = _run(fn, messages)

    assert [e for e in out[TAG_ENDPOINTS] if e["kind"] == KIND_ON] == []


def test_isolated_message_is_both_endpoints(fn):
    out = _run(fn, [_at(12)])

    kinds = sorted(e["kind"] for e in out[TAG_ENDPOINTS])
    assert kinds == [KIND_OFF, KIND_ON]
    assert out[TAG_GAPS] == []


def test_unsorted_input_gives_same_result(fn):
    messages = list(reversed(_within_day_messages()))

    out = _run(fn, messages)

    assert len(out[TAG_GAPS]) == 1
    assert out[TAG_GAPS][0]["start_msgid"] == "2024-01-10T08:00"


def test_gap_equals_the_one_from_plain_detector(fn):
    messages = _within_day_messages()
    plain = GapDetector(threshold=4, n_hours_before=12, normalize_output=True)
    expected = {g["gap_id"]: g for g in plain.detect(list(messages))}

    gap = _run(fn, messages)[TAG_GAPS][0]

    assert {k: v for k, v in gap.items() if k != "day"} == expected[gap["gap_id"]]


def test_min_gap_length_must_be_below_one_day():
    with pytest.raises(ValueError):
        DetectDayGaps(GapDetector(threshold=24))


def test_n_hours_before_must_not_exceed_one_day():
    with pytest.raises(ValueError):
        DetectDayGaps(GapDetector(threshold=4, n_hours_before=25))
