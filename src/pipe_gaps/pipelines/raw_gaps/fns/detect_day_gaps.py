"""Detects the gaps owned by one (ssvid, day), from the messages of [day - 1, day + 1]."""
from datetime import date, timedelta
from typing import Any, Iterable

from apache_beam import DoFn
from apache_beam.pvalue import TaggedOutput

from gfw.common.datetime import datetime_from_timestamp, datetime_from_date

from pipe_gaps.core import GapDetector
from pipe_gaps.common.sorting import timestamp_msgid_key

ONE_DAY = timedelta(days=1)

TAG_GAPS = "gaps"
TAG_ENDPOINTS = "endpoints"

KIND_GAP = "GAP"
KIND_OFF = "OFF"
KIND_ON = "ON"


class DetectDayGaps(DoFn):
    """Emits gaps and unresolved endpoints for one (ssvid, day).

    Ownership rule: a gap belongs to the day of its OFF message. Both sides of a gap
    see the same messages (adjacent days), so they always agree on who owns it:

        * OFF on `day`, next message in the window: complete gap, emitted here.
        * OFF on `day`, no next message in the window: unresolved OFF (gap > 24h).
        * ON on `day`, no previous message in the window: unresolved ON (gap > 24h).
        * Anything starting on day - 1 or day + 1: owned by that day, skipped.

    The gap detector must be created with `normalize_output=True`.

    Output tags:
        * TAG_GAPS: complete gaps, plus the key "day".
        * TAG_ENDPOINTS: unresolved endpoints, plus the keys "day" and "kind".
            An OFF endpoint is an open gap (with the position counts already computed).
            An ON endpoint only has its own `end_*` fields.
    """

    KEY_SSVID = GapDetector.KEY_SSVID
    KEY_TIMESTAMP = GapDetector.KEY_TIMESTAMP

    def __init__(self, gap_detector: GapDetector):
        if gap_detector.min_gap_length >= ONE_DAY:
            raise ValueError("min_gap_length must be < 24h: unresolved endpoints assume it.")

        if gap_detector.n_hours_before > ONE_DAY:
            raise ValueError("n_hours_before must be <= 24h: lookback only reads day - 1.")

        self._gd = gap_detector

    def process(self, element: tuple[tuple[str, date], Iterable[dict]]):
        (ssvid, day), messages = element

        messages = list(messages)  # On dataflow, this is a _ConcatSequence object.
        messages.sort(key=timestamp_msgid_key(self.KEY_TIMESTAMP))

        # Complete gaps owned by this day.
        # detect() starts at the first message of the day, so the pair
        # (last message of day - 1, first message of day) is not evaluated.
        # Gaps starting on day + 1 are detected too, and dropped here.
        for gap in self._gd.detect(messages, start_time=datetime_from_date(day)):
            off_m = self._gd.off_message_from_gap(gap)
            if self._day_of(off_m) == day:
                yield TaggedOutput(TAG_GAPS, {**gap, "day": day})

        # Unresolved OFF: nothing until at least day + 2, so the gap is longer than 24h.
        # Stored like an open gap: it already carries the lookback counts and start_* fields.
        last = messages[-1]
        if self._day_of(last) == day:
            open_gap = self._gd.create_gap(
                last, previous_positions=self._gd.previous_positions(messages, last)
            )
            yield TaggedOutput(TAG_ENDPOINTS, {**open_gap, "kind": KIND_OFF, "day": day})

        # Unresolved ON: nothing since before day - 1. Needs only its own fields.
        first = messages[0]
        if self._day_of(first) == day:
            prefix = GapDetector.MESSAGE_PREFIX_ON
            on_fields = {f"{prefix}{k}": v for k, v in first.items() if k != self.KEY_SSVID}
            yield TaggedOutput(
                TAG_ENDPOINTS, {self.KEY_SSVID: ssvid, **on_fields, "kind": KIND_ON, "day": day}
            )

    def _day_of(self, message: dict[str, Any]) -> date:
        return datetime_from_timestamp(message[self.KEY_TIMESTAMP]).date()
