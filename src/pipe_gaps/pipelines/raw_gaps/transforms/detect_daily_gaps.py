"""Core PTransform of the stateless gaps design: detects gaps one (ssvid, day) at a time."""
from datetime import date, timedelta
from typing import Any, Iterator

import apache_beam as beam

from gfw.common.datetime import datetime_from_timestamp

from pipe_gaps.core import GapDetector
from pipe_gaps.pipelines.raw_gaps.fns.detect_day_gaps import (
    DetectDayGaps,
    KIND_GAP,
    TAG_ENDPOINTS,
    TAG_GAPS,
)

ONE_DAY = timedelta(days=1)


class DetectDailyGaps(beam.PTransform):
    """Detects gaps and unresolved endpoints for each (ssvid, day) in a date range.

    Each day's output depends only on the messages of [day - 1, day + 1]. Days can run
    in any order or in parallel. There are no side inputs and no state between runs.

    The input must contain the messages of [start_date - 1, end_date + 1).

    The output is a single PCollection of rows, with two extra keys:
        * "day": ISO date of the day that owns the row.
        * "kind": "GAP" for complete gaps, "OFF"/"ON" for unresolved endpoints.

    Args:
        gap_detector:
            Instance of `GapDetector` with `normalize_output=True`.

        date_range:
            Range of days to produce: (start_date, end_date), end exclusive.
    """

    KEY_SSVID = GapDetector.KEY_SSVID
    KEY_TIMESTAMP = GapDetector.KEY_TIMESTAMP

    def __init__(
        self, gap_detector: GapDetector, date_range: tuple[date, date], **kwargs: Any
    ):
        super().__init__(**kwargs)
        self._gap_detector = gap_detector
        self._start, self._end = date_range

    def expand(self, messages):
        outputs = (
            messages
            | "FanOutToNeighbourDays" >> beam.FlatMap(self._fan_out)
            | "GroupBySsvidDay" >> beam.GroupByKey()
            | "ParseDay" >> beam.MapTuple(self._parse_day)
            | "DetectDayGaps" >> beam.ParDo(DetectDayGaps(self._gap_detector)).with_outputs(
                TAG_GAPS, TAG_ENDPOINTS
            )
        )

        gaps = outputs[TAG_GAPS] | "GapsToRows" >> beam.Map(self._to_row, kind=KIND_GAP)
        endpoints = outputs[TAG_ENDPOINTS] | "EndpointsToRows" >> beam.Map(self._to_row)

        return (gaps, endpoints) | beam.Flatten().with_output_types(dict)

    def _fan_out(self, message: dict) -> Iterator[tuple[tuple[str, str], dict]]:
        # Each message is needed by its own day and by both neighbours.
        # The day is an ISO string so the key has a deterministic coder.
        day = datetime_from_timestamp(message[self.KEY_TIMESTAMP]).date()

        for d in (day - ONE_DAY, day, day + ONE_DAY):
            if self._start <= d < self._end:
                yield (message[self.KEY_SSVID], d.isoformat()), message

    @staticmethod
    def _parse_day(key: tuple[str, str], messages: Any) -> tuple[tuple[str, date], Any]:
        ssvid, day = key
        return (ssvid, date.fromisoformat(day)), messages

    @staticmethod
    def _to_row(row: dict, kind: str = None) -> dict:
        row = {**row, "day": row["day"].isoformat()}
        if kind is not None:
            row["kind"] = kind

        return row
