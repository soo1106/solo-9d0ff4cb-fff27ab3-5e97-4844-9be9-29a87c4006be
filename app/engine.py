"""Exact RTP replay scheduler for two captured streams.

The full input/output contract and the semantics are documented in README.md;
this module is deliberately free of I/O so it can be unit tested directly.
"""

from __future__ import annotations

import heapq
from decimal import Decimal
from fractions import Fraction
from typing import Any, Literal

WRAP = 1 << 32
HALF_WRAP = 1 << 31

DropReason = Literal["buffer_full", "overdue", "end_of_replay", "invalid_timestamp"]

# Policies for choosing a victim when the shared frame buffer is full.
BUFFER_POLICIES: dict[str, str] = {
    "drop_farthest_future": (
        "Evict the pending frame with the latest scheduled playback time; frames "
        "still waiting for their first report count as infinitely far in the future, "
        "so unsynchronized frames are evicted first, ties go to the newest arrival."
    ),
    "drop_oldest_arrival": "Evict the pending frame that arrived first.",
    "drop_newest_arrival": "Evict the pending frame that arrived most recently.",
    "drop_earliest_sampling": (
        "Evict the pending frame with the earliest sampling time; frames without "
        "a known sampling time are evicted last."
    ),
}


def to_fraction(value: Any) -> Fraction:
    """Exact conversion of a JSON decimal / integer / float / string / Fraction.

    ``float`` is converted through its decimal representation (``repr``), so a
    literal such as ``0.1`` in JSON means exactly one tenth.
    """
    if isinstance(value, Fraction):
        return value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"expected a finite number, got {value!r}")
        return Fraction(value)
    if isinstance(value, float):
        parsed = Decimal(repr(value))
        if not parsed.is_finite():
            raise ValueError(f"expected a finite number, got {value!r}")
        return Fraction(parsed)
    if isinstance(value, str):
        try:
            parsed = Decimal(value)
        except ArithmeticError as exc:  # Decimal raises InvalidOperation for garbage
            raise ValueError(f"expected a decimal number, got {value!r}") from exc
        if not parsed.is_finite():
            raise ValueError(f"expected a finite number, got {value!r}")
        return Fraction(parsed)
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"expected a number, got {value!r}")
    return Fraction(value)


def unwrap(ts_32: int, reference: int) -> int | None:
    """Unwrap a 32-bit RTP timestamp into the neighbourhood of ``reference``.

    Per-stream spans are assumed to be shorter than half the 32-bit circle,
    so the representative closest to ``reference`` is the only valid one.
    ``reference`` itself may be an already unwrapped (possibly negative or
    larger than 2**32) value.  Returns ``None`` if the nearest representative
    is half a wrap or more away.
    """
    if not (0 <= ts_32 < WRAP):
        return None
    base = reference - (reference % WRAP)
    candidates = (base + ts_32, base + ts_32 - WRAP, base + ts_32 + WRAP)
    best = min(candidates, key=lambda candidate: abs(candidate - reference))
    return best if abs(best - reference) < HALF_WRAP else None


def render_seconds(value: Fraction, digits: int = 12) -> str:
    """Render seconds as a fixed-point (non-exponent) decimal string."""
    quantum = Decimal(1).scaleb(-digits)
    quotient = Decimal(value.numerator) / Decimal(value.denominator)
    rendered = format(quotient.quantize(quantum, rounding="ROUND_HALF_EVEN"), "f")
    if "." in rendered:
        rendered = rendered.rstrip("0").rstrip(".")
    return rendered if rendered not in ("", "-0") else "0"


def render_exact(value: Fraction) -> str:
    return f"{value.numerator}/{value.denominator}"


class Frame:
    """One RTP packet (the task models one frame per packet)."""

    __slots__ = (
        "stream_id",
        "frame_index",
        "rtp_timestamp",
        "arrival_time",
        "arrival_order",
        "state",
        "sampling_time",
        "playback_time",
        "report_index",
        "play_time",
        "drop_reason",
        "drop_detail",
    )

    def __init__(self, stream_id: int, frame_index: int, rtp_timestamp: int, arrival_time: Fraction, arrival_order: int):
        self.stream_id = stream_id
        self.frame_index = frame_index
        self.rtp_timestamp = rtp_timestamp
        self.arrival_time = arrival_time
        self.arrival_order = arrival_order
        self.state = "pending"           # pending | played | dropped
        self.sampling_time: Fraction | None = None
        self.playback_time: Fraction | None = None
        self.report_index: int | None = None
        self.play_time: Fraction | None = None
        self.drop_reason: str | None = None
        self.drop_detail: str | None = None

    @property
    def pending(self) -> bool:
        return self.state == "pending"

    @property
    def ref(self) -> str:
        return f"stream {self.stream_id} frame {self.frame_index}"


class Stream:
    __slots__ = ("stream_id", "clock_rate", "frames", "reports")

    def __init__(self, stream_id: int, clock_rate: Fraction, frames: list[Frame]):
        self.stream_id = stream_id
        self.clock_rate = clock_rate
        self.frames = frames
        self.reports: list[dict[str, Any]] = []   # reports whose arrival has been processed


class Engine:
    def __init__(self, payload: dict[str, Any]):
        self.delay = to_fraction(payload["playback_delay"])
        if self.delay < 0:
            raise ValueError("playback_delay must not be negative")
        self.buffer_limit = int(payload["buffer_limit"])
        if self.buffer_limit < 0:
            raise ValueError("buffer_limit must not be negative")
        self.policy = payload.get("buffer_policy", "drop_farthest_future")
        if self.policy not in BUFFER_POLICIES:
            raise ValueError(f"unknown buffer_policy {self.policy!r}; expected one of {sorted(BUFFER_POLICIES)}")

        self.warnings: list[str] = []
        self._build_streams(payload)
        self._init_end_time(payload)
        self._init_events()

        self.active: set[Frame] = set()     # every frame still buffered
        self.heap: list[tuple[Fraction, int, Frame]] = []
        self.peak_occupancy = 0
        self.buffer_full_events = 0
        self.now = Fraction(0)
        self.finished = False

    # ------------------------------------------------------------------ setup
    def _build_streams(self, payload: dict[str, Any]) -> None:
        raw_streams = payload.get("streams")
        if not isinstance(raw_streams, list) or len(raw_streams) != 2:
            raise ValueError("exactly two streams are required")
        self.streams: dict[int, Stream] = {}
        self.all_frames: list[Frame] = []
        self._raw_reports: dict[int, list[dict[str, Any]]] = {}
        arrival_order = 0
        for raw in raw_streams:
            stream_id = int(raw["id"])
            if stream_id in self.streams:
                raise ValueError(f"duplicate stream id {stream_id}")
            clock = to_fraction(raw["clock_rate_hz"])
            if clock <= 0:
                raise ValueError(f"stream {stream_id}: clock_rate_hz must be positive")
            frames = []
            timestamp_points: list[tuple[int, str]] = []
            for index, raw_frame in enumerate(raw.get("frames", [])):
                ts = raw_frame["rtp_timestamp"]
                if isinstance(ts, bool) or not isinstance(ts, int):
                    raise ValueError(f"stream {stream_id} frame {index}: rtp_timestamp must be an integer")
                if not 0 <= ts < WRAP:
                    raise ValueError(f"stream {stream_id} frame {index}: rtp_timestamp must be in [0, 2**32)")
                arrival = to_fraction(raw_frame["arrival_time"])
                if arrival < 0:
                    raise ValueError(f"stream {stream_id} frame {index}: arrival_time must not be negative")
                arrival_order += 1
                frame = Frame(stream_id, index, ts, arrival, arrival_order)
                frames.append(frame)
                timestamp_points.append((ts, f"frame {index}"))
            reports = raw.get("rtcp_reports", [])
            if not isinstance(reports, list):
                raise ValueError(f"stream {stream_id}: rtcp_reports must be a list")
            for index, report in enumerate(reports):
                for key in ("arrival_time", "reference_time", "reference_rtp_time"):
                    if key not in report:
                        raise ValueError(f"stream {stream_id} report {index}: missing {key}")
                reference = report["reference_rtp_time"]
                if isinstance(reference, bool) or not isinstance(reference, int):
                    raise ValueError(f"stream {stream_id} report {index}: reference_rtp_time must be an integer")
                if not 0 <= reference < WRAP:
                    raise ValueError(f"stream {stream_id} report {index}: reference_rtp_time must be in [0, 2**32)")
                to_fraction(report["arrival_time"])
                to_fraction(report["reference_time"])
                timestamp_points.append((reference, f"report {index}"))
            self._check_stream_span(stream_id, timestamp_points)
            self.streams[stream_id] = Stream(stream_id, clock, frames)
            self._raw_reports[stream_id] = reports
            self.all_frames.extend(frames)
        self._arrival_order = arrival_order

    def _check_stream_span(self, stream_id: int, points: list[tuple[int, str]]) -> None:
        """Enforce the documented '< half a 32-bit wrap per stream' assumption."""
        if not points:
            return
        anchor = points[0][0]
        values = []
        for raw, label in points:
            value = unwrap(raw, anchor)
            if value is None:
                raise ValueError(
                    f"stream {stream_id}: {label} timestamp is half a 32-bit wrap or more away from the "
                    "stream's first timestamp; per-stream span must be < 2**31 ticks"
                )
            values.append(value)
        span = max(values) - min(values)
        if span >= HALF_WRAP:
            raise ValueError(
                f"stream {stream_id}: timestamp span is {span} ticks, which is not less than half a "
                "32-bit wrap (2**31); the input violates the documented assumption"
            )

    def _init_end_time(self, payload: dict[str, Any]) -> None:
        explicit = payload.get("playback_end_time")
        duration = payload.get("playback_duration")
        self.duration_ignored = explicit is not None and duration is not None
        if explicit is not None:
            self.end_time = to_fraction(explicit)
        else:
            if duration is None:
                raise ValueError("provide playback_end_time or playback_duration")
            latest = max((f.arrival_time for f in self.all_frames), default=Fraction(0))
            self.end_time = latest + to_fraction(duration)
        if self.end_time <= 0:
            raise ValueError("playback end time must be positive")

    def _init_events(self) -> None:
        # Event kinds: 0 = report arrival, 1 = frame arrival, 2 = replay end.
        # At one instant, arrival events run before any playback that is due at
        # that instant; among arrivals, a report is applied before frames that
        # arrive at the same instant (a report that has arrived counts as the
        # stream's latest report even for a same-instant frame), and the replay
        # end runs after all arrivals.
        events: list[tuple[Fraction, int, int, Any]] = []
        serial = 0
        for stream in self.streams.values():
            for frame in stream.frames:
                events.append((frame.arrival_time, 1, serial, ("frame", stream, frame)))
                serial += 1
            for index, report in enumerate(self._raw_reports[stream.stream_id]):
                events.append(
                    (to_fraction(report["arrival_time"]), 0, serial, ("report", stream, index, report))
                )
                serial += 1
        events.append((self.end_time, 2, serial, ("end",)))
        self.events = sorted(events, key=lambda event: (event[0], event[1], event[2]))

    # ----------------------------------------------------------------- run
    def run(self) -> dict[str, Any]:
        index = 0
        total = len(self.events)
        while index < total:
            time = self.events[index][0]
            # Playback instants strictly before this group.
            self._emit_due(time, inclusive=False)
            end_seen = False
            group_end = index
            while group_end < total and self.events[group_end][0] == time:
                kind = self.events[group_end][1]
                details = self.events[group_end][3]
                self.now = time
                if kind == 2:
                    end_seen = True
                elif kind == 1:
                    _, stream, frame = details
                    self._handle_frame(stream, frame)
                else:
                    _, stream, report_index, report = details
                    self._handle_report(stream, report_index, report)
                group_end += 1
            index = group_end
            # Playback instants equal to this instant: arrivals at the same
            # instant are already present.
            self._emit_due(time, inclusive=True)
            self._enforce_buffer_limit(time)
            self.peak_occupancy = max(self.peak_occupancy, len(self.active))
            if end_seen:
                self._finalise()
                break
        if not self.finished:  # the end event is always in the event list
            self.now = self.end_time
            self._finalise()
        return self.output()

    # ---------------------------------------------------------- arrivals
    def _handle_frame(self, stream: Stream, frame: Frame) -> None:
        report = stream.reports[-1] if stream.reports else None
        if report is not None:
            self._sync(frame, report)
        if frame.pending:
            self.active.add(frame)
            self.peak_occupancy = max(self.peak_occupancy, len(self.active))

    def _handle_report(self, stream: Stream, report_index: int, raw: dict[str, Any]) -> None:
        arrival = to_fraction(raw["arrival_time"])
        reference_time = to_fraction(raw["reference_time"])
        reference_raw = int(raw["reference_rtp_time"])
        if stream.reports:
            previous = stream.reports[-1]["reference"]
            reference = unwrap(reference_raw, previous)
            if reference is None:  # cannot happen after the span check
                raise ValueError(
                    f"stream {stream.stream_id} report {report_index}: reference_rtp_time cannot be "
                    "placed on the stream timeline"
                )
        else:
            reference = reference_raw
        if reference_time > arrival:
            self.warnings.append(
                f"stream {stream.stream_id} report {report_index}: reference_time "
                f"{render_seconds(reference_time)} is later than its arrival time "
                f"{render_seconds(arrival)}; sampling times are extrapolated from this report "
                "(playback may be scheduled in the past)"
            )
        stream.reports.append(
            {
                "index": len(stream.reports),
                "input_index": report_index,
                "arrival": arrival,
                "reference": reference,
                "reference_time": reference_time,
            }
        )
        # A new report re-ranks every still-pending frame of this stream.
        for frame in sorted(
            (f for f in self.active if f.stream_id == stream.stream_id and f.pending),
            key=lambda f: f.frame_index,
        ):
            self._sync(frame, stream.reports[-1], reranked=True)

    def _sync(self, frame: Frame, report: dict[str, Any], reranked: bool = False) -> None:
        stream = self.streams[frame.stream_id]
        value = unwrap(frame.rtp_timestamp, report["reference"])
        if value is None:
            self._drop(
                frame,
                "invalid_timestamp",
                f"rtp_timestamp {frame.rtp_timestamp} is half a 32-bit wrap or more away from "
                f"report {report['input_index']} reference value {report['reference']}; cannot unwrap",
            )
            return
        sampling = report["reference_time"] + Fraction(value - report["reference"], stream.clock_rate)
        playback = sampling + self.delay
        frame.sampling_time = sampling
        frame.playback_time = playback
        frame.report_index = report["index"]
        if playback < self.now:
            trigger = "the new report" if reranked else "arrival"
            self._drop(
                frame,
                "overdue",
                f"{trigger} at {render_seconds(self.now)} moved (or placed) playback time to "
                f"{render_seconds(playback)}; the playback instant had already passed",
            )
            return
        heapq.heappush(self.heap, (playback, frame.arrival_order, frame))

    # ------------------------------------------------------------- playback
    def _emit_due(self, limit: Fraction, inclusive: bool) -> None:
        while self.heap:
            deadline = self.heap[0][0]
            if deadline > limit or (deadline == limit and not inclusive):
                return
            deadline, _, frame = heapq.heappop(self.heap)
            if not frame.pending or frame.playback_time != deadline:
                continue  # stale heap entry left by a re-rank
            frame.state = "played"
            frame.play_time = deadline
            self.active.discard(frame)

    # ---------------------------------------------------------------- drops
    def _drop(self, frame: Frame, reason: str, detail: str) -> None:
        if not frame.pending:
            return
        frame.state = "dropped"
        frame.drop_reason = reason
        frame.drop_detail = detail
        self.active.discard(frame)

    def _enforce_buffer_limit(self, time: Fraction) -> None:
        if len(self.active) <= self.buffer_limit:
            return
        overflowed = True
        while len(self.active) > self.buffer_limit:
            victim = self._select_victim()
            held = len(self.active)
            self._drop(
                victim,
                "buffer_full",
                f"shared buffer held {held} frames with limit {self.buffer_limit} at "
                f"{render_seconds(time)}; {victim.ref} was evicted by policy {self.policy}",
            )
        if overflowed:
            self.buffer_full_events += 1

    def _select_victim(self) -> Frame:
        candidates = list(self.active)
        if self.policy == "drop_oldest_arrival":
            return min(candidates, key=lambda f: f.arrival_order)
        if self.policy == "drop_newest_arrival":
            return max(candidates, key=lambda f: f.arrival_order)
        if self.policy == "drop_earliest_sampling":
            return min(
                candidates,
                key=lambda f: (
                    (0, f.sampling_time, f.arrival_order)
                    if f.sampling_time is not None
                    else (1, Fraction(0), -f.arrival_order)
                ),
            )
        return max(
            candidates,
            key=lambda f: (
                f.playback_time is None,
                f.playback_time if f.playback_time is not None else Fraction(0),
                f.arrival_order,
            ),
        )

    # --------------------------------------------------------------- finish
    def _finalise(self) -> None:
        self.finished = True
        # Frames whose events lie after the replay end are never processed by
        # the loop, so account for *every* still-pending frame here, not just
        # the ones in the buffer.
        for frame in sorted(self.all_frames, key=lambda f: (f.stream_id, f.frame_index)):
            if not frame.pending:
                continue
            if frame.arrival_time > self.end_time:
                detail = (
                    f"the frame arrived at {render_seconds(frame.arrival_time)}, after the replay "
                    f"end {render_seconds(self.end_time)}; it was never eligible to play"
                )
            elif frame.playback_time is None:
                detail = (
                    f"replay ended at {render_seconds(self.end_time)} with the frame still buffered; "
                    "it was never synced because no RTCP report for this stream had arrived by then"
                )
            else:
                detail = (
                    f"replay ended at {render_seconds(self.end_time)} before its playback time "
                    f"{render_seconds(frame.playback_time)}; the frame was still buffered"
                )
            self._drop(frame, "end_of_replay", detail)

    # --------------------------------------------------------------- output
    def output(self) -> dict[str, Any]:
        frames_out = []
        for frame in self.all_frames:
            played = frame.state == "played"
            if played:
                outcome = {
                    "playback_time": render_seconds(frame.play_time),
                    "playback_time_exact": render_exact(frame.play_time),
                    "drop_reason": None,
                    "drop_detail": None,
                }
            else:
                outcome = {
                    "playback_time": None,
                    "playback_time_exact": None,
                    "drop_reason": frame.drop_reason,
                    "drop_detail": frame.drop_detail,
                }
            frames_out.append(
                {
                    "stream_id": frame.stream_id,
                    "frame_index": frame.frame_index,
                    "rtp_timestamp": frame.rtp_timestamp,
                    "arrival_time": render_seconds(frame.arrival_time),
                    "status": frame.state,
                    "last_sampling_time": (
                        render_seconds(frame.sampling_time) if frame.sampling_time is not None else None
                    ),
                    "last_playback_time": (
                        render_seconds(frame.playback_time) if frame.playback_time is not None else None
                    ),
                    "synced_by_report": frame.report_index,
                    **outcome,
                }
            )

        reason_totals: dict[str, int] = {}
        stream_rows = []
        for stream in self.streams.values():
            played = sum(1 for f in stream.frames if f.state == "played")
            reasons: dict[str, int] = {}
            for frame in stream.frames:
                if frame.state == "dropped" and frame.drop_reason:
                    reasons[frame.drop_reason] = reasons.get(frame.drop_reason, 0) + 1
                    reason_totals[frame.drop_reason] = reason_totals.get(frame.drop_reason, 0) + 1
            stream_rows.append(
                {
                    "id": stream.stream_id,
                    "clock_rate_hz": str(stream.clock_rate),
                    "frames": len(stream.frames),
                    "played": played,
                    "dropped": len(stream.frames) - played,
                    "drop_reasons": reasons,
                    "reports_received": len(stream.reports),
                }
            )

        warnings = list(self.warnings)
        if self.duration_ignored:
            warnings.append("both playback_end_time and playback_duration were given; playback_end_time wins")
        if self.buffer_limit == 0:
            warnings.append("buffer_limit is 0: no frame can be buffered, only frames playable on arrival can play")
        for stream_id, stream in self.streams.items():
            if stream.frames and not stream.reports:
                warnings.append(f"stream {stream_id}: no RTCP report arrived, none of its frames could be synced")
        unplayed_after_end = sum(
            1 for f in self.all_frames if f.drop_reason == "end_of_replay" and f.arrival_time > self.end_time
        )
        if unplayed_after_end:
            warnings.append(
                f"{unplayed_after_end} frame(s) arrived after the replay end and could never be played"
            )
        for stream_id, stream in self.streams.items():
            for report in stream.reports:
                if report["arrival"] > self.end_time:
                    warnings.append(
                        f"stream {stream_id} report {report['input_index']}: arrived at "
                        f"{render_seconds(report['arrival'])}, after the replay end "
                        f"{render_seconds(self.end_time)}; it cannot influence any frame"
                    )

        played_total = sum(1 for f in self.all_frames if f.state == "played")
        return {
            "ok": True,
            "config": {
                "playback_delay": render_seconds(self.delay),
                "playback_delay_exact": render_exact(self.delay),
                "buffer_limit": self.buffer_limit,
                "buffer_policy": self.policy,
                "buffer_policy_description": BUFFER_POLICIES[self.policy],
                "playback_end_time": render_seconds(self.end_time),
                "playback_end_time_exact": render_exact(self.end_time),
                "time_base": "seconds; arrivals, RTCP reference time and replay end share one base",
                "half_wrap_ticks": HALF_WRAP,
            },
            "streams": stream_rows,
            "frames": frames_out,
            "summary": {
                "frames": len(self.all_frames),
                "played": played_total,
                "dropped": len(self.all_frames) - played_total,
                "drop_reasons": reason_totals,
                "peak_buffer_occupancy": self.peak_occupancy,
                "buffer_full_events": self.buffer_full_events,
            },
            "warnings": warnings,
        }


def schedule(payload: dict[str, Any]) -> dict[str, Any]:
    return Engine(payload).run()
