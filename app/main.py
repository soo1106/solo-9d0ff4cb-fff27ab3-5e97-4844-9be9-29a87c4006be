"""FastAPI application exposing the exact RTP replay scheduler.

Endpoints
--------
* ``GET  /healthz``        liveness probe.
* ``GET  /policies``       available buffer eviction policies.
* ``GET  /api/example``    a self-contained example capture (input + reference output).
* ``POST /api/schedule``   run the scheduler on a submitted capture.
* ``GET  /docs``           interactive OpenAPI documentation (Swagger UI).

The application is intentionally stateless: every request is an independent
replay.  The engine lives in :mod:`app.engine` and is covered by the tests.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Annotated, Any

from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.engine import BUFFER_POLICIES, HALF_WRAP, WRAP, schedule
from app.example import example_request


class FrameIn(BaseModel):
    """One captured RTP packet: one frame per packet."""

    model_config = ConfigDict(populate_by_name=True)

    rtp_timestamp: int = Field(
        ...,
        ge=0,
        lt=WRAP,
        description="RTP timestamp of the frame (32-bit value, may sit right after a wrap)",
        examples=[1000],
    )
    arrival_time: Decimal | str | float = Field(
        ...,
        description="Arrival instant in seconds on the common time base",
        examples=["0.1"],
    )

    @model_validator(mode="after")
    def _check(self) -> "FrameIn":
        if _as_decimal(self.arrival_time) < 0:
            raise ValueError("arrival_time must not be negative")
        return self


class ReportIn(BaseModel):
    """One received RTCP receiver report of a stream."""

    arrival_time: Decimal | str | float = Field(
        ..., description="Instant the report arrived, seconds on the common base", examples=["0.1"]
    )
    reference_rtp_time: int = Field(
        ...,
        ge=0,
        lt=WRAP,
        description="RTP timestamp that the report maps to reference_time",
    )
    reference_time: Decimal | str | float = Field(
        ...,
        description="Playback-side instant (common time base, seconds) for reference_rtp_time",
    )


class StreamIn(BaseModel):
    id: int = Field(..., description="Stream identifier, must be unique")
    clock_rate_hz: Decimal | str | float = Field(..., description="RTP clock rate (ticks per second)")
    frames: list[FrameIn] = Field(default_factory=list)
    rtcp_reports: list[ReportIn] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check(self) -> "StreamIn":
        if _as_decimal(self.clock_rate_hz) <= 0:
            raise ValueError("clock_rate_hz must be positive")
        return self


class ScheduleRequest(BaseModel):
    """A full two-stream capture plus the replay parameters."""

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [example_request()]
        }
    )

    streams: list[StreamIn] = Field(..., description="Exactly two RTP streams")
    playback_delay: Decimal | str | float = Field(
        ...,
        description="Uniform delay added to every sampling time to get the playback time (seconds)",
        examples=["0.25"],
    )
    buffer_limit: int = Field(
        ...,
        ge=0,
        description="Maximum number of frames held by both streams together (unsynced frames count)",
        examples=[64],
    )
    buffer_policy: str = Field(
        "drop_farthest_future",
        description="Selection rule when the shared buffer is full: " + "; ".join(
            f"{name}: {text}" for name, text in BUFFER_POLICIES.items()
        ),
        examples=["drop_farthest_future"],
    )
    playback_end_time: Decimal | str | float | None = Field(
        None,
        description="Instant the replay stops (common base). Mutually exclusive with playback_duration.",
    )
    playback_duration: Decimal | str | float | None = Field(
        None,
        description="Alternative to playback_end_time: latest frame arrival + this duration.",
    )

    @model_validator(mode="after")
    def _check(self) -> "ScheduleRequest":
        if len(self.streams) != 2:
            raise ValueError("exactly two streams are required")
        if self.buffer_policy not in BUFFER_POLICIES:
            raise ValueError(f"buffer_policy must be one of {sorted(BUFFER_POLICIES)}")
        if _as_decimal(self.playback_delay) < 0:
            raise ValueError("playback_delay must not be negative")
        if self.playback_end_time is None and self.playback_duration is None:
            raise ValueError("provide playback_end_time or playback_duration")
        if self.playback_end_time is not None and _as_decimal(self.playback_end_time) <= 0:
            raise ValueError("playback_end_time must be positive")
        if self.playback_duration is not None and _as_decimal(self.playback_duration) <= 0:
            raise ValueError("playback_duration must be positive")
        return self


def _as_decimal(value: Decimal | str | float) -> Decimal:
    return value if isinstance(value, Decimal) else Decimal(str(value))


app = FastAPI(
    title="RTP dual-stream replay scheduler",
    version="1.0.0",
    summary=(
        "Replay two captured RTP streams on a common time base and answer, for every frame, "
        "either its playback instant or why it will not be played."
    ),
    description=(
        "Each input frame is one RTP packet. Every stream provides its clock rate, the frames' "
        "RTP timestamps and arrival instants, and the received RTCP reports (arrival instant plus "
        "the RTP timestamp/reference instant pair). Sampling time is computed from the stream's "
        "latest report that has already arrived, with 32-bit wrap handling; playback time is the "
        "sampling time plus the uniform playback delay. A late report re-ranks the stream's "
        "pending frames; frames whose playback instant has passed are dropped. Both streams share "
        "one buffer limit that also counts frames still waiting for their first report; when it is "
        "full, the ``buffer_policy`` decides which frames are evicted. Arrival events and playback "
        "ticks run on one event clock: at equal instants arrivals are processed first (a report "
        "before a frame), and every played or dropped outcome is final. The response lists every "
        "frame with a playback time or a drop reason, including frames still unplayed when the "
        "replay ends."
    ),
    openapi_url="/openapi.json",
    docs_url="/docs",
    redoc_url=None,
)

app.state.half_wrap = HALF_WRAP


@app.get("/", include_in_schema=False)
def root() -> RedirectResponse:
    return RedirectResponse(url="/docs")


@app.get("/healthz", tags=["meta"], summary="Liveness probe")
def healthz() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/policies", tags=["meta"], summary="Available buffer eviction policies")
def policies() -> dict[str, Any]:
    return {
        "default": "drop_farthest_future",
        "policies": BUFFER_POLICIES,
        "half_wrap_ticks": HALF_WRAP,
        "wrap_ticks": WRAP,
    }


@app.get("/api/example", tags=["meta"], summary="Example request with its reference answer")
def example() -> dict[str, Any]:
    request = example_request()
    return {"request": request, "response": schedule(request)}


@app.post(
    "/api/schedule",
    tags=["scheduler"],
    summary="Schedule every frame of a two-stream RTP capture",
    response_description=(
        "Per-frame playback times or drop reasons plus per-stream summaries. "
        "``status`` is ``played`` with a ``playback_time``, or ``dropped`` with a "
        "``drop_reason`` (``buffer_full``, ``overdue``, ``end_of_replay``, "
        "``invalid_timestamp``) and a human-readable ``drop_detail``."
    ),
)
def run_schedule(request: ScheduleRequest) -> dict[str, Any]:
    try:
        return schedule(request.model_dump(mode="python"))
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
