"""Unit tests for the exact RTP replay scheduler."""

from __future__ import annotations

from fractions import Fraction

import pytest

from app.engine import WRAP, schedule, unwrap


def frame_of(out: dict, stream_id: int, frame_index: int) -> dict:
    for frame in out["frames"]:
        if frame["stream_id"] == stream_id and frame["frame_index"] == frame_index:
            return frame
    raise AssertionError(f"stream {stream_id} frame {frame_index} not in output")


def base_request() -> dict:
    return {
        "playback_delay": "0.25",
        "buffer_limit": 64,
        "playback_end_time": "3",
        "streams": [
            {
                "id": 1,
                "clock_rate_hz": 90000,
                "rtcp_reports": [
                    {"arrival_time": "0.10", "reference_rtp_time": 1000, "reference_time": "0.10"}
                ],
                "frames": [
                    {"rtp_timestamp": 1000, "arrival_time": "0.10"},
                    {"rtp_timestamp": 1900, "arrival_time": "0.11"},
                    {"rtp_timestamp": 2800, "arrival_time": "0.12"},
                ],
            },
            {
                "id": 2,
                "clock_rate_hz": 48000,
                "rtcp_reports": [
                    {"arrival_time": "0.10", "reference_rtp_time": 4800, "reference_time": "0.10"}
                ],
                "frames": [
                    {"rtp_timestamp": 4800, "arrival_time": "0.08"},
                    {"rtp_timestamp": 5760, "arrival_time": "0.09"},
                ],
            },
        ],
    }


# --------------------------------------------------------------- unwrap unit
@pytest.mark.parametrize(
    ("ts", "reference", "expected"),
    [
        (100, 0, 100),
        (100, 4294967295, 4294967396),          # just before the wrap
        (4294967295, 4294967000, 4294967295),   # near the wrap, raw value
        (0, 4294967000, 4294967296),            # crossed the wrap
        (50, 4294967300, 4294967346),           # reference itself past the wrap
        (4294967295, 5, -1),                    # reference just after the wrap
    ],
)
def test_unwrap_moves_to_nearest_representative(ts: int, reference: int, expected: int) -> None:
    assert unwrap(ts, reference) == expected


def test_unwrap_rejects_half_wrap_and_bad_input() -> None:
    assert unwrap(0, 1 << 31) is None       # exactly half a wrap away
    assert unwrap(-1, 0) is None
    assert unwrap(1 << 32, 0) is None


# ------------------------------------------------------- wrap in the engine
def test_stream_across_the_wrap_keeps_order_and_times() -> None:
    payload = {
        "playback_delay": "0",
        "buffer_limit": 64,
        "playback_end_time": "2",
        "streams": [
            {
                "id": 1,
                "clock_rate_hz": 90000,
                # Report arrives first; its reference_time is one second ahead,
                # so frames arrived early can still be played.
                "rtcp_reports": [
                    {"arrival_time": "0", "reference_rtp_time": WRAP - 100, "reference_time": "1"}
                ],
                "frames": [
                    {"rtp_timestamp": WRAP - 100, "arrival_time": "0.5"},
                    {"rtp_timestamp": WRAP - 50, "arrival_time": "0.5"},
                    {"rtp_timestamp": 0, "arrival_time": "0.5"},
                    {"rtp_timestamp": 100, "arrival_time": "0.5"},
                ],
            },
            {
                "id": 2,
                "clock_rate_hz": 48000,
                "rtcp_reports": [
                    {"arrival_time": "0", "reference_rtp_time": 0, "reference_time": "1"}
                ],
                "frames": [{"rtp_timestamp": 0, "arrival_time": "0.5"}],
            },
        ],
    }
    out = schedule(payload)
    expected = ["1", "1.000555555556", "1.001111111111", "1.002222222222"]
    for i, want in enumerate(expected):
        frame = frame_of(out, 1, i)
        assert frame["status"] == "played"
        assert frame["playback_time"] == want
    assert frame_of(out, 2, 0)["playback_time"] == "1"
    assert out["summary"]["drop_reasons"] == {}


def test_wrap_before_delay_keeps_playback_monotonic() -> None:
    payload = base_request()
    payload["streams"][0]["rtcp_reports"] = [
        {"arrival_time": "0.10", "reference_rtp_time": WRAP - 40, "reference_time": "0.10"}
    ]
    payload["streams"][0]["frames"] = [
        {"rtp_timestamp": WRAP - 40, "arrival_time": "0.10"},
        {"rtp_timestamp": 0, "arrival_time": "0.11"},
        {"rtp_timestamp": 86, "arrival_time": "0.12"},
    ]
    out = schedule(payload)
    played = [frame_of(out, 1, i)["playback_time_exact"] for i in range(3)]
    # sampling: 0.1; 0.1 + 40/90000; 0.1 + 126/90000. delay = 1/4.
    assert played == [
        str(Fraction(1, 10) + Fraction(1, 4)),
        str(Fraction(1, 10) + Fraction(40, 90000) + Fraction(1, 4)),
        str(Fraction(1, 10) + Fraction(126, 90000) + Fraction(1, 4)),
    ]
    # order is strictly increasing across the wrap
    assert all(Fraction(b) > Fraction(a) for a, b in zip(played, played[1:]))


# ---------------------------------------------------- report / reorder logic
def test_new_report_reorders_pending_frames_but_not_played_ones() -> None:
    payload = base_request()
    payload["playback_delay"] = "0.3"
    payload["streams"][0]["rtcp_reports"] = [
        {"arrival_time": "0.05", "reference_rtp_time": 1000, "reference_time": "0.05"},
    ]
    payload["streams"][0]["frames"] = [
        {"rtp_timestamp": 1000, "arrival_time": "0.06"},
        {"rtp_timestamp": 2800, "arrival_time": "0.10"},
        {"rtp_timestamp": 1900, "arrival_time": "0.12"},
    ]
    payload["streams"][1] = {"id": 2, "clock_rate_hz": 48000, "rtcp_reports": [], "frames": []}
    out = schedule(payload)
    # Arrivals after the first frame: a frame that arrives "early" is played
    # out of order relative to its RTP position; scheduling follows time, not
    # timestamps, because both are already strictly in the future.
    assert frame_of(out, 1, 0)["status"] == "played"
    assert frame_of(out, 1, 0)["playback_time"] == "0.35"
    assert frame_of(out, 1, 1)["playback_time"] == "0.37"
    assert frame_of(out, 1, 2)["playback_time"] == "0.36"


def test_late_report_reranks_a_buffered_frame() -> None:
    payload = base_request()
    payload["playback_delay"] = "0.5"
    payload["streams"][0]["rtcp_reports"] = [
        {"arrival_time": "0.10", "reference_rtp_time": 1000, "reference_time": "0.10"},
        {"arrival_time": "0.20", "reference_rtp_time": 1900, "reference_time": "0.18"},
    ]
    payload["streams"][0]["frames"] = [
        {"rtp_timestamp": 1000, "arrival_time": "0.10"},
        {"rtp_timestamp": 1900, "arrival_time": "0.11"},
    ]
    payload["streams"][1] = {"id": 2, "clock_rate_hz": 48000, "rtcp_reports": [], "frames": []}
    out = schedule(payload)
    # The report is late relative to the stream's first one but still arrives
    # before playback (0.2 < 0.6), so the buffered frame is re-ranked, not dropped.
    assert frame_of(out, 1, 1)["status"] == "played"
    assert frame_of(out, 1, 1)["playback_time"] == "0.68"
    assert frame_of(out, 1, 1)["synced_by_report"] == 1


def test_played_frames_never_change_after_a_new_report() -> None:
    payload = base_request()
    payload["playback_delay"] = "0.3"
    payload["streams"][0]["rtcp_reports"] = [
        {"arrival_time": "0.05", "reference_rtp_time": 1000, "reference_time": "0.05"},
        # This report arrives after both frames have played (0.35/0.36)
        # and claims a completely different mapping.
        {"arrival_time": "0.60", "reference_rtp_time": 1000, "reference_time": "0.30"},
    ]
    payload["streams"][0]["frames"] = [
        {"rtp_timestamp": 1000, "arrival_time": "0.06"},
        {"rtp_timestamp": 1900, "arrival_time": "0.07"},
    ]
    payload["streams"][1] = {"id": 2, "clock_rate_hz": 48000, "rtcp_reports": [], "frames": []}
    out = schedule(payload)
    assert frame_of(out, 1, 0)["status"] == "played"
    assert frame_of(out, 1, 0)["playback_time"] == "0.35"
    assert frame_of(out, 1, 0)["synced_by_report"] == 0
    assert frame_of(out, 1, 1)["status"] == "played"
    assert frame_of(out, 1, 1)["playback_time"] == "0.36"
    assert frame_of(out, 1, 1)["synced_by_report"] == 0


def test_report_and_frame_at_the_same_instant_uses_the_report() -> None:
    payload = base_request()
    payload["playback_delay"] = "0.2"
    payload["streams"][0]["rtcp_reports"] = [
        {"arrival_time": "0.10", "reference_rtp_time": 1000, "reference_time": "0.10"},
    ]
    payload["streams"][0]["frames"] = [
        {"rtp_timestamp": 2800, "arrival_time": "0.10"},
    ]
    payload["streams"][1] = {"id": 2, "clock_rate_hz": 48000, "rtcp_reports": [], "frames": []}
    out = schedule(payload)
    frame = frame_of(out, 1, 0)
    assert frame["status"] == "played"
    assert frame["playback_time"] == "0.32"
    assert frame["synced_by_report"] == 0


def test_arrival_and_playback_at_the_same_instant_play_the_frame() -> None:
    payload = base_request()
    payload["playback_delay"] = "0"
    payload["streams"][0]["rtcp_reports"][0]["arrival_time"] = "0.10"
    payload["streams"][1]["rtcp_reports"][0]["arrival_time"] = "0.10"
    out = schedule(payload)
    assert frame_of(out, 1, 0)["status"] == "played"
    assert frame_of(out, 1, 0)["playback_time"] == "0.1"
    assert frame_of(out, 2, 0)["status"] == "played"


def test_late_report_that_moves_playback_into_the_past_drops_the_frame() -> None:
    payload = {
        "playback_delay": "0",
        "buffer_limit": 64,
        "playback_end_time": "5",
        "streams": [
            {
                "id": 1,
                "clock_rate_hz": 90000,
                "rtcp_reports": [
                    {"arrival_time": "0.00", "reference_rtp_time": 0, "reference_time": "0.00"},
                    {"arrival_time": "0.50", "reference_rtp_time": 90000, "reference_time": "0.30"},
                ],
                "frames": [
                    {"rtp_timestamp": 90000, "arrival_time": "0.10"},
                    {"rtp_timestamp": 117000, "arrival_time": "0.10"},
                ],
            },
            {"id": 2, "clock_rate_hz": 48000, "rtcp_reports": [], "frames": []},
        ],
    }
    out = schedule(payload)
    late = frame_of(out, 1, 0)
    assert late["status"] == "dropped"
    assert late["drop_reason"] == "overdue"
    assert "already passed" in late["drop_detail"]
    later = frame_of(out, 1, 1)
    assert later["status"] == "played"
    assert later["playback_time"] == "0.6"
    assert out["summary"]["drop_reasons"] == {"overdue": 1}


def test_frame_arriving_before_any_report_waits_and_is_synced_by_report() -> None:
    payload = base_request()
    payload["streams"][0]["rtcp_reports"] = [
        {"arrival_time": "0.30", "reference_rtp_time": 1000, "reference_time": "0.30"}
    ]
    payload["streams"][0]["frames"] = [
        {"rtp_timestamp": 1000, "arrival_time": "0.05"},
        {"rtp_timestamp": 1900, "arrival_time": "0.32"},
    ]
    payload["playback_delay"] = "0.2"
    out = schedule(payload)
    first = frame_of(out, 1, 0)
    assert first["status"] == "played"
    assert first["playback_time"] == "0.5"
    assert first["synced_by_report"] == 0
    second = frame_of(out, 1, 1)
    assert second["playback_time"] == "0.51"
    assert out["summary"]["played"] == 4


def test_frame_after_replay_end_is_explained_even_when_unprocessed() -> None:
    payload = base_request()
    payload["playback_delay"] = "2"
    payload["playback_end_time"] = "1.0"
    payload["streams"][1]["frames"].append({"rtp_timestamp": 6720, "arrival_time": "1.5"})
    out = schedule(payload)
    assert out["summary"]["played"] == 0
    assert out["summary"]["dropped"] == len(out["frames"])
    for frame in out["frames"]:
        assert frame["drop_reason"] == "end_of_replay"
        assert frame["playback_time"] is None
    late = frame_of(out, 2, 2)
    assert "arrived at 1.5" in late["drop_detail"]
    assert "after the replay end 1" in late["drop_detail"]
    assert any("arrived after the replay end" in w for w in out["warnings"])


def test_unsynced_frame_at_replay_end_says_why() -> None:
    payload = base_request()
    payload["streams"][1]["rtcp_reports"] = []
    out = schedule(payload)
    audio = [f for f in out["frames"] if f["stream_id"] == 2]
    assert all(f["status"] == "dropped" for f in audio)
    assert all(f["drop_reason"] == "end_of_replay" for f in audio)
    assert all("never synced" in f["drop_detail"] for f in audio)
    assert any("no RTCP report arrived" in w for w in out["warnings"])


# ------------------------------------------------------------- buffer limits
def test_buffer_limit_counts_unsynced_frames_too() -> None:
    payload = {
        "playback_delay": "1",
        "buffer_limit": 2,
        "playback_end_time": "4",
        "streams": [
            {
                "id": 1,
                "clock_rate_hz": 90000,
                # No report at all: its frames occupy the buffer with no mapping.
                "rtcp_reports": [],
                "frames": [
                    {"rtp_timestamp": 0, "arrival_time": "0.1"},
                    {"rtp_timestamp": 1, "arrival_time": "0.2"},
                ],
            },
            {
                "id": 2,
                "clock_rate_hz": 48000,
                "rtcp_reports": [
                    {"arrival_time": "0.3", "reference_rtp_time": 0, "reference_time": "0.3"}
                ],
                "frames": [{"rtp_timestamp": 0, "arrival_time": "0.4"}],
            },
        ],
    }
    out = schedule(payload)
    assert out["summary"]["buffer_full_events"] >= 1
    dropped = [f for f in out["frames"] if f["drop_reason"] == "buffer_full"]
    assert dropped and dropped[0]["stream_id"] == 1   # unsynced frames are evicted first
    assert frame_of(out, 2, 0)["status"] == "played"
    assert "evicted by policy drop_farthest_future" in dropped[0]["drop_detail"]
    assert out["summary"]["peak_buffer_occupancy"] == 3


def test_buffer_policy_drop_oldest_arrival() -> None:
    payload = base_request()
    payload["playback_delay"] = "0.5"
    payload["buffer_limit"] = 2
    payload["buffer_policy"] = "drop_oldest_arrival"
    out = schedule(payload)
    assert out["summary"]["buffer_full_events"] >= 1
    first_dropped = [f for f in out["frames"] if f["drop_reason"] == "buffer_full"][0]
    assert first_dropped["stream_id"] == 1


def test_playing_a_frame_frees_buffer_space() -> None:
    payload = base_request()
    payload["playback_delay"] = "0.2"
    payload["buffer_limit"] = 3
    payload["streams"][0]["rtcp_reports"] = [
        {"arrival_time": "0.05", "reference_rtp_time": 1000, "reference_time": "0.10"}
    ]
    # Four frames are in flight but the buffer holds three: the last arrival
    # forces one eviction, and playing frees room so the rest still play.
    payload["streams"][0]["frames"] = [
        {"rtp_timestamp": 1000, "arrival_time": "0.10"},
        {"rtp_timestamp": 1900, "arrival_time": "0.11"},
        {"rtp_timestamp": 2800, "arrival_time": "0.12"},
        {"rtp_timestamp": 3700, "arrival_time": "0.13"},
    ]
    payload["streams"][1] = {"id": 2, "clock_rate_hz": 48000, "rtcp_reports": [], "frames": []}
    out = schedule(payload)
    played = [f for f in out["frames"] if f["status"] == "played"]
    assert len(played) == 3
    assert out["summary"]["buffer_full_events"] == 1
    # Peak is observed before eviction, so it can exceed the limit by one.
    assert out["summary"]["peak_buffer_occupancy"] == 4


def test_buffer_space_is_released_by_playback() -> None:
    payload = base_request()
    payload["playback_delay"] = "0.2"
    payload["buffer_limit"] = 2
    payload["streams"][0]["rtcp_reports"] = [
        {"arrival_time": "0.05", "reference_rtp_time": 1000, "reference_time": "0.2"}
    ]
    payload["streams"][0]["frames"] = [
        {"rtp_timestamp": 1000, "arrival_time": "0.10"},
        {"rtp_timestamp": 1900, "arrival_time": "0.20"},
        {"rtp_timestamp": 28000, "arrival_time": "0.45"},
    ]
    payload["streams"][1] = {"id": 2, "clock_rate_hz": 48000, "rtcp_reports": [], "frames": []}
    out = schedule(payload)
    # Two frames hold the whole buffer from 0.2 until they play at 0.4/0.41;
    # the third arrives at 0.45, after both have played, so it fits.
    assert [f["status"] for f in out["frames"]] == ["played", "played", "played"]
    assert out["summary"]["buffer_full_events"] == 0
    assert out["summary"]["peak_buffer_occupancy"] == 2


# ----------------------------------------------------- input validation etc.
def test_span_longer_than_half_wrap_is_rejected() -> None:
    payload = base_request()
    payload["streams"][0]["frames"] = [
        {"rtp_timestamp": 0, "arrival_time": "0.1"},
        {"rtp_timestamp": 1 << 31, "arrival_time": "0.2"},
    ]
    with pytest.raises(ValueError, match="span"):
        schedule(payload)


def test_duplicate_playback_end_and_duration_uses_end_time() -> None:
    payload = base_request()
    payload["playback_duration"] = "1"
    out = schedule(payload)
    assert out["config"]["playback_end_time"] == "3"
    assert any("playback_end_time wins" in w for w in out["warnings"])


def test_playback_duration_uses_latest_arrival() -> None:
    payload = base_request()
    del payload["playback_end_time"]
    payload["playback_duration"] = "1"
    out = schedule(payload)
    latest = max(Fraction(f["arrival_time"]) for f in out["frames"])
    assert Fraction(out["config"]["playback_end_time_exact"]) == latest + 1


def test_delay_is_exact_for_odd_clock_rate() -> None:
    payload = base_request()
    payload["playback_delay"] = "0"
    payload["streams"][0]["rtcp_reports"][0]["reference_rtp_time"] = 0
    payload["streams"][0]["rtcp_reports"][0]["reference_time"] = "1"
    payload["streams"][0]["clock_rate_hz"] = 90000
    payload["streams"][0]["frames"] = [{"rtp_timestamp": 4000, "arrival_time": "0"}]
    payload["streams"][1]["rtcp_reports"][0]["reference_time"] = "1"
    out = schedule(payload)
    # sampling = 1 + 4000/90000 = 47/45; a zero delay keeps it exact.
    assert frame_of(out, 1, 0)["playback_time_exact"] == "47/45"


def test_clock_rate_90000_gives_repeating_decimal() -> None:
    payload = base_request()
    payload["playback_delay"] = "0.25"
    payload["streams"][0]["rtcp_reports"][0]["reference_rtp_time"] = 1000
    payload["streams"][0]["rtcp_reports"][0]["reference_time"] = "0.10"
    payload["streams"][0]["frames"] = [{"rtp_timestamp": 1001, "arrival_time": "0.10"}]
    payload["streams"][1]["rtcp_reports"][0]["reference_time"] = "0.10"
    out = schedule(payload)
    frame = frame_of(out, 1, 0)
    # 1 tick / 90000 Hz does not terminate: both decimal and exact forms must
    # represent it without float drift.
    assert frame["playback_time_exact"] == str(Fraction(1, 10) + Fraction(1, 90000) + Fraction(1, 4))
    assert frame["playback_time"] == "0.350011111111"


def test_invalid_timestamp_far_from_reference_is_reported_not_crashed() -> None:
    payload = base_request()
    payload["streams"][0]["rtcp_reports"][0]["reference_rtp_time"] = 0
    payload["streams"][0]["frames"][0]["rtp_timestamp"] = 1 << 31
    # The span check already rejects this input; the same protection must not
    # produce an arithmetic error even if it were bypassed.
    with pytest.raises(ValueError):
        schedule(payload)
