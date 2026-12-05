#!/usr/bin/env python3
"""Run the three required self-checks and write ``docs/self-check.json``.

The scenarios exercise (1) a 32-bit timestamp wrap, (2) a late RTCP report
that re-ranks buffered frames, and (3) a buffer that fills up and forces
evictions.  Each scenario is asserted against hand-derived expectations so
the script doubles as a regression check.
"""

from __future__ import annotations

import json
import os
import sys
from fractions import Fraction
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.engine import WRAP, schedule  # noqa: E402


def frame(out: dict, stream_id: int, frame_index: int) -> dict:
    for item in out["frames"]:
        if item["stream_id"] == stream_id and item["frame_index"] == frame_index:
            return item
    raise AssertionError(f"missing stream {stream_id} frame {frame_index}")


def check_wrap() -> dict:
    payload = {
        "playback_delay": "0.25",
        "buffer_limit": 8,
        "playback_end_time": "1.2",
        "streams": [
            {
                "id": 1,
                "clock_rate_hz": 90000,
                "rtcp_reports": [
                    {"arrival_time": "0.10", "reference_rtp_time": WRAP - 40, "reference_time": "0.10"}
                ],
                "frames": [
                    {"rtp_timestamp": WRAP - 40, "arrival_time": "0.10"},
                    {"rtp_timestamp": WRAP - 1, "arrival_time": "0.11"},
                    {"rtp_timestamp": 40, "arrival_time": "0.12"},
                    {"rtp_timestamp": 400, "arrival_time": "0.13"},
                ],
            },
            {
                "id": 2,
                "clock_rate_hz": 48000,
                "rtcp_reports": [
                    {"arrival_time": "0.05", "reference_rtp_time": 0, "reference_time": "0.10"}
                ],
                "frames": [{"rtp_timestamp": 0, "arrival_time": "0.08"}],
            },
        ],
    }
    out = schedule(payload)
    times = [Fraction(frame(out, 1, i)["playback_time_exact"]) for i in range(4)]
    expected = [
        Fraction(1, 10) + Fraction(1, 4),
        Fraction(1, 10) + Fraction(39, 90000) + Fraction(1, 4),
        Fraction(1, 10) + Fraction(80, 90000) + Fraction(1, 4),
        Fraction(1, 10) + Fraction(440, 90000) + Fraction(1, 4),
    ]
    assert times == expected, (times, expected)
    assert all(Fraction(frame(out, 1, i)["rtp_timestamp"]) >= 0 for i in range(4))
    assert frame(out, 1, 0)["rtp_timestamp"] == WRAP - 40
    assert frame(out, 1, 2)["rtp_timestamp"] == 40
    result = {
        "scenario": "32-bit wrap",
        "passed": True,
        "frames": [
            {
                "stream_id": f["stream_id"],
                "frame_index": f["frame_index"],
                "rtp_timestamp": f["rtp_timestamp"],
                "playback_time": f["playback_time"],
                "status": f["status"],
            }
            for f in out["frames"]
        ],
        "summary": out["summary"],
    }
    return result


def check_late_report() -> dict:
    payload = {
        "playback_delay": "0.4",
        "buffer_limit": 8,
        "playback_end_time": "2",
        "streams": [
            {
                "id": 1,
                "clock_rate_hz": 90000,
                "rtcp_reports": [
                    {"arrival_time": "0.10", "reference_rtp_time": 1000, "reference_time": "0.10"},
                    # Arrives at 0.5, yet still before the frames' playback (>= 0.6),
                    # and moves both buffered frames 0.05 s into the future.
                    {"arrival_time": "0.50", "reference_rtp_time": 1000, "reference_time": "0.15"},
                ],
                "frames": [
                    {"rtp_timestamp": 1900, "arrival_time": "0.11"},
                    {"rtp_timestamp": 2800, "arrival_time": "0.12"},
                ],
            },
            {
                "id": 2,
                "clock_rate_hz": 48000,
                "rtcp_reports": [
                    {"arrival_time": "0.10", "reference_rtp_time": 0, "reference_time": "0.10"}
                ],
                "frames": [{"rtp_timestamp": 0, "arrival_time": "0.09"}],
            },
        ],
    }
    out = schedule(payload)
    first = frame(out, 1, 0)
    second = frame(out, 1, 1)
    assert first["status"] == "played"
    assert second["status"] == "played"
    # 0.15 + (1900-1000)/90000 + 0.4 and 0.15 + (2800-1000)/90000 + 0.4
    assert Fraction(first["playback_time_exact"]) == Fraction(15, 100) + Fraction(900, 90000) + Fraction(4, 10)
    assert Fraction(second["playback_time_exact"]) == Fraction(15, 100) + Fraction(1800, 90000) + Fraction(4, 10)
    assert first["synced_by_report"] == 1 and second["synced_by_report"] == 1
    return {
        "scenario": "late RTCP report re-ranks buffered frames",
        "passed": True,
        "frames": [
            {
                "stream_id": f["stream_id"],
                "frame_index": f["frame_index"],
                "status": f["status"],
                "playback_time": f["playback_time"],
                "synced_by_report": f["synced_by_report"],
                "drop_reason": f["drop_reason"],
            }
            for f in out["frames"]
        ],
        "summary": out["summary"],
    }


def check_buffer_full() -> dict:
    payload = {
        "playback_delay": "0.5",
        "buffer_limit": 2,
        "buffer_policy": "drop_farthest_future",
        "playback_end_time": "1.5",
        "streams": [
            {
                "id": 1,
                "clock_rate_hz": 90000,
                # No report for stream 1: these frames stay unsynced and count
                # toward the shared limit (and are evicted first by policy).
                "rtcp_reports": [],
                "frames": [
                    {"rtp_timestamp": 0, "arrival_time": "0.10"},
                    {"rtp_timestamp": 1, "arrival_time": "0.11"},
                ],
            },
            {
                "id": 2,
                "clock_rate_hz": 48000,
                "rtcp_reports": [
                    {"arrival_time": "0.12", "reference_rtp_time": 0, "reference_time": "0.12"}
                ],
                "frames": [
                    {"rtp_timestamp": 480, "arrival_time": "0.13"},
                    {"rtp_timestamp": 960, "arrival_time": "0.14"},
                ],
            },
        ],
    }
    out = schedule(payload)
    assert out["summary"]["buffer_full_events"] >= 1
    assert out["summary"]["drop_reasons"].get("buffer_full", 0) >= 1
    evicted_unsynced = [
        f
        for f in out["frames"]
        if f["drop_reason"] == "buffer_full" and f["stream_id"] == 1
    ]
    assert evicted_unsynced, out["frames"]
    assert "evicted by policy drop_farthest_future" in evicted_unsynced[0]["drop_detail"]
    paid = [f for f in out["frames"] if f["stream_id"] == 2 and f["status"] == "played"]
    assert paid, out["frames"]
    return {
        "scenario": "shared buffer full (unsynced frames counted)",
        "passed": True,
        "frames": [
            {
                "stream_id": f["stream_id"],
                "frame_index": f["frame_index"],
                "status": f["status"],
                "playback_time": f["playback_time"],
                "drop_reason": f["drop_reason"],
                "drop_detail": f["drop_detail"],
            }
            for f in out["frames"]
        ],
        "summary": out["summary"],
        "warnings": out["warnings"],
    }


def check_end_of_replay() -> dict:
    payload = {
        "playback_delay": "2",
        "buffer_limit": 8,
        "playback_end_time": "1.0",
        "streams": [
            {
                "id": 1,
                "clock_rate_hz": 90000,
                "rtcp_reports": [
                    {"arrival_time": "0.10", "reference_rtp_time": 0, "reference_time": "0.10"}
                ],
                "frames": [{"rtp_timestamp": 0, "arrival_time": "0.10"}],
            },
            {
                "id": 2,
                "clock_rate_hz": 48000,
                "rtcp_reports": [
                    {"arrival_time": "0.10", "reference_rtp_time": 0, "reference_time": "0.10"}
                ],
                "frames": [{"rtp_timestamp": 0, "arrival_time": "1.5"}],
            },
        ],
    }
    out = schedule(payload)
    assert out["summary"]["played"] == 0
    for item in out["frames"]:
        assert item["status"] == "dropped"
        assert item["drop_reason"] == "end_of_replay"
        assert item["drop_detail"]
    return {
        "scenario": "replay ends with frames still unplayed",
        "passed": True,
        "frames": out["frames"],
        "summary": out["summary"],
        "warnings": out["warnings"],
    }


def main() -> int:
    checks = [check_wrap(), check_late_report(), check_buffer_full(), check_end_of_replay()]
    report = {
        "all_passed": all(check["passed"] for check in checks),
        "checks": checks,
    }
    target = ROOT / "docs" / "self-check.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 0 if report["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
