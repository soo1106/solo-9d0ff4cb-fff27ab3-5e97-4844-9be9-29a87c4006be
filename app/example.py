"""Example capture used by ``GET /api/example`` and the docs.

Streams:

* id 1: 90 kHz video clock, timestamps start close to the 32-bit wrap so the
  example exercises wrap unwrapping.  The fixed delay is 0.25 s.
* id 2: 48 kHz audio clock.

The capture is arranged so that all frames are playable; the wrap, reordering
and buffer-pressure behaviours are covered in ``tests/``.
"""

from __future__ import annotations

from typing import Any

WRAP = 1 << 32


def example_request() -> dict[str, Any]:
    return {
        "playback_delay": 0.25,
        "buffer_limit": 16,
        "buffer_policy": "drop_farthest_future",
        "playback_end_time": 1.5,
        "streams": [
            {
                "id": 1,
                "clock_rate_hz": 90000,
                "rtcp_reports": [
                    {
                        "arrival_time": 0.10,
                        "reference_rtp_time": WRAP - 1800,
                        "reference_time": 0.10,
                    },
                    {
                        "arrival_time": 0.40,
                        "reference_rtp_time": 100,
                        "reference_time": 0.40,
                    },
                ],
                "frames": [
                    {"rtp_timestamp": WRAP - 1800, "arrival_time": 0.08},
                    {"rtp_timestamp": WRAP - 900, "arrival_time": 0.09},
                    {"rtp_timestamp": 0, "arrival_time": 0.10},
                    {"rtp_timestamp": 900, "arrival_time": 0.11},
                    {"rtp_timestamp": 1800, "arrival_time": 0.12},
                ],
            },
            {
                "id": 2,
                "clock_rate_hz": 48000,
                "rtcp_reports": [
                    {
                        "arrival_time": 0.10,
                        "reference_rtp_time": 4800,
                        "reference_time": 0.10,
                    },
                    {
                        "arrival_time": 0.30,
                        "reference_rtp_time": 14400,
                        "reference_time": 0.30,
                    },
                ],
                "frames": [
                    {"rtp_timestamp": 4800, "arrival_time": 0.07},
                    {"rtp_timestamp": 5760, "arrival_time": 0.08},
                    {"rtp_timestamp": 6720, "arrival_time": 0.09},
                    {"rtp_timestamp": 9600, "arrival_time": 0.11},
                    {"rtp_timestamp": 10560, "arrival_time": 0.12},
                ],
            },
        ],
    }
