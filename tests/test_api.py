"""HTTP-level tests: the FastAPI surface, the docs and the OpenAPI schema."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.example import example_request
from app.main import app


@pytest.fixture(scope="module")
def client() -> TestClient:
    return TestClient(app)


def test_root_redirects_to_docs(client: TestClient) -> None:
    response = client.get("/", follow_redirects=False)
    assert response.status_code in (302, 307)
    assert response.headers["location"] == "/docs"


def test_docs_page_is_served(client: TestClient) -> None:
    response = client.get("/docs")
    assert response.status_code == 200
    assert "swagger" in response.text.lower()


def test_openapi_schema_covers_scheduler(client: TestClient) -> None:
    schema = client.get("/openapi.json").json()
    assert "/api/schedule" in schema["paths"]
    post = schema["paths"]["/api/schedule"]["post"]
    assert post["summary"]
    assert "422" in post["responses"]
    example = schema["paths"]["/api/example"]["get"]
    assert example["summary"]


def test_health_and_policies(client: TestClient) -> None:
    assert client.get("/healthz").json() == {"status": "ok"}
    policies = client.get("/policies").json()
    assert policies["default"] == "drop_farthest_future"
    assert "drop_oldest_arrival" in policies["policies"]


def test_example_endpoint_returns_request_and_reference(client: TestClient) -> None:
    body = client.get("/api/example").json()
    assert set(body) == {"request", "response"}
    assert body["response"]["ok"] is True
    assert body["response"]["summary"]["frames"] == 10
    assert body["response"]["summary"]["played"] == 10


def test_schedule_example(client: TestClient) -> None:
    response = client.post("/api/schedule", json=example_request())
    assert response.status_code == 200
    body = response.json()
    assert body["ok"] is True
    assert len(body["frames"]) == 10
    for frame in body["frames"]:
        assert frame["status"] in ("played", "dropped")
        if frame["status"] == "played":
            assert frame["playback_time"] is not None
            assert frame["drop_reason"] is None
        else:
            assert frame["drop_reason"] in (
                "buffer_full",
                "overdue",
                "end_of_replay",
                "invalid_timestamp",
            )
            assert frame["playback_time"] is None


def test_schedule_wrap_example(client: TestClient) -> None:
    """The video stream wraps; the API must accept and unwrap it."""
    payload = example_request()
    body = client.post("/api/schedule", json=payload).json()
    video = [f for f in body["frames"] if f["stream_id"] == 1]
    wrap_frame = next(f for f in video if f["rtp_timestamp"] == 2**32 - 1800)
    assert wrap_frame["playback_time"] == "0.35"
    post_wrap = next(f for f in video if f["rtp_timestamp"] == 0)
    assert post_wrap["playback_time"] == "0.37"


def test_schedule_rejects_bad_requests(client: TestClient) -> None:
    base = example_request()

    bad_policy = dict(base, buffer_policy="nope")
    response = client.post("/api/schedule", json=bad_policy)
    assert response.status_code == 422

    too_distant = {
        "playback_delay": "0.1",
        "buffer_limit": 8,
        "playback_end_time": "2",
        "streams": [
            {
                "id": 1,
                "clock_rate_hz": 90000,
                "rtcp_reports": [
                    {"arrival_time": "0", "reference_rtp_time": 0, "reference_time": "0"}
                ],
                "frames": [
                    {"rtp_timestamp": 0, "arrival_time": "0"},
                    {"rtp_timestamp": 2**31, "arrival_time": "0"},
                ],
            },
            {"id": 2, "clock_rate_hz": 48000, "rtcp_reports": [], "frames": []},
        ],
    }
    response = client.post("/api/schedule", json=too_distant)
    assert response.status_code == 422
    assert "span" in response.json()["detail"]

    missing_end = dict(base)
    missing_end.pop("playback_end_time")
    response = client.post("/api/schedule", json=missing_end)
    assert response.status_code == 422


def test_schedule_accepts_duration_alternative(client: TestClient) -> None:
    payload = example_request()
    payload.pop("playback_end_time")
    payload["playback_duration"] = "0.5"
    response = client.post("/api/schedule", json=payload)
    assert response.status_code == 200
    config = response.json()["config"]
    assert config["playback_end_time"] == "0.62"    # latest arrival 0.12 + 0.5


def test_buffer_full_report_through_api(client: TestClient) -> None:
    payload = example_request()
    payload["buffer_limit"] = 3
    payload["playback_delay"] = 0.4
    body = client.post("/api/schedule", json=payload).json()
    assert body["summary"]["buffer_full_events"] >= 1
    reasons = {f["drop_reason"] for f in body["frames"] if f["status"] == "dropped"}
    assert "buffer_full" in reasons
