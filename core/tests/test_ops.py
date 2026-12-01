import pytest

pytestmark = pytest.mark.django_db


def test_healthz(client):
    res = client.get("/healthz")
    assert res.status_code == 200
    assert res.json() == {"status": "ok", "postgres": "ok", "redis": "ok"}


def test_request_id_is_generated_and_echoed(client):
    assert len(client.get("/healthz")["X-Request-ID"]) == 32
    assert client.get("/healthz", HTTP_X_REQUEST_ID="abc123")["X-Request-ID"] == "abc123"


def test_errors_carry_request_id(api):
    res = api().get("/api/wallet/", HTTP_X_REQUEST_ID="trace-me")
    assert res.status_code == 401
    assert res.data["error"]["request_id"] == "trace-me"


def test_metrics_record_latency_by_route_name(client, api, make_user, stream):
    api(make_user()).get(f"/api/streams/{stream.id}/leaderboard/")
    body = client.get("/metrics").content.decode()
    counts = [ln for ln in body.splitlines() if ln.startswith("livegift_http_request_duration_seconds_count")]
    # Labelled by route name, not the raw path containing the stream ID.
    assert any('route="stream-leaderboard"' in ln for ln in counts)
    assert not any(str(stream.id) + "/" in ln for ln in counts)
