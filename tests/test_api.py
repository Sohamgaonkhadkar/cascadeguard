from uuid import uuid4

from fastapi.testclient import TestClient

from cascadeguard.api import app
from cascadeguard import db


def test_public_read_routes_and_errors(monkeypatch):
    monkeypatch.setenv("CASCADEGUARD_READER_DSN", "unused-in-test")
    monkeypatch.setattr(db, "check_reader", lambda _dsn: None)
    monkeypatch.setattr(db, "get_report", lambda _dsn, _id: None)
    monkeypatch.setattr(db, "recent_reports", lambda _dsn, _limit: [])

    with TestClient(app) as client:
        assert client.get("/health").json() == {"status": "ok"}
        assert client.get("/api/runs").json() == {"runs": []}
        assert client.get(f"/api/runs/{uuid4()}").status_code == 404
        assert client.get("/api/runs/not-a-uuid").status_code == 422
        assert client.get("/api/runs", params={"limit": 0}).status_code == 422
        assert client.post("/api/runs").status_code == 405

        schema = client.get("/openapi.json").json()
        assert set(schema["paths"]) == {
            "/health", "/api/runs", "/api/runs/{run_id}", "/api/runs/{run_id}/events",
            "/api/runs/{run_id}/verdict", "/api/comparisons",
        }
        assert all(set(methods) == {"get"} for methods in schema["paths"].values())


def test_storage_error_does_not_expose_configuration(monkeypatch):
    monkeypatch.delenv("CASCADEGUARD_READER_DSN", raising=False)
    with TestClient(app) as client:
        response = client.get("/health")
    assert response.status_code == 503
    assert response.json() == {"detail": "Read-only report storage is unavailable."}
