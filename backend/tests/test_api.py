from fastapi.testclient import TestClient
from app.main import app

def test_core_api_routes_and_controls():
    with TestClient(app) as client:
        assert client.get("/api/health").status_code == 200
        overview = client.get("/api/dashboard/overview").json()
        assert overview["active_intersections"] == 3
        assert overview["total_vehicles"] > 0
        intersections = client.get("/api/intersections").json()
        assert len(intersections) == 3
        assert len(client.get("/api/intersections/INT-001").json()["lanes"]) == 4
        assert client.get("/api/intersections/missing").status_code == 404
        assert len(client.get("/api/traffic/density").json()) == 3
        assert len(client.get("/api/traffic/vehicles").json()) == 12
        assert len(client.get("/api/signals/status").json()) == 12
        assert client.post("/api/signals/manual-control", json={"intersection_id":"INT-001"}).json()["status"] == "manual"
        assert client.post("/api/signals/auto-control", json={"intersection_id":"INT-001"}).json()["status"] == "automatic"
        event = client.post("/api/emergency/simulate", json={"intersection_id":"INT-001","direction":"North","vehicle_type":"ambulance"})
        assert event.status_code == 200
        assert event.json()["status"] == "clearance_started"
        assert event.json()["competing_directions"] == "red"
        statuses = client.get("/api/signals/status").json()
        north = [s for s in statuses if s["intersection_id"] == "INT-001"]
        assert not [s for s in north if s["state"] == "green"]
        assert len([s for s in north if s["state"] == "yellow"]) <= 1
        assert isinstance(client.get("/api/analytics").json()["traffic_history"], list)
        assert len(client.get("/api/alerts").json()) >= 1
        assert client.post("/api/simulation/pause").json()["simulation_running"] is False
        assert client.post("/api/simulation/start").json()["simulation_running"] is True
        assert client.post("/api/simulation/reset").json()["status"] == "reset"
        with client.websocket_connect("/ws/traffic") as ws:
            assert ws.receive_json()["overview"]["active_intersections"] == 3

def test_threshold_validation():
    with TestClient(app) as client:
        assert client.put("/api/config/thresholds", json={"low_max":5,"moderate_max":15,"high_max":25}).status_code == 200
        assert client.put("/api/config/thresholds", json={"low_max":20,"moderate_max":15,"high_max":25}).status_code == 422
        assert client.post("/api/emergency/simulate", json={"intersection_id":"INT-001","direction":"Northeast","vehicle_type":"ambulance"}).status_code == 422

def test_video_endpoint_handles_missing_model(monkeypatch):
    monkeypatch.setenv("YOLO_MODEL_PATH", "missing-model-test.pt")
    with TestClient(app) as client:
        response=client.post("/api/ai/detect-video",files={"file":("sample.mp4",b"fake video","video/mp4")})
        assert response.status_code == 503
        assert "YOLO model unavailable" in response.json()["detail"]
