def test_submit_job_creates_row_and_publishes(client):
    c, mock_exchange = client
    resp = c.post("/jobs", json={
        "task_name": "flaky_task", "payload": {"x": 1}, "priority": 7, "max_retries": 2
    })
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "pending"
    assert "job_id" in body

    mock_exchange.publish.assert_called_once()
    _, kwargs = mock_exchange.publish.call_args
    assert kwargs["routing_key"] == "task"


def test_get_job_returns_details(client):
    c, _ = client
    resp = c.post("/jobs", json={"task_name": "flaky_task", "payload": {}, "priority": 5})
    job_id = resp.json()["job_id"]

    get_resp = c.get(f"/jobs/{job_id}")
    data = get_resp.json()
    assert data["id"] == job_id
    assert data["task_name"] == "flaky_task"
    assert data["retry_count"] == 0


def test_get_nonexistent_job_returns_error(client):
    c, _ = client
    resp = c.get("/jobs/does-not-exist")
    assert resp.json() == {"error": "job not found"}