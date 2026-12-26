import pytest
import requests

from floe_dagster.databricks_client import FLOE_SETTINGS_VERSION, DatabricksJobsClient, DatabricksJobSpec


class FakeHttp:
    def __init__(self) -> None:
        self.list_jobs = {"jobs": []}
        self.calls: list[tuple[str, str, dict | None]] = []
        self.list_calls = 0

    def request(self, method, url, *, headers=None, json_body=None, timeout_seconds=None):
        del headers, timeout_seconds
        self.calls.append((method, url, json_body))
        if "/jobs/list" in url:
            self.list_calls += 1
            if self.list_calls == 1 and self.list_jobs.get("next_page"):
                return {
                    "jobs": self.list_jobs.get("jobs", []),
                    "has_more": True,
                    "next_page_token": "page-2",
                }
            if "page_token=page-2" in url:
                return {"jobs": self.list_jobs.get("next_page", [])}
            return self.list_jobs
        if "/jobs/create" in url:
            return {"job_id": 42}
        if "/jobs/run-now" in url:
            return {"run_id": 88}
        if "/jobs/runs/get" in url:
            return {
                "state": {
                    "life_cycle_state": "TERMINATED",
                    "result_state": "SUCCESS",
                    "state_message": "ok",
                },
                "run_page_url": "https://example/run/88",
            }
        if "/jobs/reset" in url:
            return {}
        raise AssertionError(f"unexpected call: {method} {url} {json_body}")


def test_databricks_client_ensure_and_run() -> None:
    http = FakeHttp()
    client = DatabricksJobsClient(
        http_client=http,
        workspace_url="https://adb.example.com",
        oauth_bearer_token="token",
    )
    spec = DatabricksJobSpec(
        workspace_url="https://adb.example.com",
        existing_cluster_id="1111-222222-abc123",
        python_file_uri="dbfs:/floe/bin/floe_entry.py",
        job_name="floe-sales-prod",
        parameters=["run", "-c", "dbfs:/floe/configs/prod.yml"],
    )

    job_id = client.ensure_domain_job(spec)
    run_id = client.run_now(job_id=job_id, parameters=spec.parameters)
    terminal = client.poll_run_to_terminal(run_id=run_id, poll_interval_seconds=1, timeout_seconds=5)

    assert job_id == 42
    assert run_id == 88
    assert terminal.result_state == "SUCCESS"


def test_databricks_client_get_query_params_are_urlencoded() -> None:
    http = FakeHttp()
    client = DatabricksJobsClient(
        http_client=http,
        workspace_url="https://adb.example.com",
        oauth_bearer_token="token",
    )

    client._call("GET", "/api/2.1/jobs/list", {"name": "floe sales/prod"})
    _, url, _ = http.calls[-1]
    assert "name=floe+sales%2Fprod" in url


def test_databricks_client_find_job_by_name_paginates_until_match() -> None:
    http = FakeHttp()
    http.list_jobs = {
        "jobs": [{"job_id": 1, "settings": {"name": "other"}}],
        "next_page": [{"job_id": 2, "settings": {"name": "floe-sales-prod"}}],
    }
    client = DatabricksJobsClient(
        http_client=http,
        workspace_url="https://adb.example.com",
        oauth_bearer_token="token",
    )

    found = client._find_job_by_name("floe-sales-prod")
    assert found is not None
    assert found["job_id"] == 2


def test_databricks_client_run_now_sends_this_runs_parameters_to_an_existing_job() -> None:
    # The job was created by an earlier run (tag matches, so no reset): its stored
    # argv is that run's. run-now must carry this run's own argv.
    http = FakeHttp()
    http.list_jobs = {
        "jobs": [
            {
                "job_id": 7,
                "settings": {"name": "floe-sales-prod", "tags": {"floe_settings_version": FLOE_SETTINGS_VERSION}},
            }
        ]
    }
    client = DatabricksJobsClient(
        http_client=http,
        workspace_url="https://adb.example.com",
        oauth_bearer_token="token",
    )
    spec = DatabricksJobSpec(
        workspace_url="https://adb.example.com",
        existing_cluster_id="1111-222222-abc123",
        python_file_uri="dbfs:/floe/bin/floe_entry.py",
        job_name="floe-sales-prod",
        parameters=["run", "-c", "cfg.yml", "--entities", "customers", "--run-id", "r2"],
    )

    job_id = client.ensure_domain_job(spec)
    client.run_now(job_id=job_id, parameters=spec.parameters)

    assert not any("/jobs/reset" in url for _, url, _ in http.calls)
    _, url, body = http.calls[-1]
    assert url.endswith("/api/2.1/jobs/run-now")
    assert body == {"job_id": 7, "python_params": spec.parameters}


_SPEC = DatabricksJobSpec(
    workspace_url="https://adb.example.com",
    existing_cluster_id="1111-222222-abc123",
    python_file_uri="dbfs:/floe/bin/floe_entry.py",
    job_name="floe-sales-prod",
    parameters=["run", "-c", "cfg.yml"],
)


def test_databricks_client_creates_a_job_that_queues_runs_over_max_concurrent_runs() -> None:
    # Without queueing, a run-now while the domain job is at max_concurrent_runs is SKIPPED.
    http = FakeHttp()

    _client(http).ensure_domain_job(_SPEC)

    _, url, body = http.calls[-1]
    assert url.endswith("/api/2.1/jobs/create")
    assert body is not None
    assert body["queue"] == {"enabled": True}


def test_databricks_client_resets_a_job_with_the_old_settings_version_to_queue_runs() -> None:
    http = FakeHttp()
    http.list_jobs = {
        "jobs": [{"job_id": 7, "settings": {"name": "floe-sales-prod", "tags": {"floe_settings_version": "1"}}}]
    }

    _client(http).ensure_domain_job(_SPEC)

    resets = [body for _, url, body in http.calls if url.endswith("/api/2.1/jobs/reset")]
    assert len(resets) == 1
    assert resets[0] is not None
    assert resets[0]["new_settings"]["queue"] == {"enabled": True}


def _client(http: FakeHttp) -> DatabricksJobsClient:
    return DatabricksJobsClient(http_client=http, workspace_url="https://adb.example.com", oauth_bearer_token="token")


def test_databricks_client_run_now_refuses_argv_over_the_python_params_limit() -> None:
    http = FakeHttp()
    entities = ",".join(f"sales.entity_{i:04d}" for i in range(600))

    with pytest.raises(ValueError, match="10000 bytes"):
        _client(http).run_now(job_id=7, parameters=["run", "--entities", entities])

    assert http.calls == []


def test_databricks_client_run_now_refuses_non_ascii_argv() -> None:
    http = FakeHttp()

    with pytest.raises(ValueError, match="non-ASCII.*café.yml"):
        _client(http).run_now(job_id=7, parameters=["run", "-c", "dbfs:/café.yml"])

    assert http.calls == []


def test_databricks_client_cancels_a_run_and_survives_a_refusal(caplog) -> None:
    calls: list[tuple] = []

    class Refusing:
        def request(self, method, url, *, headers=None, json_body=None, timeout_seconds=None):
            del headers, timeout_seconds
            calls.append((method, url, json_body))
            raise RuntimeError("403")

    client = DatabricksJobsClient(
        http_client=Refusing(), workspace_url="https://adb.example.com", oauth_bearer_token="token"
    )
    client.cancel_run(88)
    assert calls == [("POST", "https://adb.example.com/api/2.1/jobs/runs/cancel", {"run_id": 88})]
    assert "could not cancel Databricks run 88" in caplog.text


def _http_error(status: int) -> requests.HTTPError:
    response = requests.Response()
    response.status_code = status
    return requests.HTTPError(f"{status} for url", response=response)


def _poll(monkeypatch, *answers: dict | Exception, timeout_seconds: int = 60):
    """Polls a run whose status reads give `answers` in turn; returns the result and how many were read."""
    left = list(answers)
    clock = [0.0]
    monkeypatch.setattr("floe_dagster.databricks_client.time.monotonic", lambda: clock[0])
    monkeypatch.setattr(
        "floe_dagster.databricks_client.time.sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds)
    )

    class Http:
        def request(self, method, url, *, headers=None, json_body=None, timeout_seconds=None):
            answer = left.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

    client = DatabricksJobsClient(http_client=Http(), workspace_url="https://adb.example.com", oauth_bearer_token="t")
    try:
        result = client.poll_run_to_terminal(run_id=88, poll_interval_seconds=10, timeout_seconds=timeout_seconds)
    except OSError as exc:
        result = exc
    return result, len(answers) - len(left)


_RUNNING = {"state": {"life_cycle_state": "RUNNING"}}
_DONE = {"state": {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"}}


@pytest.mark.parametrize(
    "error",
    [
        _http_error(503),
        _http_error(429),
        requests.ConnectionError("reset"),
        requests.ReadTimeout("slow"),
        requests.exceptions.ChunkedEncodingError("cut off"),
    ],
    ids=["503", "429", "dropped", "read timeout", "cut off"],
)
def test_a_failed_status_read_is_retried(monkeypatch, caplog, error: Exception) -> None:
    result, reads = _poll(monkeypatch, _RUNNING, error, _DONE)
    assert (result.result_state, reads) == ("SUCCESS", 3)
    assert f"retrying the status read of Databricks run 88: {error}" in caplog.text


@pytest.mark.parametrize("status", [401, 403, 404])
def test_a_refused_status_read_is_not_retried(monkeypatch, status: int) -> None:
    error = _http_error(status)
    assert _poll(monkeypatch, _RUNNING, error, _DONE) == (error, 2)


def test_a_status_read_is_retried_until_the_timeout(monkeypatch) -> None:
    errors = [_http_error(503) for _ in range(9)]
    assert _poll(monkeypatch, *errors, timeout_seconds=30) == (errors[3], 4)  # at 0, 10, 20 and 30 s
