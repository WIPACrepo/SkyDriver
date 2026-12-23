"""Test the pieces that get the startup.json from the k8s pod to the EWMS workers."""

import importlib
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import requests
from tenacity import wait_none

from skydriver.background_runners import scan_pod_watchdog
from skydriver.k8s.utils import KubeAPITools

S3_KEY = "abc123-s3-object"
S3_URL_GET = (
    f"https://s3.example.com/bucket/{S3_KEY}?X-Amz-Signature=foo&X-Amz-Expires=9"
)

S3_ENV = {
    "S3_URL": "https://s3.example.com",
    "S3_ACCESS_KEY_ID": "id",
    "S3_SECRET_KEY": "secret",
    "S3_BUCKET": "bucket",
    "S3_OBJECT_KEY": S3_KEY,
}


def _import_main(
    package: str, env: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> ModuleType:
    """Import the package's __main__, which reads env vars at import."""
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    return importlib.reload(importlib.import_module(f"{package}.__main__"))


########################################################################################
# ewms_init_container: workflow request
########################################################################################


async def test_00__workflow_request(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test that EWMS delivers the file, and that workers don't fetch it."""
    ewms_init = _import_main(
        "ewms_init_container",
        {
            **S3_ENV,
            "S3_EXPIRES_IN": "9",
            "SKYSCAN_SKYDRIVER_ADDRESS": "https://skydriver",
            "SKYSCAN_SKYDRIVER_AUTH": "token",
            "EWMS_ADDRESS": "https://ewms",
            "EWMS_TOKEN_URL": "https://token",
            "EWMS_CLIENT_ID": "id",
            "EWMS_CLIENT_SECRET": "secret",
            "EWMS_TASK_IMAGE": "/cvmfs/image",
            "EWMS_CLUSTERS": "foo bar",
            "EWMS_N_WORKERS": "5",
            "EWMS_PILOT_TASK_TIMEOUT": "10",
            "EWMS_PILOT_TIMEOUT_QUEUE_INCOMING": "10",
            "EWMS_WORKER_MAX_WORKER_RUNTIME": "10",
            "EWMS_WORKER_PRIORITY": "1",
            "EWMS_WORKER_DISK_BYTES": "1",
            "EWMS_WORKER_MEMORY_BYTES": "1",
        },
        monkeypatch,
    )
    ewms_rc = MagicMock(
        request=AsyncMock(return_value={"workflow": {"workflow_id": "WF1"}})
    )

    assert await ewms_init.request_workflow_on_ewms(ewms_rc, S3_URL_GET) == "WF1"

    task = ewms_rc.request.await_args.args[2]["tasks"][0]
    assert task["pilot_config"]["input_files"] == [S3_URL_GET]
    assert task["task_args"].endswith(
        f"--client-startup-json {{{{DATA_HUB}}}}/{S3_KEY}"
    )
    # workers must not download the file themselves
    assert "init_image" not in task
    assert "init_args" not in task
    assert "EWMS_PILOT_INIT_TIMEOUT" not in task["pilot_config"]["environment"]


########################################################################################
# s3_sidecar: upload
########################################################################################


@pytest.fixture
def s3_sidecar(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """Get the s3_sidecar module, w/o any waiting between upload attempts."""
    module = _import_main(
        "s3_sidecar",
        {**S3_ENV, "K8S_SCANNER_SIDECAR_S3_LIFETIME_SECONDS": "1"},
        monkeypatch,
    )
    monkeypatch.setattr(module._upload.retry, "wait", wait_none())
    return module


def _response(status_code: int) -> requests.Response:
    r = requests.Response()
    r.status_code = status_code
    r._content = b""
    return r


UPLOAD_DETAILS = {"url": "https://s3.example.com/bucket", "fields": {"key": S3_KEY}}


def test_10__upload_retries_then_succeeds(
    s3_sidecar: ModuleType, tmp_path: Path
) -> None:
    """Test recovering from an error, and that each attempt sends the whole file."""
    fpath = tmp_path / "startup.json"
    fpath.write_text("{}")
    sent = []
    outcomes = iter([_response(503), requests.ConnectionError(), _response(204)])

    def _post(*_, files: dict, **__) -> requests.Response:
        sent.append(files["file"][1].read())
        if isinstance(ret := next(outcomes), Exception):
            raise ret
        return ret

    with patch("requests.post", side_effect=_post):
        s3_sidecar._upload(fpath, UPLOAD_DETAILS)

    assert sent == [b"{}"] * 3


def test_11__upload_fails(s3_sidecar: ModuleType, tmp_path: Path) -> None:
    """Test that a failed upload raises, so k8s doesn't start the next container."""
    fpath = tmp_path / "startup.json"
    fpath.write_text("{}")

    with (
        patch("requests.post", return_value=_response(403)) as post_mock,
        pytest.raises(requests.HTTPError),
    ):
        s3_sidecar._upload(fpath, UPLOAD_DETAILS)

    assert post_mock.call_count == s3_sidecar.UPLOAD_MAX_ATTEMPTS


########################################################################################
# watchdog
########################################################################################


def _container_status(
    exit_code: int | None = None, reason: str | None = None, waiting: str | None = None
) -> SimpleNamespace:
    return SimpleNamespace(
        state=SimpleNamespace(
            terminated=(
                SimpleNamespace(exit_code=exit_code, reason=reason)
                if exit_code is not None
                else None
            ),
            waiting=SimpleNamespace(reason=waiting) if waiting else None,
        )
    )


@pytest.mark.parametrize(
    "init_statuses,main_statuses,expected",
    [
        # init container was killed, so main container never started
        (
            [_container_status(137, "OOMKilled")],
            [_container_status(waiting="PodInitializing")],
            "OOMKilled",
        ),
        ([_container_status(143, "Error")], None, "exit code 143"),
        # init container failed on its own
        (
            [_container_status(1, "Error")],
            [_container_status(waiting="PodInitializing")],
            None,
        ),
        # init containers are done
        (
            [_container_status(0, "Completed")],
            [_container_status(137, "OOMKilled")],
            "OOMKilled",
        ),
        ([_container_status(0, "Completed")], [_container_status()], None),
        # no info yet
        (None, None, None),
    ],
)
def test_20__pod_transiently_killed(
    init_statuses: list | None, main_statuses: list | None, expected: str | None
) -> None:
    """Test that init containers are included when looking for killed pods."""
    pod = MagicMock()
    pod.status.init_container_statuses = init_statuses
    pod.status.container_statuses = main_statuses
    assert KubeAPITools.pod_transiently_killed(pod) == expected


async def test_30__watchdog_skips_rejected_rescan() -> None:
    """Test that a rejected rescan doesn't stop the watchdog."""
    err = requests.HTTPError(response=_response(422))
    rc = MagicMock(request=AsyncMock(side_effect=err))
    await scan_pod_watchdog._request_replacement_rescan(rc, "abc123")
    rc.request.assert_awaited_once()


async def test_31__watchdog_raises_other_errors() -> None:
    """Test that any other error is still raised."""
    err = requests.HTTPError(response=_response(500))
    rc = MagicMock(request=AsyncMock(side_effect=err))
    with pytest.raises(requests.HTTPError):
        await scan_pod_watchdog._request_replacement_rescan(rc, "abc123")
