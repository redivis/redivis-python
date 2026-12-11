"""What the client tells the API about itself: its session, its device, and the AI
agent it's running under."""

import os
import re
import sys
import threading
import uuid
import warnings

import pytest
import redivis
from redivis._version import __version__
from redivis.common import api_request, request_context
from redivis.common.retryable_download import (
    perform_parallel_download,
    perform_retryable_download,
)

from . import mock_redivis_api
from .test_downloads import CONTENT, md5

TABLE = "/tables/a.b.mock"
SESSION_ID_HEADER = "X-Redivis-Client-Session-Id"
DEVICE_ID_HEADER = "X-Redivis-Device-Id"
OVERRIDE_HEADER = "X-Redivis-Usage-Rule-Override"
UUID_V4 = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}"
)
# How the API finds the agent in a User-Agent
AGENT_USER_AGENT = re.compile(r"(?:^|[\s;])agent/([^\s;,()]+)", re.IGNORECASE)

# Every variable that the client detects an agent by. A developer's shell (or the agent
# running these tests) may well set some
AGENT_VARIABLES = [
    "AI_AGENT",
    "AGENT",
    "CURSOR_TRACE_ID",
    "CURSOR_AGENT",
    "CURSOR_EXTENSION_HOST_ROLE",
    "GEMINI_CLI",
    "CODEX_SANDBOX",
    "CODEX_CI",
    "CODEX_THREAD_ID",
    "ANTIGRAVITY_AGENT",
    "AUGMENT_AGENT",
    "OPENCODE",
    "OPENCODE_CLIENT",
    "CLAUDECODE",
    "CLAUDE_CODE",
    "CLAUDE_CODE_IS_COWORK",
    "REPL_ID",
    "COPILOT_MODEL",
    "COPILOT_ALLOW_ALL",
    "COPILOT_GITHUB_TOKEN",
]


def forget(monkeypatch):
    """Has the client work out its session, device, and agent again, as a new process
    would."""
    monkeypatch.setattr(request_context, "_session_id", None)
    monkeypatch.setattr(request_context, "_device", None)
    monkeypatch.setattr(request_context, "_agent_name", request_context._UNSET)


# Takes config_dir so that no test here reads or writes the real device id
@pytest.fixture(autouse=True)
def new_process(monkeypatch, config_dir):
    for variable in [*AGENT_VARIABLES, "REDIVIS_SESSION_ID"]:
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.delenv("REDIVIS_DEFAULT_NOTEBOOK", raising=False)
    real_exists = os.path.exists
    monkeypatch.setattr(
        request_context.os.path,
        "exists",
        lambda path: path != "/opt/.devin" and real_exists(path),
    )
    forget(monkeypatch)
    yield
    redivis.config(config_dir=None)


@pytest.fixture
def storage(api):
    """A second host, which the API redirects file downloads to."""
    server, endpoint = mock_redivis_api.start()
    api["raw_file_redirect"] = endpoint[: -len("/api/v1")]
    yield f"127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


def received(api, *fragments, host=None):
    """The headers of each request received, optionally only those for paths containing
    a fragment (and sent to a host)."""
    return [
        headers
        for path, headers in api["headers"]
        if any(fragment in path for fragment in fragments or [""])
        and (host is None or headers["Host"] == host)
    ]


def in_threads(function, count=16):
    """The results of calling a function from many threads at once."""
    barrier = threading.Barrier(count)
    results = []

    def run():
        barrier.wait()
        results.append(function())

    threads = [threading.Thread(target=run) for _ in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return results


# --- session id --------------------------------------------------------------


def test_session_id_is_a_random_uuid_that_lasts_for_the_process(monkeypatch):
    session_id = request_context.get_session_id()

    assert UUID_V4.fullmatch(session_id)
    assert request_context.get_session_id() == session_id
    # It's never written to the environment
    assert "REDIVIS_SESSION_ID" not in os.environ

    forget(monkeypatch)
    assert request_context.get_session_id() != session_id


def test_session_id_is_the_same_in_every_thread():
    assert len(set(in_threads(request_context.get_session_id))) == 1


def test_session_id_can_be_provided_by_an_orchestrator(monkeypatch):
    monkeypatch.setenv("REDIVIS_SESSION_ID", "0E8C5F5A-9C7B-4B7E-8E3A-0A1B2C3D4E5F")

    assert request_context.get_session_id() == "0e8c5f5a-9c7b-4b7e-8e3a-0a1b2c3d4e5f"


@pytest.mark.parametrize(
    "value",
    [
        "",
        "my-session",
        "0e8c5f5a9c7b4b7e8e3a0a1b2c3d4e5f",
        "{0e8c5f5a-9c7b-4b7e-8e3a-0a1b2c3d4e5f}",
        "0e8c5f5a-9c7b-4b7e-8e3a-0a1b2c3d4e5f\n",
        "0e8c5f5a-9c7b-4b7e-8e3a-0a1b2c3d4e5g",
    ],
)
def test_session_id_ignores_anything_but_a_uuid(monkeypatch, value):
    monkeypatch.setenv("REDIVIS_SESSION_ID", value)

    session_id = request_context.get_session_id()

    assert UUID_V4.fullmatch(session_id)
    assert session_id != value.strip()


def test_session_and_device_are_sent_with_every_api_request(api, config_dir):
    api["fail_503"] = 2

    api_request.make_request(method="GET", path=TABLE)
    api_request.make_request(method="POST", path="/queries", payload={"query": "x"})

    # Including the retries of the first
    assert len(received(api)) == 4
    assert {headers[SESSION_ID_HEADER] for headers in received(api)} == {
        request_context.get_session_id()
    }
    assert {headers[DEVICE_ID_HEADER] for headers in received(api)} == {
        (config_dir / "device_id").read_text().strip()
    }


def test_usage_rule_overrides_are_sent_only_when_set(api, tmp_path):
    api["raw_files"]["f1"] = CONTENT
    api_request.make_request(method="GET", path=TABLE)
    assert OVERRIDE_HEADER not in received(api)[-1]

    redivis.config(usage_rule_overrides=["api", "exports"])
    try:
        api_request.make_request(method="GET", path=TABLE)
        perform_retryable_download(
            "/rawFiles/f1", filename=str(tmp_path / "a.bin"), progress=False
        )
    finally:
        redivis.config(usage_rule_overrides=None)
    assert [headers[OVERRIDE_HEADER] for headers in received(api)[-2:]] == [
        "api,exports",
        "api,exports",
    ]


def test_downloads_send_the_session_and_device(api, tmp_path, config_dir):
    api["raw_files"]["f1"] = CONTENT
    api["raw_files"]["f2"] = CONTENT
    api["drop_raw_file_after"] = 1000

    perform_retryable_download(
        "/rawFiles/f1", filename=str(tmp_path / "a.bin"), progress=False
    )
    perform_parallel_download(
        ["/rawFiles/f2"], [str(tmp_path / "b.bin")], progress=False
    )

    # The first of these was resumed, with a second request
    assert len(received(api)) == 3
    for headers in received(api):
        assert headers[SESSION_ID_HEADER] == request_context.get_session_id()
        assert headers[DEVICE_ID_HEADER] == (config_dir / "device_id").read_text()[:-1]


def test_downloads_redirected_to_storage_complete(api, storage, tmp_path):
    for i in range(4):
        api["raw_files"][f"f{i}"] = CONTENT

    perform_retryable_download(
        "/rawFiles/f0",
        filename=str(tmp_path / "0.bin"),
        size=len(CONTENT),
        md5_hash=md5(CONTENT),
        progress=False,
    )
    perform_parallel_download(
        [f"/rawFiles/f{i}" for i in range(1, 4)],
        [str(tmp_path / f"{i}.bin") for i in range(1, 4)],
        progress=False,
    )

    assert all((tmp_path / f"{i}.bin").read_bytes() == CONTENT for i in range(4))
    to_api = received(api, "/api/v1/rawFiles/")
    to_storage = received(api, "/signedFiles/", host=storage)
    assert len(to_api) == len(to_storage) == 4
    for headers in to_api:
        assert "Authorization" in headers
        assert SESSION_ID_HEADER in headers and DEVICE_ID_HEADER in headers
    # The redirect is followed with the request's headers (other than its credentials),
    # as niquests does for any redirect
    for headers in to_storage:
        assert "Authorization" not in headers
        assert headers["User-Agent"].startswith("redivis-python/")


def test_temp_uploads_are_not_sent_the_session_or_device(api, table):
    table.upload("data.csv").create(
        b"x" * (2**20 + 1), rename_on_conflict=True, wait_for_finish=False
    )

    assert len(api["temp_storage"]) == 1
    (to_storage,) = received(api, "/tempStorage/")
    assert SESSION_ID_HEADER not in to_storage and DEVICE_ID_HEADER not in to_storage
    # Whereas the API was told about the upload with both
    for headers in received(api, "/tempUploads", "/uploads"):
        assert SESSION_ID_HEADER in headers and DEVICE_ID_HEADER in headers


# --- device id ---------------------------------------------------------------


def test_device_id_is_created_in_the_config_directory(monkeypatch, config_dir):
    device_id = request_context.get_device_id()

    assert UUID_V4.fullmatch(device_id)
    # Nothing but the id and a newline, whatever the platform, since the R and JS
    # clients read it too
    assert (config_dir / "device_id").read_bytes() == f"{device_id}\n".encode()
    assert [path.name for path in config_dir.iterdir()] == ["device_id"]
    if sys.platform != "win32":
        assert (config_dir / "device_id").stat().st_mode & 0o777 == 0o600
        assert config_dir.stat().st_mode & 0o777 == 0o700

    # It outlasts the process
    forget(monkeypatch)
    assert request_context.get_device_id() == device_id


def test_device_id_is_shared_with_the_other_clients(config_dir):
    config_dir.mkdir()
    (config_dir / "device_id").write_bytes(b"0E8C5F5A-9C7B-4B7E-8E3A-0A1B2C3D4E5F\r\n")

    assert request_context.get_device_id() == "0e8c5f5a-9c7b-4b7e-8e3a-0a1b2c3d4e5f"
    # The file is left as it was
    assert (config_dir / "device_id").read_bytes().startswith(b"0E8C")


@pytest.mark.parametrize("contents", [b"", b"not a uuid\n", b"\xff\xfe\x00", b"{}"])
def test_device_id_replaces_a_file_without_a_uuid(config_dir, contents):
    config_dir.mkdir()
    (config_dir / "device_id").write_bytes(contents)

    device_id = request_context.get_device_id()

    assert UUID_V4.fullmatch(device_id)
    assert (config_dir / "device_id").read_bytes() == f"{device_id}\n".encode()
    assert [path.name for path in config_dir.iterdir()] == ["device_id"]


def test_device_id_is_the_same_in_every_thread(config_dir):
    device_ids = set(in_threads(request_context.get_device_id))

    assert device_ids == {(config_dir / "device_id").read_text().strip()}


def test_device_id_created_by_another_process_in_the_meantime_is_used(
    monkeypatch, config_dir
):
    link = os.link

    def link_after_another_process(source, destination):
        (config_dir / "device_id").write_text("0e8c5f5a-9c7b-4b7e-8e3a-0a1b2c3d4e5f\n")
        return link(source, destination)

    monkeypatch.setattr(request_context.os, "link", link_after_another_process)

    assert request_context.get_device_id() == "0e8c5f5a-9c7b-4b7e-8e3a-0a1b2c3d4e5f"
    assert (config_dir / "device_id").read_text() == (
        "0e8c5f5a-9c7b-4b7e-8e3a-0a1b2c3d4e5f\n"
    )
    assert [path.name for path in config_dir.iterdir()] == ["device_id"]


def test_device_id_is_created_on_a_filesystem_without_hard_links(
    monkeypatch, config_dir
):
    def link(source, destination):
        raise OSError("Operation not supported")

    monkeypatch.setattr(request_context.os, "link", link)

    device_id = request_context.get_device_id()

    assert (config_dir / "device_id").read_bytes() == f"{device_id}\n".encode()
    assert [path.name for path in config_dir.iterdir()] == ["device_id"]


def test_device_id_that_cannot_be_saved_is_not_sent(api, monkeypatch, tmp_path):
    # A directory can't be created within a file, on any platform (and as any user)
    (tmp_path / "file").write_text("")
    monkeypatch.setenv("REDIVIS_CONFIG_DIR", str(tmp_path / "file" / ".redivis"))

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert request_context.get_device_id() is None
        api_request.make_request(method="GET", path=TABLE)

    (headers,) = received(api)
    assert DEVICE_ID_HEADER not in headers
    assert headers[SESSION_ID_HEADER] == request_context.get_session_id()


def test_device_id_is_not_created_or_sent_in_a_notebook(api, monkeypatch, config_dir):
    monkeypatch.setenv("REDIVIS_DEFAULT_NOTEBOOK", "a.b.notebook")
    monkeypatch.setenv("REDIVIS_API_TOKEN", "token")

    assert request_context.get_device_id() is None
    api_request.make_request(method="GET", path=TABLE)

    assert not (config_dir / "device_id").exists()
    (headers,) = received(api)
    assert DEVICE_ID_HEADER not in headers
    assert headers[SESSION_ID_HEADER] == request_context.get_session_id()

    # Nor one that was already there, e.g. in a mounted home directory
    config_dir.mkdir(exist_ok=True)
    (config_dir / "device_id").write_text("0e8c5f5a-9c7b-4b7e-8e3a-0a1b2c3d4e5f\n")
    assert request_context.get_device_id() is None


def test_device_id_follows_the_config_directory(api, config_dir, tmp_path):
    api_request.make_request(method="GET", path=TABLE)
    other_dir = tmp_path / "other"
    other_dir.mkdir()
    (other_dir / "device_id").write_text("0e8c5f5a-9c7b-4b7e-8e3a-0a1b2c3d4e5f\n")

    redivis.config(config_dir=other_dir)
    api_request.make_request(method="GET", path=TABLE)
    redivis.config(config_dir=None)
    api_request.make_request(method="GET", path=TABLE)

    first, second, third = [headers[DEVICE_ID_HEADER] for headers in received(api)]
    assert first == third == (config_dir / "device_id").read_text().strip()
    assert second == "0e8c5f5a-9c7b-4b7e-8e3a-0a1b2c3d4e5f"
    # It's one file for every environment, unlike the credentials
    assert not (config_dir / "environments").exists()


# --- agent -------------------------------------------------------------------


@pytest.mark.parametrize(
    "environment, agent",
    [
        ({}, None),
        ({"AI_AGENT": "my-agent"}, "my-agent"),
        ({"AI_AGENT": "  github-copilot-cli "}, "github-copilot"),
        ({"AI_AGENT": "   ", "AGENT": " goose "}, "goose"),
        ({"AI_AGENT": "first", "AGENT": "second", "CLAUDECODE": "1"}, "first"),
        ({"AGENT": "amp", "CURSOR_TRACE_ID": "abc"}, "amp"),
        ({"CURSOR_TRACE_ID": "abc", "CURSOR_AGENT": "1"}, "cursor"),
        ({"CURSOR_AGENT": "1"}, "cursor-cli"),
        ({"CURSOR_EXTENSION_HOST_ROLE": "agent-exec"}, "cursor-cli"),
        ({"CURSOR_EXTENSION_HOST_ROLE": "user"}, None),
        ({"GEMINI_CLI": "1"}, "gemini"),
        ({"CODEX_SANDBOX": "seatbelt"}, "codex"),
        ({"CODEX_CI": "1"}, "codex"),
        ({"CODEX_THREAD_ID": "abc"}, "codex"),
        ({"ANTIGRAVITY_AGENT": "1"}, "antigravity"),
        ({"AUGMENT_AGENT": "1"}, "augment-cli"),
        ({"OPENCODE": "1"}, "opencode"),
        ({"OPENCODE": "0"}, None),
        ({"OPENCODE_CLIENT": "cli"}, "opencode"),
        ({"CLAUDECODE": "1"}, "claude"),
        ({"CLAUDE_CODE": "1"}, "claude"),
        ({"CLAUDE_CODE": "1", "CLAUDE_CODE_IS_COWORK": "1"}, "cowork"),
        ({"CLAUDE_CODE_IS_COWORK": "1"}, None),
        ({"REPL_ID": "abc"}, "replit"),
        ({"COPILOT_MODEL": "gpt"}, "github-copilot"),
        ({"COPILOT_ALLOW_ALL": "1"}, "github-copilot"),
        ({"COPILOT_GITHUB_TOKEN": "token"}, "github-copilot"),
        ({"GEMINI_CLI": "1", "REPL_ID": "abc"}, "gemini"),
        ({"GEMINI_CLI": ""}, None),
        # Sanitized as the API does
        ({"AI_AGENT": "My Agent/2.0 (beta); @Home_1"}, "myagent2.0beta@home_1"),
        ({"AI_AGENT": "a" * 100}, "a" * 64),
        ({"AI_AGENT": "!!!", "AGENT": "goose"}, None),
    ],
)
def test_agent_is_detected_from_the_environment(monkeypatch, environment, agent):
    for name, value in environment.items():
        monkeypatch.setenv(name, value)

    assert request_context.get_agent_name() == agent


def test_devin_is_detected_by_its_file(monkeypatch):
    monkeypatch.setattr(
        request_context.os.path, "exists", lambda path: path == "/opt/.devin"
    )
    assert request_context.get_agent_name() == "devin"

    forget(monkeypatch)
    monkeypatch.setenv("REPL_ID", "abc")
    assert request_context.get_agent_name() == "replit"


def test_agent_is_detected_once(monkeypatch):
    assert request_context.get_agent_name() is None
    monkeypatch.setenv("AI_AGENT", "my-agent")
    assert request_context.get_agent_name() is None

    forget(monkeypatch)
    assert set(in_threads(request_context.get_agent_name)) == {"my-agent"}
    monkeypatch.delenv("AI_AGENT")
    assert request_context.get_agent_name() == "my-agent"


def test_agent_is_appended_to_the_user_agent(api, monkeypatch, tmp_path):
    api["raw_files"]["f1"] = CONTENT
    api_request.make_request(method="GET", path=TABLE)

    forget(monkeypatch)
    monkeypatch.setenv("CLAUDECODE", "1")
    api_request.make_request(method="GET", path=TABLE)
    perform_parallel_download(
        ["/rawFiles/f1"], [str(tmp_path / "a.bin")], progress=False
    )

    without_agent, *with_agent = [headers["User-Agent"] for headers in received(api)]
    assert re.fullmatch(
        rf"redivis-python/{re.escape(__version__)} \([^()]+; Python/[\d.]+\S*\)",
        without_agent,
    )
    assert AGENT_USER_AGENT.search(without_agent) is None
    assert with_agent == [f"{without_agent} agent/claude"] * 2
    assert AGENT_USER_AGENT.search(with_agent[0]).group(1) == "claude"
