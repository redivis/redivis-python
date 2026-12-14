"""What the client tells the API about where a request comes from.

Alongside its version (in the User-Agent), the client sends the API:
- a session id, which is random, and lasts as long as the process
- a device id, which is random, and kept in the config directory for every Redivis
  client on the machine (Python, R, and JS) to share
- the name of the AI agent it's running under, if any, appended to the User-Agent
- the usage rules to override, if the usage_rule_overrides setting asks for any

The JS and R clients send the same, so any change here needs to be made to them too.
"""

import os
import re
import tempfile
import threading
import uuid
from pathlib import Path

from .auth import get_redivis_dir
from .config import get_config

SESSION_ID_HEADER = "X-Redivis-Client-Session-Id"
DEVICE_ID_HEADER = "X-Redivis-Device-Id"
USAGE_RULE_OVERRIDE_HEADER = "X-Redivis-Usage-Rule-Override"

_UUID_REGEXP = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE
)
_MAX_AGENT_NAME_LENGTH = 64
_UNSET = object()

# Requests are made from many threads at once (e.g. parallel downloads), which must
# all end up with the same ids
_lock = threading.Lock()
_session_id = None
_agent_name = _UNSET
# The device id, as (the config directory it's kept in, the id), since config_dir can
# change
_device = None


def get_request_context_headers():
    """The headers that identify this session and device to the Redivis API, and ask
    it for any usage rule overrides.

    They're for requests to the API. A download that the API redirects to where the
    file is stored (a signed URL for Redivis's own storage) takes them along, as it
    does the request's other headers; nothing else should send them to another host.
    """
    headers = {SESSION_ID_HEADER: get_session_id()}
    device_id = get_device_id()
    if device_id is not None:
        headers[DEVICE_ID_HEADER] = device_id
    usage_rule_overrides = get_config("usage_rule_overrides")
    if usage_rule_overrides:
        headers[USAGE_RULE_OVERRIDE_HEADER] = ",".join(usage_rule_overrides)
    return headers


def get_session_id():
    """A random id for this process.

    An orchestrator can set REDIVIS_SESSION_ID to a UUID for its subprocesses to share.
    """
    global _session_id

    if _session_id is None:
        with _lock:
            if _session_id is None:
                provided_session_id = os.getenv("REDIVIS_SESSION_ID") or ""
                if _UUID_REGEXP.fullmatch(provided_session_id):
                    _session_id = provided_session_id.lower()
                else:
                    _session_id = str(uuid.uuid4())

    return _session_id


def get_device_id():
    """The random id kept in the config directory, or None if there isn't one.

    It's created if it doesn't exist, other than in a Redivis notebook, whose
    filesystem doesn't outlast it. If it can't be saved, there is no device id: one
    that isn't saved would be different the next time, and so identify nothing.
    """
    global _device

    if os.getenv("REDIVIS_DEFAULT_NOTEBOOK") is not None:
        return None

    try:
        config_dir = get_redivis_dir()
        device = _device
        if device is None or device[0] != config_dir:
            with _lock:
                device = _device
                if device is None or device[0] != config_dir:
                    device = _device = (config_dir, _load_device_id(config_dir))
        return device[1]
    except Exception:
        # No request should ever fail for want of a device id
        return None


def _load_device_id(config_dir):
    device_id_file = config_dir / "device_id"
    device_id = _read_device_id(device_id_file)
    if device_id is not None:
        return device_id

    try:
        return _create_device_id(device_id_file)
    except Exception:
        # e.g. the directory isn't writable. If that's because another process got
        # in the way (e.g. on Windows, by having the file open), use the id it saved
        return _read_device_id(device_id_file)


def _read_device_id(device_id_file):
    try:
        device_id = device_id_file.read_text(encoding="utf-8").strip()
    except (OSError, ValueError):
        return None
    return device_id.lower() if _UUID_REGEXP.fullmatch(device_id) else None


def _create_device_id(device_id_file):
    device_id = str(uuid.uuid4())
    config_dir = device_id_file.parent
    config_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    # Write a temporary file and move it into place, so that another process never
    # reads a partially written file. mkstemp creates it readable only by this user.
    fd, temp_path = tempfile.mkstemp(dir=config_dir, prefix=".device_id.")
    try:
        # In binary, so that Windows doesn't write the newline as \r\n. The file's
        # contents are the same whichever client writes it
        with os.fdopen(fd, "wb") as f:
            f.write(f"{device_id}\n".encode())
        try:
            # Unlike renaming it, linking the file fails if another process (or one
            # of the other clients) has created the file since we looked, in which
            # case that process's id is the one to use
            os.link(temp_path, device_id_file)
        except OSError:
            # Either the file now exists, or the filesystem has no hard links
            existing_device_id = _read_device_id(device_id_file)
            if existing_device_id is not None:
                return existing_device_id
            os.replace(temp_path, device_id_file)
        return device_id
    finally:
        Path(temp_path).unlink(missing_ok=True)


def get_agent_name():
    """The name of the AI agent this process is running under, or None."""
    global _agent_name

    if _agent_name is _UNSET:
        with _lock:
            if _agent_name is _UNSET:
                _agent_name = _sanitize_agent_name(_detect_agent())

    return _agent_name


def _detect_agent():
    """The agent whose environment this is, by the variables that agents set.

    This is the table of the @vercel/detect-agent npm package as of 2026-12-08, with
    one addition: AGENT, the second standard variable that huggingface_hub honours
    (after AI_AGENT). The first match wins. Keep the whole table here, and in step
    with the JS and R clients.
    """

    def is_set(*variables):
        return any(os.getenv(variable) for variable in variables)

    ai_agent = (os.getenv("AI_AGENT") or "").strip()
    if ai_agent:
        return "github-copilot" if ai_agent == "github-copilot-cli" else ai_agent
    agent = (os.getenv("AGENT") or "").strip()
    if agent:
        return agent
    if is_set("CURSOR_TRACE_ID"):
        return "cursor"
    if (
        is_set("CURSOR_AGENT")
        or os.getenv("CURSOR_EXTENSION_HOST_ROLE") == "agent-exec"
    ):
        return "cursor-cli"
    if is_set("GEMINI_CLI"):
        return "gemini"
    if is_set("CODEX_SANDBOX", "CODEX_CI", "CODEX_THREAD_ID"):
        return "codex"
    if is_set("ANTIGRAVITY_AGENT"):
        return "antigravity"
    if is_set("AUGMENT_AGENT"):
        return "augment-cli"
    if os.getenv("OPENCODE") == "1" or is_set("OPENCODE_CLIENT"):
        return "opencode"
    if is_set("CLAUDECODE", "CLAUDE_CODE"):
        return "cowork" if is_set("CLAUDE_CODE_IS_COWORK") else "claude"
    if is_set("REPL_ID"):
        return "replit"
    if is_set("COPILOT_MODEL", "COPILOT_ALLOW_ALL", "COPILOT_GITHUB_TOKEN"):
        return "github-copilot"
    if os.path.exists("/opt/.devin"):
        return "devin"
    return None


def _sanitize_agent_name(agent_name):
    # The same as the API does to the name it receives
    if agent_name is None:
        return None
    agent_name = re.sub(r"[^a-z0-9@._-]", "", agent_name.lower())
    return agent_name[:_MAX_AGENT_NAME_LENGTH] or None
