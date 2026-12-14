#!/usr/bin/env python3
"""Run concurrent migrations and emit one compact report, or summarize an existing run."""

from __future__ import annotations

import argparse
import concurrent.futures
import datetime as dt
import json
import math
import os
import pathlib
import re
import shlex
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import defaultdict

DEFAULT_OUTPUT_ROOT = pathlib.Path.cwd() / "artifacts" / "migration-runs"
SERVICE_TRANSITION_TIMEOUT_SECONDS = 300


class TestFailure(RuntimeError):
    """A user-facing test failure."""


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--concurrency", type=int, help="number of simultaneous migrations; prompted if omitted"
    )
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--image", help="complete OCI image reference; prompted if neither source is supplied")
    source.add_argument("--template-id", help="existing template/snapshot ID or alias; inherits template CPU/memory/disk")
    parser.add_argument(
        "--summarize",
        type=pathlib.Path,
        metavar="RUN_DIR",
        help="only summarize saved logs; no network or sandbox operations",
    )
    parser.add_argument(
        "--output",
        type=pathlib.Path,
        help="compact report destination; default: <run_dir>/migration-summary.log",
    )
    parser.add_argument(
        "--output-root",
        type=pathlib.Path,
        default=pathlib.Path(env("AENV_BENCH_OUTPUT_ROOT", str(DEFAULT_OUTPUT_ROOT))),
    )
    parser.add_argument(
        "--source-runtime", default=env("AENV_BENCH_SOURCE_RUNTIME", "http://127.0.0.1:8000")
    )
    parser.add_argument("--gateway", default=env("AENV_BENCH_GATEWAY", "http://127.0.0.1:8081"))
    parser.add_argument("--target-node", default=env("AENV_BENCH_TARGET_NODE", "node-b"))
    parser.add_argument(
        "--gateway-ssh", default=env("AENV_BENCH_GATEWAY_SSH", "local"), metavar="USER@HOST"
    )
    parser.add_argument(
        "--node-a-ssh",
        "--source-ssh",
        dest="source_ssh",
        default=env("AENV_BENCH_SOURCE_SSH", "local"),
        metavar="USER@HOST",
    )
    parser.add_argument(
        "--node-b-ssh",
        "--target-ssh",
        dest="target_ssh",
        default=env("AENV_BENCH_TARGET_SSH", "root@10.10.10.02"),
        metavar="USER@HOST",
    )
    parser.add_argument("--gateway-unit", default=env("AENV_BENCH_GATEWAY_UNIT", "aenv-gateway"))
    parser.add_argument("--runtime-unit", default=env("AENV_BENCH_RUNTIME_UNIT", "agentenv"))
    parser.add_argument(
        "--no-clear-target-cache",
        dest="clear_target_cache",
        action="store_false",
        help="keep target OverlayBD and Iroh caches instead of clearing them before the run",
    )
    parser.set_defaults(clear_target_cache=True)
    parser.add_argument(
        "--verify-sha256", action="store_true",
        help="diagnostic: hash source before migration and target after timed dd; exclude SHA time from migration/read timings",
    )
    parser.add_argument(
        "--ublk-log-path",
        default=env("AENV_BENCH_UBLK_LOG_PATH", "/var/lib/aenv/logs/ublk-daemon.log"),
        help="uvm-ublk-daemon log path on both runtime nodes",
    )
    parser.add_argument(
        "--transport",
        choices=("urma", "iroh", "composite", "disabled", "unknown"),
        default=os.environ.get("AENV_BENCH_TRANSPORT"),
    )
    parser.add_argument(
        "--memory-workload-mib",
        type=int,
        default=0,
        help="random MiB written to /dev/shm and verified after migration",
    )
    parser.add_argument(
        "--disk-workload-mib",
        type=int,
        default=0,
        help="random MiB written to the rootfs and verified after migration",
    )
    parser.add_argument(
        "--sandbox-memory-mb",
        type=int,
        default=512,
        help="guest memory for each created sandbox (default: 512)",
    )
    parser.add_argument(
        "--sandbox-disk-mb",
        type=int,
        default=65536,
        help="guest disk size for each created sandbox (default: 65536)",
    )
    parser.add_argument(
        "--aenv-binary",
        default=env("AENV_BENCH_AENV_BINARY", "aenv"),
        help="aenv CLI used to execute workload commands inside sandboxes",
    )
    return parser.parse_args()


def env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def run_command(command: list[str], *, timeout: int = 30) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        command,
        check=False,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def local_command(command: list[str]) -> list[str]:
    if os.geteuid() == 0:
        return command
    return ["sudo", "-n", *command]


def host_command(target_ssh: str | None, command: list[str]) -> list[str]:
    if target_ssh in (None, "local"):
        return local_command(command)
    return [
        "ssh",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=10",
        "--",
        target_ssh,
        shlex.join(command),
    ]


def ensure_service_active(target_ssh: str | None, unit: str, label: str) -> None:
    result = run_command(host_command(target_ssh, ["systemctl", "is-active", unit]))
    if result.returncode != 0 or result.stdout.strip() != "active":
        detail = result.stderr.strip() or result.stdout.strip() or "unknown status"
        raise TestFailure(f"{label} service {unit!r} is not active: {detail}")


def service_environment(target_ssh: str | None, unit: str) -> dict[str, str]:
    result = run_command(
        host_command(target_ssh, ["systemctl", "show", "--property=Environment", "--value", unit])
    )
    if result.returncode != 0:
        raise TestFailure(
            f"cannot read target service {unit!r} environment: "
            f"{result.stderr.strip() or result.stdout.strip()}"
        )
    values: dict[str, str] = {}
    for item in shlex.split(result.stdout):
        name, separator, value = item.partition("=")
        if separator:
            values[name] = value
    # --config takes precedence over AENV_CONFIG_PATH in the server binary.
    pid_result = run_command(host_command(
        target_ssh, ["systemctl", "show", "--property=MainPID", "--value", unit]
    ))
    pid = pid_result.stdout.strip()
    if pid_result.returncode != 0 or not pid.isdigit() or int(pid) <= 0:
        raise TestFailure(f"cannot resolve running target service {unit!r} MainPID")
    process = run_command(host_command(target_ssh, [
        "python3", "-c",
        "import pathlib,sys; sys.stdout.buffer.write(pathlib.Path('/proc',sys.argv[1],'cmdline').read_bytes())",
        pid,
    ]))
    if process.returncode != 0:
        raise TestFailure(f"cannot read running target service {unit!r} command line")
    argv = process.stdout.split("\0")
    for index, arg in enumerate(argv):
        if arg == "--config" and index + 1 < len(argv):
            values["AENV_CONFIG_PATH"] = argv[index + 1]
        elif arg.startswith("--config="):
            values["AENV_CONFIG_PATH"] = arg.split("=", 1)[1]
    return values


def wait_for_target_ready(gateway: str, api_key: str, target_node: str,
                          timeout: int = SERVICE_TRANSITION_TIMEOUT_SECONDS) -> None:
    """Require scheduler readiness and a successful request to the target runtime."""
    deadline = time.monotonic() + timeout
    detail = "target has not reported ready"
    while time.monotonic() < deadline:
        remaining = max(1, min(5, int(deadline - time.monotonic())))
        result = http_request("GET", f"{gateway.rstrip('/')}/nodes", api_key, timeout=remaining)
        if result["ok"]:
            try:
                nodes = json.loads(result["response"])
            except (ValueError, TypeError):
                nodes = []
            if isinstance(nodes, list) and any(
                isinstance(node, dict) and node.get("id") == target_node
                and node.get("status") == "ready" for node in nodes
            ):
                # Gateway resolves this node through Scheduler and forwards to its
                # runtime API. Unlike systemd active, this proves HTTP is listening.
                endpoint = urllib.parse.quote(target_node, safe="")
                probe = http_request("GET", f"{gateway.rstrip('/')}/nodes/{endpoint}",
                                     api_key, timeout=remaining)
                if probe["ok"]:
                    return
                detail = f"target API HTTP {probe['http_status']}: {probe['response'][:300]}"
            else:
                detail = "Scheduler has not reported target ready"
        else:
            detail = f"node list HTTP {result['http_status']}: {result['response'][:300]}"
        time.sleep(min(1, max(0, deadline - time.monotonic())))
    raise TestFailure(f"target node {target_node!r} API/Scheduler not ready within {timeout}s: {detail}")


DISCOVER_TARGET_CACHE_SCRIPT = r"""
import json
import pathlib
import re
import sys

config_path = pathlib.Path(sys.argv[1])
home_override = sys.argv[2]

try:
    import tomllib
except ModuleNotFoundError:
    tomllib = None

if tomllib is not None:
    with config_path.open("rb") as stream:
        config = tomllib.load(stream)
else:
    config = {}
    section = config
    wanted = {"home_path", "global_config_path", "overlaybd_global_config_path", "store_dir"}
    for raw_line in config_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        match = re.fullmatch(r"\[([^]]+)]", line)
        if match:
            section = config
            for name in match.group(1).split("."):
                section = section.setdefault(name, {})
            continue
        match = re.match(r"([A-Za-z0-9_]+)\s*=\s*(['\"])(.*?)\2\s*(?:#.*)?$", line)
        if match and match.group(1) in wanted:
            section[match.group(1)] = match.group(3)

home = pathlib.Path(home_override or config.get("home_path", "/var/lib/aenv"))
if not home.is_absolute():
    home = config_path.parent / home
home = home.resolve(strict=False)

def resolve(value):
    value = str(value).replace("$AENV_HOME", str(home))
    path = pathlib.Path(value)
    if not path.is_absolute():
        path = config_path.parent / path
    return path.resolve(strict=False)

ublk = config.get("ublk", {}).get("overlaybd", {})
memory = config.get("memory_snapshot", {})
p2p = config.get("p2p", {})
global_configs = [
    resolve(ublk.get("global_config_path", "$AENV_HOME/overlaybd/overlaybd-global.json")),
    resolve(memory.get("overlaybd_global_config_path", "$AENV_HOME/overlaybd/mem-overlaybd-global.json")),
]

targets = []
for kind, path in zip(("overlaybd_rootfs", "overlaybd_memory"), global_configs):
    with path.open(encoding="utf-8") as stream:
        generated = json.load(stream)
    cache_dir = generated.get("cacheConfig", {}).get("cacheDir")
    if not cache_dir:
        raise SystemExit(f"missing cacheConfig.cacheDir in {path}")
    targets.append({"kind": kind, "path": str(resolve(cache_dir))})

p2p_store = resolve(p2p.get("store_dir", "$AENV_HOME/p2p/store"))
targets.append({"kind": "iroh_store", "path": str(p2p_store / "iroh")})
print(json.dumps({"home": str(home), "targets": targets}, separators=(",", ":")))
"""


CLEAR_TARGET_CACHE_SCRIPT = r"""
import json
import pathlib
import shutil
import sys

spec = json.loads(sys.argv[1])
home = pathlib.Path(spec["home"]).resolve(strict=False)
results = []
for entry in spec["targets"]:
    path = pathlib.Path(entry["path"])
    resolved = path.resolve(strict=False)
    if not path.is_absolute() or resolved in (pathlib.Path("/"), home):
        raise SystemExit(f"refusing unsafe cache path: {path}")
    if path.is_symlink():
        raise SystemExit(f"refusing symlink cache path: {path}")
    removed = 0
    if path.exists():
        if not path.is_dir():
            raise SystemExit(f"cache path is not a directory: {path}")
        for child in path.iterdir():
            if child.is_symlink() or child.is_file():
                child.unlink()
            elif child.is_dir():
                shutil.rmtree(child)
            else:
                child.unlink()
            removed += 1
    path.mkdir(parents=True, exist_ok=True)
    results.append({"kind": entry["kind"], "path": str(path), "removed_entries": removed})
print(json.dumps(results, separators=(",", ":")))
"""


def clear_target_caches(target_ssh: str | None, unit: str) -> list[dict]:
    environment = service_environment(target_ssh, unit)
    config_path = environment.get("AENV_CONFIG_PATH", "/etc/agentenv/config.toml")
    home_path = environment.get("AENV_HOME_PATH", "")
    discovery = run_command(
        host_command(
            target_ssh,
            ["python3", "-c", DISCOVER_TARGET_CACHE_SCRIPT, config_path, home_path],
        )
    )
    if discovery.returncode != 0:
        raise TestFailure(
            "cannot resolve target cache paths from its active configuration: "
            f"{discovery.stderr.strip() or discovery.stdout.strip()}"
        )
    try:
        spec = json.loads(discovery.stdout)
    except json.JSONDecodeError as error:
        raise TestFailure(f"target cache discovery returned invalid JSON: {discovery.stdout!r}") from error

    restart_required = False
    try:
        stop_command = host_command(target_ssh, ["systemctl", "stop", unit])
        # Set this before waiting: systemd may complete the stop after the SSH
        # client times out, and the service must still be restarted on exit.
        restart_required = True
        try:
            stop = run_command(stop_command, timeout=SERVICE_TRANSITION_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired as error:
            state = run_command(
                host_command(target_ssh, ["systemctl", "is-active", unit]), timeout=30
            )
            if state.stdout.strip() not in {"inactive", "failed"}:
                detail = state.stdout.strip() or state.stderr.strip() or "unknown"
                raise TestFailure(
                    f"timed out after {SERVICE_TRANSITION_TIMEOUT_SECONDS}s stopping target "
                    f"service {unit!r}; current state: {detail}"
                ) from error
        else:
            if stop.returncode != 0:
                raise TestFailure(
                    f"cannot stop target service {unit!r} for cache cleanup: "
                    f"{stop.stderr.strip() or stop.stdout.strip()}"
                )
        cleared = run_command(
            host_command(
                target_ssh,
                [
                    "python3",
                    "-c",
                    CLEAR_TARGET_CACHE_SCRIPT,
                    json.dumps(spec, separators=(",", ":")),
                ],
            ),
            timeout=120,
        )
        if cleared.returncode != 0:
            raise TestFailure(
                "target cache cleanup failed: "
                f"{cleared.stderr.strip() or cleared.stdout.strip()}"
            )
        try:
            result = json.loads(cleared.stdout)
        except json.JSONDecodeError as error:
            raise TestFailure(f"target cache cleanup returned invalid JSON: {cleared.stdout!r}") from error
    finally:
        if restart_required:
            start = run_command(
                host_command(target_ssh, ["systemctl", "start", unit]),
                timeout=SERVICE_TRANSITION_TIMEOUT_SECONDS,
            )
            if start.returncode != 0:
                raise TestFailure(
                    f"cannot restart target service {unit!r} after cache cleanup: "
                    f"{start.stderr.strip() or start.stdout.strip()}"
                )
    ensure_service_active(target_ssh, unit, "target")
    return result


def journal_cursor(target_ssh: str | None, unit: str, label: str) -> str:
    result = run_command(
        host_command(
            target_ssh,
            ["journalctl", "-u", unit, "-n", "1", "--show-cursor", "--no-pager", "-o", "cat"],
        )
    )
    if result.returncode != 0:
        raise TestFailure(f"cannot read {label} journal cursor: {result.stderr.strip()}")
    for line in reversed(result.stdout.splitlines()):
        if line.startswith("-- cursor: "):
            return line.removeprefix("-- cursor: ").strip()
    raise TestFailure(f"cannot find a journald cursor for {label}")


def collect_journal(
    target_ssh: str | None,
    unit: str,
    cursor: str,
    destination: pathlib.Path,
) -> str | None:
    # Journals may be large: stream directly to disk instead of buffering stdout.
    command = host_command(
        target_ssh,
        ["journalctl", "-u", unit, "--after-cursor", cursor, "--no-pager", "--all", "-o", "json"],
    )
    with destination.open("w", encoding="utf-8") as stream:
        result = subprocess.run(
            command, stdout=stream, stderr=subprocess.PIPE, text=True, check=False, timeout=60
        )
    if result.returncode != 0:
        return result.stderr.strip() or f"journalctl exited with {result.returncode}"
    return None


def remote_file_size(target_ssh: str | None, path: str, label: str) -> int:
    result = run_command(host_command(target_ssh, ["stat", "-c", "%s", "--", path]))
    if result.returncode != 0:
        raise TestFailure(f"cannot read {label} file size for {path}: {result.stderr.strip()}")
    try:
        return int(result.stdout.strip())
    except ValueError as error:
        raise TestFailure(f"invalid {label} file size for {path}: {result.stdout!r}") from error


def collect_file_since(
    target_ssh: str | None,
    path: str,
    offset: int,
    destination: pathlib.Path,
) -> str | None:
    try:
        current_size = remote_file_size(target_ssh, path, "ublk log")
    except TestFailure as error:
        destination.touch()
        return str(error)
    rotated = current_size < offset
    start = 1 if rotated else offset + 1
    command = host_command(target_ssh, ["tail", "-c", f"+{start}", "--", path])
    with destination.open("w", encoding="utf-8") as stream:
        result = subprocess.run(
            command, stdout=stream, stderr=subprocess.PIPE, text=True, check=False, timeout=60
        )
    if result.returncode != 0:
        return result.stderr.strip() or f"tail exited with {result.returncode}"
    if rotated:
        return f"{path} rotated during the run; collected the current file from byte 0"
    return None


def http_request(
    method: str,
    url: str,
    api_key: str,
    *,
    body: dict | None = None,
    timeout: int,
) -> dict:
    encoded = None if body is None else json.dumps(body).encode()
    headers = {"X-API-Key": api_key}
    if encoded is not None:
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=encoded, method=method, headers=headers)
    # These are control-plane API calls; environment proxies must not intercept them.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    started_ns = time.monotonic_ns()
    try:
        with opener.open(request, timeout=timeout) as response:
            response_body = response.read().decode(errors="replace")
            status = response.status
    except urllib.error.HTTPError as error:
        response_body = error.read().decode(errors="replace")
        status = error.code
    except Exception as error:
        response_body = str(error)
        status = 0
    finished_ns = time.monotonic_ns()
    return {
        "http_status": status,
        "ok": 200 <= status < 300,
        "duration_ms": round((finished_ns - started_ns) / 1_000_000, 3),
        "response": response_body,
    }


def create_sandbox(
    source_runtime: str,
    api_key: str,
    image: str,
    memory_mb: int = 512,
    disk_mb: int = 65536,
    template_id: str | None = None,
) -> dict:
    body = {"templateID": template_id, "timeout": 3600, "secure": False} if template_id else {
        "image": image, "timeout": 3600, "cpuCount": 1,
        "memoryMB": memory_mb, "diskSizeMB": disk_mb, "secure": False,
    }
    result = http_request(
        "POST",
        f"{source_runtime.rstrip('/')}/{'sandboxes' if template_id else 'sandboxes-cold'}",
        api_key,
        body=body,
        timeout=600,
    )
    if result["ok"]:
        try:
            payload = json.loads(result["response"])
            result["sandbox_id"] = payload["sandboxID"]
            result["template_id"] = payload.get("templateID", "")
            del result["response"]
        except (json.JSONDecodeError, KeyError, TypeError) as error:
            result["ok"] = False
            result["parse_error"] = f"invalid create response: {error}"
    return result


WORKLOAD_PATHS = {
    "memory": "/dev/shm/aenv-migration-memory.bin",
    "disk": "/opt/agentenv-test/aenv-migration-disk.bin",
}


def sandbox_exec(
    aenv_binary: str,
    gateway: str,
    sandbox_id: str,
    command: str,
    *,
    timeout: int = 600,
) -> dict:
    environment = os.environ.copy()
    environment["AENV_SERVER_URL"] = gateway
    started_ns = time.monotonic_ns()
    try:
        result = subprocess.run(
            [aenv_binary, "exec", sandbox_id, "--", "sh", "-lc", command],
            check=False,
            capture_output=True,
            text=True,
            timeout=timeout,
            env=environment,
        )
        return {
            "ok": result.returncode == 0,
            "exit_code": result.returncode,
            "duration_ms": round((time.monotonic_ns() - started_ns) / 1_000_000, 3),
            "stdout": result.stdout,
            "stderr": result.stderr,
        }
    except subprocess.TimeoutExpired as error:
        return {
            "ok": False,
            "exit_code": None,
            "duration_ms": round((time.monotonic_ns() - started_ns) / 1_000_000, 3),
            "stdout": error.stdout or "",
            "stderr": error.stderr or f"command timed out after {timeout}s",
        }


def check_workload_sizes(aenv_binary: str, gateway: str, workload: dict) -> None:
    """Metadata-only validation, called outside migration/read batch timers."""
    for artifact in workload.get("artifacts", {}).values():
        result = sandbox_exec(
            aenv_binary, gateway, workload["sandbox_id"],
            f"stat -c %s {shlex.quote(artifact['path'])}",
        )
        try:
            actual = int(result["stdout"].strip()) if result["ok"] else None
        except ValueError:
            actual = None
        artifact["actual_size_bytes"] = actual
        artifact["size_matches"] = actual == artifact["size_bytes"]
        if not artifact["size_matches"]:
            workload["ok"] = False
            raise TestFailure(
                f"workload size mismatch: sandbox={workload['sandbox_id']} "
                f"path={artifact['path']} expected={artifact['size_bytes']} actual={actual}; "
                f"{result['stderr']}"
            )


def hash_workload(aenv_binary: str, gateway: str, workload: dict, source: dict | None = None) -> dict:
    checked = {"sandbox_id": workload["sandbox_id"], "ok": True, "artifacts": {}}
    for kind, artifact in workload.get("artifacts", {}).items():
        result = sandbox_exec(aenv_binary, gateway, workload["sandbox_id"],
                              f"sha256sum {shlex.quote(artifact['path'])}")
        fields = result["stdout"].split()
        digest = fields[0].lower() if fields else ""
        valid = result["ok"] and re.fullmatch(r"[0-9a-f]{64}", digest) is not None
        expected = source["artifacts"][kind]["sha256"] if source else None
        matches = digest == expected if valid and source else None
        row = {**result, "path": artifact["path"], "sha256": digest if valid else None,
               "expected_sha256": expected, "matches": matches,
               "ok": bool(valid and (source is None or matches))}
        checked["artifacts"][kind] = row
        checked["ok"] = checked["ok"] and row["ok"]
    return checked


def prepare_workload(
    aenv_binary: str,
    gateway: str,
    sandbox_id: str,
    memory_mib: int,
    disk_mib: int,
    verify_sha256: bool = False,
) -> dict:
    prepared = {"sandbox_id": sandbox_id, "ok": True, "artifacts": {}}
    for kind, size_mib in (("memory", memory_mib), ("disk", disk_mib)):
        if size_mib == 0:
            continue
        path = WORKLOAD_PATHS[kind]
        parent = str(pathlib.PurePosixPath(path).parent)
        command = (
            f"set -eu; mkdir -p {shlex.quote(parent)}; "
            f"dd if=/dev/urandom of={shlex.quote(path)} bs=1048576 count={size_mib} 2>/dev/null; "
            "sync"
        )
        result = sandbox_exec(aenv_binary, gateway, sandbox_id, command)
        artifact = {
            "path": path,
            "size_bytes": size_mib * 1024 * 1024,
            **result,
        }
        prepared["artifacts"][kind] = artifact
        if not result["ok"]:
            prepared["ok"] = False
    if prepared["ok"] and verify_sha256:
        prepared["sha256"] = hash_workload(aenv_binary, gateway, prepared)
        prepared["ok"] = prepared["sha256"]["ok"]
    # Clear the source guest's file cache only after all workload writes.
    # tmpfs memory workload is retained; drop_caches does not discard its data.
    if prepared["ok"] and prepared["artifacts"]:
        cleanup = sandbox_exec(
            aenv_binary, gateway, sandbox_id,
            "set -eu; sync; echo 3 > /proc/sys/vm/drop_caches",
        )
        prepared["guest_cache_cleanup"] = cleanup
        prepared["ok"] = cleanup["ok"]
    return prepared


def verify_workload(
    aenv_binary: str,
    gateway: str,
    sandbox_id: str,
    expected: dict,
    migration_started_ns: int | None = None,
) -> dict:
    verified = {"sandbox_id": sandbox_id, "ok": True, "artifacts": {}}
    for kind, before in expected.get("artifacts", {}).items():
        result = sandbox_exec(
            aenv_binary,
            gateway,
            sandbox_id,
            f"LC_ALL=C dd if={shlex.quote(before['path'])} of=/dev/null bs=1048576",
        )
        completed_ns = time.monotonic_ns()
        # GNU and BusyBox dd report actual copied bytes on stderr. Fail closed
        # if statistics are absent: a successful exit alone is insufficient.
        stderr = result["stderr"]
        if isinstance(stderr, bytes):  # TimeoutExpired can retain byte output.
            stderr = stderr.decode("utf-8", errors="replace")
        counts = re.findall(r"(?m)^([0-9]+) bytes\b", stderr)
        actual = int(counts[-1]) if counts else None
        read_matches = actual == before["size_bytes"]
        read_ok = result["ok"] and read_matches
        duration_ms = result["duration_ms"]
        artifact = {
            **result,
            "path": before["path"],
            "size_bytes": before["size_bytes"],
            "read_operation": "dd",
            "actual_read_bytes": actual,
            "read_bytes_match": read_matches,
            "ok": read_ok,
            "migration_to_read_complete_ms": round(
                (completed_ns - migration_started_ns) / 1_000_000, 3
            ) if migration_started_ns is not None and read_ok else None,
            "checksum_matches": None,
            "throughput_mib_s": round(
                actual / (1024 * 1024) / (duration_ms / 1000), 3
            )
            if read_ok and duration_ms > 0
            else None,
        }
        if not read_matches:
            artifact["read_error"] = (
                f"dd byte count mismatch or missing: expected={before['size_bytes']} actual={actual}"
            )
        verified["artifacts"][kind] = artifact
        if not read_ok:
            verified["ok"] = False
    return verified


def wait_for_gateway_bindings(
    gateway: str,
    api_key: str,
    sandbox_ids: list[str],
    timeout: int = 90,
) -> None:
    pending = set(sandbox_ids)
    deadline = time.monotonic() + timeout
    last_status: dict[str, int] = {}
    while pending and time.monotonic() < deadline:
        for sandbox_id in list(pending):
            result = http_request(
                "GET",
                f"{gateway.rstrip('/')}/sandboxes/{sandbox_id}",
                api_key,
                timeout=10,
            )
            last_status[sandbox_id] = result["http_status"]
            if result["ok"]:
                pending.remove(sandbox_id)
        if pending:
            time.sleep(2)
    if pending:
        details = ", ".join(
            f"{sandbox_id}=HTTP {last_status.get(sandbox_id, 0)}" for sandbox_id in pending
        )
        raise TestFailure(
            f"Gateway did not resolve all source sandboxes within {timeout}s: {details}"
        )


def migrate_sandbox(
    gateway: str,
    api_key: str,
    target_node: str,
    sandbox_id: str,
) -> dict:
    started_ns = time.monotonic_ns()
    result = http_request(
        "POST",
        f"{gateway.rstrip('/')}/sandboxes/{sandbox_id}/migrate",
        api_key,
        body={"targetNodeID": target_node},
        timeout=360,
    )
    result["sandbox_id"] = sandbox_id
    result["migration_started_monotonic_ns"] = started_ns
    return result


def write_run_info(path: pathlib.Path, run_info: dict) -> None:
    path.write_text(json.dumps(run_info, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def make_run_directory(output_root: pathlib.Path, concurrency: int) -> pathlib.Path:
    stamp = dt.datetime.now().astimezone().strftime("%Y%m%d-%H%M%S")
    candidate = output_root / f"{stamp}-c{concurrency}"
    suffix = 1
    while candidate.exists():
        candidate = output_root / f"{stamp}-c{concurrency}-{suffix}"
        suffix += 1
    (candidate / "logs").mkdir(parents=True)
    return candidate


# Both the live benchmark and --summarize use the same parser/report writer.
MARKER = "AENV_MIGRATION_STAGE "
ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
FIELD = re.compile(r'\b([a-z_]+)=("(?:\\.|[^"\\])*"|[^\s{}]+)')
SNAPSHOT_KEY = re.compile(r"^snapshot/v1/artifacts/([^/]+)/")
BREAKDOWN = {
    "connect_ms": "read_connect",
    "import_ms": "read_import_segment",
    "post_ms": "read_post",
    "completion_wait_ms": "read_completion_wait",
    "reads_ms": "read_loop",
}


def decode_line(line: str) -> tuple[str, dict]:
    """Accept journal JSON, tracing JSON/Bunyan, and old plain/ANSI journal exports."""
    line = ANSI.sub("", line).strip()
    fields: dict = {}
    timestamp = re.search(r"\d{4}-\d{2}-\d{2}T[0-9:.]+(?:Z|[+-]\d{2}:?\d{2})?", line)
    if timestamp:
        fields["timestamp"] = timestamp[0]
    # A JSON journal record can itself contain a JSON tracing MESSAGE.
    for _ in range(2):
        start = line.find("{")
        if start < 0:
            break
        try:
            record = json.loads(line[start:])
        except (ValueError, TypeError):
            break
        if not isinstance(record, dict):
            break
        if "MESSAGE" in record:
            fields["timestamp_unix_ms"] = int(record.get("__REALTIME_TIMESTAMP", 0)) / 1000
            message = record["MESSAGE"]
            if isinstance(message, list):
                # journalctl JSON encodes non-printable MESSAGE bytes (e.g. ANSI) as integers.
                message = bytes(message).decode("utf-8", errors="replace")
                fields["_journal_message_bytes"] = True
            line = ANSI.sub("", str(message)).strip()
            continue
        for span in [*record.get("spans", []), record.get("span", {})]:
            if isinstance(span, dict):
                fields.update(span)
        fields.update(record)
        if isinstance(record.get("fields"), dict):
            fields.update(record["fields"])
        line = ANSI.sub("", str(fields.get("message", fields.get("msg", line)))).strip()
        break
    for name, value in FIELD.findall(line):
        if value.startswith('"'):
            value = json.loads(value)
        fields[name] = value
    return line, fields


def read_events(log_paths: list[pathlib.Path], *, after_cursor: str | None = None) -> tuple[list[dict], list[str], dict]:
    events: list[dict] = []
    warnings: list[str] = []
    counts = {
        "lines": 0,
        "parse_errors": 0,
        "warning_lines": 0,
        "transports": set(),
        "nodes": defaultdict(lambda: {"lines": 0, "byte_messages": 0}),
    }
    cursor_found = after_cursor is None
    counts["cursor_found"] = cursor_found
    for path in log_paths:
        node = (
            path.stem.lower()
            .replace("_", "-")
            .replace("nodea", "node-a")
            .replace("nodeb", "node-b")
        )
        node = node.removesuffix("-ublk")
        coverage = counts["nodes"][node]  # Include empty journals in coverage diagnostics.
        with path.open(encoding="utf-8", errors="replace") as stream:
            for number, raw in enumerate(stream, 1):
                if not cursor_found:
                    try:
                        cursor_found = json.loads(raw).get("__CURSOR") == after_cursor
                    except (ValueError, AttributeError):
                        pass
                    counts["cursor_found"] = cursor_found
                    continue
                counts["lines"] += 1
                coverage["lines"] += 1
                try:
                    message, fields = decode_line(raw)
                    coverage["byte_messages"] += bool(fields.get("_journal_message_bytes"))
                    lower = (message + " " + str(fields.get("target", ""))).lower()
                    for backend in ("urma", "iroh"):
                        if (
                            f"{backend} artifact transport started" in lower
                            or f"agentenv::p2p::{backend}" in lower
                            or f'backend="{backend}"' in lower
                            or fields.get("backend") == backend
                        ):
                            counts["transports"].add(backend)
                    if MARKER in message:
                        event = json.JSONDecoder().raw_decode(message.split(MARKER, 1)[1].strip())[
                            0
                        ]
                        if (
                            not isinstance(event, dict)
                            or event.get("schema") != "agentenv.migration-stage.v1"
                        ):
                            continue
                        event = {**event, "node": node, "kind": "migration"}
                        if not isinstance(event.get("stage"), str):
                            raise ValueError("missing stage")
                        duration = float(event["duration_ms"])
                        if not math.isfinite(duration) or duration < 0:
                            raise ValueError("invalid duration_ms")
                        events.append(event)
                        continue
                    if "AENV_LAYER_DIAGNOSTIC " in message:
                        event = json.JSONDecoder().raw_decode(
                            message.split("AENV_LAYER_DIAGNOSTIC ", 1)[1].strip()
                        )[0]
                        if not isinstance(event, dict):
                            raise ValueError("invalid Layer diagnostic object")
                        if event.get("schema") != "agentenv.layer-read-diagnostic.v1":
                            continue
                        diagnostic_kind = event.get("kind")
                        if diagnostic_kind not in ("reference", "open", "cache_binding", "cache_probe", "image_probe"):
                            raise ValueError("invalid Layer diagnostic kind")
                        for field in ("bytes", "layer_bytes"):
                            if field in event and (not isinstance(event[field], int) or event[field] < 0):
                                raise ValueError("invalid Layer diagnostic byte count")
                        if diagnostic_kind == "reference" and (
                            not all(isinstance(event.get(field), str) for field in ("digest", "key", "snapshot_id", "role"))
                            or "layer_bytes" not in event
                        ):
                            raise ValueError("invalid Layer reference")
                        if diagnostic_kind in ("cache_binding", "cache_probe") and not isinstance(event.get("cache_id"), str):
                            raise ValueError("invalid cache diagnostic identity")
                        if diagnostic_kind in ("cache_probe", "image_probe") and "bytes" not in event:
                            raise ValueError("missing diagnostic request size")
                        events.append({**event, "node": node, "diagnostic_kind": diagnostic_kind,
                                       "kind": "mapping" if diagnostic_kind == "reference" else "layer_diagnostic"})
                        continue
                    if "AENV_OSS_LAYER_READ " in message:
                        event = json.JSONDecoder().raw_decode(
                            message.split("AENV_OSS_LAYER_READ ", 1)[1].strip()
                        )[0]
                        duration = float(event["duration_ms"])
                        if (event.get("schema") != "agentenv.oss-layer-read.v1"
                                or not isinstance(event.get("bytes"), int) or event["bytes"] < 0
                                or not math.isfinite(duration) or duration < 0
                                or event.get("status") not in ("ok", "error")):
                            raise ValueError("invalid OSS Layer read record")
                        events.append({**event, "node": node, "kind": "oss_layer_read"})
                        continue
                    if "AENV_P2P_ACQUIRE " in message:
                        event = json.JSONDecoder().raw_decode(
                            message.split("AENV_P2P_ACQUIRE ", 1)[1].strip()
                        )[0]
                        if not isinstance(event, dict):
                            raise ValueError("invalid P2P acquisition object")
                        if event.get("schema") not in ("agentenv.p2p-acquire.v1", "agentenv.p2p-acquire.v2"):
                            continue
                        duration = float(event["duration_ms"])
                        size = event.get("bytes")
                        if (not math.isfinite(duration) or duration < 0
                                or (size is not None and (not isinstance(size, int) or size < 0))
                                or event.get("status") not in ("ok", "error")
                                or event.get("backend") not in ("urma", "iroh")
                                or not isinstance(event.get("key"), str)):
                            raise ValueError("invalid P2P acquisition record")
                        if event["schema"] == "agentenv.p2p-acquire.v2":
                            start, end = event.get("start_ns"), event.get("end_ns")
                            if (not isinstance(event.get("clock_id"), str) or not event["clock_id"]
                                    or type(start) is not int or type(end) is not int
                                    or start < 0 or end < start
                                    or not math.isclose(duration, (end - start) / 1_000_000,
                                                        rel_tol=1e-6, abs_tol=0.000001)):
                                raise ValueError("invalid P2P acquisition interval")
                        events.append({**event, "node": node, "kind": "p2p_acquire",
                                       "duration_ms": duration})
                        continue
                    if "snapshot P2P artifact publication started" in message:
                        events.append({**fields, "node": node, "kind": "mapping"})
                        continue
                    if "urma read window started" in message:
                        events.append({**fields, "node": node, "kind": "window"})
                        continue
                    if ("urma stage timing" in message or "urma read range timing" in message
                            or "iroh stage timing" in message):
                        durations = (
                            BREAKDOWN
                            if "urma read range timing" in message
                            else {"duration_ms": fields["stage"]}
                        )
                        for field, stage in durations.items():
                            value = float(fields[field])
                            if not math.isfinite(value) or value < 0:
                                raise ValueError(f"invalid {field}")
                            events.append(
                                {
                                    **fields,
                                    "node": node,
                                    "kind": "urma",
                                    "stage": stage,
                                    "duration_ms": value,
                                    "status": fields.get("status", "ok"),
                                }
                            )
                        continue
                    if "overlaybd layer range read" in message:
                        duration = float(fields["duration_ms"])
                        byte_count = int(fields.get("bytes", 0))
                        if not math.isfinite(duration) or duration < 0 or byte_count < 0:
                            raise ValueError("invalid overlaybd layer read timing")
                        events.append(
                            {
                                **fields,
                                "node": node,
                                "kind": "overlaybd_read",
                                "duration_ms": duration,
                                "bytes": byte_count,
                                "status": fields.get("status", "ok"),
                            }
                        )
                        continue
                    if "overlaybd P2P layer range failed; falling back to OSS" in message:
                        events.append(
                            {
                                **fields,
                                "node": node,
                                "kind": "overlaybd_fallback",
                                "bytes": int(fields.get("bytes", 0)),
                            }
                        )
                        continue
                    # Decode before checking levels: gateway JSON uses lowercase warn/error.
                    level = fields.get("level", "")
                    if (
                        str(level).upper() in ("WARN", "WARNING", "ERROR", "FATAL")
                        or (isinstance(level, (int, float)) and level >= 40)
                        or re.search(
                            r"\b(WARN|ERROR|WARNING)\b|catalog attempt failed|Suppressed \d+ messages",
                            message,
                            re.IGNORECASE,
                        )
                    ):
                        counts["warning_lines"] += 1
                        if len(warnings) < 30:
                            details = {
                                key: fields[key]
                                for key in (
                                    "error",
                                    "err",
                                    "cause",
                                    "sandbox_id",
                                    "snapshot_id",
                                    "target_node",
                                    "attempt",
                                    "peer",
                                )
                                if key in fields
                            }
                            evidence = message + (
                                " " + json.dumps(details, ensure_ascii=False) if details else ""
                            )
                            warnings.append(f"{node}:{number}: {evidence[:700]}")
                except (ValueError, TypeError, KeyError) as error:
                    counts["parse_errors"] += 1
                    if len(warnings) < 30:
                        warnings.append(f"{node}:{number}: parse error: {error}")
    return events, warnings, counts


def expected_sandbox_ids(run_info: dict) -> set[str]:
    return {
        item["sandbox_id"]
        for group in ("creations", "migrations")
        for item in run_info.get(group, [])
        if item.get("sandbox_id")
    }


def correlate_events(events: list[dict], run_info: dict) -> tuple[list[dict], list[dict], int]:
    allowed = expected_sandbox_ids(run_info)
    migration_events = [event for event in events if event["kind"] == "migration"]
    snapshots = {
        event["snapshot_id"]
        for event in migration_events
        if event.get("snapshot_id") and (not allowed or event.get("sandbox_id") in allowed)
    }
    migrations = {
        event["migration_id"]
        for event in migration_events
        if event.get("migration_id") and (not allowed or event.get("sandbox_id") in allowed)
    }
    # Client responses still identify the snapshot if some gateway logs are missing.
    for result in run_info.get("migrations", []):
        try:
            response = result.get("response", {})
            response = json.loads(response) if isinstance(response, str) else response
            if isinstance(response, dict) and response.get("snapshotID"):
                snapshots.add(response["snapshotID"])
        except ValueError:
            pass
    for event in migration_events:
        if event.get("migration_id") in migrations and event.get("snapshot_id"):
            snapshots.add(event["snapshot_id"])
    pipeline = [
        event
        for event in migration_events
        if not allowed
        or event.get("sandbox_id") in allowed
        or event.get("snapshot_id") in snapshots
        or event.get("migration_id") in migrations
    ]
    by_key: dict[str, set[str]] = defaultdict(set)
    by_va: dict[tuple[str, str], set[str]] = defaultdict(set)
    for event in events:
        key = event.get("key", "")
        if event["kind"] == "mapping" and key and event.get("snapshot_id") in snapshots:
            by_key[key].add(event["snapshot_id"])
        if event["kind"] == "window" and key and "remote_va" in event:
            by_va[(event["node"], str(event["remote_va"]))].add(key)
    timings = []
    unlinked = 0
    for event in events:
        if event["kind"] != "urma":
            continue
        key = event.get("key", "")
        if not key and "remote_va" in event:
            candidates = by_va[(event["node"], str(event["remote_va"]))]
            if len(candidates) == 1:
                key = next(iter(candidates))
        matched = SNAPSHOT_KEY.match(key)
        references = by_key.get(key, set()) | (
            {matched[1]} if matched and matched[1] in snapshots else set()
        )
        if not references:
            unlinked += 1
            continue
        timings.append({**event, "key": key, "snapshot_ids": sorted(references)})
    return pipeline, timings, unlinked


def categorized_acquisitions(events: list[dict], run_info: dict) -> list[dict]:
    pipeline, _, _ = correlate_events(events, run_info)
    snapshots = {event.get("snapshot_id") for event in pipeline if event.get("snapshot_id")}
    for result in run_info.get("migrations", []):
        response = result.get("response", {})
        try:
            response = json.loads(response) if isinstance(response, str) else response
            if isinstance(response, dict) and response.get("snapshotID"):
                snapshots.add(response["snapshotID"])
        except ValueError:
            pass
    keys = {event.get("key") for event in events
            if event["kind"] == "mapping" and event.get("snapshot_id") in snapshots}
    records = []
    for event in events:
        if event["kind"] != "p2p_acquire" or event["node"] != "node-b":
            continue
        key = event["key"]
        match = SNAPSHOT_KEY.match(key)
        linked = (match is not None and match[1] in snapshots) or key in keys
        category = ("固定文件" if match else "Layer") if linked else "未关联本轮Artifact"
        records.append({**event, "category": category})
    return records


def acquisition_statistics(events: list[dict], run_info: dict) -> list[dict]:
    """Count target operations once; shared keys are never fanned out."""
    grouped = {}
    for event in categorized_acquisitions(events, run_info):
        category = event["category"]
        identity = (event["backend"], event["byte_basis"], category)
        row = grouped.setdefault(identity, {
            "backend": identity[0], "byte_basis": identity[1], "category": category,
            "operations": 0, "successes": 0, "errors": 0, "bytes": 0,
            "unknown_bytes": 0, "duration_ms": 0.0, "success_duration_ms": 0.0,
        })
        row["operations"] += 1
        row["duration_ms"] += event["duration_ms"]
        if event["status"] == "ok":
            row["successes"] += 1
            row["success_duration_ms"] += event["duration_ms"]
            if event.get("bytes") is None:
                row["unknown_bytes"] += 1
            else:
                row["bytes"] += event["bytes"]
        else:
            row["errors"] += 1
    return [grouped[key] for key in sorted(grouped)]


def interval_union_ns(intervals: list[tuple[int, int]]) -> int:
    total, right = 0, 0
    for start, end in sorted(intervals):
        total += max(0, end - max(start, right))
        right = max(right, end)
    return total


def active_throughput_statistics(records: list[dict]) -> list[dict]:
    grouped = defaultdict(list)
    for event in records:
        if event["category"] != "未关联本轮Artifact":
            grouped[event["backend"]].append(event)
    rows = []
    for backend, operations in sorted(grouped.items()):
        domains = {(e["node"], e.get("clock_id")) for e in operations}
        timed = [e for e in operations if e.get("schema") == "agentenv.p2p-acquire.v2"]
        intervals = [(e["start_ns"], e["end_ns"]) for e in timed]
        active_ns = interval_union_ns(intervals) if len(domains) == 1 and len(timed) == len(operations) else None
        errors = sum(e["status"] != "ok" for e in operations)
        unknown = sum(e.get("bytes") is None for e in operations)
        size = sum(e.get("bytes") or 0 for e in operations if e["status"] == "ok")
        reasons = []
        if active_ns is None:
            reasons.append("缺少区间或跨进程时钟，需更新server重跑")
        elif active_ns == 0:
            reasons.append("活跃时间为零")
        if errors or unknown:
            reasons.append("存在失败或未知字节，吞吐不完整")
        if backend == "iroh" and any(e.get("byte_basis") != "store_growth_deduplicated" for e in operations):
            reasons.append("旧Iroh字节统计未并发去重")
        rate = size / 1048576 / (active_ns / 1e9) if not reasons else None
        rows.append({"backend": backend, "bytes": size, "operations": len(operations),
                     "errors": errors, "unknown_bytes": unknown,
                     "active_ms": active_ns / 1e6 if active_ns is not None else None,
                     "throughput_mib_s": rate,
                     "status": "; ".join(reasons) if reasons else "有效"})
    return rows


def acquisition_identity(event: dict) -> tuple:
    return tuple(event.get(k) for k in ("node", "backend", "clock_id", "start_ns", "end_ns", "key"))


def active_throughput_summary(events: list[dict], run_info: dict, sha_events: list[dict], sha_found: bool) -> list[str]:
    records = categorized_acquisitions(events, run_info)
    sha_ids = {acquisition_identity(e) for e in sha_events
               if e["kind"] == "p2p_acquire" and e.get("schema") == "agentenv.p2p-acquire.v2"}
    primary = [e for e in records if acquisition_identity(e) not in sha_ids]
    phases = [("迁移及读回（含SHA前其他操作）", primary)]
    if run_info.get("verify_sha256"):
        phases.append(("独立SHA诊断及收尾", [e for e in records if acquisition_identity(e) in sha_ids]))
    lines = ["P2P 活跃期有效吞吐（排除后续HTTP交付）", "",
             "| 采集阶段 | 后端 | 成功有效 MiB | 操作数/失败数 | 活跃并集 ms | 吞吐 MiB/s | 状态 |",
             "| --- | --- | ---: | ---: | ---: | ---: | --- |"]
    for phase, subset in phases:
        rows = active_throughput_statistics(subset)
        for row in rows:
            rate, status = row["throughput_mib_s"], row["status"]
            if run_info.get("verify_sha256") and not sha_found:
                rate, status = None, "SHA窗口边界缺失，不能隔离诊断流量"
            active = row["active_ms"]
            lines.append(f"| {phase} | {row['backend']} | {row['bytes']/1048576:.3f} | "
                         f"{row['operations']}/{row['errors']} | "
                         f"{f'{active:.3f}' if active is not None else '—'} | "
                         f"{f'{rate:.3f}' if rate is not None else '—'} | {status} |")
        if not rows:
            lines.append(f"| {phase} | — | — | — | — | — | 未观测到关联的P2P获取，不补零 |")
    lines += ["", "吞吐=成功获取有效字节/获取操作时间区间并集；重叠只计一次，空档不计入。"
              "仅统计关联本轮快照的目标端操作；跨进程时钟、失败、未知字节和旧日志不生成有效带宽。"
              "URMA是完成READ有效载荷；Iroh是同blob并发去重后的新增验证数据，含校验/存储。"
              "二者均不含后续HTTP导出，仍属于后端有效吞吐，不是网卡线速或纯链路带宽。"]
    return lines


def workload_size_summary(run_info: dict) -> list[str]:
    lines = ["文件大小校验（不计入迁移和读取耗时）", "",
             "仅校验文件大小，不代表内容哈希一致或全部经P2P传输。未采集不代表通过。", "",
             "| 沙箱 | 数据类型 | 检查阶段 | 预期 bytes | 实际 bytes | 校验结果 |",
             "| --- | --- | --- | ---: | ---: | --- |"]
    for field, phase in (("workload_preparation", "迁移前"),
                         ("post_migration_reads", "迁移后读回后")):
        for workload in run_info.get(field, []):
            for kind, artifact in sorted(workload.get("artifacts", {}).items()):
                matches = artifact.get("size_matches")
                status = "通过" if matches is True else "失败" if matches is False else "未采集"
                actual = artifact.get("actual_size_bytes")
                lines.append(
                    f"| {workload['sandbox_id']} | {kind} | {phase} | "
                    f"{artifact['size_bytes']} | {actual if actual is not None else '—'} | {status} |"
                )
    return lines


def oss_layer_summary(events: list[dict]) -> list[str]:
    rows = [e for e in events if e["kind"] == "oss_layer_read" and e["node"] == "node-b"]
    success = [e for e in rows if e["status"] == "ok"]
    return ["目标端 OSS Layer 数据读取（不含发布上传、元数据和协议开销）", "",
            "| 成功次数 | 失败次数 | 返回 MiB | 累计操作 ms |",
            "| ---: | ---: | ---: | ---: |",
            f"| {len(success)} | {len(rows) - len(success)} | "
            f"{sum(e['bytes'] for e in success) / 1048576:.3f} | "
            f"{sum(e['duration_ms'] for e in rows):.3f} |",
            "无事件表示未观测到OSS数据读取；只有确认已替换带埋点的daemon且日志完整，才能据此判断为零。"]


def layer_diagnostic_summary(events: list[dict]) -> list[str]:
    references = {}
    for event in events:
        if event.get("diagnostic_kind") == "reference" and event["node"] == "node-a":
            references.setdefault(event["digest"], event)
    if not references:
        return ["Layer来源诊断：未采集（需两侧启用 AENV_LAYER_READ_DIAGNOSTICS=1）。"]
    bindings = {(e["node"], e.get("cache_dir"), e["cache_id"]): e.get("digest")
                for e in events if e.get("diagnostic_kind") == "cache_binding"}
    lines = ["Layer来源诊断（目标端采集窗口，按digest去重；非唯一传输量）", "",
             "| digest | 类型 | Layer MiB | URMA MiB | 本地层打开次数 | 远端候选次数 | 完整缓存命中请求 MiB | 有缺口请求 MiB |",
             "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for digest, reference in sorted(references.items()):
        target = [e for e in events if e["node"] == "node-b"]
        opens = [e for e in target if e.get("diagnostic_kind") == "open" and e.get("digest") == digest]
        probes = [e for e in target if e.get("diagnostic_kind") == "cache_probe"
                  and bindings.get((e["node"], e.get("cache_dir"), e.get("cache_id"))) == digest]
        transferred = sum(e.get("bytes") or 0 for e in target if e["kind"] == "p2p_acquire"
                          and e.get("backend") == "urma" and e.get("status") == "ok"
                          and e.get("key") == reference["key"])
        lines.append(f"| {digest} | {reference['role']} | {reference['layer_bytes']/1048576:.3f} | "
                     f"{transferred/1048576:.3f} | {sum(e.get('route') == 'local_file' for e in opens)} | "
                     f"{sum(e.get('route') == 'remote_candidate' for e in opens)} | "
                     f"{sum(e['bytes'] for e in probes if e.get('fully_cached_before') is True)/1048576:.3f} | "
                     f"{sum(e['bytes'] for e in probes if e.get('fully_cached_before') is False)/1048576:.3f} |")
    lines.append("缓存列是读取前请求范围的状态，含重复读取；有缺口不代表整个请求都下载，不能与URMA字节相加。本地打开次数不等于本地读取字节；远端候选也不代表获取成功。")
    unmatched = [e for e in events if e["node"] == "node-b" and e.get("diagnostic_kind") == "cache_probe"
                 and not bindings.get((e["node"], e.get("cache_dir"), e.get("cache_id")))]
    lines.append(f"未能关联digest的缓存探针：{len(unmatched)}次，"
                 f"请求量 {sum(e['bytes'] for e in unmatched)/1048576:.3f} MiB（不强行归属本次快照）。")
    images = {}
    for event in events:
        if event["node"] == "node-b" and event.get("diagnostic_kind") == "image_probe":
            row = images.setdefault(event.get("path") or "未标识设备", [0, 0])
            row[0] += 1
            row[1] += event["bytes"]
    lines += ["", "目标端前台ImageFile读取请求（逻辑请求量，非网络量，包含恢复与cat及其他窗口内设备）", "",
              "| 设备配置路径 | 请求次数 | 请求 MiB |", "| --- | ---: | ---: |"]
    for path, (count, size) in sorted(images.items()):
        lines.append(f"| {path} | {count} | {size/1048576:.3f} |")
    return lines


def acquisition_summary(events: list[dict], run_info: dict) -> list[str]:
    rows = acquisition_statistics(events, run_info)
    for backend, basis in sorted({(row["backend"], row["byte_basis"]) for row in rows}):
        samples = [row for row in rows if row["backend"] == backend and row["byte_basis"] == basis]
        rows.append({"backend": backend, "byte_basis": basis, "category": "窗口合计",
                     **{name: sum(row[name] for row in samples) for name in (
                         "successes", "errors", "bytes", "unknown_bytes",
                         "success_duration_ms", "duration_ms")}})
    scope = "迁移、读回、独立SHA诊断及1秒收尾" if run_info.get("verify_sha256") else "迁移、迁移后读回及1秒收尾"
    lines = ["## 目标端 P2P 获取累计结果", "",
             f"范围：本轮目标端日志窗口（{scope}）；共享Artifact不按沙箱重复展开，实际重复操作仍累加。未关联记录单列，不冒充本轮迁移流量。", "",
             "| 后端 | 数据类别 | 字节口径 | 成功/失败次数 | 成功字节合计 MiB | 字节未知的成功次数 | 成功操作累计 ms | 全部操作累计 ms |",
             "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |"]
    for row in rows:
        basis = {"read_completed": "完成READ有效载荷", "store_growth": "FsStore新增验证字节观测（旧）",
                 "store_growth_deduplicated": "FsStore新增验证字节（并发去重）"}.get(row["byte_basis"], row["byte_basis"])
        lines.append(f"| {row['backend']} | {row['category']} | {basis} | "
                     f"{row['successes']}/{row['errors']} | {row['bytes'] / 1048576:.3f} | "
                     f"{row['unknown_bytes']} | {row['success_duration_ms']:.3f} | {row['duration_ms']:.3f} |")
    if not rows:
        lines.append("| — | 未采集到新埋点，不代表零传输 | — | — | — | — | — | — |")
    lines += ["", "URMA耗时包含连接/导入及READ完成等待，不含Buffer租赁和后续HTTP交付；Iroh耗时为Downloader执行（含校验/存储，不含后续导出）。并发耗时是操作加和，不是墙钟或纯网络时间。",
              "Iroh新埋点按同blob并发组累计FsStore新增验证数据，避免重复计数；旧store_growth未去重，只保留观测值、不计算带宽。缓存命中可为0，本地直接命中不产生远端获取记录。失败的部分传输、重试重复字节和协议开销未完整计量，不能据此计算网卡线速。"]
    return lines


def sha256_summary(run_info: dict, phase_events: list[dict], cursor_found: bool) -> list[str]:
    if not run_info.get("verify_sha256"):
        return []
    targets = {row["sandbox_id"]: row for row in run_info.get("sha256_verification", [])}
    lines = ["SHA-256 内容对照（独立诊断，不计入迁移及读回耗时）", "",
             "| 沙箱 | 类型 | 源端SHA ms | 目标端SHA ms | 内容一致 |",
             "| --- | --- | ---: | ---: | --- |"]
    for workload in run_info.get("workload_preparation", []):
        for kind, source in workload.get("sha256", {}).get("artifacts", {}).items():
            target = targets.get(workload["sandbox_id"], {}).get("artifacts", {}).get(kind, {})
            matches = target.get("matches")
            status = "通过" if matches is True else "失败" if matches is False else "未完成"
            lines.append(f"| {workload['sandbox_id']} | {kind} | {source['duration_ms']} | "
                         f"{target.get('duration_ms', '—')} | {status} |")
    if cursor_found:
        reads = [e for e in phase_events if e["kind"] == "p2p_acquire"]
        for backend in sorted({e["backend"] for e in reads}):
            subset = [e for e in reads if e["backend"] == backend]
            size = sum(e.get("bytes") or 0 for e in subset if e.get("status") == "ok")
            lines.append(f"SHA对照采集窗口：{backend.upper()}成功返回 {size/1048576:.3f} MiB，"
                         f"操作累计耗时 {sum(e['duration_ms'] for e in subset):.3f} ms。")
    else:
        lines.append("SHA对照采集窗口：未找到目标端journal边界，不能判断新增P2P字节。")
    lines.append("该窗口是全窗口统计的子集，不能重复相加；含SHA及采集收尾，可能包含其他任务或延迟日志。源端哈希在迁移前执行，目标端哈希在所有读回计时结束后执行，均会实际读取文件内容。")
    return lines


def read_completion_summary(run_info: dict) -> list[str]:
    lines = ["迁移请求至文件读回完成（不含独立SHA校验）", "",
             "| 沙箱 | 类型 | 预期 bytes | 实际读回 bytes | 字节校验 | 总时延 ms |",
             "| --- | --- | ---: | ---: | --- | ---: |"]
    for read in run_info.get("post_migration_reads", []):
        for kind, artifact in read.get("artifacts", {}).items():
            matches = artifact.get("read_bytes_match")
            status = "通过" if matches is True else "失败" if matches is False else "未采集"
            total = artifact.get("migration_to_read_complete_ms")
            lines.append(f"| {read['sandbox_id']} | {kind} | {artifact['size_bytes']} | "
                         f"{artifact.get('actual_read_bytes', '—')} | {status} | "
                         f"{total if total is not None else '—'} |")
    lines += ["", "总时延从该沙箱发出迁移HTTP请求前开始，至其读回命令返回为止，包含迁移、等待和命令开销。"
              "当前流程先等待全部迁移成功，再并发读回；同一沙箱先读memory再读disk。"
              "失败读取不报告成功总时延；旧日志未采集的字段不补算。"]
    return lines


def stage_statistics(events: list[dict]) -> list[dict]:
    grouped: dict[tuple, list[dict]] = defaultdict(list)
    for event in events:
        grouped[
            (
                event["node"],
                event["stage"],
                "-" if event.get("kind") == "urma" else (event.get("source") or "-"),
                event.get("status") or "unknown",
            )
        ].append(event)
    rows = []
    for (node, stage, source, status), samples in sorted(grouped.items()):
        values = sorted(float(event["duration_ms"]) for event in samples)
        rows.append(
            {
                "node": node,
                "stage": stage,
                "source": source,
                "status": status,
                "n": len(values),
                "mean": statistics.fmean(values),
                "p50": statistics.median(values),
                "p95": values[max(0, math.ceil(len(values) * 0.95) - 1)],
                "min": values[0],
                "max": values[-1],
                "slowest": sorted(
                    samples, key=lambda event: float(event["duration_ms"]), reverse=True
                )[:2],
            }
        )
    return rows


def overlaybd_read_statistics(events: list[dict]) -> list[dict]:
    grouped: dict[tuple, list[dict]] = defaultdict(list)
    for event in events:
        if event["kind"] == "overlaybd_read":
            grouped[
                (
                    event["node"],
                    event.get("read_path", "unknown"),
                    event.get("source", "unknown"),
                    event.get("status", "ok"),
                )
            ].append(event)
    rows = []
    for (node, read_path, source, status), samples in sorted(grouped.items()):
        total_bytes = sum(int(event["bytes"]) for event in samples)
        total_ms = sum(float(event["duration_ms"]) for event in samples)
        rows.append(
            {
                "node": node,
                "read_path": read_path,
                "source": source,
                "status": status,
                "ranges": len(samples),
                "bytes": total_bytes,
                "duration_ms": total_ms,
                "throughput_mib_s": total_bytes / (1024 * 1024) / (total_ms / 1000)
                if total_ms > 0
                else 0.0,
            }
        )
    return rows


def summarize_run(
    run_dir: pathlib.Path, output: pathlib.Path | None = None, transport: str | None = None
) -> pathlib.Path:
    run_info = json.loads((run_dir / "run-info.json").read_text(encoding="utf-8"))
    output = output or run_dir / "migration-summary.log"
    if output.resolve() == (run_dir / "run-info.json").resolve():
        raise TestFailure("report output must not overwrite run-info.json")
    log_dir = next(
        (run_dir / name for name in ("logs", "log") if (run_dir / name).is_dir()), run_dir
    )
    logs = sorted(
        path
        for path in log_dir.glob("*.log")
        if path.name != "migration-summary.log" and path.resolve() != output.resolve()
    )
    if not logs:
        raise TestFailure(f"no journal logs found in {log_dir}")
    events, warnings, counts = read_events(logs)
    acquisition_lines = acquisition_summary(events, run_info)
    size_lines = workload_size_summary(run_info)
    oss_lines = oss_layer_summary(events)
    diagnostic_lines = layer_diagnostic_summary(events)
    sha_events, sha_cursor_found = [], False
    target_journal = log_dir / "node-b.log"
    if run_info.get("sha256_target_cursor") and target_journal.exists():
        sha_events, _, sha_counts = read_events([target_journal], after_cursor=run_info["sha256_target_cursor"])
        sha_cursor_found = sha_counts["cursor_found"]
    sha_lines = sha256_summary(run_info, sha_events, sha_cursor_found)
    throughput_lines = active_throughput_summary(events, run_info, sha_events, sha_cursor_found)
    if run_info.get("verify_sha256"):
        acquisition_lines += ["注意：本次全窗口字节包含独立SHA-256诊断；迁移与读回耗时不包含SHA，不能把窗口总流量仅归为迁移/读回。"]
    pipeline, timings, unlinked = correlate_events(events, run_info)
    detected = next(iter(counts["transports"])) if len(counts["transports"]) == 1 else "unknown"
    transport = (
        transport
        or run_info.get("transport")
        or ("urma" if any(e["kind"] == "urma" for e in events) else detected)
    )
    lines = [
        "AgentENV migration report v2 (milliseconds)",
        f"run={run_dir.name} transport={transport}",
    ]
    lines.extend(["", *throughput_lines, ""])
    lines.extend(["", *acquisition_lines, ""])
    lines.extend([*size_lines, ""])
    lines.extend([*oss_lines, ""])
    lines.extend([*diagnostic_lines, ""])
    lines.extend([*sha_lines, ""])
    lines.extend([*read_completion_summary(run_info), ""])
    complete = [e for e in pipeline if e.get("stage") == "snapshot_p2p_complete_layers"]
    completion_line = (
        "源端完整层链补齐："
        f"S3下载 {sum(e.get('size_bytes', 0) for e in complete) / 1048576:.3f} MiB；"
        f"累计耗时 {sum(e['duration_ms'] for e in complete):.3f} ms。"
        "此项属于源端准备，不是目标端OSS流量或URMA传输耗时。"
    ) if complete else "源端完整层链补齐：未采集。"
    lines.extend([completion_line, ""])
    for field in (
        "status",
        "started_at",
        "finished_at",
        "image",
        "template_id",
        "concurrency",
        "source_runtime",
        "gateway",
        "target_node",
        "sandbox_resources",
        "workload",
        "target_cache_cleanup",
        "creation_batch_duration_ms",
        "migration_batch_duration_ms",
        "post_migration_read_batch_duration_ms",
        "migration_to_read_batch_duration_ms",
        "journal_scope",
        "ublk_log_path",
        "hosts",
        "errors",
    ):
        if field in run_info:
            lines.append(f"{field}={json.dumps(run_info[field], ensure_ascii=False)}")
    lines += [
        "",
        "NOTES: totals include sub-stages; concurrent durations must not be added.",
        "Wait times include executor scheduling. URMA samples are operations, not migrations.",
        "Shared layer keys can reference multiple snapshots; global statistics count each timing once.",
        "P2P/OSS fetch observations cover logged artifacts, not all lazy disk/memory reads.",
        "Per-range data-path timings require TRACE logging and are intentionally absent from normal benchmark runs.",
    ]

    def table(title: str, rows: list[dict]) -> None:
        lines.extend(["", title, "node stage source status n mean p50 p95 min max"])
        for row in rows:
            lines.append(
                "{node} {stage} {source} {status} {n} {mean:.3f} {p50:.3f} {p95:.3f} {min:.3f} {max:.3f}".format(
                    **row
                )
            )

    table("MIGRATION STAGES", stage_statistics(pipeline))
    lines += [
        "",
        "PER SANDBOX (multiple values are preserved for retries)",
        "Stage entries are node/stage/source/status=duration_ms; client_ms is the HTTP request duration.",
    ]
    results = {result["sandbox_id"]: result for result in run_info.get("migrations", [])}
    for sandbox_id in sorted(expected_sandbox_ids(run_info)):
        result = results.get(sandbox_id, {"response": "migration result not recorded"})
        related_ids = {
            e["migration_id"]
            for e in pipeline
            if e.get("sandbox_id") == sandbox_id and e.get("migration_id")
        }
        related_snapshots = {
            e["snapshot_id"]
            for e in pipeline
            if e.get("sandbox_id") == sandbox_id and e.get("snapshot_id")
        }
        for e in pipeline:
            if e.get("migration_id") in related_ids and e.get("snapshot_id"):
                related_snapshots.add(e["snapshot_id"])
        try:
            response = result.get("response", {})
            response = json.loads(response) if isinstance(response, str) else response
            if isinstance(response, dict) and response.get("snapshotID"):
                related_snapshots.add(response["snapshotID"])
        except ValueError:
            pass
        lines.append(
            f"sandbox={sandbox_id} snapshots={','.join(sorted(related_snapshots)) or '-'} migration_ids={','.join(sorted(related_ids)) or '-'} "
            f"HTTP={result.get('http_status', 'not-recorded')} ok={result.get('ok', False)} client_ms={result.get('duration_ms', '-')}"
        )
        related = [
            e
            for e in pipeline
            if e.get("sandbox_id") == sandbox_id
            or e.get("migration_id") in related_ids
            or e.get("snapshot_id") in related_snapshots
        ]
        lines.append(
            "  "
            + " ".join(
                f"{e['node']}/{e['stage']}/{e.get('source', '-')}/{e.get('status', '-')}={float(e['duration_ms']):.3f}"
                for e in related
            )
        )
        if not result.get("ok"):
            lines.append(f"  response={str(result.get('response', ''))[:700]}")
    if run_info.get("post_migration_reads"):
        lines += [
            "",
            "POST-MIGRATION BYTE READS",
            "sandbox kind bytes duration_ms throughput_mib_s checksum_matches",
        ]
        for result in sorted(
            run_info["post_migration_reads"], key=lambda item: item["sandbox_id"]
        ):
            for kind, artifact in sorted(result.get("artifacts", {}).items()):
                lines.append(
                    f"{result['sandbox_id']} {kind} {artifact['size_bytes']} "
                    f"{artifact['duration_ms']} {artifact.get('throughput_mib_s', '-')} "
                    f"{artifact['checksum_matches'] if artifact.get('checksum_matches') is not None else 'not_checked'}"
                )
    urma_rows = stage_statistics(timings)
    table("P2P STAGES", urma_rows)
    overlaybd_rows = overlaybd_read_statistics(events)
    lines += [
        "",
        "OVERLAYBD LAYER READS",
        "node read_path source status ranges bytes duration_ms throughput_mib_s",
    ]
    for row in overlaybd_rows:
        lines.append(
            "{node} {read_path} {source} {status} {ranges} {bytes} "
            "{duration_ms:.3f} {throughput_mib_s:.3f}".format(**row)
        )
    def event_ms(event):
        if event.get("timestamp_unix_ms"):
            return float(event["timestamp_unix_ms"])
        try:
            return dt.datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00")).timestamp() * 1000
        except (KeyError, ValueError):
            return None

    ready_times = defaultdict(list)
    for event in pipeline:
        stamp = event_ms(event)
        if event["stage"] == "restore_envd_wait" and stamp is not None:
            ready_times[event["node"]].append(stamp)
    phase_groups = defaultdict(lambda: [0, 0])
    for event in events:
        if event["kind"] != "overlaybd_read":
            continue
        stamp = event_ms(event)
        bounds = ready_times[event["node"]]
        phase = "unknown"
        if stamp is not None and bounds:
            start = stamp - float(event["duration_ms"])
            phase = ("before_first_envd" if stamp < min(bounds) else
                     "after_all_envd" if start >= max(bounds) else "mixed_or_crossing")
        key = (event["node"], phase, event.get("read_path", "unknown"), event.get("source", "unknown"))
        phase_groups[key][0] += 1
        phase_groups[key][1] += int(event["bytes"])
    lines += ["", "LAYER READS BY ENVD BOUNDARY (node-level; concurrent sandboxes may overlap)",
              "node phase read_path source ranges bytes"]
    for key, (count, size) in sorted(phase_groups.items()):
        lines.append(" ".join(key) + f" {count} {size}")
    fallback_groups: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for event in events:
        if event["kind"] == "overlaybd_fallback":
            fallback_groups[(event["node"], event.get("read_path", "unknown"))].append(event)
    lines += ["", "OVERLAYBD P2P FALLBACKS", "node read_path count requested_bytes"]
    for (node, read_path), samples in sorted(fallback_groups.items()):
        lines.append(
            f"{node} {read_path} {len(samples)} "
            f"{sum(int(event.get('bytes', 0)) for event in samples)}"
        )
    missing = sorted(
        expected_sandbox_ids(run_info)
        - {e.get("sandbox_id") for e in pipeline if e.get("stage") == "migration_total"}
    )
    lines += [
        "",
        "DIAGNOSTICS",
        f"input_lines={counts['lines']} migration_events={len(pipeline)} linked_urma_timings={len(timings)} unlinked_urma_timings={unlinked} overlaybd_reads={sum(row['ranges'] for row in overlaybd_rows)}",
        f"parse_errors={counts['parse_errors']} warning_lines={counts['warning_lines']} retained_warning_lines={len(warnings)}",
        f"missing_migration_total={','.join(missing) or 'none'}",
    ]
    for node, coverage in sorted(counts["nodes"].items()):
        node_pipeline = [event for event in pipeline if event["node"] == node]
        node_timings = [event for event in timings if event["node"] == node]
        lines.append(
            f"{node}: input_lines={coverage['lines']} byte_messages={coverage['byte_messages']} migration_events={len(node_pipeline)} linked_urma_timings={len(node_timings)}"
        )
        if node in ("node-a", "node-b") and not node_pipeline:
            lines.append(
                f"WARNING: {node} has no linked runtime stages; check journal unit, server version and RUST_LOG."
            )
    if transport == "urma" and not timings:
        lines.append(
            "WARNING: no linked URMA timings; check both server versions, INFO filters, and artifact mapping logs."
        )
    if not pipeline:
        lines.append("WARNING: no migration stage events; results are incomplete.")
    lines.extend(warnings)
    lines.append("raw_logs=" + ",".join(str(path.relative_to(run_dir)) for path in logs))
    # One portable file with cross-service phase events and aggregate layer reads.
    # Raw per-operation logs remain local; do not duplicate them in the export.
    combined = ["AgentENV cross-service migration timeline (milliseconds)",
                "Successful phase records are completion timestamps; missing phases are not zero.",
                "Layer counters include concurrent operations and possible repeated ranges."]
    for event in sorted(pipeline, key=lambda item: float(item.get("timestamp_unix_ms", 0))):
        combined.append(json.dumps({key: event[key] for key in (
            "timestamp_unix_ms", "node", "sandbox_id", "snapshot_id", "stage",
            "duration_ms", "source", "status", "size_bytes"
        ) if key in event}, ensure_ascii=False, separators=(",", ":")))
    combined += ["LAYER READ TOTALS (whole collection window, including post-migration reads)"]
    combined.extend(json.dumps(row, ensure_ascii=False, separators=(",", ":"))
                    for row in overlaybd_rows)
    combined += ["WARNINGS (bounded samples)", *warnings]
    (run_dir / "migration-timeline.log").write_text("\n".join(combined) + "\n", encoding="utf-8")
    lines.append("timeline=migration-timeline.log")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text("\n".join(lines) + "\n", encoding="utf-8")
    # Keep the existing machine-readable text report and add a readable entry point.
    summary = [f"# 迁移测试汇总：{run_dir.name}", "",
               f"传输后端：`{transport}`；状态：`{run_info.get('status', 'unknown')}`；"
               f"并发数：{run_info.get('concurrency', 'unknown')}。", "",
               f"创建来源：`{run_info.get('template_id') or run_info.get('image') or 'unknown'}`；"
               f"资源：`{json.dumps(run_info.get('sandbox_resources', {}), ensure_ascii=False)}`。", "",
               *acquisition_lines, "", *size_lines, "", *oss_lines, "", *diagnostic_lines, "", *sha_lines, "", completion_line, "", "## 阶段时延", "",
               "单位 ms；缺失阶段不补零。父子阶段及并行阶段不能直接相加。", "",
               "| 节点 | 阶段 | 来源 / 状态 | 样本数 | 平均 | P50 | P95 | 最小 | 最大 |",
               "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |"]
    labels = {
        "migration_total": "迁移接口总时间", "source_snapshot": "源端捕获并发布快照",
        "source_delete": "删除源沙箱", "target_restore": "目标端恢复总时间",
        "source_lookup": "查询源节点", "target_lookup": "查询目标节点",
        "source_metadata": "读取源沙箱信息", "assignment_update": "更新节点绑定",
        "snapshot_repository_publish": "S3/仓库发布",
        "snapshot_p2p_prepare": "P2P 提前准备（与仓库发布并行）",
        "snapshot_p2p_publish": "提交后 P2P 发布",
        "snapshot_p2p_complete_layers": "完整层链补齐（含源端S3下载）",
        "snapshot_record_load": "读取快照记录", "snapshot_runtime_resolve": "解析恢复信息",
        "snapshot_vm_state_fetch": "获取 VM state", "snapshot_manifest_fetch": "获取 manifest",
        "restore_prepare": "准备设备与网络", "restore_snapshot_load": "加载 Firecracker 快照",
        "restore_resume": "恢复执行", "restore_envd_wait": "等待 envd 就绪",
        "restore_ready_finalize": "就绪后收尾", "restore_launch_finalize": "启动收尾",
    }
    for row in stage_statistics(pipeline):
        name = labels.get(row['stage'], row['stage'])
        summary.append(
            f"| {row['node']} | {name} (`{row['stage']}`) | {row['source']} / {row['status']} | "
            f"{row['n']} | {row['mean']:.3f} | {row['p50']:.3f} | {row['p95']:.3f} | "
            f"{row['min']:.3f} | {row['max']:.3f} |"
        )
    summary += ["", *throughput_lines, "", "## 迁移后读取吞吐", "",
                "新运行采用dd实际读回字节数除以整次aenv exec/dd耗时，包含命令开销，不能当作网卡带宽。失败读取不计入吞吐；旧日志保留原读取口径。", "",
                "| 沙箱 | 数据类型 | MiB | 耗时 ms | 有效吞吐 MiB/s | 状态 |",
                "| --- | --- | ---: | ---: | ---: | --- |"]
    sizes, durations = [], []
    for read in run_info.get("post_migration_reads", []):
        for kind, artifact in read.get("artifacts", {}).items():
            ok = artifact.get("ok", False)
            rate = artifact.get("throughput_mib_s") if ok else None
            summary.append(
                f"| {read['sandbox_id']} | {kind} | {artifact['size_bytes'] / 1048576:.3f} | "
                f"{artifact['duration_ms']:.3f} | {rate if rate is not None else '—'} | "
                f"{'成功' if ok else '失败'} |"
            )
            if ok:
                sizes.append(artifact['size_bytes'])
                durations.append(artifact['duration_ms'])
    if durations and sum(durations) > 0:
        summary += ["", f"成功读取合计 {sum(sizes) / 1048576:.3f} MiB；"
                    f"合并字节 / 累计读取耗时：{sum(sizes) / 1048576 / (sum(durations) / 1000):.3f} MiB/s。"
                    "并发情况下此值不是整批墙钟吞吐。"]
    summary += ["", *read_completion_summary(run_info)]
    summary += ["", "## 已观测的 Layer 传输", "",
                "覆盖整个日志窗口；可能包含重复 range，不能视为唯一数据量。未采集到事件不代表没有传输。", "",
                "| 节点 | 读取路径 | 来源 | 状态 | range 数 | MiB | 累计操作耗时 ms | MiB/s（字节/累计耗时） |",
                "| --- | --- | --- | --- | ---: | ---: | ---: | ---: |"]
    for row in overlaybd_rows:
        summary.append(f"| {row['node']} | {row['read_path']} | {row['source']} | {row['status']} | "
                       f"{row['ranges']} | {row['bytes'] / 1048576:.3f} | {row['duration_ms']:.3f} | "
                       f"{row['throughput_mib_s']:.3f} |")
    summary += ["", "## 说明", "",
                "仅指定 --verify-sha256 时独立计算 SHA-256；新运行在源 guest 写完数据及可选哈希后 sync 并清理 page cache，清理失败会使准备失败。"
                "内存 workload 位于 tmpfs，清缓存不会删除该数据。未指定 --verify-sha256 时不验证内容哈希一致性。", "",
                "旧日志重新汇总时不会补做缓存清理，应以 run-info.json 中准备记录为准。", "",
                f"详细报告：`{output.name}`；时间线：`migration-timeline.log`；原始日志：`{log_dir.name}/`。"]
    markdown_output = run_dir / "summary.md"
    if markdown_output.resolve() != output.resolve():
        markdown_output.write_text("\n".join(summary) + "\n", encoding="utf-8")
    return output


def main() -> int:
    args = parse_args()
    if args.summarize:
        print(summarize_run(args.summarize.resolve(), args.output, args.transport))
        return 0
    if args.concurrency is None or not (args.image or args.template_id):
        if not sys.stdin.isatty():
            raise TestFailure(
                "--concurrency and either --image or --template-id are required without an interactive terminal"
            )
        if args.concurrency is None:
            args.concurrency = int(input("并发数: "))
        if not (args.image or args.template_id):
            args.image = input("完整镜像地址: ").strip()
    if args.concurrency < 1 or not (args.image or args.template_id):
        raise TestFailure("concurrency must be >= 1 and a source must not be empty")
    if args.memory_workload_mib < 0 or args.disk_workload_mib < 0:
        raise TestFailure("workload sizes must be >= 0")
    if args.verify_sha256 and not (args.memory_workload_mib or args.disk_workload_mib):
        raise TestFailure("--verify-sha256 requires a memory or disk workload")
    if args.sandbox_memory_mb < 1 or args.sandbox_disk_mb < 1:
        raise TestFailure("sandbox memory and disk sizes must be >= 1")
    if not args.template_id and args.memory_workload_mib >= args.sandbox_memory_mb:
        raise TestFailure("memory workload must be smaller than sandbox memory")
    api_key = os.environ.get("AENV_API_KEY", "")
    if not api_key:
        raise TestFailure("AENV_API_KEY is required in the environment")
    hosts = {
        "gateway": (args.gateway_ssh, args.gateway_unit),
        "node-a": (args.source_ssh, args.runtime_unit),
        "node-b": (args.target_ssh, args.runtime_unit),
    }
    for target, _ in hosts.values():
        if target != "local" and (
            not target or target.startswith("-") or any(c.isspace() for c in target)
        ):
            raise TestFailure(f"invalid SSH target: {target!r}; use USER@HOST, SSH alias, or local")
    run_dir = make_run_directory(args.output_root, args.concurrency)
    run_info_path = run_dir / "run-info.json"
    run_info: dict = {
        "status": "running",
        "started_at": utc_now(),
        "image": args.image,
        "template_id": args.template_id,
        "concurrency": args.concurrency,
        "source_runtime": args.source_runtime,
        "gateway": args.gateway,
        "target_node": args.target_node,
        "hosts": {label: {"ssh": target, "unit": unit} for label, (target, unit) in hosts.items()},
        "transport": args.transport,
        "sandbox_resources": {
            "cpu_count": 1,
            "memory_mb": args.sandbox_memory_mb,
            "disk_size_mb": args.sandbox_disk_mb,
            "timeout_seconds": 3600,
            "secure": False,
        },
        "workload": {
            "memory_mib": args.memory_workload_mib,
            "disk_mib": args.disk_workload_mib,
            "memory_path": WORKLOAD_PATHS["memory"],
            "disk_path": WORKLOAD_PATHS["disk"],
            "read_operation": "dd",
        },
        "creations": [],
        "workload_preparation": [],
        "migrations": [],
        "post_migration_reads": [],
        "verify_sha256": args.verify_sha256,
        "sha256_verification": [],
        "errors": [],
        "target_cache_cleanup": {
            "enabled": args.clear_target_cache,
            "status": "pending" if args.clear_target_cache else "skipped",
            "entries": [],
        },
        "journal_scope": "preparation",
        "ublk_log_path": args.ublk_log_path,
    }
    if args.template_id:
        run_info["sandbox_resources"] = {
            "inherited_from_template": args.template_id,
            "timeout_seconds": 3600, "secure": False,
        }
        print("[create] template mode: CPU/memory/disk inherited; --sandbox-memory-mb/--sandbox-disk-mb do not override template resources", flush=True)
    write_run_info(run_info_path, run_info)
    cursors: dict[str, str] = {}
    ublk_offsets: dict[str, int] = {}
    exit_code = 0
    try:
        for label, (target, unit) in hosts.items():
            ensure_service_active(target, unit, label)

        if args.clear_target_cache:
            print("[prepare] clearing target OverlayBD and Iroh caches", flush=True)
            try:
                entries = clear_target_caches(args.target_ssh, args.runtime_unit)
            except Exception:
                run_info["target_cache_cleanup"]["status"] = "failed"
                write_run_info(run_info_path, run_info)
                raise
            run_info["target_cache_cleanup"] = {
                "enabled": True,
                "status": "succeeded",
                "entries": entries,
            }
            write_run_info(run_info_path, run_info)
            for entry in entries:
                print(
                    f"[prepare] cleared {entry['kind']}: {entry['path']} "
                    f"({entry['removed_entries']} entries)",
                    flush=True,
                )

        for label, (target, unit) in hosts.items():
            cursors[label] = journal_cursor(target, unit, label)
        print("[prepare] waiting for target API and Scheduler readiness", flush=True)
        wait_for_target_ready(args.gateway, api_key, args.target_node)
        for label in ("node-a", "node-b"):
            target, _ = hosts[label]
            ublk_offsets[label] = remote_file_size(target, args.ublk_log_path, f"{label} ublk log")
        creation_started = time.monotonic()
        for index in range(args.concurrency):
            print(f"[create {index + 1}/{args.concurrency}] {args.template_id or args.image}", flush=True)
            creation = create_sandbox(
                args.source_runtime,
                api_key,
                args.image,
                args.sandbox_memory_mb,
                args.sandbox_disk_mb,
                **({"template_id": args.template_id} if args.template_id else {}),
            )
            creation["index"] = index + 1
            run_info["creations"].append(creation)
            write_run_info(run_info_path, run_info)
            if not creation["ok"]:
                raise TestFailure(f"sandbox creation failed: {creation}")
        run_info["creation_batch_duration_ms"] = round(
            (time.monotonic() - creation_started) * 1000, 3
        )
        sandbox_ids = [creation["sandbox_id"] for creation in run_info["creations"]]
        print("[prepare] waiting for Gateway/Scheduler bindings", flush=True)
        wait_for_gateway_bindings(args.gateway, api_key, sandbox_ids)
        if args.memory_workload_mib or args.disk_workload_mib:
            print(
                f"[prepare] writing memory={args.memory_workload_mib} MiB "
                f"disk={args.disk_workload_mib} MiB in {len(sandbox_ids)} sandboxes",
                flush=True,
            )
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as executor:
                futures = [
                    executor.submit(
                        prepare_workload,
                        args.aenv_binary,
                        args.gateway,
                        sandbox_id,
                        args.memory_workload_mib,
                        args.disk_workload_mib,
                        **({"verify_sha256": True} if args.verify_sha256 else {}),
                    )
                    for sandbox_id in sandbox_ids
                ]
                for future in concurrent.futures.as_completed(futures):
                    run_info["workload_preparation"].append(future.result())
                    write_run_info(run_info_path, run_info)
            run_info["workload_preparation"].sort(key=lambda result: result["sandbox_id"])
            failed = [result for result in run_info["workload_preparation"] if not result["ok"]]
            if failed:
                raise TestFailure(
                    f"workload preparation failed in {len(failed)} of {len(sandbox_ids)} sandboxes"
                )
            for workload in run_info["workload_preparation"]:
                check_workload_sizes(args.aenv_binary, args.gateway, workload)
            write_run_info(run_info_path, run_info)
        # Exclude image creation and its URMA traffic from migration statistics.
        for label, (target, unit) in hosts.items():
            cursors[label] = journal_cursor(target, unit, label)
        for label in ("node-a", "node-b"):
            target, _ = hosts[label]
            ublk_offsets[label] = remote_file_size(target, args.ublk_log_path, f"{label} ublk log")
        run_info["journal_scope"] = "migration, post-migration reads, plus 1s drain"
        if args.verify_sha256:
            run_info["journal_scope"] = "migration, timed dd, separate SHA-256 diagnostic, plus 1s drain"
        print(f"[migrate] submitting {len(sandbox_ids)} concurrent migrations", flush=True)
        migration_started = time.monotonic()
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as executor:
            futures = [
                executor.submit(
                    migrate_sandbox, args.gateway, api_key, args.target_node, sandbox_id
                )
                for sandbox_id in sandbox_ids
            ]
            for future in concurrent.futures.as_completed(futures):
                run_info["migrations"].append(future.result())
                write_run_info(run_info_path, run_info)
        run_info["migration_batch_duration_ms"] = round(
            (time.monotonic() - migration_started) * 1000, 3
        )
        run_info["migrations"].sort(key=lambda result: result["sandbox_id"])
        failed = [result for result in run_info["migrations"] if not result["ok"]]
        if failed:
            raise TestFailure(
                f"{len(failed)} of {len(sandbox_ids)} migrations failed; see per-sandbox results"
            )
        if run_info["workload_preparation"]:
            print("[verify] reading migrated bytes with dd to /dev/null and checking byte counts", flush=True)
            expected = {
                result["sandbox_id"]: result for result in run_info["workload_preparation"]
            }
            migration_starts = {
                result["sandbox_id"]: result.get("migration_started_monotonic_ns")
                for result in run_info["migrations"]
            }
            verify_started = time.monotonic()
            with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as executor:
                futures = [
                    executor.submit(
                        verify_workload,
                        args.aenv_binary,
                        args.gateway,
                        sandbox_id,
                        expected[sandbox_id],
                        migration_starts[sandbox_id],
                    )
                    for sandbox_id in sandbox_ids
                ]
                for future in concurrent.futures.as_completed(futures):
                    run_info["post_migration_reads"].append(future.result())
                    write_run_info(run_info_path, run_info)
            run_info["post_migration_reads"].sort(key=lambda result: result["sandbox_id"])
            reads_finished = time.monotonic()
            run_info["post_migration_read_batch_duration_ms"] = round(
                (reads_finished - verify_started) * 1000, 3
            )
            run_info["migration_to_read_batch_duration_ms"] = round(
                (reads_finished - migration_started) * 1000, 3
            )
            # Check after ALL reads finish: stat RPCs must not inflate even the
            # batch read timer or warm guest metadata before the measured dd.
            for workload in run_info["post_migration_reads"]:
                check_workload_sizes(args.aenv_binary, args.gateway, workload)
            write_run_info(run_info_path, run_info)
            failed = [result for result in run_info["post_migration_reads"] if not result["ok"]]
            if failed:
                raise TestFailure(
                    f"post-migration byte read failed in {len(failed)} of "
                    f"{len(sandbox_ids)} sandboxes"
                )
            if args.verify_sha256:
                # The migration and dd timers have BOTH stopped. Use B's own
                # journal cursor, not cross-host wall clocks, to delimit SHA traffic.
                run_info["sha256_target_cursor"] = journal_cursor(args.target_ssh, args.runtime_unit, "SHA-256 boundary")
                print("[sha256] checking target content outside migration/dd timers", flush=True)
                with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as executor:
                    futures = [executor.submit(hash_workload, args.aenv_binary, args.gateway,
                                               expected[sandbox_id], expected[sandbox_id]["sha256"])
                               for sandbox_id in sandbox_ids]
                    for future in concurrent.futures.as_completed(futures):
                        run_info["sha256_verification"].append(future.result())
                        write_run_info(run_info_path, run_info)
                if any(not result["ok"] for result in run_info["sha256_verification"]):
                    raise TestFailure("SHA-256 content comparison failed; see run-info.json")
        run_info["status"] = "succeeded"
    except KeyboardInterrupt:
        exit_code = 130
        run_info["status"] = "interrupted"
        run_info["errors"].append("interrupted by user")
    except (TestFailure, OSError, subprocess.SubprocessError) as error:
        exit_code = 1
        run_info["status"] = "failed"
        run_info["errors"].append(str(error))
        print(f"ERROR: {error}", file=sys.stderr)
    finally:
        time.sleep(1)
        with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
            jobs = {}
            for label, (target, unit) in hosts.items():
                destination = run_dir / "logs" / f"{label}.log"
                if label in cursors:
                    jobs[
                        executor.submit(collect_journal, target, unit, cursors[label], destination)
                    ] = label
                else:
                    destination.touch()
            for label in ("node-a", "node-b"):
                target, _ = hosts[label]
                destination = run_dir / "logs" / f"{label}-ublk.log"
                if label in ublk_offsets:
                    jobs[
                        executor.submit(
                            collect_file_since,
                            target,
                            args.ublk_log_path,
                            ublk_offsets[label],
                            destination,
                        )
                    ] = f"{label} ublk"
                else:
                    destination.touch()
            for future in concurrent.futures.as_completed(jobs):
                try:
                    error = future.result()
                except (OSError, subprocess.SubprocessError) as caught:
                    error = str(caught)
                if error:
                    run_info["errors"].append(f"failed to collect {jobs[future]} log: {error}")
                    if exit_code == 0:
                        exit_code = 1
                        run_info["status"] = "failed"
        run_info["finished_at"] = utc_now()
        write_run_info(run_info_path, run_info)
        report = summarize_run(run_dir, args.output, args.transport)
    print(f"REPORT: {report}", flush=True)
    print(f"Raw journals retained in: {run_dir / 'logs'}")
    if exit_code == 0:
        print(f"SUCCESS: all {args.concurrency} sandboxes migrated to {args.target_node}")
    return exit_code


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (TestFailure, OSError, ValueError) as error:
        print(f"ERROR: {error}", file=sys.stderr)
        raise SystemExit(2) from error
