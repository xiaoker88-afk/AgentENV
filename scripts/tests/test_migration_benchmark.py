#!/usr/bin/env python3
"""Offline fixtures for old/new migration logs and the unified benchmark entry point."""

import http.server
import importlib.util
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import threading
import unittest
from contextlib import ExitStack
from unittest import mock

SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "run-migration-test.py"
spec = importlib.util.spec_from_file_location("migration_benchmark", SCRIPT)
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)


def marker(stage="migration_total", sandbox="s1", snapshot="snap1", **fields):
    return "AENV_MIGRATION_STAGE " + json.dumps(
        {
            "schema": "agentenv.migration-stage.v1",
            "component": "gateway",
            "stage": stage,
            "sandbox_id": sandbox,
            "snapshot_id": snapshot,
            "migration_id": f"m-{sandbox}",
            "duration_ms": 123,
            "status": "ok",
            **fields,
        }
    )


def info():
    return {
        "concurrency": 1,
        "status": "succeeded",
        "transport": "urma",
        "migrations": [
            {
                "sandbox_id": "s1",
                "ok": True,
                "http_status": 200,
                "duration_ms": 124,
                "response": '{"snapshotID":"snap1"}',
            }
        ],
    }


class ReportTests(unittest.TestCase):
    def test_sha_window_uses_journal_cursor_without_double_counting(self):
        event = {"schema": "agentenv.p2p-acquire.v1", "backend": "urma", "key": "layer/test",
                 "status": "ok", "bytes": 1048576, "duration_ms": 1, "byte_basis": "read_completed"}
        path = self.log("node-b", *[json.dumps({"__CURSOR": cursor,
            "MESSAGE": "AENV_P2P_ACQUIRE " + json.dumps(event)}) for cursor in ("before", "boundary", "sha")])
        all_events, _, _ = bench.read_events([path])
        phase, _, counts = bench.read_events([path], after_cursor="boundary")
        self.assertEqual(len(all_events), 3)
        self.assertEqual(len(phase), 1)
        self.assertTrue(counts["cursor_found"])
        self.assertFalse(bench.read_events([path], after_cursor="missing")[2]["cursor_found"])
        self.assertIn("1.000 MiB", "\n".join(bench.sha256_summary({"verify_sha256": True}, phase, True)))

    def test_layer_diagnostics_link_reused_layers_and_separate_cache_probes(self):
        digest = "sha256:" + "a" * 64
        key = "overlaybd-layer/v1/" + digest
        def diagnostic(kind, **fields):
            return "AENV_LAYER_DIAGNOSTIC " + json.dumps({
                "schema": "agentenv.layer-read-diagnostic.v1", "kind": kind, **fields
            })
        paths = [self.log("gateway", marker()), self.log("node-a", diagnostic(
            "reference", snapshot_id="snap1", key=key, digest=digest,
            layer_bytes=104857600, role="memory",
        )), self.log("node-b-ublk",
            diagnostic("open", digest=digest, route="local_file"),
            diagnostic("cache_binding", cache_id="cache1", cache_dir="/memory", digest=digest),
            diagnostic("cache_probe", cache_id="cache1", cache_dir="/memory", bytes=1048576, fully_cached_before=True),
            diagnostic("cache_probe", cache_id="cache1", cache_dir="/memory", bytes=2097152, fully_cached_before=False),
            diagnostic("image_probe", path="/snapshot/memory/image.json", bytes=104857600),
        ), self.log("node-b", "AENV_P2P_ACQUIRE " + json.dumps({
            "schema": "agentenv.p2p-acquire.v1", "backend": "urma", "key": key,
            "status": "ok", "bytes": 2097152, "duration_ms": 1, "byte_basis": "read_completed",
        }))]
        events, _, counts = bench.read_events(paths)
        self.assertEqual(counts["parse_errors"], 0)
        text = "\n".join(bench.layer_diagnostic_summary(events))
        self.assertIn("| memory | 100.000 | 2.000 | 1 | 0 | 1.000 | 2.000 |", text)
        self.assertIn("| /snapshot/memory/image.json | 1 | 100.000 |", text)
        self.assertEqual(bench.acquisition_statistics(events, info())[0]["category"], "Layer")
        self.assertIn("未采集", "\n".join(bench.layer_diagnostic_summary([])))

    def test_complete_layers_download_is_separate_from_target_oss(self):
        self.log("gateway", marker())
        self.log("node-a", marker(
            stage="snapshot_p2p_complete_layers", size_bytes=1048576,
            source="oss", duration_ms=25,
        ))
        (self.root / "run-info.json").write_text(json.dumps(info()))
        bench.summarize_run(self.root)
        for name in ("migration-summary.log", "summary.md"):
            text = (self.root / name).read_text()
            self.assertIn("S3下载 1.000 MiB", text)
            self.assertIn("累计耗时 25.000 ms", text)

    def test_oss_layer_reads_are_counted_only_on_target(self):
        record = "AENV_OSS_LAYER_READ " + json.dumps({
            "schema": "agentenv.oss-layer-read.v1", "bytes": 1048576,
            "duration_ms": 2.5, "status": "ok"
        })
        paths = [self.log("node-a-ublk", record), self.log("node-b-ublk", record)]
        events, _, counts = bench.read_events(paths)
        self.assertEqual(counts["parse_errors"], 0)
        text = "\n".join(bench.oss_layer_summary(events))
        self.assertIn("| 1 | 0 | 1.000 | 2.500 |", text)

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = pathlib.Path(self.temp.name)
        (self.root / "logs").mkdir()
        (self.root / "run-info.json").write_text(json.dumps(info()))

    def log(self, name, *lines):
        path = self.root / "logs" / f"{name}.log"
        path.write_text("\n".join(lines) + "\n")
        return path

    def test_plain_ansi_span_and_journal_json(self):
        key = "snapshot/v1/artifacts/snap1/vm_state.bin"
        plain = f'\x1b[32mINFO\x1b[0m urma_stream{{key={key}}}: urma stage timing stage="read_window" status="ok" duration_ms=62.125'
        structured = json.dumps({"MESSAGE": plain, "__REALTIME_TIMESTAMP": "1793008189000123"})
        read = f"urma_stream{{key={key}}}: urma read range timing remote_va=4096 offset=0 bytes=512 connect_ms=1 import_ms=2 post_ms=3 completion_wait_ms=50 reads_ms=53 read_count=1"
        events, _, counts = bench.read_events([self.log("node-b", plain, structured, read)])
        self.assertEqual(counts["parse_errors"], 0)
        self.assertEqual(len(events), 7)
        self.assertTrue(all(event["key"] == key for event in events))
        self.assertEqual(events[0]["duration_ms"], 62.125)
        self.assertEqual(
            next(e for e in events if e["stage"] == "read_completion_wait")["duration_ms"], 50
        )

    def test_nested_tracing_json_and_bunyan(self):
        key = "snapshot/v1/artifacts/snap1/firecracker-manifest.json"
        traced = {
            "fields": {
                "message": "urma stage timing",
                "stage": "fetch_bytes_total",
                "duration_ms": 60.5,
                "status": "ok",
            },
            "spans": [{"name": "urma_stream", "key": key}],
        }
        bunyan = {
            "msg": "urma stage timing",
            "key": key,
            "stage": "catalog_response_wait",
            "duration_ms": 59,
            "status": "ok",
        }
        gateway = {"MESSAGE": json.dumps({"fields": {"message": marker()}})}
        events, _, counts = bench.read_events(
            [
                self.log("nodeb", json.dumps(traced), json.dumps({"MESSAGE": json.dumps(bunyan)})),
                self.log("gateway", json.dumps(gateway)),
            ]
        )
        self.assertEqual(counts["parse_errors"], 0)
        self.assertEqual(len(events), 3)
        self.assertEqual(events[0]["node"], "node-b")
        self.assertEqual(events[1]["key"], key)
        self.assertEqual(events[2]["stage"], "migration_total")

    def test_journal_byte_arrays_decode_runtime_timings_and_warning_levels(self):
        key = "snapshot/v1/artifacts/snap1/vm_state.bin"
        runtime = "\x1b[32mINFO\x1b[0m " + marker(
            stage="snapshot_repository_publish", component="runtime"
        )
        timing = f'\x1b[32mINFO\x1b[0m urma stage timing key={key} stage="publish_total" status="ok" duration_ms=12.5'
        warning = json.dumps(
            {
                "level": "warn",
                "msg": "migrate: create on target failed",
                "error": "context deadline exceeded",
                "sandbox_id": "s1",
            }
        )
        path = self.log(
            "node-a",
            *(
                json.dumps(
                    {"MESSAGE": list(message.encode()), "__REALTIME_TIMESTAMP": "1793175217000000"}
                )
                for message in (runtime, timing, warning)
            ),
        )
        events, warnings, counts = bench.read_events([path])
        self.assertEqual(counts["parse_errors"], 0)
        self.assertEqual(len(events), 2)
        self.assertEqual(events[0]["stage"], "snapshot_repository_publish")
        self.assertEqual(events[1]["duration_ms"], 12.5)
        self.assertEqual(events[1]["key"], key)
        self.assertEqual(counts["warning_lines"], 1)
        self.assertIn("context deadline exceeded", warnings[0])

    def test_lowercase_gateway_warning_is_not_dropped(self):
        path = self.log(
            "gateway",
            json.dumps(
                {
                    "MESSAGE": json.dumps(
                        {
                            "level": "warn",
                            "msg": "migrate: create on target failed",
                            "error": "deadline exceeded",
                        }
                    )
                }
            ),
        )
        _, warnings, counts = bench.read_events([path])
        self.assertEqual(counts["warning_lines"], 1)
        self.assertIn("deadline exceeded", warnings[0])

    def test_shared_keys_not_double_counted_and_unrelated_events_excluded(self):
        run = info()
        run["migrations"].append({"sandbox_id": "s2", "response": '{"snapshotID":"snap2"}'})
        path = self.log(
            "node-a",
            marker(),
            marker(sandbox="s2", snapshot="snap2"),
            marker(sandbox="other", snapshot="unrelated"),
            "snapshot P2P artifact publication started snapshot_id=snap1 key=sha256/shared",
            "snapshot P2P artifact publication started snapshot_id=snap2 key=sha256/shared",
            'urma stage timing key=sha256/shared stage="publish_total" duration_ms=1800 status="ok"',
            'urma stage timing key=snapshot/v1/artifacts/unrelated/vm_state.bin stage="fetch_file_total" duration_ms=999 status="ok"',
        )
        events, _, _ = bench.read_events([path])
        pipeline, timings, unlinked = bench.correlate_events(events, run)
        self.assertEqual(len(pipeline), 2)
        self.assertEqual(unlinked, 1)
        self.assertEqual(timings[0]["snapshot_ids"], ["snap1", "snap2"])
        self.assertEqual(bench.stage_statistics(timings)[0]["n"], 1)

    def test_remote_va_fallback_does_not_guess_ambiguous_key(self):
        events, _, _ = bench.read_events(
            [
                self.log(
                    "node-b",
                    marker(),
                    "urma read window started key=snapshot/v1/artifacts/snap1/vm_state.bin remote_va=100",
                    "urma read range timing remote_va=100 connect_ms=0 import_ms=1 post_ms=2 completion_wait_ms=3 reads_ms=5",
                )
            ]
        )
        _, timings, _ = bench.correlate_events(events, info())
        self.assertEqual(len(timings), 5)
        events.append({"kind": "window", "node": "node-b", "key": "other", "remote_va": 100})
        _, timings, unlinked = bench.correlate_events(events, info())
        self.assertEqual(len(timings), 0)
        self.assertEqual(unlinked, 5)

    def test_corrupt_and_nonfinite_events_are_reported(self):
        path = self.log(
            "node-a",
            "AENV_MIGRATION_STAGE {broken",
            'urma stage timing key=k stage="publish_total" duration_ms=nan',
            marker(duration_ms=-1),
            "WARN: retry happened",
        )
        events, warnings, counts = bench.read_events([path])
        self.assertEqual(events, [])
        self.assertEqual(counts["parse_errors"], 3)
        self.assertEqual(counts["warning_lines"], 1)
        self.assertEqual(len(warnings), 4)

    def test_compact_report_keeps_failures_and_slowest_only(self):
        self.log("gateway", marker(), marker(stage="target_restore", duration_ms=70))
        lines = ["DEBUG irrelevant image work " + "x" * 100] * 1000
        lines += [
            f'urma stage timing key=snapshot/v1/artifacts/snap1/vm_state.bin stage="read_window" duration_ms={n} status="ok"'
            for n in range(100)
        ]
        lines += [
            'urma stage timing key=snapshot/v1/artifacts/snap1/vm_state.bin stage="read_window" duration_ms=4 status="error_or_cancelled"',
            "WARN catalog retry",
        ]
        raw = self.log("node-b", *lines)
        output = bench.summarize_run(self.root)
        text = output.read_text()
        self.assertIn("node-b read_window - ok 100 49.500 49.500 94.000 0.000 99.000", text)
        self.assertIn("error_or_cancelled", text)
        self.assertIn("WARN catalog retry", text)
        self.assertNotIn("DEBUG irrelevant", text)
        self.assertLess(output.stat().st_size, raw.stat().st_size // 10)
        self.assertNotIn('"stage":"read_window"', text)
        timeline = (self.root / "migration-timeline.log").read_text()
        self.assertIn('"stage":"target_restore"', timeline)
        self.assertIn("WARN catalog retry", timeline)

    def test_p2p_timings_merge_paths_and_parse_iroh(self):
        rows = bench.stage_statistics([
            {"kind": "urma", "node": "node-a", "stage": "publish_total",
             "source": path, "status": "ok", "duration_ms": duration}
            for path, duration in (("/tmp/a", 10), ("/tmp/b", 20))
        ])
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["n"], 2)
        self.log("gateway", marker())
        self.log("node-b", 'iroh stage timing key=snapshot/v1/artifacts/snap1/vm_state.bin stage="iroh_range_download" duration_ms=3 status="ok"')
        text = bench.summarize_run(self.root).read_text()
        self.assertIn("iroh_range_download", text)

    def test_created_sandbox_without_result_is_visible(self):
        run = info()
        run["creations"] = [{"sandbox_id": "never-migrated"}]
        (self.root / "run-info.json").write_text(json.dumps(run))
        self.log("gateway", marker())
        text = bench.summarize_run(self.root).read_text()
        self.assertIn("sandbox=never-migrated", text)
        self.assertIn("HTTP=not-recorded", text)
        self.assertIn("missing_migration_total=never-migrated", text)

    def test_overlaybd_daemon_reads_are_summarized_by_path_and_source(self):
        self.log("gateway", marker())
        self.log(
            "node-b-ublk",
            'INFO overlaybd layer range read digest="sha256:abc" offset=0 bytes=262144 duration_ms=2.5 source="p2p" read_path="background_download"',
            'INFO overlaybd P2P layer range failed; falling back to OSS digest="sha256:def" offset=0 bytes=65536 read_path="on_demand" error="not found"',
            'INFO overlaybd layer range read digest="sha256:def" offset=0 bytes=65536 duration_ms=4 source="oss" read_path="on_demand" status="ok"',
        )

        text = bench.summarize_run(self.root).read_text()

        self.assertIn("OVERLAYBD LAYER READS", text)
        self.assertIn("node-b background_download p2p ok 1 262144 2.500 100.000", text)
        self.assertIn("node-b on_demand oss ok 1 65536 4.000 15.625", text)
        self.assertIn("node-b on_demand 1 65536", text)
        self.assertIn("overlaybd_reads=2", text)

    def test_layer_reads_split_at_envd_boundary(self):
        self.log("gateway", marker())
        self.log("node-b", marker(stage="restore_envd_wait", timestamp_unix_ms=2000))
        self.log("node-b-ublk",
            '1970-01-01T00:00:01Z INFO overlaybd layer range read bytes=100 duration_ms=2 source="p2p" read_path="on_demand"',
            '1970-01-01T00:00:03Z INFO overlaybd layer range read bytes=200 duration_ms=2 source="p2p" read_path="background_download"')
        text = bench.summarize_run(self.root).read_text()
        self.assertIn("node-b before_first_envd on_demand p2p 1 100", text)
        self.assertIn("node-b after_all_envd background_download p2p 1 200", text)

    def test_collection_streams_full_journal_and_reports_command_failure(self):
        path = self.root / "logs" / "node-b.log"

        def run(command, **kwargs):
            self.assertIn("BatchMode=yes", command)
            self.assertIn("--all", command[-1])
            self.assertIn("--after-cursor", command[-1])
            self.assertEqual(command[-2], "root@b")
            kwargs["stdout"].write('{"MESSAGE":"some log"}\n')
            return subprocess.CompletedProcess(command, 1, stderr="journal error")

        with mock.patch.object(bench.subprocess, "run", side_effect=run):
            self.assertEqual(
                bench.collect_journal("root@b", "agentenv", "cursor", path), "journal error"
            )
        self.assertIn("some log", path.read_text())

    def test_collect_file_since_streams_only_new_bytes(self):
        path = self.root / "logs" / "node-b-ublk.log"
        completed = [
            subprocess.CompletedProcess(["stat"], 0, stdout="20\n", stderr=""),
            subprocess.CompletedProcess(["tail"], 0, stdout="", stderr=""),
        ]

        def run(command, **kwargs):
            result = completed.pop(0)
            if kwargs.get("stdout") is not None:
                kwargs["stdout"].write("new daemon log\n")
            return result

        with mock.patch.object(bench.subprocess, "run", side_effect=run):
            self.assertIsNone(bench.collect_file_since("root@b", "/tmp/ublk.log", 10, path))
        self.assertEqual(path.read_text(), "new daemon log\n")

    def test_legacy_script_invocation_and_offline_mode(self):
        self.log("gateway", marker())
        for script, args in (
            (SCRIPT, ["--summarize", str(self.root)]),
            (SCRIPT.with_name("summarize-migration-run.py"), [str(self.root)]),
        ):
            result = subprocess.run(
                [sys.executable, str(script), *args],
                capture_output=True,
                text=True,
                env={key: value for key, value in os.environ.items() if key != "AENV_API_KEY"},
            )
            self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("migration_total", (self.root / "migration-summary.log").read_text())
        readable = (self.root / "summary.md").read_text()
        self.assertIn("迁移接口总时间", readable)
        self.assertIn("| 节点 | 阶段 |", readable)
        self.assertIn("不能当作网卡带宽", readable)


class HttpTests(unittest.TestCase):
    def test_api_requests_bypass_environment_proxy_and_preserve_http_errors(self):
        received = []
        proxy_requests = []

        class API(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                received.append((self.command, self.path, self.headers.get("X-API-Key"), body))
                self.send_response(503 if self.path == "/fail" else 200)
                self.end_headers()
                self.wfile.write(b'{"message":"API response"}')

            do_POST = do_GET
            do_DELETE = do_GET

            def log_message(self, *args):
                pass

        class Proxy(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                proxy_requests.append(self.path)
                self.send_response(504)
                self.end_headers()
                self.wfile.write(b"proxy error page")

            do_POST = do_GET
            do_DELETE = do_GET

            def log_message(self, *args):
                pass

        servers = [
            http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler) for handler in (API, Proxy)
        ]
        threads = [
            threading.Thread(
                target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
            )
            for server in servers
        ]
        for thread in threads:
            thread.start()
        try:
            api_url, proxy_url = [f"http://127.0.0.1:{server.server_port}" for server in servers]
            overrides = {
                name: proxy_url
                for name in (
                    "http_proxy",
                    "https_proxy",
                    "all_proxy",
                    "HTTP_PROXY",
                    "HTTPS_PROXY",
                    "ALL_PROXY",
                )
            }
            overrides.update({"no_proxy": "", "NO_PROXY": "", "noproxy": "*"})
            with mock.patch.dict(os.environ, overrides):
                for method in ("GET", "POST", "DELETE"):
                    result = bench.http_request(
                        method,
                        api_url + "/sandboxes",
                        "test-key",
                        body={"image": "example:v1"} if method == "POST" else None,
                        timeout=2,
                    )
                    self.assertTrue(result["ok"], result)
                failed = bench.http_request("GET", api_url + "/fail", "test-key", timeout=2)
            self.assertEqual(proxy_requests, [])
            self.assertEqual([request[0] for request in received], ["GET", "POST", "DELETE", "GET"])
            self.assertTrue(all(request[2] == "test-key" for request in received))
            self.assertEqual(json.loads(received[1][3]), {"image": "example:v1"})
            self.assertFalse(failed["ok"])
            self.assertEqual(failed["http_status"], 503)
            self.assertIn("API response", failed["response"])
        finally:
            for server, thread in zip(servers, threads):
                server.shutdown()
                thread.join(timeout=2)
                server.server_close()


class RunnerTests(unittest.TestCase):
    def test_sha_content_match_mismatch_and_source_hash_before_cache_cleanup(self):
        commands = []
        def execute(_binary, _gateway, _sandbox, command, **_kwargs):
            commands.append(command)
            return {"ok": True, "stdout": "a" * 64 + "  file\n" if command.startswith("sha256sum") else "",
                    "stderr": "", "duration_ms": 5000}
        with mock.patch.object(bench, "sandbox_exec", side_effect=execute):
            prepared = bench.prepare_workload("aenv", "gateway", "s1", 1, 0, verify_sha256=True)
            matched = bench.hash_workload("aenv", "gateway", prepared, prepared["sha256"])
        self.assertTrue(matched["ok"])
        self.assertTrue(matched["artifacts"]["memory"]["matches"])
        self.assertTrue(commands[1].startswith("sha256sum"))
        self.assertIn("drop_caches", commands[2])
        for output in ("b" * 64 + "  file\n", "invalid"):
            with mock.patch.object(bench, "sandbox_exec", return_value={
                "ok": True, "stdout": output, "stderr": "", "duration_ms": 1
            }):
                self.assertFalse(bench.hash_workload("aenv", "gateway", prepared, prepared["sha256"])["ok"])

    def test_sha_runs_after_migration_and_all_read_timers_stop(self):
        with tempfile.TemporaryDirectory() as root:
            with mock.patch.object(sys, "argv", [str(SCRIPT), "--concurrency", "1", "--image", "img",
                "--memory-workload-mib", "1", "--verify-sha256", "--no-clear-target-cache", "--output-root", root]):
                args = bench.parse_args()
            workload = {"sandbox_id": "s1", "ok": True, "artifacts": {"memory": {
                "path": "/dev/shm/test", "size_bytes": 1048576, "duration_ms": 7,
                "throughput_mib_s": 1, "checksum_matches": None, "ok": True}},
                "sha256": {"ok": True, "artifacts": {"memory": {"sha256": "a" * 64, "duration_ms": 5000}}}}
            def target_sha(*_):
                current = json.loads(next(pathlib.Path(root).glob("*/run-info.json")).read_text())
                self.assertEqual(current["migration_batch_duration_ms"], 2000)
                self.assertEqual(current["post_migration_read_batch_duration_ms"], 3000)
                self.assertEqual(current["migration_to_read_batch_duration_ms"], 13000)
                return {"sandbox_id": "s1", "ok": True, "artifacts": {"memory": {
                    "matches": True, "duration_ms": 99000}}}
            def collect(*arguments):
                arguments[-1].touch()
            patches = {
                "parse_args": lambda: args, "ensure_service_active": lambda *_: None,
                "wait_for_target_ready": lambda *_: None, "wait_for_gateway_bindings": lambda *_: None,
                "journal_cursor": lambda *_: "cursor", "remote_file_size": lambda *_: 0,
                "create_sandbox": lambda *_: {"ok": True, "sandbox_id": "s1"},
                "prepare_workload": lambda *_, **__: workload, "check_workload_sizes": lambda *_: None,
                "verify_workload": lambda *_: workload, "hash_workload": target_sha,
                "migrate_sandbox": lambda *_: {"ok": True, "sandbox_id": "s1", "http_status": 200, "duration_ms": 2000},
                "collect_journal": collect, "collect_file_since": collect,
            }
            with ExitStack() as stack:
                for name, replacement in patches.items():
                    stack.enter_context(mock.patch.object(bench, name, side_effect=replacement))
                stack.enter_context(mock.patch.dict(os.environ, {"AENV_API_KEY": "key"}))
                stack.enter_context(mock.patch.object(bench.time, "sleep"))
                stack.enter_context(mock.patch.object(bench.time, "monotonic", side_effect=[0, 1, 10, 12, 20, 23]))
                self.assertEqual(bench.main(), 0)

    def test_running_config_argument_overrides_stale_environment(self):
        results = [subprocess.CompletedProcess([], 0, 'AENV_CONFIG_PATH=/old.toml', ''),
                   subprocess.CompletedProcess([], 0, '123\n', ''),
                   subprocess.CompletedProcess([], 0, 'server\0--config\0/etc/actual.toml\0', '')]
        with mock.patch.object(bench, "run_command", side_effect=results):
            self.assertEqual(bench.service_environment("root@b", "agentenv")["AENV_CONFIG_PATH"],
                             "/etc/actual.toml")

    def test_ready_scheduler_still_waits_for_runtime_api(self):
        ready = {"ok": True, "response": '[{"id":"node-b","status":"ready"}]'}
        refused = {"ok": False, "http_status": 502, "response": "connection refused"}
        with mock.patch.object(bench, "http_request", side_effect=[ready, refused, ready, {"ok": True}]) as request, \
                mock.patch.object(bench.time, "sleep"):
            bench.wait_for_target_ready("http://gateway", "key", "node-b")
        self.assertEqual(request.call_count, 4)

    def test_target_readiness_timeout_is_explicit(self):
        with self.assertRaisesRegex(bench.TestFailure, "API/Scheduler not ready"):
            bench.wait_for_target_ready("http://gateway", "key", "node-b", timeout=0)

    def test_template_create_uses_warm_endpoint_and_inherited_resources(self):
        response = {"ok": True, "response": '{"sandboxID":"s1","templateID":"tpl1"}'}
        with mock.patch.object(bench, "http_request", return_value=response) as request:
            result = bench.create_sandbox("http://node-a", "secret", None, template_id="tpl1")
        self.assertTrue(result["ok"])
        self.assertEqual(request.call_args.args[:2], ("POST", "http://node-a/sandboxes"))
        body = request.call_args.kwargs["body"]
        self.assertEqual(body["templateID"], "tpl1")
        self.assertNotIn("memoryMB", body)
        self.assertNotIn("sandboxID", body)

    def test_image_and_template_are_mutually_exclusive(self):
        with mock.patch.object(sys, "argv", ["runner", "--image", "alpine", "--template-id", "tpl1"]):
            with self.assertRaises(SystemExit):
                bench.parse_args()

    def test_workload_is_read_with_dd_without_checksum(self):
        outputs = {
            "/dev/shm/aenv-migration-memory.bin": "a" * 64,
            "/opt/agentenv-test/aenv-migration-disk.bin": "b" * 64,
        }

        def execute(_binary, _gateway, _sandbox, command, **_kwargs):
            self.assertNotIn("sha256", command)
            if "drop_caches" in command:
                self.assertEqual(command, "set -eu; sync; echo 3 > /proc/sys/vm/drop_caches")
                return {"ok": True, "exit_code": 0, "duration_ms": 1, "stdout": "", "stderr": ""}
            path = next(path for path in outputs if path in command)
            reading = command.startswith("LC_ALL=C dd")
            if reading:
                self.assertEqual(command, f"LC_ALL=C dd if={path} of=/dev/null bs=1048576")
            size = (4 if path.startswith("/dev/shm") else 8) * 1048576
            return {
                "ok": True,
                "exit_code": 0,
                "duration_ms": 20,
                "stdout": f"{outputs[path]}  {path}\n" if "dd if=" in command else "",
                "stderr": f"{size} bytes copied, 0.02 s\n" if reading else "",
            }

        with mock.patch.object(bench, "sandbox_exec", side_effect=execute):
            prepared = bench.prepare_workload("aenv", "http://gateway", "s1", 4, 8)
            verified = bench.verify_workload("aenv", "http://gateway", "s1", prepared)
        self.assertTrue(prepared["ok"])
        self.assertTrue(prepared["guest_cache_cleanup"]["ok"])
        self.assertNotIn("sha256", prepared["artifacts"]["disk"])
        self.assertTrue(verified["ok"])
        self.assertEqual(prepared["artifacts"]["memory"]["size_bytes"], 4 * 1024 * 1024)
        self.assertEqual(verified["artifacts"]["disk"]["throughput_mib_s"], 400.0)
        self.assertIsNone(verified["artifacts"]["memory"]["checksum_matches"])
        self.assertEqual(verified["artifacts"]["disk"]["read_operation"], "dd")
        self.assertEqual(verified["artifacts"]["disk"]["actual_read_bytes"], 8 * 1048576)
        self.assertTrue(verified["artifacts"]["disk"]["read_bytes_match"])

    def test_dd_read_rejects_missing_short_long_or_failed_reads(self):
        expected = {"artifacts": {"memory": {"path": "/dev/shm/test", "size_bytes": 104857600}}}
        for stderr, ok in (("", True), ("4096 bytes copied\n", True),
                           ("104857601 bytes copied\n", True),
                           ("104857600 bytes copied\n", False)):
            with self.subTest(stderr=stderr, ok=ok), mock.patch.object(bench, "sandbox_exec", return_value={
                "ok": ok, "stderr": stderr, "stdout": "", "duration_ms": 80,
            }):
                result = bench.verify_workload("aenv", "gateway", "s1", expected, 1)
            self.assertFalse(result["ok"])
            artifact = result["artifacts"]["memory"]
            self.assertIsNone(artifact["throughput_mib_s"])
            self.assertIsNone(artifact["migration_to_read_complete_ms"])

    def test_dd_byte_formats_and_continuous_migration_timer(self):
        expected = {"artifacts": {"memory": {"path": "/dev/shm/test", "size_bytes": 104857600}}}
        for stderr in ("100+0 records in\n100+0 records out\n104857600 bytes (105 MB, 100 MiB) copied, 1 s\n",
                       "104857600 bytes (100.0MB) copied, 1.0 seconds\n"):
            with mock.patch.object(bench, "sandbox_exec", return_value={
                "ok": True, "stderr": stderr, "stdout": "", "duration_ms": 100,
            }), mock.patch.object(bench.time, "monotonic_ns", return_value=3_500_000_000):
                result = bench.verify_workload("aenv", "gateway", "s1", expected, 1_000_000_000)
            self.assertTrue(result["ok"])
            self.assertEqual(result["artifacts"]["memory"]["migration_to_read_complete_ms"], 2500)
            self.assertEqual(result["artifacts"]["memory"]["actual_read_bytes"], 104857600)
            report = "\n".join(bench.read_completion_summary({"post_migration_reads": [result]}))
            self.assertIn("104857600 | 104857600 | 通过 | 2500", report)

    def test_migration_start_timestamp_precedes_http_request(self):
        def request(*_args, **_kwargs):
            clock.assert_called_once()
            return {"ok": True}
        with mock.patch.object(bench.time, "monotonic_ns", return_value=123) as clock, \
             mock.patch.object(bench, "http_request", side_effect=request):
            result = bench.migrate_sandbox("gateway", "key", "node-b", "s1")
        self.assertEqual(result["migration_started_monotonic_ns"], 123)

    def test_real_dd_reports_partial_final_block_and_detects_wrong_expected_size(self):
        with tempfile.TemporaryDirectory() as root:
            path = pathlib.Path(root) / "memory ' sample.bin"
            size = 1048576 + 37
            path.write_bytes(b"x" * size)
            expected = {"artifacts": {"memory": {"path": str(path), "size_bytes": size}}}
            def execute(_binary, _gateway, _sandbox, command):
                result = subprocess.run(["sh", "-c", command], capture_output=True, text=True, timeout=10)
                return {"ok": result.returncode == 0, "exit_code": result.returncode,
                        "stdout": result.stdout, "stderr": result.stderr, "duration_ms": 1}
            with mock.patch.object(bench, "sandbox_exec", side_effect=execute):
                result = bench.verify_workload("aenv", "gateway", "s1", expected)
                self.assertTrue(result["ok"], result)
                self.assertEqual(result["artifacts"]["memory"]["actual_read_bytes"], size)
                expected["artifacts"]["memory"]["size_bytes"] += 1
                self.assertFalse(bench.verify_workload("aenv", "gateway", "s1", expected)["ok"])

    def test_workload_size_check_records_actual_size_and_rejects_mismatch(self):
        workload = {"sandbox_id": "s1", "ok": True, "artifacts": {
            "memory": {"path": "/dev/shm/workload", "size_bytes": 104857600}
        }}
        with mock.patch.object(bench, "sandbox_exec", return_value={
            "ok": True, "stdout": "104857600\n", "stderr": ""
        }) as execute:
            bench.check_workload_sizes("aenv", "http://gateway", workload)
        self.assertEqual(execute.call_args.args[3], "stat -c %s /dev/shm/workload")
        self.assertTrue(workload["artifacts"]["memory"]["size_matches"])
        self.assertEqual(workload["artifacts"]["memory"]["actual_size_bytes"], 104857600)
        for output in ("0\n", "invalid", ""):
            with mock.patch.object(bench, "sandbox_exec", return_value={
                "ok": True, "stdout": output, "stderr": ""
            }), self.assertRaisesRegex(bench.TestFailure, "workload size mismatch"):
                bench.check_workload_sizes("aenv", "http://gateway", workload)
        self.assertFalse(workload["ok"])

    def test_size_summary_distinguishes_pass_failure_and_missing(self):
        info = {"workload_preparation": [{"sandbox_id": "s1", "artifacts": {
            "memory": {"size_bytes": 100, "actual_size_bytes": 100, "size_matches": True}
        }}], "post_migration_reads": [{"sandbox_id": "s1", "artifacts": {
            "memory": {"size_bytes": 100, "actual_size_bytes": 50, "size_matches": False},
            "disk": {"size_bytes": 200}
        }}]}
        text = "\n".join(bench.workload_size_summary(info))
        self.assertIn("迁移前 | 100 | 100 | 通过", text)
        self.assertIn("迁移后读回后 | 100 | 50 | 失败", text)
        self.assertIn("迁移后读回后 | 200 | — | 未采集", text)

    def test_guest_cache_cleanup_failure_fails_preparation(self):
        def execute(_binary, _gateway, _sandbox, command, **_kwargs):
            return {"ok": "drop_caches" not in command, "duration_ms": 1,
                    "stdout": "", "stderr": "permission denied"}
        with mock.patch.object(bench, "sandbox_exec", side_effect=execute):
            result = bench.prepare_workload("aenv", "http://gateway", "s1", 0, 1)
        self.assertFalse(result["ok"])
        self.assertFalse(result["guest_cache_cleanup"]["ok"])

    def test_default_topology_runs_on_a_and_only_uses_ssh_for_b(self):
        with mock.patch.dict(os.environ, {}, clear=True), mock.patch.object(
            sys, "argv", [str(SCRIPT)]
        ):
            args = bench.parse_args()
        self.assertEqual(args.source_runtime, "http://127.0.0.1:8000")
        self.assertEqual(args.gateway, "http://127.0.0.1:8081")
        self.assertEqual(args.gateway_ssh, "local")
        self.assertEqual(args.source_ssh, "local")
        self.assertEqual(args.target_ssh, "root@10.10.10.02")
        self.assertEqual(args.target_node, "node-b")
        self.assertTrue(args.clear_target_cache)
        command = ["journalctl", "-u", "agentenv"]
        with mock.patch.object(os, "geteuid", return_value=0):
            self.assertEqual(bench.host_command(args.gateway_ssh, command), command)
            self.assertEqual(bench.host_command(args.source_ssh, command), command)
        remote = bench.host_command(args.target_ssh, command)
        self.assertEqual(remote[0], "ssh")
        self.assertEqual(remote[-2], "root@10.10.10.02")

    def test_target_cache_cleanup_uses_discovered_config_paths_and_restarts_runtime(self):
        spec = {
            "home": "/var/lib/aenv",
            "targets": [
                {"kind": "overlaybd_rootfs", "path": "/var/lib/aenv/cache/rootfs"},
                {"kind": "overlaybd_memory", "path": "/var/lib/aenv/cache/memory"},
                {"kind": "iroh_store", "path": "/var/lib/aenv/p2p/store/iroh"},
            ],
        }
        cleared = [dict(entry, removed_entries=2) for entry in spec["targets"]]
        results = [
            subprocess.CompletedProcess([], 0, json.dumps(spec), ""),
            subprocess.CompletedProcess([], 0, "", ""),
            subprocess.CompletedProcess([], 0, json.dumps(cleared), ""),
            subprocess.CompletedProcess([], 0, "", ""),
        ]
        with mock.patch.object(
            bench,
            "service_environment",
            return_value={
                "AENV_CONFIG_PATH": "/etc/agentenv/config.toml",
                "AENV_HOME_PATH": "/var/lib/aenv",
            },
        ), mock.patch.object(bench, "run_command", side_effect=results) as runner, mock.patch.object(
            bench, "ensure_service_active"
        ) as active:
            self.assertEqual(bench.clear_target_caches("root@b", "agentenv"), cleared)

        commands = [call.args[0] for call in runner.call_args_list]
        self.assertTrue(commands[1][-1].endswith("systemctl stop agentenv"))
        self.assertTrue(commands[3][-1].endswith("systemctl start agentenv"))
        self.assertIn("/var/lib/aenv/cache/rootfs", commands[2][-1])
        self.assertEqual(
            runner.call_args_list[1].kwargs["timeout"],
            bench.SERVICE_TRANSITION_TIMEOUT_SECONDS,
        )
        self.assertEqual(
            runner.call_args_list[3].kwargs["timeout"],
            bench.SERVICE_TRANSITION_TIMEOUT_SECONDS,
        )
        active.assert_called_once_with("root@b", "agentenv", "target")

    def test_target_cache_cleanup_continues_when_stop_times_out_but_service_is_inactive(self):
        spec = {"home": "/var/lib/aenv", "targets": []}
        results = [
            subprocess.CompletedProcess([], 0, json.dumps(spec), ""),
            subprocess.TimeoutExpired(["ssh", "systemctl stop agentenv"], 300),
            subprocess.CompletedProcess([], 3, "inactive\n", ""),
            subprocess.CompletedProcess([], 0, "[]", ""),
            subprocess.CompletedProcess([], 0, "", ""),
        ]
        with mock.patch.object(
            bench,
            "service_environment",
            return_value={"AENV_CONFIG_PATH": "/etc/agentenv/config.toml"},
        ), mock.patch.object(bench, "run_command", side_effect=results) as runner, mock.patch.object(
            bench, "ensure_service_active"
        ) as active:
            self.assertEqual(bench.clear_target_caches("root@b", "agentenv"), [])

        commands = [call.args[0] for call in runner.call_args_list]
        self.assertTrue(commands[2][-1].endswith("systemctl is-active agentenv"))
        self.assertTrue(commands[4][-1].endswith("systemctl start agentenv"))
        active.assert_called_once_with("root@b", "agentenv", "target")

    def test_target_cache_cleanup_restarts_runtime_when_clear_fails(self):
        spec = {"home": "/var/lib/aenv", "targets": []}
        results = [
            subprocess.CompletedProcess([], 0, json.dumps(spec), ""),
            subprocess.CompletedProcess([], 0, "", ""),
            subprocess.CompletedProcess([], 1, "", "clear failed"),
            subprocess.CompletedProcess([], 0, "", ""),
        ]
        with mock.patch.object(
            bench,
            "service_environment",
            return_value={"AENV_CONFIG_PATH": "/etc/agentenv/config.toml"},
        ), mock.patch.object(bench, "run_command", side_effect=results) as runner:
            with self.assertRaisesRegex(bench.TestFailure, "target cache cleanup failed"):
                bench.clear_target_caches("root@b", "agentenv")

        commands = [call.args[0] for call in runner.call_args_list]
        self.assertTrue(commands[3][-1].endswith("systemctl start agentenv"))

    def test_target_cache_discovery_reads_configured_generated_json_paths(self):
        with tempfile.TemporaryDirectory() as root:
            root = pathlib.Path(root)
            home = root / "state"
            generated = root / "generated"
            generated.mkdir()
            rootfs_json = generated / "rootfs.json"
            memory_json = generated / "memory.json"
            rootfs_json.write_text(
                json.dumps({"cacheConfig": {"cacheDir": str(home / "root-cache")}})
            )
            memory_json.write_text(
                json.dumps({"cacheConfig": {"cacheDir": str(home / "memory-cache")}})
            )
            config = root / "config.toml"
            config.write_text(
                f'''home_path = "{home}"
[ublk.overlaybd]
global_config_path = "{rootfs_json}"
[memory_snapshot]
overlaybd_global_config_path = "{memory_json}"
[p2p]
store_dir = "{home}/custom-p2p"
'''
            )
            result = subprocess.run(
                [sys.executable, "-c", bench.DISCOVER_TARGET_CACHE_SCRIPT, str(config), ""],
                check=False,
                capture_output=True,
                text=True,
            )
        self.assertEqual(result.returncode, 0, result.stderr)
        targets = {entry["kind"]: entry["path"] for entry in json.loads(result.stdout)["targets"]}
        self.assertEqual(targets["overlaybd_rootfs"], str(home / "root-cache"))
        self.assertEqual(targets["overlaybd_memory"], str(home / "memory-cache"))
        self.assertEqual(targets["iroh_store"], str(home / "custom-p2p" / "iroh"))

    def test_no_clear_target_cache_flag_disables_cleanup(self):
        with mock.patch.object(
            sys, "argv", [str(SCRIPT), "--no-clear-target-cache"]
        ):
            args = bench.parse_args()
        self.assertFalse(args.clear_target_cache)

    def test_run_collects_three_hosts_after_creation_and_reports_failures(self):
        for fail_migration in (False, True):
            with self.subTest(fail_migration=fail_migration), tempfile.TemporaryDirectory() as root:
                argv = [
                    str(SCRIPT),
                    "--concurrency",
                    "8",
                    "--image",
                    "registry/small:v1",
                    "--output-root",
                    root,
                    "--gateway-ssh",
                    "root@gw",
                    "--node-a-ssh",
                    "root@a",
                    "--node-b-ssh",
                    "root@b",
                ]
                with mock.patch.object(sys, "argv", argv):
                    args = bench.parse_args()
                creations = []
                cursors = []

                def create(*_):
                    sandbox = f"s{len(creations)}"
                    creations.append(sandbox)
                    return {"ok": True, "sandbox_id": sandbox}

                def cursor(target, unit, label):
                    cursors.append((target, len(creations)))
                    return f"cursor-{len(creations)}"

                def migrate(gateway, api_key, target_node, sandbox):
                    return {
                        "sandbox_id": sandbox,
                        "ok": not fail_migration,
                        "http_status": 500 if fail_migration else 200,
                        "response": json.dumps({"snapshotID": f"snap-{sandbox}"}),
                        "duration_ms": 12,
                    }

                def collect(target, unit, cursor_value, path):
                    self.assertEqual(cursor_value, "cursor-8")
                    path.write_text(
                        "\n".join(marker(sandbox=s, snapshot=f"snap-{s}") for s in creations)
                    )
                    return None

                def collect_ublk(target, path, offset, destination):
                    self.assertEqual(path, "/var/lib/aenv/logs/ublk-daemon.log")
                    self.assertEqual(offset, 8)
                    destination.write_text("")
                    return None

                with mock.patch.object(bench, "parse_args", return_value=args), mock.patch.dict(
                    os.environ, {"AENV_API_KEY": "do-not-persist-this"}
                ), mock.patch.object(bench, "ensure_service_active"), mock.patch.object(
                    bench, "wait_for_target_ready"
                ), mock.patch.object(
                    bench, "clear_target_caches", return_value=[]
                ) as cache_cleanup, mock.patch.object(
                    bench, "journal_cursor", side_effect=cursor
                ), mock.patch.object(
                    bench, "create_sandbox", side_effect=create
                ), mock.patch.object(
                    bench, "wait_for_gateway_bindings"
                ), mock.patch.object(
                    bench, "migrate_sandbox", side_effect=migrate
                ), mock.patch.object(
                    bench, "collect_journal", side_effect=collect
                ) as collector, mock.patch.object(
                    bench, "remote_file_size", side_effect=lambda *_: len(creations)
                ), mock.patch.object(
                    bench, "collect_file_since", side_effect=collect_ublk
                ) as ublk_collector, mock.patch.object(
                    bench.time, "sleep"
                ):
                    self.assertEqual(bench.main(), 1 if fail_migration else 0)
                cache_cleanup.assert_called_once_with("root@b", "agentenv")
                run_dir = next(pathlib.Path(root).iterdir())
                report = (run_dir / "migration-summary.log").read_text()
                self.assertIn('"root@gw"', report)
                self.assertIn('"root@a"', report)
                self.assertIn('"root@b"', report)
                self.assertNotIn("do-not-persist-this", report)
                self.assertEqual(
                    cursors, [(host, n) for n in (0, 8) for host in ("root@gw", "root@a", "root@b")]
                )
                self.assertEqual(collector.call_count, 3)
                self.assertEqual(ublk_collector.call_count, 2)
                self.assertTrue((run_dir / "logs" / "node-a-ublk.log").is_file())
                self.assertTrue((run_dir / "logs" / "node-b-ublk.log").is_file())
                self.assertEqual(
                    len(json.loads((run_dir / "run-info.json").read_text())["migrations"]), 8
                )

    def test_preflight_failure_still_writes_report(self):
        with tempfile.TemporaryDirectory() as root:
            with mock.patch.object(
                sys,
                "argv",
                [str(SCRIPT), "--concurrency", "1", "--image", "img", "--output-root", root],
            ):
                args = bench.parse_args()
            with mock.patch.object(bench, "parse_args", return_value=args), mock.patch.dict(
                os.environ, {"AENV_API_KEY": "key"}
            ), mock.patch.object(
                bench, "ensure_service_active", side_effect=bench.TestFailure("gateway not active")
            ), mock.patch.object(
                bench.time, "sleep"
            ):
                self.assertEqual(bench.main(), 1)
            text = next(pathlib.Path(root).glob("*/migration-summary.log")).read_text()
            self.assertIn("gateway not active", text)
            self.assertIn("no migration stage events", text)


class AcquisitionTests(unittest.TestCase):
    def event(self, **overrides):
        return {"kind": "p2p_acquire", "schema": "agentenv.p2p-acquire.v1",
                "node": "node-b", "backend": "urma", "key": "snapshot/v1/artifacts/snap1/vm_state.bin",
                "operation": "read_window", "status": "ok", "bytes": 1048576,
                "byte_basis": "read_completed", "duration_ms": 10, **overrides}

    def test_concurrent_operations_sum_not_average_and_failures_separate(self):
        events = [self.event(), self.event(), self.event(status="error", bytes=None),
                  self.event(node="node-a")]
        rows = bench.acquisition_statistics(events, info())
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["bytes"], 2097152)
        self.assertEqual(rows[0]["success_duration_ms"], 20)
        self.assertEqual(rows[0]["duration_ms"], 30)
        self.assertEqual(rows[0]["errors"], 1)

    def timed(self, start, end, **fields):
        return self.event(schema="agentenv.p2p-acquire.v2", clock_id="process-a",
                          start_ns=start * 1_000_000, end_ns=end * 1_000_000,
                          duration_ms=end - start, category="固定文件", **fields)

    def test_active_union_overlaps_nested_adjacent_gaps_and_empty(self):
        self.assertEqual(bench.interval_union_ns([]), 0)
        self.assertEqual(bench.interval_union_ns([(0, 10), (5, 15), (20, 25), (2, 3), (15, 16)]), 21)
        records = [self.timed(0, 10), self.timed(5, 15), self.timed(20, 25)]
        row = bench.active_throughput_statistics(records)[0]
        self.assertEqual(row["active_ms"], 20)
        self.assertEqual(row["throughput_mib_s"], 150)

    def test_active_throughput_requires_intervals_known_bytes_and_no_failures(self):
        cases = [self.event(category="固定文件"), self.timed(0, 10, bytes=None),
                 self.timed(0, 10, status="error"), self.timed(0, 0)]
        for event in cases:
            with self.subTest(event=event):
                self.assertIsNone(bench.active_throughput_statistics([event])[0]["throughput_mib_s"])
        events = [self.timed(0, 10), {**self.timed(5, 15), "clock_id": "restarted"}]
        self.assertIsNone(bench.active_throughput_statistics(events)[0]["active_ms"])

    def test_iroh_deduplicated_bytes_generate_rate_old_store_samples_do_not(self):
        records = [self.timed(0, 10, backend="iroh", byte_basis="store_growth_deduplicated"),
                   self.timed(5, 15, backend="iroh", byte_basis="store_growth_deduplicated", bytes=0)]
        row = bench.active_throughput_statistics(records)[0]
        self.assertEqual(row["bytes"], 1048576)
        self.assertAlmostEqual(row["throughput_mib_s"], 1000 / 15)
        records[0]["byte_basis"] = "store_growth"
        self.assertIsNone(bench.active_throughput_statistics(records)[0]["throughput_mib_s"])

    def test_active_summary_excludes_sha_unlinked_and_source_operations(self):
        normal = self.timed(0, 10)
        sha = self.timed(20, 30, bytes=2 * 1048576)
        events = [normal, sha, self.timed(5, 1000, key="unrelated"),
                  {**normal, "node": "node-a"}]
        run = {**info(), "verify_sha256": True}
        report = "\n".join(bench.active_throughput_summary(events, run, [sha], True))
        self.assertIn("迁移及读回（含SHA前其他操作） | urma | 1.000 | 1/0 | 10.000 | 100.000 | 有效", report)
        self.assertIn("独立SHA诊断及收尾 | urma | 2.000 | 1/0 | 10.000 | 200.000 | 有效", report)
        missing = "\n".join(bench.active_throughput_summary(events, run, [], False))
        self.assertIn("SHA窗口边界缺失", missing)

    def test_v2_parser_checks_clock_interval_and_duration(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "node-b.log"
            valid = self.timed(0, 10)
            bad = [{**valid, "end_ns": -1}, {**valid, "clock_id": ""},
                   {**valid, "duration_ms": 999}]
            path.write_text("\n".join("AENV_P2P_ACQUIRE " + json.dumps(e) for e in [valid, *bad]))
            events, _, counts = bench.read_events([path])
            self.assertEqual(len(events), 1)
            self.assertEqual(counts["parse_errors"], 3)

    def test_both_reports_keep_stage_and_dd_results_with_both_backends(self):
        for backend, basis in (("urma", "read_completed"), ("iroh", "store_growth_deduplicated")):
            with self.subTest(backend=backend), tempfile.TemporaryDirectory() as directory:
                root = pathlib.Path(directory)
                (root / "logs").mkdir()
                run = info()
                run["post_migration_reads"] = [{"sandbox_id": "s1", "ok": True, "artifacts": {"memory": {
                    "size_bytes": 104857600, "actual_read_bytes": 104857600,
                    "read_bytes_match": True, "ok": True, "duration_ms": 80,
                    "throughput_mib_s": 1250, "migration_to_read_complete_ms": 1500}}}]
                (root / "run-info.json").write_text(json.dumps(run))
                event = self.timed(0, 10, backend=backend, byte_basis=basis)
                (root / "logs" / "node-b.log").write_text(marker() + "\nAENV_P2P_ACQUIRE " + json.dumps(event))
                report = bench.summarize_run(root)
                for path in (report, root / "summary.md"):
                    text = path.read_text()
                    self.assertIn("100.000 | 有效", text)
                    self.assertIn("migration_total", text)
                    self.assertIn("104857600 | 104857600 | 通过 | 1500", text)

    def test_shared_key_is_counted_once_and_unlinked_is_explicit(self):
        events = [self.event(kind="mapping", snapshot_id="snap1", key="layer/shared"),
                  self.event(kind="mapping", snapshot_id="snap2", key="layer/shared"),
                  self.event(key="layer/shared"), self.event(key="layer/unrelated")]
        run = info()
        run["migrations"].append({"sandbox_id": "s2", "response": {"snapshotID": "snap2"}})
        rows = bench.acquisition_statistics(events, run)
        self.assertEqual(sum(row["bytes"] for row in rows), 2097152)
        self.assertEqual({row["category"] for row in rows}, {"Layer", "未关联本轮Artifact"})

    def test_iroh_zero_growth_and_unknown_are_not_invented_bytes(self):
        events = [self.event(backend="iroh", byte_basis="store_growth", bytes=0),
                  self.event(backend="iroh", byte_basis="store_growth", bytes=None)]
        row = bench.acquisition_statistics(events, info())[0]
        self.assertEqual(row["bytes"], 0)
        self.assertEqual(row["successes"], 2)
        self.assertEqual(row["unknown_bytes"], 1)
        self.assertIn("FsStore新增验证字节观测", "\n".join(bench.acquisition_summary(events, info())))

    def test_parser_accepts_journal_byte_array_and_rejects_bad_metric(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "node-b.log"
            message = "AENV_P2P_ACQUIRE " + json.dumps(self.event())
            bad = "AENV_P2P_ACQUIRE " + json.dumps(self.event(duration_ms=-1))
            path.write_text(json.dumps({"MESSAGE": list(message.encode())}) + "\n" + bad)
            events, _, counts = bench.read_events([path])
            self.assertEqual(len(events), 1)
            self.assertEqual(events[0]["kind"], "p2p_acquire")
            self.assertEqual(counts["parse_errors"], 1)

    def test_old_logs_report_missing_not_zero(self):
        self.assertIn("未采集到新埋点，不代表零传输", "\n".join(bench.acquisition_summary([], info())))

    def test_final_reports_contain_only_aggregate_acquisition_results(self):
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            (root / "logs").mkdir()
            (root / "run-info.json").write_text(json.dumps(info()))
            records = [marker(), "AENV_P2P_ACQUIRE " + json.dumps(self.event()),
                       "AENV_P2P_ACQUIRE " + json.dumps(self.event())]
            (root / "logs" / "node-b.log").write_text("\n".join(records))
            report = bench.summarize_run(root)
            for path in (report, root / "summary.md"):
                text = path.read_text()
                self.assertIn("窗口合计", text)
                self.assertIn("2.000", text)
                self.assertIn("20.000", text)
                self.assertNotIn("AENV_P2P_ACQUIRE", text)


if __name__ == "__main__":
    unittest.main()
