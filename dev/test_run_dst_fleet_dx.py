"""Unit tests for RTDB DST runner DX: cache-safe env defaults, live Cargo progress, and error surfacing."""

from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import io
import json
import os
import shlex
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

_SPEC = importlib.util.spec_from_file_location("fleet_dx", Path(__file__).with_name("run-dst-fleet.py"))
assert _SPEC is not None and _SPEC.loader is not None
fleet = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(fleet)


class TestCacheSafeCargoEnv(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_darwin_sets_defaults_when_clt_exists_and_never_sets_target_dir(self) -> None:
        clt_dir = self.root / "CommandLineTools"
        clt_dir.mkdir()
        base = {"PATH": "/usr/bin"}
        result = fleet.cache_safe_cargo_env(
            base,
            use_sccache=True,
            system="Darwin",
            which_fn=lambda name: "/opt/homebrew/bin/sccache" if name == "sccache" else None,
            clt_dir=str(clt_dir),
        )
        self.assertEqual(base, {"PATH": "/usr/bin"})
        self.assertEqual(result["DEVELOPER_DIR"], str(clt_dir))
        self.assertEqual(result["RUSTC_WRAPPER"], "/opt/homebrew/bin/sccache")
        self.assertEqual(result["CARGO_INCREMENTAL"], "0")
        self.assertNotIn("CARGO_TARGET_DIR", result)
        self.assertNotIn("RUSTFLAGS", result)
        self.assertNotIn("CARGO_ENCODED_RUSTFLAGS", result)

    def test_darwin_skips_developer_dir_when_clt_dir_missing(self) -> None:
        missing = self.root / "no-clt"
        result = fleet.cache_safe_cargo_env(
            {},
            use_sccache=True,
            system="Darwin",
            which_fn=lambda name: "/usr/bin/sccache" if name == "sccache" else None,
            clt_dir=str(missing),
        )
        self.assertNotIn("DEVELOPER_DIR", result)
        self.assertEqual(result["RUSTC_WRAPPER"], "/usr/bin/sccache")
        self.assertEqual(result["CARGO_INCREMENTAL"], "0")

    def test_non_darwin_skips_developer_dir(self) -> None:
        clt_dir = self.root / "CommandLineTools"
        clt_dir.mkdir()
        result = fleet.cache_safe_cargo_env(
            {},
            use_sccache=False,
            system="Linux",
            which_fn=lambda _: "/usr/bin/sccache",
            clt_dir=str(clt_dir),
        )
        self.assertNotIn("DEVELOPER_DIR", result)
        self.assertNotIn("RUSTC_WRAPPER", result)
        self.assertEqual(result["CARGO_INCREMENTAL"], "0")

    def test_preserves_explicit_overrides_including_empty_rustc_wrapper(self) -> None:
        clt_dir = self.root / "CommandLineTools"
        clt_dir.mkdir()
        base = {
            "DEVELOPER_DIR": "/Applications/Xcode.app/Contents/Developer",
            "RUSTC_WRAPPER": "",
            "CARGO_INCREMENTAL": "1",
        }
        result = fleet.cache_safe_cargo_env(
            base,
            use_sccache=True,
            system="Darwin",
            which_fn=lambda name: "/opt/homebrew/bin/sccache" if name == "sccache" else None,
            clt_dir=str(clt_dir),
        )
        self.assertEqual(result["DEVELOPER_DIR"], "/Applications/Xcode.app/Contents/Developer")
        self.assertIn("RUSTC_WRAPPER", result)
        self.assertEqual(result["RUSTC_WRAPPER"], "")
        self.assertEqual(result["CARGO_INCREMENTAL"], "1")

    def test_defaults_cargo_incremental_zero_even_without_sccache(self) -> None:
        result = fleet.cache_safe_cargo_env(
            {"RUSTC_WRAPPER": ""},
            use_sccache=True,
            system="Linux",
            which_fn=lambda _: None,
        )
        self.assertEqual(result["RUSTC_WRAPPER"], "")
        self.assertEqual(result["CARGO_INCREMENTAL"], "0")

        no_sccache_env: dict[str, str] = {}
        fleet.apply_sccache_env(no_sccache_env, use_sccache=False, which_fn=lambda _: "/usr/bin/sccache")
        self.assertNotIn("RUSTC_WRAPPER", no_sccache_env)
        self.assertEqual(no_sccache_env["CARGO_INCREMENTAL"], "0")


class TestCargoBuildStreamingAndDiagnostics(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_stream_cargo_build_lines_throttled_progress_and_executables(self) -> None:
        raw_lines = ["   Compiling rtdb-host v0.1.0\n"]
        for idx in range(1, 56):
            crate = f"crate-{idx}" if idx != 55 else "sim"
            msg = {
                "reason": "compiler-artifact",
                "target": {"name": crate, "kind": ["test"] if idx == 55 else ["lib"]},
                "executable": f"/target/dst/deps/{crate}" if idx == 55 else None,
            }
            raw_lines.append(json.dumps(msg) + "\n")

        ticks = iter([float(i) * 0.1 for i in range(200)])
        progress = io.StringIO()
        summary = fleet.stream_cargo_build_lines(
            raw_lines,
            label="sim",
            progress_out=progress,
            progress_interval=5.0,
            artifact_interval=25,
            clock=lambda: next(ticks),
        )
        self.assertEqual(summary["artifacts"], 55)
        self.assertEqual(summary["latest"], "sim")
        self.assertEqual(summary["executables"], {"sim": Path("/target/dst/deps/sim")})
        self.assertEqual(summary["errors"], [])

        progress_lines = progress.getvalue().strip().splitlines()
        self.assertEqual(len(progress_lines), 2)
        self.assertIn("[build sim]", progress_lines[0])
        self.assertIn("25 crates built (latest: crate-25)", progress_lines[0])
        self.assertIn("50 crates built (latest: crate-50)", progress_lines[1])

    def test_stream_cargo_build_lines_time_throttle_and_error_cap(self) -> None:
        raw_lines = [
            json.dumps({"reason": "compiler-artifact", "target": {"name": "dep-a"}}) + "\n",
            json.dumps({"reason": "compiler-artifact", "target": {"name": "rtdb-host"}}) + "\n",
            json.dumps({
                "reason": "compiler-message",
                "message": {"level": "warning", "rendered": "warning: unused import\n"},
            }) + "\n",
        ]
        for i in range(1, 8):
            raw_lines.append(
                json.dumps({
                    "reason": "compiler-message",
                    "message": {
                        "level": "error",
                        "message": f"boom {i}",
                        "rendered": f"error[E0425]: boom {i}\n --> rust/src/lib.rs:{i}:1\n",
                    },
                }) + "\n"
            )
        times = iter([0.0, 2.0, 6.0, 7.0])
        progress = io.StringIO()
        summary = fleet.stream_cargo_build_lines(
            raw_lines,
            label="sim,sim_model",
            progress_out=progress,
            progress_interval=5.0,
            artifact_interval=25,
            max_errors=5,
            clock=lambda: next(times),
        )
        self.assertEqual(summary["artifacts"], 2)
        self.assertIn("[build sim,sim_model] 6s: 2 crates built (latest: rtdb-host)", progress.getvalue())
        self.assertEqual(len(summary["errors"]), 5)
        self.assertEqual(summary["total_errors"], 7)
        self.assertIn("error[E0425]: boom 1", summary["errors"][0])
        self.assertIn("error[E0425]: boom 5", summary["errors"][4])
        self.assertFalse(any("warning:" in e for e in summary["errors"]))

    def test_build_test_binaries_streams_progress_and_returns_executables(self) -> None:
        fake_bin = self.root / "sim-bin"
        fake_bin.write_text("#!/bin/sh\nexit 0\n")
        emitter = self.root / "fake_cargo.py"
        emitter.write_text(
            "import json, sys\n"
            "assert '--message-format=json-render-diagnostics' in sys.argv\n"
            "sys.stderr.write('   Compiling dep-a v0.1.0\\n')\n"
            "sys.stderr.flush()\n"
            "print(json.dumps({'reason': 'compiler-artifact', 'target': {'name': 'dep-a'}, 'executable': None}), flush=True)\n"
            f"print(json.dumps({{'reason': 'compiler-artifact', 'target': {{'name': 'sim'}}, 'executable': {str(fake_bin)!r}}}), flush=True)\n"
        )

        real_popen = subprocess.Popen

        def fake_popen(cmd, **kwargs):
            return real_popen([sys.executable, str(emitter), *cmd[1:]], **kwargs)

        out = io.StringIO()
        err = io.StringIO()
        fake_bin.chmod(0o755)
        with patch.object(fleet, "ROOT", self.root), \
                patch.dict(os.environ, {"RUSTC_WRAPPER": ""}, clear=True), \
                patch.object(fleet.subprocess, "Popen", side_effect=fake_popen), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            binaries = fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=False, use_fast_linker=False)

        self.assertEqual(binaries, {"sim": fake_bin})
        self.assertIn("[build sim]", err.getvalue())
        self.assertIn("2 crates built (latest: sim)", err.getvalue())
        cache_path = self.root / "target" / "dst" / ".dst-bins.json"
        self.assertTrue(cache_path.is_file())
        cached = json.loads(cache_path.read_text(encoding="utf-8"))
        key = fleet.dst_bins_cache_key("rtdb-host", "sim", buggify=True, sancov=False, fast_crypto=False)
        self.assertEqual(cached["entries"][key]["executable"], str(fake_bin.resolve()))

    def test_build_test_binaries_failure_surfaces_json_and_stderr_errors(self) -> None:
        fail_json = self.root / "fail_json.py"
        fail_json.write_text(
            "import json, sys\n"
            "print(json.dumps({'reason': 'compiler-artifact', 'target': {'name': 'dep-a'}}), flush=True)\n"
            "for i in range(1, 7):\n"
            "    print(json.dumps({\n"
            "        'reason': 'compiler-message',\n"
            "        'message': {\n"
            "            'level': 'error',\n"
            "            'rendered': f'error[E0425]: missing symbol_{i}\\n --> rust/host/src/lib.rs:{i}:5\\n',\n"
            "        },\n"
            "    }), flush=True)\n"
            "sys.exit(101)\n"
        )
        real_popen = subprocess.Popen

        def fake_popen_json(cmd, **kwargs):
            return real_popen([sys.executable, str(fail_json), *cmd[1:]], **kwargs)

        err1 = io.StringIO()
        with patch.dict(os.environ, {"RUSTC_WRAPPER": ""}, clear=True), \
                patch.object(fleet.subprocess, "Popen", side_effect=fake_popen_json), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err1):
            with self.assertRaises(SystemExit) as ctx1:
                fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=False, use_fast_linker=False)
        self.assertEqual(ctx1.exception.code, 101)
        text1 = err1.getvalue()
        self.assertIn("[build sim] failed (exit 101)", text1)
        self.assertIn("error[E0425]: missing symbol_1", text1)
        self.assertIn("error[E0425]: missing symbol_5", text1)
        self.assertNotIn("missing symbol_6", text1)
        self.assertIn("1 more error(s)", text1)

        # Fallback to plain stderr error lines when no JSON compiler-message errors exist.
        fail_stderr = self.root / "fail_stderr.py"
        fail_stderr.write_text(
            "import sys\n"
            "sys.stderr.write('error: failed to parse manifest at Cargo.toml\\n')\n"
            "sys.stderr.write('error[E0463]: can\\'t find crate for `missing`\\n')\n"
            "sys.exit(101)\n"
        )

        def fake_popen_stderr(cmd, **kwargs):
            return real_popen([sys.executable, str(fail_stderr), *cmd[1:]], **kwargs)

        err2 = io.StringIO()
        with patch.dict(os.environ, {"RUSTC_WRAPPER": ""}, clear=True), \
                patch.object(fleet.subprocess, "Popen", side_effect=fake_popen_stderr), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err2):
            with self.assertRaises(SystemExit) as ctx2:
                fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=False, use_fast_linker=False)
        self.assertEqual(ctx2.exception.code, 101)
        text2 = err2.getvalue()
        self.assertIn("error: failed to parse manifest at Cargo.toml", text2)
        self.assertIn("error[E0463]: can't find crate for `missing`", text2)

        # Fallback to non-error stderr tail (e.g. linker crash without error: prefix).
        fail_raw = self.root / "fail_raw.py"
        fail_raw.write_text(
            "import sys\n"
            "sys.stderr.write('ld: symbol(s) not found for architecture arm64\\n')\n"
            "sys.exit(1)\n"
        )

        def fake_popen_raw(cmd, **kwargs):
            return real_popen([sys.executable, str(fail_raw), *cmd[1:]], **kwargs)

        err3 = io.StringIO()
        with patch.dict(os.environ, {"RUSTC_WRAPPER": ""}, clear=True), \
                patch.object(fleet.subprocess, "Popen", side_effect=fake_popen_raw), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err3):
            with self.assertRaises(SystemExit) as ctx3:
                fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=False, use_fast_linker=False)
        self.assertEqual(ctx3.exception.code, 1)
        self.assertIn("ld: symbol(s) not found for architecture arm64", err3.getvalue())


def _fake_passing_receipt(suite_name: str, first: int, count: int) -> dict:
    return {
        "suite": suite_name,
        "seeds": list(range(first, first + count)),
        "seed_count": count,
        "required_gates": ["gate_a"],
        "coverage_min_seeds": 1,
        "sometimes_hits": {"gate_a": count},
        "fast_crypto": False,
        "replayed_seeds": [],
        "buggify_compiled": False,
        "buggify_sites": {},
        "failures": [],
    }


def _make_executable(path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    path.chmod(0o755)
    return path


class TestFleetQueue(unittest.TestCase):
    def run_fleet(self, execute, *flags, status=0):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "summary.json"
            argv = ["fleet", "--workers", "2", "--receipt", str(path), *flags]
            binaries = {name: Path("/") / name for name in fleet.ALL_TARGETS}
            with patch.object(sys, "argv", argv), patch.object(fleet, "run_test_filter", execute), \
                    patch.object(fleet, "build_test_binaries", return_value=binaries) as build, \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(fleet.main(), status)
            return json.loads(path.read_text()), build.call_args

    def test_idle_worker_steals_tail_and_merges_in_seed_order(self):
        tail = threading.Event()

        def run(binary, test, env, **kwargs):
            first, count = int(env["RTDB_SIM_FIRST"]), int(env["RTDB_SIM_SEEDS"])
            if first == 10:
                self.assertTrue(tail.wait(timeout=5))
            if first == 19:
                tail.set()
            data = _fake_passing_receipt("sim", first, count)
            data.update(required_gates=["gate_a", "gate_b"], coverage_min_seeds=8,
                        buggify_compiled=True, buggify_sites={"site": dict(active_seeds=count, hits=2*count, fires=1)})
            if first == 19:
                data["sometimes_hits"].update(gate_b=1, buggify_fired=1)
            Path(env["RTDB_SIM_RECEIPT_PATH"]).write_text(json.dumps(data))
            return True, 0.01, ""

        summary, _ = self.run_fleet(run, "--suite", "sim", "--first-seed", "10", "--seeds", "10", "--chunk-size", "3")
        entry = summary["suites"]["sim"]
        self.assertEqual([s["seed_count"] for s in entry["shards"]], [3, 3, 3, 1])
        self.assertEqual(entry["receipt"]["seeds"], list(range(10, 20)))
        self.assertEqual(summary["sometimes_hits"], {"gate_a": 10, "gate_b": 1, "buggify_fired": 1})
        self.assertEqual(summary["buggify_sites"]["site"], dict(active_seeds=10, hits=20, fires=4))

    def test_automatic_ranges_and_all_fast_crypto_suites(self):
        def run(binary, test, env, **kwargs):
            spec = next(spec for spec in fleet.SUITE_SPECS if spec.test == test)
            first, count = int(env[spec.prefix + "_FIRST"]), int(env[spec.prefix + "_SEEDS"])
            self.assertEqual(env["RTDB_DST_REPLAY_RATE"], "1.0")
            data = _fake_passing_receipt(spec.name, first, count)
            data.update(replayed_seeds=data["seeds"], fast_crypto=True)
            Path(env[spec.receipt_env]).write_text(json.dumps(data))
            return True, 0.01, ""

        summary, build = self.run_fleet(run, "--suite", "all", "--seeds", "17", "--fast-crypto", "--replay-rate", "1")
        self.assertTrue(build.kwargs["fast_crypto"])
        self.assertEqual(set(build.args[3]), set(fleet.ALL_TARGETS))
        self.assertTrue(summary["fast_crypto"])
        self.assertEqual(summary["total_seeds"], 85)
        self.assertEqual(summary["replay"]["sampled"], 85)
        self.assertEqual(summary["sometimes_hits"]["gate_a"], 85)
        for entry in summary["suites"].values():
            self.assertEqual(len(entry["shards"]), 8)
            self.assertTrue(entry["receipt"]["fast_crypto"])
            self.assertEqual(entry["receipt"]["replayed_seeds"], list(range(1, 18)))

    def test_tree_retries_each_failed_seed_once_without_merging_retry_coverage(self):
        calls = []

        def run(binary, test, env, **kwargs):
            first, count = int(env["RTDB_SIM_TREE_FIRST"]), int(env["RTDB_SIM_TREE_SEEDS"])
            calls.append((first, count))
            data = _fake_passing_receipt("sim_tree", first, count)
            data["failures"] = [dict(first_seed=n, signature="broken", seed_count=1)
                                for n in data["seeds"] if n in (2, 4)]
            Path(env["RTDB_SIM_TREE_RECEIPT_PATH"]).write_text(json.dumps(data))
            return False, 0.01, "tree failure"

        summary, _ = self.run_fleet(run, "--suite", "tree", "--seeds", "5", "--shards", "1", status=1)
        self.assertEqual(calls, [(1, 5), (2, 1), (4, 1)])
        self.assertEqual(summary["sometimes_hits"]["gate_a"], 5)
        self.assertEqual(summary["replay"]["failures_reproduced"], 2)
        self.assertEqual(summary["suites"]["sim_tree"]["receipt"]["unique_failures"], 1)

    def test_receipt_must_confirm_build_mode_and_replay(self):
        suite = fleet.Suite("sim", Path("sim"), "sweep", 1, "RTDB_SIM", "RECEIPT")
        for crypto, rate, reported in [(True, 0, []), (False, 1, []), (False, 0.5, [2]), (False, 0.5, [1, 1])]:
            with self.subTest(crypto=crypto, rate=rate, reported=reported), tempfile.TemporaryDirectory() as tmp:
                data = _fake_passing_receipt("sim", 1, 1)
                data["replayed_seeds"] = reported
                (Path(tmp) / "sim-1.json").write_text(json.dumps(data))
                with patch.object(fleet, "run_test_filter", return_value=(True, 0, "")):
                    result = fleet.run_shard(suite, 1, 1, Path(tmp), replay_rate=rate, fast_crypto=crypto)
                self.assertFalse(result.passed)
                self.assertIn("Invalid shard receipt", result.output)

    def test_sampled_panic_preserves_replay_during_shrink(self):
        suite = fleet.Suite("sim", Path("sim"), "sweep", 1, "RTDB_SIM", "RECEIPT")
        output = "panic\nReplay: RTDB_DST_REPLAY_RATE=1 RTDB_DST_SEED=9\n"
        result = fleet.ShardResult(9, 1, 0, 1, False, None, output)
        with patch.object(fleet, "run_test_filter", return_value=(False, 0, output)) as run, \
                contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            entry = fleet.summarize_suite(suite, [result], replay_rate=0.25)
        self.assertEqual(run.call_args.args[2]["RTDB_DST_REPLAY_RATE"], "1")
        self.assertIn("--replay-rate 0.25", entry["receipt"]["failures"][0]["fleet_repro"])

    def test_invalid_controls(self):
        for flags in (["--chunk-size", "0"], ["--replay-rate", "nan"], ["--replay-rate", "1.1"],
                      ["--replay-rate", "0.5", "--no-replay"]):
            with patch.object(sys, "argv", ["fleet", *flags]), contextlib.redirect_stderr(io.StringIO()), \
                    self.assertRaises(SystemExit) as error:
                fleet.main()
            self.assertEqual(error.exception.code, 2)


class TestUnifiedSuiteSelectorAndSeedShorthand(unittest.TestCase):
    def test_parse_suite_selection_aliases_comma_and_repeatable(self) -> None:
        self.assertIsNone(fleet.parse_suite_selection(None))
        self.assertEqual(fleet.parse_suite_selection(["sim"]), ["sim"])
        self.assertEqual(
            fleet.parse_suite_selection(["model,pgwire", "adapter-wire", "tree"]),
            ["sim_model", "sim_wire_pgwire", "sim_wire_adapter_flight", "sim_tree"],
        )
        self.assertEqual(
            fleet.parse_suite_selection(["wire"]),
            ["sim_wire_pgwire", "sim_wire_adapter_flight"],
        )
        self.assertEqual(
            fleet.parse_suite_selection(["sim,sim,cluster"]),
            ["sim"],
        )
        self.assertEqual(
            fleet.parse_suite_selection(["all"]),
            ["sim", "sim_model", "sim_wire_pgwire", "sim_wire_adapter_flight", "sim_tree"],
        )
        with self.assertRaises(ValueError):
            fleet.parse_suite_selection([" , "])
        with self.assertRaises(ValueError):
            fleet.parse_suite_selection(["unknown_suite"])

    def test_resolve_suite_seeds_zeroes_unselected_and_handles_seeds_and_seed(self) -> None:
        parser = fleet.argument_parser()

        # Selecting a single suite zeroes all others.
        args = parser.parse_args(["--suite", "sim"])
        self.assertEqual(
            fleet.resolve_suite_seeds(args),
            {"sim": 20, "sim_model": 0, "sim_wire_pgwire": 0, "sim_wire_adapter_flight": 0, "sim_tree": 0},
        )

        # Explicitly selecting tree gives it default seeds (not 0).
        args_tree = parser.parse_args(["--suite", "tree"])
        self.assertEqual(
            fleet.resolve_suite_seeds(args_tree),
            {"sim": 0, "sim_model": 0, "sim_wire_pgwire": 0, "sim_wire_adapter_flight": 0, "sim_tree": 20},
        )

        # --suites + --seeds sets uniform count for selected suites only.
        args_multi = parser.parse_args(["--suites", "model,pgwire", "--suite", "adapter_wire", "--seeds", "12"])
        self.assertEqual(
            fleet.resolve_suite_seeds(args_multi),
            {"sim": 0, "sim_model": 12, "sim_wire_pgwire": 12, "sim_wire_adapter_flight": 12, "sim_tree": 0},
        )

        # --seeds without --suite sets count for default-active suites and leaves sim_tree at 0.
        args_all_default = parser.parse_args(["--seeds", "10"])
        self.assertEqual(
            fleet.resolve_suite_seeds(args_all_default),
            {"sim": 10, "sim_model": 10, "sim_wire_pgwire": 10, "sim_wire_adapter_flight": 10, "sim_tree": 0},
        )

        # --seed sets 1 seed for selected suites.
        args_seed = parser.parse_args(["--suite", "sim,tree", "--seed", "42"])
        self.assertEqual(
            fleet.resolve_suite_seeds(args_seed),
            {"sim": 1, "sim_model": 0, "sim_wire_pgwire": 0, "sim_wire_adapter_flight": 0, "sim_tree": 1},
        )
        self.assertTrue(fleet.resolve_backtrace(args_seed))

    def test_seed_shorthand_mutual_exclusivity_and_execution(self) -> None:
        # --seed + --seeds is rejected.
        with patch.object(sys, "argv", ["fleet", "--seed", "7", "--seeds", "3"]), \
                contextlib.redirect_stderr(io.StringIO()), \
                self.assertRaises(SystemExit) as ctx1:
            fleet.main()
        self.assertEqual(ctx1.exception.code, 2)

        # --seed + non-default --first-seed is rejected.
        with patch.object(sys, "argv", ["fleet", "--seed", "7", "--first-seed", "9"]), \
                contextlib.redirect_stderr(io.StringIO()), \
                self.assertRaises(SystemExit) as ctx2:
            fleet.main()
        self.assertEqual(ctx2.exception.code, 2)

        # --seed sets first_seed=N, seeds=1, shards=1, workers=1, auto RUST_BACKTRACE=1.
        recorded_calls: list[tuple[str, dict[str, str]]] = []

        def fake_run(binary, test, env, nocapture, cpu_secs=None):
            recorded_calls.append((test, dict(env)))
            if "RTDB_SIM_RECEIPT_PATH" in env:
                Path(env["RTDB_SIM_RECEIPT_PATH"]).write_text(
                    json.dumps(_fake_passing_receipt("sim", int(env["RTDB_SIM_FIRST"]), int(env["RTDB_SIM_SEEDS"])))
                )
            if "RTDB_SIM_TREE_RECEIPT_PATH" in env:
                Path(env["RTDB_SIM_TREE_RECEIPT_PATH"]).write_text(
                    json.dumps(_fake_passing_receipt("sim_tree", int(env["RTDB_SIM_TREE_FIRST"]), int(env["RTDB_SIM_TREE_SEEDS"])))
                )
            return True, 0.05, ""

        with tempfile.TemporaryDirectory() as tmp:
            receipt_path = Path(tmp) / "receipt.json"
            argv = ["fleet", "--suite", "sim,tree", "--seed", "42", "--receipt", str(receipt_path)]
            with patch.object(sys, "argv", argv), \
                    contextlib.redirect_stdout(io.StringIO()), \
                    contextlib.redirect_stderr(io.StringIO()), \
                    patch.object(fleet, "build_test_binaries", return_value={"sim": Path("/sim"), "sim_tree": Path("/sim_tree")}) as build, \
                    patch.object(fleet, "run_test_filter", side_effect=fake_run):
                self.assertEqual(fleet.main(), 0)
            self.assertEqual(build.call_args.args[3], ("sim", "sim_tree"))
            summary = json.loads(receipt_path.read_text(encoding="utf-8"))
            self.assertEqual(summary["seed_base"], 42)
            self.assertEqual(summary["shards"], 1)
            self.assertEqual(summary["workers"], 1)
            self.assertEqual(set(summary["suites"].keys()), {"sim", "sim_tree"})
            self.assertEqual(len(recorded_calls), 2)
            for _, env in recorded_calls:
                self.assertEqual(env.get("RUST_BACKTRACE"), "1")

        # --seed with --no-backtrace suppresses auto RUST_BACKTRACE=1.
        recorded_calls.clear()
        with patch.object(sys, "argv", ["fleet", "--suite", "sim", "--seed", "42", "--no-backtrace"]), \
                contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(io.StringIO()), \
                patch.object(fleet, "build_test_binaries", return_value={"sim": Path("/sim")}), \
                patch.object(fleet, "run_test_filter", side_effect=fake_run):
            self.assertEqual(fleet.main(), 0)
        self.assertEqual(len(recorded_calls), 1)
        self.assertNotIn("RUST_BACKTRACE", recorded_calls[0][1])


class TestPrebuiltBinaryCacheSkipBuildAndListSuites(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_dst_bins_cache_keyed_by_five_tuple_and_merges(self) -> None:
        sim_bug = _make_executable(self.root / "target" / "dst" / "deps" / "sim-aaa111")
        sim_nobug = _make_executable(self.root / "target" / "dst" / "deps" / "sim-bbb222")
        tree_sancov = _make_executable(self.root / "target" / "dst" / "deps" / "sim_tree-ccc333")

        fleet.save_dst_bins_cache("dst", {"sim": sim_bug}, buggify=True, sancov=False, fast_crypto=False, root=self.root)
        fleet.save_dst_bins_cache("dst", {"sim": sim_nobug}, buggify=False, sancov=False, fast_crypto=True, root=self.root)
        fleet.save_dst_bins_cache("dst", {"sim_tree": tree_sancov}, buggify=True, sancov=True, fast_crypto=False, root=self.root)

        cache_file = self.root / "target" / "dst" / ".dst-bins.json"
        self.assertTrue(cache_file.is_file())
        data = json.loads(cache_file.read_text(encoding="utf-8"))
        self.assertEqual(len(data["entries"]), 3)

        exe1, src1 = fleet.resolve_prebuilt_binary("dst", "sim", buggify=True, sancov=False, fast_crypto=False, root=self.root)
        exe2, src2 = fleet.resolve_prebuilt_binary("dst", "sim", buggify=False, sancov=False, fast_crypto=True, root=self.root)
        exe3, src3 = fleet.resolve_prebuilt_binary("dst", "sim_tree", buggify=True, sancov=True, fast_crypto=False, root=self.root)
        self.assertEqual((exe1, src1), (sim_bug.resolve(), "cache"))
        self.assertEqual((exe2, src2), (sim_nobug.resolve(), "cache"))
        self.assertEqual((exe3, src3), (tree_sancov.resolve(), "cache"))

    def test_pgo_build_only_and_repro_select_the_same_binary_without_profile_input(self) -> None:
        worktree = self.root / "repo"
        stage = self.root / "staged binaries"
        profile = self.root / "merged data.profdata"
        profile.write_bytes(b"merged")
        flags = ["--pgo-use", str(profile)]
        plain = _make_executable(worktree / "target" / "dst" / "deps" / "sim-abcd")
        optimized = _make_executable(worktree / "target" / "dst-bin-cache" / "key" / "sim")
        fleet.save_dst_bins_cache("dst", {"sim": plain}, buggify=True, root=worktree)
        argv = ["fleet", "--suite", "sim", "--build-only", str(stage), *flags]
        with patch.object(fleet, "ROOT", worktree), patch.object(sys, "argv", argv), \
                patch.dict(os.environ, {"RUSTFLAGS": "-Clink-arg=-fuse-ld=mold"}, clear=True), \
                patch.object(fleet, "_s3_bin_cache_config", return_value=("bucket", "region", False, "aws")), \
                patch.object(fleet, "_dst_binary_cache_key", return_value="key") as cache_key, \
                patch.object(fleet, "_try_restore_dst_binaries", return_value={"sim": optimized}), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(fleet.main(), 0)
        env = cache_key.call_args.args[4]
        self.assertEqual(cache_key.call_args.kwargs["profdata_sha256"], hashlib.sha256(b"merged").hexdigest())
        encoded = env["CARGO_ENCODED_RUSTFLAGS"].split("\x1f")
        self.assertIn("-Clink-arg=-fuse-ld=mold", encoded)
        self.assertIn(f"-Cprofile-use={profile.resolve()}", encoded)
        pgo = fleet.Pgo("use", str(profile.resolve()))
        entries = fleet.load_dst_bins_cache("dst", root=worktree)["entries"]
        self.assertEqual(len(entries), 2)
        key = fleet.dst_bins_cache_key("rtdb-host", "sim", buggify=True, pgo=pgo)
        self.assertEqual(entries[key]["pgo"], {"mode": "use", "path": str(profile.resolve())})
        other = fleet.Pgo("generate", str(self.root / "raw"))
        self.assertEqual(fleet.resolve_prebuilt_binary("dst", "sim", buggify=True, pgo=other, root=worktree),
                         (None, "missing"))
        staged = fleet.staged_binary(stage, "sim", "dst", True, pgo=pgo)
        self.assertTrue(staged.is_file())
        self.assertNotEqual(staged, fleet.staged_binary(stage, "sim", "dst", True))

        profile.unlink()
        receipt = self.root / "receipt.json"
        for source, expected in ((["--skip-build"], optimized), (["--binaries-dir", str(stage)], staged)):
            argv = ["fleet", "--suite", "sim", "--repro", "33", "--workers", "24", "--shards", "8",
                    "--receipt", str(receipt), "--shrink-mode", "none", *source, *flags]
            with self.subTest(source=source), patch.object(fleet, "ROOT", worktree), \
                    patch.dict(os.environ, {"RTDB_DST_WORKERS": "10"}), patch.object(sys, "argv", argv), \
                    patch.object(fleet, "build_test_binaries", side_effect=AssertionError("unexpected build")), \
                    patch.object(fleet, "run_test_filter", return_value=(False, 0.1, "failed")) as run, \
                    contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(fleet.main(), 1)
            self.assertEqual(run.call_count, 2)
            self.assertEqual(run.call_args.args[0], expected.resolve())
            summary = json.loads(receipt.read_text())
            self.assertEqual((summary["seed_base"], summary["workers"], summary["shards"]), (33, 1, 1))
            self.assertEqual(summary["pgo"], entries[key]["pgo"])
            failure = summary["suites"]["sim"]["receipt"]["failures"][0]
            replay = fleet.argument_parser().parse_args(shlex.split(failure["fleet_repro"])[2:])
            self.assertEqual(replay.seed, 33)
            self.assertEqual(fleet.resolve_pgo(replay), pgo)
            self.assertEqual(replay.skip_build, source == ["--skip-build"])
            self.assertEqual(replay.binaries_dir, None if replay.skip_build else stage.resolve())

    def test_skip_build_runs_cached_binary_without_cargo(self) -> None:
        sim_bin = _make_executable(self.root / "target" / "dst" / "deps" / "sim-deadbeef")
        fleet.save_dst_bins_cache("dst", {"sim": sim_bin}, buggify=True, sancov=False, fast_crypto=False, root=self.root)

        used_binaries: list[Path] = []

        def fake_run(binary, test, env, nocapture, cpu_secs=None):
            used_binaries.append(binary)
            Path(env["RTDB_SIM_RECEIPT_PATH"]).write_text(
                json.dumps(_fake_passing_receipt("sim", int(env["RTDB_SIM_FIRST"]), int(env["RTDB_SIM_SEEDS"])))
            )
            return True, 0.01, ""

        with patch.object(fleet, "ROOT", self.root), \
                patch.object(sys, "argv", ["fleet", "--suite", "sim", "--seed", "5", "--skip-build"]), \
                patch.object(fleet, "build_test_binaries", side_effect=AssertionError("must not invoke build")), \
                patch.object(fleet, "run_test_filter", side_effect=fake_run), \
                contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(fleet.main(), 0)
        self.assertEqual(used_binaries, [sim_bin.resolve()])

    def test_skip_build_fallback_scans_deps_and_build_out(self) -> None:
        # 1) deps/ scan picks newest matching executable and ignores .d file
        old_sim = _make_executable(self.root / "target" / "dst" / "deps" / "sim-1111aaaa")
        new_sim = _make_executable(self.root / "target" / "dst" / "deps" / "sim-2222bbbb")
        dep_file = self.root / "target" / "dst" / "deps" / "sim-2222bbbb.d"
        dep_file.write_text("deps", encoding="utf-8")
        os.utime(old_sim, (1000, 1000))
        os.utime(new_sim, (2000, 2000))

        exe, src = fleet.resolve_prebuilt_binary("dst", "sim", buggify=True, root=self.root)
        self.assertEqual((exe, src), (new_sim.resolve(), "scan"))

        # 2) build/*/*/out/ scan finds executable when deps/ has none
        out_bin = _make_executable(self.root / "target" / "dst" / "build" / "rtdb-sim" / "abc123" / "out" / "sim_tree")
        exe_tree, src_tree = fleet.resolve_prebuilt_binary("dst", "sim_tree", buggify=True, root=self.root)
        self.assertEqual((exe_tree, src_tree), (out_bin.resolve(), "scan"))

    def test_skip_build_missing_binary_reports_clear_error(self) -> None:
        err = io.StringIO()
        with patch.object(fleet, "ROOT", self.root), \
                patch.object(sys, "argv", ["fleet", "--suite", "sim,tree", "--seed", "1", "--skip-build"]), \
                patch.object(fleet, "build_test_binaries", side_effect=AssertionError("must not build")), \
                contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(err):
            code = fleet.main()
        self.assertEqual(code, 1)
        msg = err.getvalue()
        self.assertIn("--skip-build failed", msg)
        self.assertIn("sim", msg)
        self.assertIn("sim_tree", msg)
        self.assertIn(".dst-bins.json", msg)

    def test_list_suites_no_cargo_and_reports_prebuilt_status(self) -> None:
        sim_bin = _make_executable(self.root / "target" / "dst" / "deps" / "sim-abcd1234")
        fleet.save_dst_bins_cache("dst", {"sim": sim_bin}, buggify=True, root=self.root)

        out = io.StringIO()
        with patch.object(fleet, "ROOT", self.root), \
                patch.object(sys, "argv", ["fleet", "--list-suites"]), \
                patch.object(fleet.subprocess, "Popen", side_effect=AssertionError("no cargo")), \
                patch.object(fleet.subprocess, "run", side_effect=AssertionError("no cargo")), \
                contextlib.redirect_stdout(out), \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(fleet.main(), 0)

        text = out.getvalue()
        lines = {line.split()[0]: line for line in text.splitlines()[2:] if line.strip()}
        self.assertEqual(
            set(lines.keys()),
            {"sim", "sim_model", "sim_wire_pgwire", "sim_wire_adapter_flight", "sim_tree"},
        )
        self.assertIn("prebuilt", lines["sim"])
        self.assertIn("20", lines["sim"])
        self.assertIn("not-built", lines["sim_model"])
        self.assertIn("sim_wire", lines["sim_wire_pgwire"])
        self.assertIn("sim_wire", lines["sim_wire_adapter_flight"])
        self.assertIn("sim_tree", lines["sim_tree"])
        self.assertIn("0", lines["sim_tree"])
        self.assertIn("not-built", lines["sim_tree"])


class TestDiagnosticFlagsAndFailFast(unittest.TestCase):
    def test_trace_rust_log_and_backtrace_flags(self) -> None:
        parser = fleet.argument_parser()

        # --trace and --rust-log are mutually exclusive.
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            parser.parse_args(["--trace", "--rust-log", "info"])

        # --backtrace and --no-backtrace are mutually exclusive.
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            parser.parse_args(["--backtrace", "--no-backtrace"])

        args_trace = parser.parse_args(["--trace", "--backtrace"])
        self.assertEqual(fleet.resolve_rust_log(args_trace), fleet.TRACE_RUST_LOG)
        self.assertEqual(
            fleet.TRACE_RUST_LOG,
            "warn,rtdb_embedded=debug,rtdb_tx=debug,rtdb_writer=debug,"
            "rtdb_client=debug,rtdb_database=debug,rtdb_log=debug",
        )
        self.assertTrue(fleet.resolve_backtrace(args_trace))

        args_custom = parser.parse_args(["--rust-log", "rtdb_tx=trace"])
        self.assertEqual(fleet.resolve_rust_log(args_custom), "rtdb_tx=trace")
        self.assertFalse(fleet.resolve_backtrace(args_custom))

        # Verify env propagation into run_shard.
        seen_envs: list[dict[str, str]] = []

        def fake_run(binary, test, env, nocapture, cpu_secs=None):
            seen_envs.append(dict(env))
            Path(env["RTDB_SIM_WIRE_RECEIPT_PATH"]).write_text(
                json.dumps(_fake_passing_receipt("sim_wire_pgwire", int(env["RTDB_SIM_WIRE_FIRST"]), int(env["RTDB_SIM_WIRE_SEEDS"])))
            )
            return True, 0.01, ""

        with patch.object(sys, "argv", ["fleet", "--suite", "pgwire", "--seeds", "1", "--trace", "--backtrace"]), \
                patch.object(fleet, "build_test_binaries", return_value={"sim_wire": Path("/wire")}), \
                patch.object(fleet, "run_test_filter", side_effect=fake_run), \
                contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(fleet.main(), 0)
        self.assertEqual(len(seen_envs), 1)
        self.assertEqual(seen_envs[0]["RUST_LOG"], fleet.TRACE_RUST_LOG)
        self.assertEqual(seen_envs[0]["RUST_BACKTRACE"], "1")

        seen_envs.clear()
        with patch.object(sys, "argv", ["fleet", "--suite", "pgwire", "--seeds", "1", "--rust-log", "rtdb_log=trace"]), \
                patch.object(fleet, "build_test_binaries", return_value={"sim_wire": Path("/wire")}), \
                patch.object(fleet, "run_test_filter", side_effect=fake_run), \
                contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(fleet.main(), 0)
        self.assertEqual(seen_envs[0]["RUST_LOG"], "rtdb_log=trace")
        self.assertNotIn("RUST_BACKTRACE", seen_envs[0])

    def test_fail_fast_stops_launching_remaining_shards_and_suites(self) -> None:
        launched: list[tuple[str, int]] = []

        def fake_run(binary, test, env, nocapture, cpu_secs=None):
            first = int(env["RTDB_SIM_WIRE_FIRST"])
            launched.append((test, first))
            # Fail the very first shard immediately.
            return False, 0.01, f"panicked at src/wire.rs:10:1:\nboom\nReplay: RTDB_DST_SEED={first}\n"

        err = io.StringIO()
        argv = [
            "fleet",
            "--suite", "pgwire,adapter_wire",
            "--seeds", "6",
            "--shards", "3",
            "--workers", "1",
            "--shrink-mode", "none",
            "--fail-fast",
        ]
        with patch.object(sys, "argv", argv), \
                patch.object(fleet, "build_test_binaries", return_value={"sim_wire": Path("/wire")}), \
                patch.object(fleet, "run_test_filter", side_effect=fake_run), \
                contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(err):
            self.assertEqual(fleet.main(), 1)

        self.assertEqual(launched, [(fleet.SUITE_BY_NAME["sim_wire_pgwire"].test, 1)] * 2)
        self.assertIn("--fail-fast: stopping after failure in sim_wire_pgwire (skipped 5 remaining shard(s))", err.getvalue())


class TestFailureTriageBannerAndFleetRepro(unittest.TestCase):
    def test_triage_banner_is_three_lines_with_exact_repro(self) -> None:
        repro = fleet.fleet_repro_command("sim", 42)
        self.assertEqual(
            repro,
            "python3 dev/run-dst-fleet.py --suite sim --skip-build --seed 42 --backtrace",
        )
        repro_custom = fleet.fleet_repro_command(
            "sim_tree", 7, profile="dst-farm", buggify=False, fast_crypto=True, sancov=True,
        )
        self.assertIn("--profile dst-farm", repro_custom)
        self.assertIn("--no-buggify", repro_custom)
        self.assertIn("--fast-crypto", repro_custom)
        self.assertIn("--sancov", repro_custom)

        banner = fleet.format_failure_triage_banner(
            "sim",
            seed=42,
            shard_first=41,
            shard_count=4,
            signature="src/check.rs:17 LostWrite\nextra line",
            repro_cmd=repro,
        )
        lines = banner.splitlines()
        self.assertEqual(len(lines), 3)
        self.assertIn("suite=sim", lines[0])
        self.assertIn("seed=42", lines[0])
        self.assertIn("shard=41..44", lines[0])
        self.assertIn("src/check.rs:17 LostWrite", lines[1])
        self.assertIn(repro, lines[2])

    def test_summarize_suite_prints_triage_banner_with_and_without_replay(self) -> None:
        suite = fleet.Suite("sim", Path("/sim"), "sweep", 4, "RTDB_SIM", "RTDB_SIM_RECEIPT_PATH", "sim")

        # Failure with Replay line -> seed extracted from Replay
        err1 = io.StringIO()
        res1 = fleet.ShardResult(10, 4, 0.0, 1.0, False, None, "panicked at src/a.rs:5:1:\nboom\nReplay: RTDB_DST_SEED=12\n")
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err1):
            entry1 = fleet.summarize_suite(suite, [res1], shrink_mode="none")
        expected_cmd1 = "python3 dev/run-dst-fleet.py --suite sim --skip-build --seed 12 --backtrace"
        self.assertEqual(entry1["receipt"]["failures"][0]["fleet_repro"], expected_cmd1)
        banner_lines1 = [line for line in err1.getvalue().splitlines() if line.startswith("[DST FAIL]")]
        self.assertEqual(len(banner_lines1), 3)
        self.assertIn(expected_cmd1, banner_lines1[2])

        # Failure without Replay line -> falls back to shard first seed
        err2 = io.StringIO()
        res2 = fleet.ShardResult(25, 2, 0.0, 1.0, False, None, "SIGSEGV without replay\n")
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err2):
            entry2 = fleet.summarize_suite(suite, [res2], shrink_mode="none")
        expected_cmd2 = "python3 dev/run-dst-fleet.py --suite sim --skip-build --seed 25 --backtrace"
        self.assertEqual(entry2["receipt"]["failures"][0]["fleet_repro"], expected_cmd2)
        banner_lines2 = [line for line in err2.getvalue().splitlines() if line.startswith("[DST FAIL]")]
        self.assertEqual(len(banner_lines2), 3)
        self.assertIn("seed=25", banner_lines2[0])
        self.assertIn(expected_cmd2, banner_lines2[2])


class TestDoctorPreflight(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_doctor_healthy_prints_all_checks_and_uses_timeouts(self) -> None:
        sim_bin = _make_executable(self.root / "target" / "dst" / "deps" / "sim-1234")
        fleet.save_dst_bins_cache("dst", {"sim": sim_bin}, buggify=True, root=self.root)

        calls: list[tuple[list[str], int | None]] = []

        def fake_run(cmd, **kwargs):
            calls.append((cmd, kwargs.get("timeout")))
            if "sccache" in cmd[0]:
                return subprocess.CompletedProcess(
                    cmd, 0,
                    stdout="Cache hits rate                   75.50 %\nCache hits rate (Rust)            62.00 %\n",
                    stderr="",
                )
            if cmd[1] == "metadata":
                self.assertIn("--no-deps", cmd)
                self.assertIn("--offline", cmd)
                return subprocess.CompletedProcess(
                    cmd, 0,
                    stdout=json.dumps({"packages": [{"name": "rtdb-host"}, {"name": "rtdb-sim"}]}),
                    stderr="",
                )
            raise AssertionError(f"unexpected command: {cmd}")

        DiskUsage = type("DiskUsage", (), {"free": int(100 * 1024**3)})
        out = io.StringIO()
        code = fleet.run_doctor(
            profile="dst",
            root=self.root,
            env={},
            which_fn=lambda name: f"/usr/bin/{name}" if name in ("cargo", "sccache", "mold") else None,
            disk_usage_fn=lambda _: DiskUsage(),
            run_fn=fake_run,
            plat="linux",
            out=out,
        )
        self.assertEqual(code, 0)
        text = out.getvalue()
        self.assertIn("sccache", text)
        self.assertIn("75.50% (Rust: 62.00%)", text)
        self.assertIn("fast linker: mold", text)
        self.assertIn("100.0 GiB free", text)
        self.assertIn("1/4 targets cached", text)
        self.assertIn("cargo metadata: ok (2 workspace packages)", text)
        self.assertIn("HEALTHY", text)
        # Verify timeout=2 for sccache and timeout=5 for cargo metadata.
        self.assertEqual(calls[0][1], 2)
        self.assertEqual(calls[1][1], 5)

    def test_doctor_warns_under_30_gib_and_missing_sccache_but_exits_0(self) -> None:
        def fake_run(cmd, **kwargs):
            return subprocess.CompletedProcess(cmd, 0, stdout=json.dumps({"packages": []}), stderr="")

        DiskUsage = type("DiskUsage", (), {"free": int(15 * 1024**3)})
        out = io.StringIO()
        code = fleet.run_doctor(
            root=self.root,
            env={},
            which_fn=lambda name: "/usr/bin/cargo" if name == "cargo" else None,
            disk_usage_fn=lambda _: DiskUsage(),
            run_fn=fake_run,
            plat="linux",
            out=out,
        )
        self.assertEqual(code, 0)
        text = out.getvalue()
        self.assertIn("[WARN] sccache", text)
        self.assertIn("[WARN] fast linker", text)
        self.assertIn("[WARN] disk: 15.0 GiB free", text)
        self.assertIn("HEALTHY", text)

    def test_doctor_exits_1_on_missing_cargo_or_critical_disk_or_metadata_failure(self) -> None:
        DiskOk = type("DiskOk", (), {"free": int(50 * 1024**3)})
        DiskCrit = type("DiskCrit", (), {"free": int(2 * 1024**3)})

        # Missing cargo -> exit 1
        out1 = io.StringIO()
        code1 = fleet.run_doctor(
            root=self.root,
            env={},
            which_fn=lambda _: None,
            disk_usage_fn=lambda _: DiskOk(),
            run_fn=lambda *a, **k: self.fail("should not invoke subprocess"),
            plat="darwin",
            out=out1,
        )
        self.assertEqual(code1, 1)
        self.assertIn("[FAIL] cargo", out1.getvalue())

        # Disk < 5 GiB -> exit 1
        out2 = io.StringIO()
        code2 = fleet.run_doctor(
            root=self.root,
            env={},
            which_fn=lambda name: "/usr/bin/cargo" if name == "cargo" else None,
            disk_usage_fn=lambda _: DiskCrit(),
            run_fn=lambda cmd, **k: subprocess.CompletedProcess(cmd, 0, stdout='{"packages":[]}', stderr=""),
            plat="darwin",
            out=out2,
        )
        self.assertEqual(code2, 1)
        self.assertIn("[FAIL] disk: 2.0 GiB free", out2.getvalue())

        # cargo metadata failure -> exit 1
        out3 = io.StringIO()
        code3 = fleet.run_doctor(
            root=self.root,
            env={},
            which_fn=lambda name: "/usr/bin/cargo" if name == "cargo" else None,
            disk_usage_fn=lambda _: DiskOk(),
            run_fn=lambda cmd, **k: subprocess.CompletedProcess(cmd, 101, stdout="", stderr="error: manifest broken"),
            plat="darwin",
            out=out3,
        )
        self.assertEqual(code3, 1)
        self.assertIn("[FAIL] cargo metadata", out3.getvalue())

        # sccache timeout is non-fatal (exit 0), while cargo metadata timeout is critical (exit 1)
        def timeout_sccache(cmd, **k):
            if "sccache" in cmd[0]:
                raise subprocess.TimeoutExpired(cmd, 2)
            return subprocess.CompletedProcess(cmd, 0, stdout='{"packages":[]}', stderr="")

        out4 = io.StringIO()
        code4 = fleet.run_doctor(
            root=self.root,
            env={},
            which_fn=lambda name: f"/usr/bin/{name}" if name in ("cargo", "sccache") else None,
            disk_usage_fn=lambda _: DiskOk(),
            run_fn=timeout_sccache,
            plat="darwin",
            out=out4,
        )
        self.assertEqual(code4, 0)
        self.assertIn("[WARN] sccache", out4.getvalue())

    def test_main_doctor_dispatches_without_building(self) -> None:
        with patch.object(sys, "argv", ["fleet", "--doctor"]), \
                patch.object(fleet, "run_doctor", return_value=0) as doc, \
                patch.object(fleet, "build_test_binaries", side_effect=AssertionError("must not build")):
            self.assertEqual(fleet.main(), 0)
        doc.assert_called_once()


if __name__ == "__main__":
    unittest.main()
