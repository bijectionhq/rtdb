"""Exercise fleet scheduling without building or running simulation binaries."""

import importlib.util
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("fleet", Path(__file__).with_name("run-dst-fleet.py"))
fleet = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fleet)


def panic(seed, site=17, code="LostWrite", mask=""):
    return (
        f"thread 'worker' ({seed}) panicked at src/check.rs:{site}:9:\n"
        f"seed={seed} LSN({seed * 23}) timestamp=2026-03-01T10:21:{seed:02}.123Z\n"
        f"anomaly_code: {code}\n"
        f"Replay: RTDB_SIM_ADAPTIVE_STEPS=1 RTDB_DST_SEED={seed}{mask}\n"
        "thread 'sweep' panicked at src/join.rs:20:4:\nworker failed\n"
    )


class FleetTests(unittest.TestCase):
    def test_signature(self):
        signature = fleet.failure_signature(panic(1))
        self.assertIn("src/check.rs:17", signature)
        self.assertIn("LostWrite", signature)
        self.assertEqual(signature, fleet.failure_signature(panic(23)))
        self.assertNotEqual(signature, fleet.failure_signature(panic(1, site=18)))
        self.assertNotEqual(signature, fleet.failure_signature(panic(1, code="LostAck")))
        self.assertNotEqual(fleet.failure_signature("code=100"), fleet.failure_signature("code=101"))
        self.assertEqual(fleet.failure_signature("failure seed=7"), fleet.failure_signature("failure seed=9"))

    def test_options(self):
        parser = fleet.argument_parser()
        defaults = parser.parse_args([])
        self.assertEqual(defaults.shrink_mode, "unique")
        self.assertFalse(defaults.no_sccache)
        self.assertTrue(defaults.buggify)
        for mode in ("none", "inline", "unique"):
            args = parser.parse_args(["--shrink-mode", mode, "--no-sccache", "--no-buggify"])
            self.assertEqual(args.shrink_mode, mode)
            self.assertTrue(args.no_sccache)
            self.assertFalse(args.buggify)
        with redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            parser.parse_args(["--shrink-mode", "always"])

    def test_workers_scale_at_parser_creation_and_explicit_counts_are_uncapped(self):
        with patch.dict(os.environ, {}, clear=True):
            for cpus, expected in ((None, 4), (1, 1), (10, 10), (96, 16)):
                with self.subTest(cpus=cpus), patch.object(os, "cpu_count", return_value=cpus):
                    self.assertEqual(fleet.argument_parser().parse_args([]).workers, expected)
            os.environ["RTDB_DST_WORKERS"] = "23"
            parser = fleet.argument_parser()
            self.assertEqual(parser.parse_args([]).workers, 23)
            self.assertEqual(parser.parse_args(["--workers", "64"]).workers, 64)

    def test_invalid_worker_default_only_matters_without_an_explicit_count(self):
        for value in ("0", "-2", "many"):
            with self.subTest(value=value), patch.dict(os.environ, {"RTDB_DST_WORKERS": value}), \
                    patch.object(sys, "argv", ["fleet"]), redirect_stderr(io.StringIO()), \
                    patch.object(fleet, "build_test_binaries", side_effect=AssertionError("unexpected build")):
                self.assertEqual(fleet.argument_parser().parse_args(["--workers", "7"]).workers, 7)
                with self.assertRaises(SystemExit) as error:
                    fleet.main()
                self.assertEqual(error.exception.code, 2)

    def test_pgo_rejects_conflicting_flags_and_invalid_build_paths_before_cargo(self):
        with tempfile.TemporaryDirectory() as tmp:
            profile = Path(tmp) / "merged.profdata"
            profile.write_bytes(b"profile")
            for flags in (
                ["--pgo-generate", tmp, "--pgo-use", str(profile)],
                ["--pgo-use", str(Path(tmp) / "missing")],
                ["--pgo-use", tmp],
                ["--pgo-generate", str(profile)],
                ["--pgo-generate", str(fleet.ROOT / "target" / "profiles")],
            ):
                with self.subTest(flags=flags), patch.object(sys, "argv", ["fleet", *flags]), \
                        patch.object(fleet.subprocess, "Popen", side_effect=AssertionError("unexpected process")), \
                        redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
                    fleet.main()
                self.assertEqual(error.exception.code, 2)

    def test_pgo_build_preserves_cargo_flags_and_tracks_replaced_profdata(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            raw = root / "raw"
            merged = root / "merged.profdata"
            artifact = {"reason": "compiler-artifact", "target": {"name": "sim"}, "executable": str(root / "sim")}
            output_dirs = []
            for mode, path, key, separator, profile in (
                ("generate", raw, "RUSTFLAGS", " ", None),
                ("use", merged, "RUSTFLAGS", " ", b"first"),
                ("use", merged, "CARGO_ENCODED_RUSTFLAGS", "\x1f", b"second"),
            ):
                if profile:
                    merged.write_bytes(profile)
                initial = separator.join(["-Ctarget-cpu=native", "-Clink-arg=-fuse-ld=mold"])
                with self.subTest(mode=mode), patch.dict(os.environ, {key: initial}, clear=True), \
                        patch.object(fleet, "host_target_triple", return_value="aarch64-unknown-linux-gnu"), \
                        patch.object(fleet.subprocess, "Popen") as popen, \
                        redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                    proc = popen.return_value.__enter__.return_value
                    proc.stdout = io.StringIO(json.dumps(artifact) + "\n")
                    proc.wait.return_value = 0
                    args = fleet.argument_parser().parse_args([f"--pgo-{mode}", os.path.relpath(path)])
                    pgo = fleet.resolve_pgo(args)
                    fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=False, sancov=True, pgo=pgo)
                    cmd = popen.call_args.args[0]
                    self.assertIn("--target", cmd)
                    if mode == "use":
                        output_dirs.append(cmd[cmd.index("--target-dir") + 1])
                    env = popen.call_args.kwargs["env"]
                    self.assertEqual(os.environ[key], initial)
                    self.assertIn(initial, env[key])
                    flags = env[key].split(separator)
                    self.assertIn("tokio_unstable", flags)
                    self.assertEqual(flags[-1], f"-Cprofile-{mode}={path}")
                    self.assertEqual(env["RUSTC_WRAPPER"], str(fleet.SANCOV_WRAPPER))
            self.assertTrue(raw.is_dir())
            self.assertNotEqual(output_dirs[0], output_dirs[1])

    def test_fast_crypto_features_and_staging(self):
        parser = fleet.argument_parser()
        self.assertFalse(parser.parse_args([]).fast_crypto)
        self.assertTrue(parser.parse_args(["--fast-crypto"]).fast_crypto)
        self.assertEqual(fleet.feature_args(False, False), [])
        self.assertEqual(fleet.feature_args(False, True), ["--features", "dst-fast-crypto"])
        self.assertEqual(fleet.feature_args(True, True), ["--features", "rtdb-buggify/buggify,dst-fast-crypto"])
        binary = fleet.staged_binary(Path("bin"), "sim", "dst", True, True)
        self.assertEqual(binary.name, "sim-dst-buggify-fast-crypto")

    def test_build_environment(self):
        artifact = {"reason": "compiler-artifact", "target": {"name": "sim"}, "executable": "/sim"}

        def fake_popen_factory(stdout_text):
            class _FakeProc:
                def __init__(self):
                    self.stdout = io.StringIO(stdout_text)

                def wait(self):
                    return 0

                def __enter__(self):
                    return self

                def __exit__(self, exc_type, exc, tb):
                    return False

            return lambda *a, **k: _FakeProc()

        for initial, detect, expected in [({}, True, "/bin/sccache"), ({}, False, None),
                                          ({"RUSTC_WRAPPER": "custom"}, True, "custom"),
                                          ({"RUSTC_WRAPPER": ""}, True, "")]:
            with patch.dict(os.environ, initial, clear=True), \
                    patch.object(fleet.shutil, "which", side_effect=lambda name: "/bin/sccache" if name == "sccache" else None), \
                    patch.object(fleet.subprocess, "Popen", side_effect=fake_popen_factory(json.dumps(artifact) + "\n")) as popen, \
                    redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=detect)
                env = popen.call_args.kwargs["env"]
                self.assertEqual(env.get("RUSTC_WRAPPER"), expected)
                self.assertEqual(env.get("CARGO_INCREMENTAL"), "0")
                self.assertEqual(popen.call_args.args[0][-2:], ["--features", "rtdb-buggify/buggify"])
                self.assertIn("--message-format=json-render-diagnostics", popen.call_args.args[0])
                if expected and "sccache" in expected:
                    rustflags = env.get("RUSTFLAGS", "") or env.get("CARGO_ENCODED_RUSTFLAGS", "")
                    self.assertNotIn(str(fleet.ROOT.resolve()), rustflags)

        passthrough = {
            "SCCACHE_BUCKET": "bijection-sccache-227022023689-eu-north-1",
            "SCCACHE_REGION": "eu-north-1",
            "SCCACHE_S3_KEY_PREFIX": "rust-v1/",
            "CARGO_HOME": "/tmp/cargo-home",
        }
        with patch.dict(os.environ, passthrough, clear=True), \
                patch.object(fleet.shutil, "which", side_effect=lambda name: "/bin/sccache" if name == "sccache" else None), \
                patch.object(fleet.subprocess, "Popen", side_effect=fake_popen_factory(json.dumps(artifact) + "\n")) as popen, \
                redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=True)
            env = popen.call_args.kwargs["env"]
            for key, value in passthrough.items():
                self.assertEqual(env.get(key), value)

    def test_modes_and_post_sweep_receipt(self):
        for mode in ("unique", "none", "inline"):
            sweeps = []
            retries = []
            shrinks = []

            def execute(binary, test, env, nocapture, cpu_secs=None):
                self.assertTrue(nocapture)
                self.assertEqual(binary, Path("/wire"))
                if "RTDB_DST_SEED" in env:
                    self.assertEqual(len(sweeps), 6)
                    self.assertEqual(env["RTDB_DST_NO_SHRINK"], "0")
                    self.assertEqual(env["RTDB_SIM_ADAPTIVE_STEPS"], "1")
                    seed = int(env["RTDB_DST_SEED"])
                    shrinks.append((test, seed))
                else:
                    seed = int(env["RTDB_SIM_WIRE_FIRST"])
                    if (test, seed) in sweeps:
                        self.assertEqual(env["RTDB_DST_NO_SHRINK"], "1")
                        retries.append((test, seed))
                    else:
                        self.assertEqual(env["RTDB_DST_NO_SHRINK"], "0" if mode == "inline" else "1")
                        sweeps.append((test, seed))
                mask = " RTDB_DST_MASK=2,4" if env["RTDB_DST_NO_SHRINK"] == "0" else ""
                return False, 0.1, panic(seed, site=18 if seed == 3 else 17, mask=mask)

            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "receipt.json"
                argv = ["fleet", "--sim-seeds", "0", "--model-seeds", "0", "--wire-seeds", "3",
                        "--fast-crypto", "--no-replay", "--receipt", str(path), "--shrink-mode", mode, "--artifacts-dir", tmp]
                with patch.object(sys, "argv", argv), redirect_stdout(io.StringIO()) as table, \
                        redirect_stderr(io.StringIO()), patch.object(fleet, "run_test_filter", execute), \
                        patch.object(fleet, "build_test_binaries", return_value={"sim_wire": Path("/wire")}):
                    self.assertEqual(fleet.main(), 1)
                self.assertIn("unique_failures", table.getvalue())
                self.assertEqual(len(sweeps), 6)
                self.assertCountEqual(retries, sweeps)
                self.assertEqual(json.loads(path.read_text())["replay"], {
                    "rate": 0, "sampled": 0, "failure_attempts": 6, "failures_reproduced": 6,
                })
                self.assertCountEqual(shrinks, [pair for pair in sweeps if pair[1] != 2] if mode == "unique" else [])
                for entry in json.loads(path.read_text())["suites"].values():
                    receipt = entry["receipt"]
                    self.assertEqual(receipt["unique_failures"], 2)
                    self.assertEqual([f["seed"] for f in receipt["failures"]], [1, 2, 3])
                    for failure in receipt["failures"]:
                        masked = mode == "inline" or (mode == "unique" and failure["seed"] != 2)
                        self.assertIn("--features rtdb-buggify/buggify,dst-fast-crypto", failure["command"])
                        self.assertEqual("RTDB_DST_MASK=2,4" in failure["command"], masked)
                        self.assertEqual("mask" in failure, masked)

    def test_invalid_replay_never_replaces_seed_or_retries_duplicate(self):
        suite = fleet.Suite("sim", Path("sim"), "sweep", 2, "RTDB_SIM", "RECEIPT")
        results = [fleet.ShardResult(i, 1, 0, 1, False, None, panic(i)) for i in (1, 2)]
        results.append(fleet.ShardResult(3, 1, 0, 1, False, None, "no seed"))
        results.append(fleet.ShardResult(4, 1, 0, 1, False, None, panic(99, site=88)))
        for output in ("", panic(1), panic(2, mask=" RTDB_DST_MASK=none"), panic(1, 99, mask=" RTDB_DST_MASK=3")):
            with patch.object(fleet, "run_test_filter", return_value=(False, 1, output)) as run, \
                    redirect_stderr(io.StringIO()), redirect_stdout(io.StringIO()):
                failures = fleet.summarize_suite(suite, results)["receipt"]["failures"]
                run.assert_called_once()
                self.assertEqual(failures[0]["seed"], 1)
                self.assertNotIn("mask", failures[0])

    def test_sancov_features_staging_and_workspace_wrapper(self):
        parser = fleet.argument_parser()
        self.assertFalse(parser.parse_args([]).sancov)
        self.assertTrue(parser.parse_args(["--sancov"]).sancov)
        self.assertEqual(
            fleet.feature_args(True, False, True),
            ["--features", "rtdb-buggify/buggify,rtdb-guidance/sancov"],
        )
        binary = fleet.staged_binary(Path("bin"), "sim_tree", "dst", True, False, True)
        self.assertEqual(binary.name, "sim_tree-dst-buggify-sancov")

        env = {"RUSTC_WRAPPER": "/opt/homebrew/bin/sccache", "RUSTFLAGS": "-C target-cpu=native"}
        fleet.apply_sancov_env(env, sancov=True)
        self.assertEqual(env["RUSTC_WRAPPER"], str(fleet.SANCOV_WRAPPER))
        self.assertEqual(env["DST_INNER_RUSTC_WRAPPER"], "/opt/homebrew/bin/sccache")
        self.assertEqual(env["DST_WORKSPACE_ROOT"], str(fleet.ROOT))
        self.assertEqual(env["CARGO_INCREMENTAL"], "0")
        # Third-party crates stay uninstrumented: RUSTFLAGS must NOT carry global sancov-module.
        self.assertNotIn("sancov-module", env["RUSTFLAGS"])
        self.assertEqual(env["RUSTFLAGS"], "-C target-cpu=native")

        artifact = {"reason": "compiler-artifact", "target": {"name": "sim_tree"}, "executable": "/sim_tree"}

        class _FakeProc:
            def __init__(self):
                self.stdout = io.StringIO(json.dumps(artifact) + "\n")

            def wait(self):
                return 0

            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return False

        with patch.dict(os.environ, {}, clear=True), \
                patch.object(fleet.shutil, "which", side_effect=lambda name: "/opt/homebrew/bin/sccache" if name == "sccache" else None), \
                patch.object(fleet.subprocess, "Popen", side_effect=lambda *a, **k: _FakeProc()) as popen, \
                redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            fleet.build_test_binaries("dst", True, 2, ("sim_tree",), use_sccache=True, sancov=True, use_fast_linker=False)
            cmd = popen.call_args.args[0]
            self.assertIn("-p", cmd)
            self.assertEqual(cmd[cmd.index("-p") + 1], "rtdb-sim")
            self.assertIn("--test", cmd)
            self.assertEqual(cmd[cmd.index("--test") + 1], "sim_tree")
            self.assertNotIn("--target", cmd)
            build_env = popen.call_args.kwargs["env"]
            self.assertEqual(build_env["RUSTC_WRAPPER"], str(fleet.SANCOV_WRAPPER))
            self.assertEqual(build_env["DST_INNER_RUSTC_WRAPPER"], "/opt/homebrew/bin/sccache")
            self.assertNotIn("sancov-module", build_env.get("RUSTFLAGS", ""))

        # Replay command for sim_tree points at -p rtdb-sim.
        suite = fleet.Suite("sim_tree", Path("sim_tree"), "sim_tree_seeded_fleet_sweep", 1, "RTDB_SIM_TREE", "RECEIPT", "sim_tree")
        failure = fleet.ShardResult(1, 1, 0, 1, False, None, "Replay: RTDB_DST_SEED=1 RTDB_DST_MASK=2\n")
        with redirect_stderr(io.StringIO()), redirect_stdout(io.StringIO()):
            entry = fleet.summarize_suite(suite, [failure], profile="dst", sancov=True)
        self.assertIn("-p rtdb-sim --test sim_tree", entry["receipt"]["failures"][0]["command"])

    def test_fast_linker_autodetection_and_override(self):
        env_linux = {}
        with patch.object(fleet.shutil, "which", side_effect=lambda name: "/usr/bin/mold" if name == "mold" else None):
            self.assertEqual(fleet.apply_fast_linker_env(env_linux, platform="linux"), "mold")
        self.assertIn("-C link-arg=-fuse-ld=mold", env_linux["RUSTFLAGS"])

        env_linux_lld = {}
        with patch.object(fleet.shutil, "which", side_effect=lambda name: "/usr/bin/lld" if name == "lld" else None):
            self.assertEqual(fleet.apply_fast_linker_env(env_linux_lld, platform="linux"), "lld")
        self.assertIn("-C link-arg=-fuse-ld=lld", env_linux_lld["RUSTFLAGS"])

        env_mac = {}
        with patch.object(fleet.shutil, "which", side_effect=lambda name: "/opt/homebrew/bin/ld64.lld" if name == "ld64.lld" else None):
            self.assertIsNone(fleet.apply_fast_linker_env(env_mac, platform="darwin"))
        self.assertEqual(env_mac, {})

        env_custom = {"RUSTFLAGS": "-C link-arg=-fuse-ld=gold"}
        with patch.object(fleet.shutil, "which", return_value="/usr/bin/mold"):
            self.assertIsNone(fleet.apply_fast_linker_env(env_custom, platform="linux"))
        self.assertEqual(env_custom["RUSTFLAGS"], "-C link-arg=-fuse-ld=gold")

    def test_sim_tree_suite_scheduling(self):
        with tempfile.TemporaryDirectory() as tmp:
            receipt_file = Path(tmp) / "receipt.json"
            def fake_run(binary, test, env, nocapture, cpu_secs):
                self.assertEqual(binary, Path("/sim_tree"))
                self.assertEqual(test, "sim_tree_seeded_fleet_sweep")
                first = int(env["RTDB_SIM_TREE_FIRST"])
                count = int(env["RTDB_SIM_TREE_SEEDS"])
                receipt = {
                    "suite": "sim_tree",
                    "seeds": list(range(first, first + count)),
                    "seed_count": count,
                    "required_gates": ["failover_during_pending_wal_tail"],
                    "coverage_min_seeds": 1,
                    "sometimes_hits": {"failover_during_pending_wal_tail": 2},
                    "fast_crypto": False,
                    "replayed_seeds": [],
                    "buggify_compiled": False,
                    "buggify_sites": {},
                    "failures": [],
                }
                Path(env["RTDB_SIM_TREE_RECEIPT_PATH"]).write_text(json.dumps(receipt))
                return True, 0.2, ""

            argv = [
                "fleet",
                "--sim-seeds", "0",
                "--model-seeds", "0",
                "--wire-seeds", "0",
                "--tree-seeds", "2",
                "--shards", "2",
                "--sancov",
                "--receipt", str(receipt_file),
            ]
            with patch.object(sys, "argv", argv), \
                    redirect_stdout(io.StringIO()), \
                    redirect_stderr(io.StringIO()), \
                    patch.object(fleet, "build_test_binaries", return_value={"sim_tree": Path("/sim_tree")}) as build, \
                    patch.object(fleet, "run_test_filter", fake_run):
                self.assertEqual(fleet.main(), 0)
            self.assertTrue(build.call_args.kwargs["sancov"])
            summary = json.loads(receipt_file.read_text())
            self.assertTrue(summary["passed"])
            self.assertTrue(summary["sancov"])
            self.assertIn("sim_tree", summary["suites"])

    def test_a_test_without_an_end_is_stopped_and_named(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(fleet, "ROOT", Path(tmp)):
            def run(script):
                binary = Path(tmp) / "sim"
                binary.write_text(f"#!/bin/sh\necho started $2\n{script}\n")
                binary.chmod(0o755)
                return fleet.run_test_filter(binary, "sweep", {"RTDB_SIM_FIRST": "7"}, cpu_secs=1)
            # On a busy machine one second of the processor can take long.
            with patch.object(fleet, "WALL_FACTOR", 600):
                ok, _, output = run("while :; do :; done")
            self.assertFalse(ok)
            self.assertIn("started sweep", output)
            self.assertIn("NO END: sweep used its 1 s of processor time (RTDB_SIM_FIRST=7)", output)
            self.assertIn("NO END", fleet.failure_signature(output))
            with patch.object(fleet, "WALL_FACTOR", 2):
                ok, _, output = run("exec sleep 600")
            self.assertFalse(ok)
            self.assertIn("started sweep", output)
            self.assertIn("NO END: sweep waits (RTDB_SIM_FIRST=7)", output)
            self.assertEqual(run("exit 0")[0], True)
            ok, _, output = run("exit 3")
            self.assertFalse(ok)
            self.assertNotIn("NO END", output)

    def test_a_suite_that_came_to_no_fault_site_fails(self):
        def summary(sites):
            data = {
                "seeds": [1], "required_gates": [], "coverage_min_seeds": 8, "sometimes_hits": {},
                "buggify_compiled": True, "buggify_sites": sites, "failures": [],
            }
            suite = fleet.Suite("sim", Path("/sim"), "sweep", 1, "RTDB_SIM", "RTDB_SIM_RECEIPT_PATH", "sim")
            with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                return fleet.summarize_suite(suite, [fleet.ShardResult(1, 1, 0.0, 1.0, True, data, "")])
        counts = {"active_seeds": 0, "hits": 0, "fires": 0}
        self.assertTrue(summary({"a": counts | {"hits": 1}})["passed"])
        for sites in ({}, {"a": counts}):
            entry = summary(sites)
            self.assertFalse(entry["passed"])
            self.assertIn("FAULT SITES NOT MEASURED in sim", entry["receipt"]["failures"][0]["signature"])


class TestFrontierS3(unittest.TestCase):
    SAMPLE_A = "dst-run/1\nsuite rtdb-cluster\nsteps 4\n1 0 1 fault\n"
    SAMPLE_B = "dst-run/1\nsuite rtdb-cluster\nsteps 6\n2 0 2 fault\n"

    def test_resolve_frontier_s3_config(self) -> None:
        self.assertIsNone(fleet.resolve_frontier_s3_config({}, enabled=False))
        cfg = fleet.resolve_frontier_s3_config(
            {"SCCACHE_BUCKET": "my-bucket", "SCCACHE_REGION": "eu-north-1"},
            enabled=True,
            which_fn=lambda _: "/usr/bin/aws",
        )
        assert cfg is not None
        self.assertEqual(cfg["uri"], "s3://my-bucket/dst-frontier-v2/rtdb/rtdb-cluster/frontier.txt")
        self.assertEqual(cfg["rw_mode"], "READ_ONLY")

        cfg_rw = fleet.resolve_frontier_s3_config(
            {},
            uri_override="s3://custom/rtdb.txt",
            rw_mode_override="READ_WRITE",
            which_fn=lambda _: "/usr/bin/aws",
        )
        assert cfg_rw is not None
        self.assertEqual(cfg_rw["uri"], "s3://custom/rtdb.txt")
        self.assertEqual(cfg_rw["rw_mode"], "READ_WRITE")

    def test_merge_and_upload_fail_open(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            s1 = root / "s1.txt"
            s2 = root / "s2.txt"
            seed = root / "seed.txt"
            out = root / "merged.txt"
            s1.write_text(self.SAMPLE_A, encoding="utf-8")
            s2.write_text(self.SAMPLE_B + self.SAMPLE_A, encoding="utf-8")
            seed.write_text(self.SAMPLE_A, encoding="utf-8")
            count = fleet.merge_frontier_files([s1, s2], seed, out, limit=2)
            self.assertEqual(count, 2)
            self.assertEqual(fleet.split_frontier_recordings(out.read_text(encoding="utf-8")), [self.SAMPLE_A, self.SAMPLE_B])

            cfg_ro = {
                "aws_bin": "/usr/bin/aws",
                "region": "eu-north-1",
                "uri": "s3://b/dst-frontier-v2/rtdb/rtdb-cluster/frontier.txt",
                "rw_mode": "READ_ONLY",
            }
            miss = subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr="404")
            self.assertFalse(fleet.download_frontier_s3(cfg_ro, root / "dl.txt", runner=lambda *a, **k: miss))
            self.assertFalse(fleet.upload_frontier_s3(cfg_ro, out, runner=lambda *a, **k: self.fail("RO must not upload")))

            cfg_rw = {**cfg_ro, "rw_mode": "READ_WRITE"}
            ok = subprocess.CompletedProcess(args=[], returncode=0, stdout="", stderr="")
            self.assertTrue(fleet.upload_frontier_s3(cfg_rw, out, runner=lambda *a, **k: ok))
