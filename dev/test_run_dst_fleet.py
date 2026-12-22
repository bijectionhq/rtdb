"""Exercise fleet scheduling without building or running simulation binaries."""

import importlib.util
import io
import json
import os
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

    def test_fast_crypto_features_and_staging(self):
        parser = fleet.argument_parser()
        self.assertFalse(parser.parse_args([]).fast_crypto)
        self.assertTrue(parser.parse_args(["--fast-crypto"]).fast_crypto)
        self.assertEqual(fleet.feature_args(False, False), [])
        self.assertEqual(fleet.feature_args(False, True), ["--features", "dst-fast-crypto"])
        self.assertEqual(fleet.feature_args(True, True), ["--features", "rtdb-effects/buggify,dst-fast-crypto"])
        binary = fleet.staged_binary(Path("bin"), "sim", "dst", True, True)
        self.assertEqual(binary.name, "sim-dst-buggify-fast-crypto")

    def test_build_environment(self):
        artifact = {"reason": "compiler-artifact", "target": {"name": "sim"}, "executable": "/sim"}
        for initial, detect, expected in [({}, True, "/bin/sccache"), ({}, False, None),
                                          ({"RUSTC_WRAPPER": "custom"}, True, "custom"),
                                          ({"RUSTC_WRAPPER": ""}, True, "")]:
            with patch.dict(os.environ, initial, clear=True), \
                    patch.object(fleet.shutil, "which", return_value="/bin/sccache"), \
                    patch.object(fleet.subprocess, "run") as run, redirect_stdout(io.StringIO()):
                run.return_value.returncode = 0
                run.return_value.stdout = json.dumps(artifact)
                fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=detect)
                env = run.call_args.kwargs["env"]
                self.assertEqual(env.get("RUSTC_WRAPPER"), expected)
                self.assertEqual(run.call_args.args[0][-2:], ["--features", "rtdb-effects/buggify"])
                if expected and "sccache" in expected:
                    self.assertEqual(env.get("CARGO_INCREMENTAL"), "0")
                    rustflags = env.get("RUSTFLAGS", "") or env.get("CARGO_ENCODED_RUSTFLAGS", "")
                    self.assertIn("--cfg", rustflags)
                    self.assertIn("tokio_unstable", rustflags)
                    self.assertIn(f"--remap-path-prefix={fleet.ROOT.resolve()}=/workspace", rustflags)

        passthrough = {
            "SCCACHE_BUCKET": "bijection-sccache-227022023689-eu-north-1",
            "SCCACHE_REGION": "eu-north-1",
            "SCCACHE_S3_KEY_PREFIX": "rust-v1/",
            "CARGO_HOME": "/tmp/cargo-home",
        }
        with patch.dict(os.environ, passthrough, clear=True), \
                patch.object(fleet.shutil, "which", return_value="/bin/sccache"), \
                patch.object(fleet.subprocess, "run") as run, redirect_stdout(io.StringIO()):
            run.return_value.returncode = 0
            run.return_value.stdout = json.dumps(artifact)
            fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=True)
            env = run.call_args.kwargs["env"]
            for key, value in passthrough.items():
                self.assertEqual(env.get(key), value)
            rustflags = env.get("RUSTFLAGS", "") or env.get("CARGO_ENCODED_RUSTFLAGS", "")
            self.assertIn(f"--remap-path-prefix={Path('/tmp/cargo-home').resolve()}=/cargo", rustflags)

    def test_modes_and_post_sweep_receipt(self):
        for mode in ("unique", "none", "inline"):
            sweeps = []
            shrinks = []

            def execute(binary, test, env, nocapture):
                self.assertTrue(nocapture)
                self.assertEqual(binary, Path("/wire"))
                if "RTDB_DST_SEED" in env:
                    self.assertEqual(len(sweeps), 6)
                    self.assertEqual(env["RTDB_DST_NO_SHRINK"], "0")
                    self.assertEqual(env["RTDB_SIM_ADAPTIVE_STEPS"], "1")
                    seed = int(env["RTDB_DST_SEED"])
                    shrinks.append((test, seed))
                else:
                    self.assertEqual(env["RTDB_DST_NO_SHRINK"], "0" if mode == "inline" else "1")
                    seed = int(env["RTDB_SIM_WIRE_FIRST"])
                    sweeps.append((test, seed))
                mask = " RTDB_DST_MASK=2,4" if env["RTDB_DST_NO_SHRINK"] == "0" else ""
                return False, 0.1, panic(seed, site=18 if seed == 3 else 17, mask=mask)

            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "receipt.json"
                argv = ["fleet", "--sim-seeds", "0", "--model-seeds", "0", "--wire-seeds", "3",
                        "--fast-crypto", "--receipt", str(path), "--shrink-mode", mode, "--artifacts-dir", tmp]
                with patch.object(sys, "argv", argv), redirect_stdout(io.StringIO()) as table, \
                        redirect_stderr(io.StringIO()), patch.object(fleet, "run_test_filter", execute), \
                        patch.object(fleet, "build_test_binaries", return_value={"sim_wire": Path("/wire")}):
                    self.assertEqual(fleet.main(), 1)
                self.assertIn("unique_failures", table.getvalue())
                self.assertEqual(len(sweeps), 6)
                self.assertCountEqual(shrinks, [pair for pair in sweeps if pair[1] != 2] if mode == "unique" else [])
                for entry in json.loads(path.read_text())["suites"].values():
                    receipt = entry["receipt"]
                    self.assertEqual(receipt["unique_failures"], 2)
                    self.assertEqual([f["seed"] for f in receipt["failures"]], [1, 2, 3])
                    for failure in receipt["failures"]:
                        masked = mode == "inline" or (mode == "unique" and failure["seed"] != 2)
                        self.assertIn("--features rtdb-effects/buggify,dst-fast-crypto", failure["command"])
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
