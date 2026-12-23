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
                    patch.object(fleet, "ensure_sccache_healthy", return_value=True), \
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
                    self.assertNotIn(str(fleet.ROOT.resolve()), rustflags)

        passthrough = {
            "SCCACHE_BUCKET": "bijection-sccache-227022023689-eu-north-1",
            "SCCACHE_REGION": "eu-north-1",
            "SCCACHE_S3_KEY_PREFIX": "rust-v1/",
            "CARGO_HOME": "/tmp/cargo-home",
        }
        with patch.dict(os.environ, passthrough, clear=True), \
                patch.object(fleet.shutil, "which", return_value="/bin/sccache"), \
                patch.object(fleet, "ensure_sccache_healthy", return_value=True), \
                patch.object(fleet.subprocess, "run") as run, redirect_stdout(io.StringIO()):
            run.return_value.returncode = 0
            run.return_value.stdout = json.dumps(artifact)
            fleet.build_test_binaries("dst", True, 2, ("sim",), use_sccache=True)
            env = run.call_args.kwargs["env"]
            for key, value in passthrough.items():
                self.assertEqual(env.get(key), value)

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

    def test_sancov_features_staging_and_workspace_wrapper(self):
        parser = fleet.argument_parser()
        self.assertFalse(parser.parse_args([]).sancov)
        self.assertTrue(parser.parse_args(["--sancov"]).sancov)
        self.assertEqual(
            fleet.feature_args(True, False, True),
            ["--features", "rtdb-effects/buggify,rtdb-effects/sancov"],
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
        with patch.dict(os.environ, {}, clear=True), \
                patch.object(fleet.shutil, "which", side_effect=lambda name: "/opt/homebrew/bin/sccache" if name == "sccache" else None), \
                patch.object(fleet, "ensure_sccache_healthy", return_value=True), \
                patch.object(fleet.subprocess, "run") as run, redirect_stdout(io.StringIO()):
            run.return_value.returncode = 0
            run.return_value.stdout = json.dumps(artifact)
            fleet.build_test_binaries("dst", True, 2, ("sim_tree",), use_sccache=True, sancov=True, use_fast_linker=False)
            cmd = run.call_args.args[0]
            self.assertIn("-p", cmd)
            self.assertEqual(cmd[cmd.index("-p") + 1], "rtdb-sim")
            self.assertIn("--test", cmd)
            self.assertEqual(cmd[cmd.index("--test") + 1], "sim_tree")
            self.assertNotIn("--target", cmd)
            build_env = run.call_args.kwargs["env"]
            self.assertEqual(build_env["RUSTC_WRAPPER"], str(fleet.SANCOV_WRAPPER))
            self.assertEqual(build_env["DST_INNER_RUSTC_WRAPPER"], "/opt/homebrew/bin/sccache")
            self.assertNotIn("sancov-module", build_env.get("RUSTFLAGS", ""))

        # Replay command for sim_tree points at -p rtdb-sim.
        suite = fleet.Suite("sim_tree", Path("sim_tree"), "sim_tree_seeded_fleet_sweep", 1, "RTDB_SIM_TREE", "RECEIPT", "sim_tree")
        failure = fleet.ShardResult(1, 1, 0, 1, False, None, "Replay: RTDB_DST_SEED=1 RTDB_DST_MASK=2\n")
        with redirect_stderr(io.StringIO()), redirect_stdout(io.StringIO()):
            entry = fleet.summarize_suite(suite, [failure], profile="dst", sancov=True)
        self.assertIn("-p rtdb-sim --test sim_tree", entry["receipt"]["failures"][0]["command"])

    def test_sccache_healthcheck_auto_heal_and_bypass(self):
        # Healthy sccache stays active.
        env_ok = {"RUSTC_WRAPPER": "/opt/homebrew/bin/sccache"}
        with patch.object(fleet, "_probe_sccache", return_value=True):
            self.assertTrue(fleet.ensure_sccache_healthy(env_ok, timeout_secs=3.0, platform="darwin"))
        self.assertEqual(env_ok["RUSTC_WRAPPER"], "/opt/homebrew/bin/sccache")

        # Wedged sccache auto-heals via launchctl kickstart on macOS.
        env_kick = {"RUSTC_WRAPPER": "/opt/homebrew/bin/sccache"}
        with patch.object(fleet, "_probe_sccache", side_effect=[False, True]), \
                patch.object(fleet.shutil, "which", return_value="/bin/launchctl"), \
                patch.object(fleet.subprocess, "run") as run, redirect_stdout(io.StringIO()):
            self.assertTrue(fleet.ensure_sccache_healthy(env_kick, timeout_secs=3.0, platform="darwin"))
            kick_cmd = run.call_args.args[0]
            self.assertEqual(kick_cmd[:3], ["/bin/launchctl", "kickstart", "-k"])
            self.assertTrue(kick_cmd[3].endswith("/com.bijection.sccache"))
        self.assertEqual(env_kick["RUSTC_WRAPPER"], "/opt/homebrew/bin/sccache")

        # Permanently wedged sccache cleanly bypasses RUSTC_WRAPPER="".
        env_dead = {"RUSTC_WRAPPER": "/usr/bin/sccache"}
        with patch.object(fleet, "_probe_sccache", return_value=False), \
                patch.object(fleet.subprocess, "run") as run, redirect_stderr(io.StringIO()) as err:
            self.assertFalse(fleet.ensure_sccache_healthy(env_dead, timeout_secs=3.0, platform="linux"))
            self.assertEqual([c.args[0][1] for c in run.call_args_list], ["--stop-server", "--start-server"])
        self.assertEqual(env_dead["RUSTC_WRAPPER"], "")
        self.assertIn("bypassing RUSTC_WRAPPER", err.getvalue())

        # Non-sccache wrappers are untouched.
        env_other = {"RUSTC_WRAPPER": "/usr/bin/custom-wrapper"}
        with patch.object(fleet, "_probe_sccache") as probe:
            self.assertTrue(fleet.ensure_sccache_healthy(env_other))
            probe.assert_not_called()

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
            self.assertEqual(fleet.apply_fast_linker_env(env_mac, platform="darwin"), "ld64.lld")
        self.assertIn("-C link-arg=-fuse-ld=/opt/homebrew/bin/ld64.lld", env_mac["RUSTFLAGS"])

        env_custom = {"RUSTFLAGS": "-C link-arg=-fuse-ld=gold"}
        with patch.object(fleet.shutil, "which", return_value="/usr/bin/mold"):
            self.assertIsNone(fleet.apply_fast_linker_env(env_custom, platform="linux"))
        self.assertEqual(env_custom["RUSTFLAGS"], "-C link-arg=-fuse-ld=gold")

    def test_frontier_merge_and_s3_sync_with_offline_fallback(self):
        c1 = {
            "version": 1,
            "records": [
                {
                    "suite": "sim_tree",
                    "depth": 3,
                    "rarity_score_milli": 5000,
                    "feature_mask": 0b0101,
                    "edge_count": 120,
                    "root_seed": 7,
                    "steps": [{"depth": 1, "step_offset": 0, "mutation": "CrashBeforeFsync", "child_seed": 11}],
                },
                {
                    "suite": "sim_tree",
                    "depth": 1,
                    "rarity_score_milli": 1000,
                    "feature_mask": 0b0001,
                    "edge_count": 20,
                    "root_seed": 1,
                    "steps": [],
                },
            ],
        }
        c2 = {
            "version": 1,
            "records": [
                {
                    "suite": "sim_tree",
                    "depth": 3,
                    "rarity_score_milli": 6200,
                    "feature_mask": 0b1000,
                    "edge_count": 150,
                    "root_seed": 7,
                    "steps": [{"depth": 1, "step_offset": 0, "mutation": "CrashBeforeFsync", "child_seed": 11}],
                },
                {
                    "suite": "vopr_tree",
                    "depth": 4,
                    "rarity_score_milli": 9100,
                    "feature_mask": 0b1111,
                    "edge_count": 400,
                    "root_seed": 42,
                    "steps": [],
                },
            ],
        }
        merged = fleet.merge_frontier_corpora([c1, c2], max_entries=2)
        self.assertEqual(len(merged["records"]), 2)
        self.assertEqual(merged["records"][0]["suite"], "vopr_tree")
        self.assertEqual(merged["records"][1]["root_seed"], 7)
        self.assertEqual(merged["records"][1]["rarity_score_milli"], 6200)
        self.assertEqual(merged["records"][1]["feature_mask"], 0b1101)

        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "frontier.json"
            with patch.object(fleet.shutil, "which", return_value=None), redirect_stderr(io.StringIO()):
                self.assertFalse(fleet.download_frontier_s3(fleet.DEFAULT_FRONTIER_S3_URI, dest))
                fleet.save_frontier_file(dest, merged)
                self.assertFalse(fleet.upload_frontier_s3(dest, fleet.DEFAULT_FRONTIER_S3_URI, "READ_WRITE"))
            with patch.object(fleet.shutil, "which", return_value="/usr/bin/aws"), \
                    patch.object(fleet.subprocess, "run") as run:
                run.return_value.returncode = 0
                run.return_value.stderr = ""
                self.assertFalse(fleet.upload_frontier_s3(dest, fleet.DEFAULT_FRONTIER_S3_URI, "READ_ONLY"))
                run.assert_not_called()
                self.assertTrue(fleet.upload_frontier_s3(dest, fleet.DEFAULT_FRONTIER_S3_URI, "READ_WRITE"))
                run.assert_called_once()

    def test_sim_tree_suite_scheduling_and_frontier_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            frontier_file = Path(tmp) / "frontier.json"
            receipt_file = Path(tmp) / "receipt.json"
            fleet.save_frontier_file(
                frontier_file,
                {
                    "version": 1,
                    "records": [
                        {
                            "suite": "sim_tree",
                            "depth": 2,
                            "rarity_score_milli": 3000,
                            "feature_mask": 0b11,
                            "edge_count": 50,
                            "root_seed": 99,
                            "steps": [],
                        }
                    ],
                },
            )

            def fake_run(binary, test, env, nocapture):
                self.assertEqual(binary, Path("/sim_tree"))
                self.assertEqual(test, "sim_tree_seeded_fleet_sweep")
                self.assertIn("RTDB_VOPR_FRONTIER_FILE", env)
                shard_frontier = Path(env["RTDB_VOPR_FRONTIER_FILE"])
                self.assertTrue(shard_frontier.is_file())
                first = int(env["RTDB_SIM_TREE_FIRST"])
                count = int(env["RTDB_SIM_TREE_SEEDS"])
                fleet.save_frontier_file(
                    shard_frontier,
                    {
                        "version": 1,
                        "records": [
                            {
                                "suite": "sim_tree",
                                "depth": 3,
                                "rarity_score_milli": 7500 + first,
                                "feature_mask": 0b11111,
                                "edge_count": 200 + first,
                                "root_seed": first,
                                "steps": [
                                    {
                                        "depth": 1,
                                        "step_offset": 0,
                                        "mutation": "CrashBeforeFsync",
                                        "child_seed": first * 10,
                                    }
                                ],
                            }
                        ],
                    },
                )
                receipt = {
                    "suite": "sim_tree",
                    "seeds": list(range(first, first + count)),
                    "seed_count": count,
                    "required_gates": ["failover_during_pending_wal_tail"],
                    "coverage_min_seeds": 1,
                    "sometimes_hits": {"failover_during_pending_wal_tail": 2},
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
                "--frontier-file", str(frontier_file),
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
            merged = fleet.load_frontier_file(frontier_file)
            self.assertEqual(len(merged["records"]), 3)
            self.assertEqual(merged["records"][0]["depth"], 3)
