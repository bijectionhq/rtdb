"""Black-box checks against the run-dst-fleet.py receipt and CLI contracts."""

import json
import os
import runpy
import shlex
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

SCRIPT = Path(__file__).with_name("dst-spot-fleet.py")


def cli(*args, ok=True):
    result = subprocess.run([sys.executable, SCRIPT, *args], text=True, capture_output=True)
    if (result.returncode == 0) != ok:
        raise AssertionError(result.stderr or result.stdout)
    return result.stdout if ok else result.stderr


def worker(base, hits=0, elapsed=4):
    sites = {"restart": {"hits": 7, "fires": 2, "active_seeds": 3}}
    counts = {"rare": hits, "buggify_fired": 2}
    data = dict(suite="sim", seed_count=8, seeds=list(range(base, base + 8)),
                elapsed_secs=elapsed, sometimes_hits=counts, buggify_sites=sites,
                required_gates=["rare", "buggify_fired"], buggify_compiled=True, failures=[])
    entry = dict(receipt=data, seed_count=8, passed=bool(hits), elapsed_secs=elapsed,
                 missing_gates=[] if hits else ["rare"],
                 shards=[dict(first_seed=base, seed_count=8, passed=True)])
    return dict(seed_base=base, total_seeds=8, elapsed_secs=elapsed, passed=bool(hits),
                cargo_profile="dst-farm", buggify=True, fast_crypto=False,
                suites={"sim": entry}, sometimes_hits=counts, buggify_sites=sites,
                regression_corpus=[])


class SpotFleet(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def write(self, name, data):
        path = self.root / name
        path.write_text(json.dumps(data))
        return path

    def test_exact_disjoint_ranges_and_runner_flags(self):
        args = ("plan", "--workers-count", "10", "--sim-seeds", "101",
                "--model-seeds", "53", "--wire-seeds", "23", "--first-seed", "17",
                "--profile", "dst-farm", "--fast-crypto-pct", "90")
        specs = json.loads(cli(*args))
        self.assertEqual(specs, json.loads(cli(*args)))
        self.assertEqual(len(specs), 10)
        self.assertEqual(len({s["receipt"] for s in specs}), 10)
        self.assertEqual(sum(s["fast_crypto"] for s in specs), 9)
        parser = runpy.run_path(str(SCRIPT.with_name("run-dst-fleet.py")))["argument_parser"]()
        for spec in specs:
            tokens = shlex.split(spec["command"])
            if any(1 < spec[k] < 8 for k in ("sim_seeds", "model_seeds")):
                self.assertEqual(tokens.pop(0), "RTDB_DST_ALLOW_SHORT_RUN=1")
            self.assertEqual(tokens.pop(0), "dev/run-dst-fleet.py")
            parsed = parser.parse_args(tokens)
            for key in ("first_seed", "sim_seeds", "model_seeds", "wire_seeds", "fast_crypto"):
                self.assertEqual(getattr(parsed, key), spec[key])
            self.assertEqual(str(parsed.receipt), spec["receipt"])
            self.assertEqual(parsed.shrink_mode, "none")
            self.assertEqual(parsed.profile, "dst-farm")
        for key, count in (("sim_seeds", 101), ("model_seeds", 53), ("wire_seeds", 23)):
            actual = [s["first_seed"] + i for s in specs for i in range(s[key])]
            self.assertEqual(actual, list(range(17, 17 + count)))

    def test_pgo_paths_round_trip_and_worker_core_counts_override_local_defaults(self):
        runner = runpy.run_path(str(SCRIPT.with_name("run-dst-fleet.py")))
        with patch.dict(os.environ, {"RTDB_DST_WORKERS": "3"}), patch.object(os, "cpu_count", return_value=2):
            parser = runner["argument_parser"]()
            self.assertEqual(parser.parse_args([]).workers, 3)
            for flag, path in (("--pgo-generate", "/tmp/raw data"), ("--pgo-use", "/tmp/worker's merged.profdata")):
                specs = json.loads(cli("plan", "--workers-count", "2", "--cores", "32", flag, path))
                bootstrap = json.loads(cli("bootstrap", "--instance-type", "c8g.24xlarge", flag, path))
                self.assertIn("-fuse-ld=mold", bootstrap["env"]["RUSTFLAGS"])
                self.assertIn(f"exec {bootstrap['worker_command']}", bootstrap["user_data"])
                commands = [(shlex.split(spec["command"])[1:], 32) for spec in specs]
                commands.append((shlex.split(bootstrap["worker_command"])[2:], 96))
                for args, cores in commands:
                    parsed = parser.parse_args(args)
                    self.assertEqual(parsed.workers, cores)
                    self.assertNotIn("--shards", args)
                    self.assertEqual(getattr(parsed, flag[2:].replace("-", "_")), Path(path))

    def test_pgo_options_are_exclusive_in_plans_and_bootstraps(self):
        for args in (("plan", "--workers-count", "1"), ("bootstrap",)):
            self.assertIn("error:", cli(*args, "--pgo-generate", "/tmp/raw",
                                        "--pgo-use", "/tmp/merged.profdata", ok=False))
        self.assertIn("error:", cli("bootstrap", "--worker-command", "custom", "--pgo-generate", "/tmp/raw", ok=False))

    def test_small_fleet_keeps_gate_definitions(self):
        specs = json.loads(cli("plan", "--workers-count", "4", "--sim-seeds", "13",
                               "--model-seeds", "0", "--wire-seeds", "0"))
        self.assertEqual([s["sim_seeds"] for s in specs], [8, 2, 2, 1])
        self.assertFalse(any(s["fast_crypto"] for s in specs))

    def test_invalid_plans(self):
        for flag, value in [("--workers-count", "0"), ("--wire-seeds", "-1"),
                            ("--first-seed", str(2**64 - 1)), ("--fast-crypto-pct", "101")]:
            self.assertIn("error:", cli("plan", "--workers-count", "1", flag, value, ok=False))

    def test_coverage_and_telemetry(self):
        a = self.write("a", worker(1))
        b = self.write("b", worker(9, hits=3, elapsed=8))
        result = cli("merge", a, b)
        self.assertEqual(result, cli("merge", b, a))
        fleet = json.loads(result)
        self.assertTrue(fleet["passed"])
        self.assertEqual(fleet["missing_gates"], [])
        self.assertEqual(fleet["sometimes_hits"], {"rare": 3, "buggify_fired": 4})
        self.assertEqual(fleet["buggify_sites"]["restart"], dict(hits=14, fires=4, active_seeds=6))
        self.assertEqual((fleet["total_seeds"], fleet["elapsed_secs"], fleet["seeds_per_sec"]),
                         (16, 8, 2))
        table = cli("summary", self.write("fleet", fleet))
        for name in ("sim", "fleet"):
            self.assertIn(f"| {name} | 16 | 2 | PASS | 8.000 | 2.00 | 4 | 0 | 0 |", table)

    def test_gate_scope_and_overlap(self):
        a = self.write("a", worker(1))
        other = worker(9, hits=1)
        other["suites"]["sim_model"] = other["suites"].pop("sim")
        fleet = json.loads(cli("merge", a, self.write("b", other)))
        self.assertFalse(fleet["passed"])
        self.assertEqual(fleet["missing_gates"], ["sim:rare"])
        self.assertIn("overlapping", cli("merge", a, self.write("c", worker(8)), ok=False))

    def test_failure_identity_and_shrink_representative(self):
        a, b = worker(1), worker(9, hits=1)
        a["fast_crypto"] = True
        for w in (a, b):
            entry = w["suites"]["sim"]
            entry["shards"][0]["passed"] = False
            entry["receipt"]["failures"] = [
                dict(suite="sim", target="sim", test="sweep", signature="site.rs:1 seed #",
                     seed=w["seed_base"], adaptive_steps="0", sampled_replay=True)]
        failures = b["suites"]["sim"]["receipt"]["failures"]
        failures.extend([dict(failures[0], test="other"),
                         dict(failures[0], signature="site.rs:2 seed #", mask="1,2"),
                         dict(test="sweep", signature="unknown failure", first_seed=9)])
        fleet = json.loads(cli("merge", self.write("b", b), self.write("a", a)))
        self.assertFalse(fleet["passed"])
        self.assertEqual(fleet["unique_failures"], 4)
        self.assertEqual(len(fleet["shrink_commands"]), 2)
        cmd = next(c for c in fleet["shrink_commands"] if "--exact sweep " in c)
        for flag in ("RTDB_DST_NO_SHRINK=0", "RTDB_DST_SEED=1 ", "dst-fast-crypto",
                     "RTDB_SIM_ADAPTIVE_STEPS=0", "RTDB_DST_REPLAY_RATE=1", "--profile dst-farm"):
            self.assertIn(flag, cmd)

    def test_crash_before_telemetry(self):
        a = worker(1)
        a["total_seeds"] = 0
        entry = a["suites"]["sim"]
        entry["shards"][0]["passed"] = False
        data = entry["receipt"]
        del data["buggify_compiled"]
        data.update(seed_count=0, seeds=[], required_gates=[], sometimes_hits={}, buggify_sites={})
        data["failures"].append(dict(test="sweep", signature="crash", first_seed=1))
        fleet = json.loads(cli("merge", self.write("a", a), self.write("b", worker(9, 1))))
        self.assertFalse(fleet["passed"])
        self.assertEqual(fleet["total_seeds"], 8)
        self.assertEqual(fleet["unique_failures"], 1)
        self.assertEqual(fleet["shrink_commands"], [])

    def test_process_and_regression_failures_survive_gate_recovery(self):
        for kind in ("process", "regression"):
            a = worker(1)
            if kind == "process":
                a["suites"]["sim"]["shards"][0]["passed"] = False
            else:
                a["regression_corpus"].append({"passed": False})
            fleet = json.loads(cli("merge", self.write("a", a), self.write("b", worker(9, 1))))
            self.assertFalse(fleet["passed"])

    def test_plan_tree_seeds_and_sancov(self):
        specs = json.loads(cli(
            "plan", "--workers-count", "3",
            "--sim-seeds", "0", "--model-seeds", "0", "--wire-seeds", "0",
            "--tree-seeds", "10", "--first-seed", "100",
            "--profile", "dst", "--cores", "64",
            "--sancov",
        ))
        self.assertEqual(len(specs), 3)
        self.assertEqual([s["tree_seeds"] for s in specs], [4, 3, 3])
        parser = runpy.run_path(str(SCRIPT.with_name("run-dst-fleet.py")))["argument_parser"]()
        for spec in specs:
            tokens = shlex.split(spec["command"])
            self.assertEqual(tokens.pop(0), "dev/run-dst-fleet.py")
            parsed = parser.parse_args(tokens)
            self.assertEqual(parsed.tree_seeds, spec["tree_seeds"])
            self.assertTrue(parsed.sancov)
            self.assertTrue(parsed.frontier_s3)
            self.assertEqual(parsed.frontier_rw_mode, "READ_WRITE")

    def test_bootstrap_eu_north_1_graviton4_spot_wiring(self):
        for instance_type, expected_cores in (("c8g.16xlarge", 64), ("c8g.24xlarge", 96)):
            spec = json.loads(cli("bootstrap", "--instance-type", instance_type))
            self.assertEqual(spec["region"], "eu-north-1")
            self.assertEqual(spec["instance_type"], instance_type)
            self.assertEqual(spec["arch"], "arm64")
            self.assertEqual(spec["vcpus"], expected_cores)
            self.assertEqual(spec["linker"], "mold")
            self.assertTrue(spec["sancov"])
            self.assertEqual(spec["sccache_s3_uri"], "s3://bijection-sccache-227022023689-eu-north-1/rust-v1/")
            env = spec["env"]
            self.assertEqual(env["SCCACHE_BUCKET"], "bijection-sccache-227022023689-eu-north-1")
            self.assertEqual(env["SCCACHE_REGION"], "eu-north-1")
            self.assertEqual(env["SCCACHE_S3_KEY_PREFIX"], "rust-v1/")
            self.assertEqual(env["RUSTC_WRAPPER"], "sccache")
            self.assertIn("-fuse-ld=mold", env["RUSTFLAGS"])
            self.assertIn("--sancov", spec["worker_command"])
            self.assertIn("--frontier-s3", spec["worker_command"])
            self.assertIn("READ_WRITE", spec["worker_command"])
            shell_out = cli("bootstrap", "--instance-type", instance_type, "--format", "shell")
            self.assertEqual(shell_out, spec["user_data"])
            self.assertIn("export SCCACHE_BUCKET=bijection-sccache-227022023689-eu-north-1", shell_out)
            self.assertIn("command -v mold", shell_out)

        self.assertIn("error:", cli("bootstrap", "--instance-type", "m5.large", ok=False))

    def test_shrink_command_uses_rtdb_sim_and_sancov_for_sim_tree(self):
        a = worker(1, hits=1)
        a["sancov"] = True
        entry = a["suites"].pop("sim")
        entry["shards"][0]["passed"] = False
        entry["receipt"]["suite"] = "sim_tree"
        entry["receipt"]["failures"] = [
            dict(suite="sim_tree", target="sim_tree", test="sim_tree_seeded_fleet_sweep",
                 signature="sim_tree.rs:100 seed #", seed=1)
        ]
        a["suites"]["sim_tree"] = entry
        fleet = json.loads(cli("merge", self.write("a", a)))
        self.assertEqual(len(fleet["shrink_commands"]), 1)
        cmd = fleet["shrink_commands"][0]
        self.assertIn("-p rtdb-sim --test sim_tree", cmd)
        self.assertIn("rtdb-guidance/sancov", cmd)


if __name__ == "__main__":
    unittest.main()
