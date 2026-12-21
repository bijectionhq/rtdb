"""Black-box checks against the run-dst-fleet.py receipt and CLI contracts."""

import json
import runpy
import shlex
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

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
                     seed=w["seed_base"], adaptive_steps="0")]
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
                     "RTDB_SIM_ADAPTIVE_STEPS=0", "--profile dst-farm"):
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


if __name__ == "__main__":
    unittest.main()
