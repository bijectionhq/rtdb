#!/usr/bin/env python3
"""Fixtures for `verify_queue.py`: what a change affects, the order, the split and the script.

This file is the same in Bijection, RTDB and Logkeeper. The script runs a stand-in for every command, so nothing here
builds, tests or proves, and nothing asks S3.
"""

from collections import Counter
from graphlib import CycleError
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import verify_queue as queue

NEEDS = {
    "preflight/lock": set(),
    "crate/value": {"preflight/lock"},
    "crate/store": {"crate/value"},
    "crate/kernel": {"crate/store"},
    "lean/Base": set(),
    "lean/Laws": {"lean/Base"},
    "lean/Spine": {"lean/Laws"},
    "verus/shape": set(),
    "verus/derive": {"crate/value"},
    "verus/fold": {"verus/shape"},
    "tla/turns": {"crate/store"},
    "link/read": {"lean/Laws", "crate/kernel"},
}
CHECKS = NEEDS.keys() | {"gate/fences"}


def rows(selected=CHECKS, needs=NEEDS, weight=lambda check: 1):
    return queue.order(set(selected), needs, weight)


def random_estate(size):
    draw = random.Random(size)
    names = [f"lean/M{index}" for index in range(size)]
    needs = {name: {draw.choice(names[:index]) for _ in range(min(index, 3))} for index, name in enumerate(names)}
    weights = {name: draw.randint(1, 40) for name in names}
    return rows(names, needs, weights.__getitem__)


class Ordering(unittest.TestCase):
    def test_the_stages_go_from_the_leaves_up(self):
        self.assertEqual([row.check for row in rows()], [
            "preflight/lock", "crate/value", "crate/store", "crate/kernel", "lean/Base", "lean/Laws", "lean/Spine",
            "verus/shape", "verus/derive", "verus/fold", "tla/turns", "link/read", "gate/fences",
        ])
        self.assertEqual({row.stage for row in rows()}, set(range(len(queue.STAGES))))

    def test_every_check_follows_its_needs(self):
        found = random_estate(300)
        place = {row.check: index for index, row in enumerate(found)}
        for row in found:
            self.assertTrue(all(place[need] < place[row.check] for need in row.needs))

    def test_a_need_that_is_not_selected_stands_for_its_own_needs(self):
        found = {row.check: row.needs for row in rows({"lean/Base", "lean/Spine"})}
        self.assertEqual(found, {"lean/Base": [], "lean/Spine": ["lean/Base"]})

    def test_what_blocks_the_most_goes_first(self):
        needs = {"lean/A": set(), "lean/Z": set(), "lean/B": {"lean/Z"}, "lean/C": {"lean/B", "lean/Z"}}
        self.assertEqual([(row.check, row.blocks) for row in rows(needs, needs)],
                         [("lean/Z", 2), ("lean/A", 0), ("lean/B", 1), ("lean/C", 0)])

    def test_a_cycle_is_refused(self):
        with self.assertRaises(CycleError):
            rows({"lean/A"}, {"lean/A": {"lean/B"}, "lean/B": {"lean/A"}})


class Splitting(unittest.TestCase):
    def test_each_check_has_one_shard_and_none_is_overloaded(self):
        for count in (1, 2, 3, 7, 16):
            with self.subTest(count):
                found = random_estate(200)
                queue.assign(found, count)
                self.assertLessEqual({row.shard for row in found}, set(range(1, count + 1)))
                loads = Counter()
                for row in found:
                    loads[row.shard] += row.weight
                heaviest = max(row.weight for row in found)
                self.assertLessEqual(max(loads.values()), sum(loads.values()) / count + heaviest)

    def test_every_shard_has_the_preflight(self):
        found = rows()
        queue.assign(found, 4)
        self.assertEqual({row.check for row in found if row.shard == queue.EVERY_SHARD}, {"preflight/lock"})

    def test_the_plan_names_the_commit_and_the_count(self):
        def plan(commit="c", count=3):
            found = rows()
            queue.assign(found, count)
            return queue.plan_id(commit, None, count, found)

        self.assertEqual(plan(), plan())
        self.assertNotEqual(plan(), plan(commit="d"))
        self.assertNotEqual(plan(), plan(count=4))

    def test_every_process_gets_the_same_plan(self):
        # Sets of strings have another order in each process.
        code = (f"import sys; sys.path.insert(0, {str(Path(__file__).resolve().parent)!r}); "
                "import verify_queue_selftest as fixture; found = fixture.random_estate(150); "
                "fixture.queue.assign(found, 5); print(fixture.queue.plan_id('c', None, 5, found))")
        plans = {
            subprocess.run([sys.executable, "-B", "-c", code], check=True, capture_output=True, text=True,
                           env={**os.environ, "PYTHONHASHSEED": seed}).stdout
            for seed in ("1", "2", "3")
        }
        self.assertEqual(len(plans), 1)

    def test_related_checks_stay_together(self):
        needs = {"lean/A": set(), "lean/B": set(), "lean/A1": {"lean/A"}, "lean/B1": {"lean/B"}}
        found = rows(needs, needs)
        queue.assign(found, 2)
        shards = {row.check: row.shard for row in found}
        self.assertEqual((shards["lean/A"], shards["lean/B"]), (shards["lean/A1"], shards["lean/B1"]))
        self.assertNotEqual(shards["lean/A"], shards["lean/B"])

    def test_a_shard_is_k_of_n(self):
        self.assertEqual(queue.shard_option("2/3"), (2, 3))
        for text in ("0/3", "4/3", "2", "a/b", "1/0"):
            with self.subTest(text), self.assertRaises(queue.argparse.ArgumentTypeError):
                queue.shard_option(text)


class Affected(unittest.TestCase):
    FOLDERS = {"crates/value": "value", "crates/value/derive": "derive", "crates/store": "store", "crates/kernel": "kernel"}
    CRATES = {
        **{name: queue.Crate(1, frozenset()) for name in ("derive", "store", "kernel")},
        "value": queue.Crate(1, frozenset({"contracts"})),
    }

    def affected(self, *changed, tests=None):
        needs = {check: needed for check, needed in NEEDS.items() if check.startswith("crate/")}
        return queue.affected_crates(set(changed), self.FOLDERS, self.CRATES, needs, {**needs, **(tests or {})})

    def test_a_change_reaches_every_crate_that_needs_it(self):
        self.assertEqual(self.affected("crates/store/src/a.rs"), {"crate/store", "crate/kernel"})
        self.assertEqual(self.affected("README.md"), set())
        self.assertEqual(self.affected("crates/value/derive/src/lib.rs"), {"crate/derive"})

    def test_a_file_outside_the_crate_counts_and_so_does_the_lock(self):
        self.assertEqual(self.affected("contracts/a.json"), {"crate/value", "crate/store", "crate/kernel"})
        self.assertEqual(self.affected("Cargo.lock"), {f"crate/{name}" for name in self.CRATES})

    def test_a_need_of_a_test_reaches_one_crate_only(self):
        found = self.affected("crates/kernel/src/a.rs", tests={"crate/value": {"crate/kernel"}})
        self.assertEqual(found, {"crate/kernel", "crate/value"})

    def test_the_paths_that_a_source_names(self):
        text = '''include_str!("../../../contracts/a.json"); #[path = "../../b/src/x.rs"] mod x; include!("near.rs");
                  include_bytes!(concat!(env!("CARGO_MANIFEST_DIR"), "/../b/data"));'''
        self.assertEqual(queue.outside_reads("crates/a/src/lib.rs", text, "crates/a"),
                         {"contracts/a.json", "crates/b/src/x.rs", "crates/b/data"})
        self.assertEqual(queue.outside_reads("crates/a/build.rs", 'compile("../proto/a.proto")', "crates/a"),
                         {"crates/proto/a.proto"})

    def test_weights_count_functions_and_declarations(self):
        self.assertEqual(queue.count_functions("pub fn a() {}\nconst fn b() {}\nproof fn c() {}\n// often"), 3)
        self.assertEqual(queue.count_declarations(
            "theorem a : True := x\n@[simp] private theorem b\nnoncomputable def c\n-- theorem\nopen Nat\n"), 3)


# Logs its arguments, and fails when they hold one of the comma-separated texts in $BROKEN.
STAND_IN = '''arguments="$*"
echo "$arguments" >> log
IFS=,
for text in $BROKEN; do case "$arguments" in *"$text"*) exit 1 ;; esac; done
'''


class Script(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root / "run.sh").write_text(STAND_IN)
        (self.root / ".gitignore").write_text("log\nstate/\n")
        identity = ("-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null")
        for command in (("init", "-q"), ("add", "."), (*identity, "commit", "-q", "-m", "t")):
            subprocess.run(["git", "-C", str(self.root), *command], check=True)
        self.commit = queue.git(self.root, "rev-parse", "HEAD").strip()

    def run_queue(self, broken="", commit=None):
        """Run the script. Returns its exit status, each verdict and each command."""
        text = queue.script(
            rows(), commit or self.commit, "p", "fixture",
            lambda check: f"bash run.sh cargo test -p {check}", lambda check: ("bash run.sh prove", check),
            {check: f"bash run.sh {check}" for check in ("preflight/lock", "gate/fences")},
        )
        (self.root / "log").write_text("")
        result = subprocess.run(
            ["bash", "-c", text], cwd=self.root, capture_output=True, text=True, check=False,
            env={**os.environ, "BROKEN": broken, "VERIFY_QUEUE_STATE": str(self.root / "state")},
        )
        words = [line.split() for line in result.stdout.splitlines() if line.startswith("[verify-queue] ")]
        verdicts = {found[2]: found[1] for found in words if len(found) == 3}
        return result.returncode, verdicts, (self.root / "log").read_text().splitlines()

    def test_all_pass_and_a_second_run_does_nothing(self):
        status, verdicts, log = self.run_queue()
        self.assertEqual((status, verdicts), (0, dict.fromkeys(CHECKS, "pass")))
        self.assertIn("prove lean/Base lean/Laws lean/Spine", log)
        self.assertIn("prove verus/shape verus/derive", log)
        self.assertEqual(self.run_queue(), (0, {}, []))

    def test_a_broken_root_costs_no_run_above_it(self):
        status, verdicts, log = self.run_queue("build -p crate/value,lean/Base")
        self.assertEqual(status, 1)
        fine = {"preflight/lock", "verus/shape", "verus/fold", "gate/fences"}
        self.assertEqual(verdicts, {
            **dict.fromkeys(CHECKS, "blocked"), **dict.fromkeys(fine, "pass"), "crate/value": "fail", "lean/Base": "fail",
        })
        self.assertEqual(log, [
            "preflight/lock", "cargo build -p crate/value", "prove lean/Base lean/Laws lean/Spine", "prove lean/Base",
            "prove verus/shape", "prove verus/fold", "gate/fences",
        ])
        # After the repair, what did not pass runs and nothing else.
        status, verdicts, _ = self.run_queue()
        self.assertEqual((status, verdicts), (0, dict.fromkeys(CHECKS - fine, "pass")))

    def test_a_failed_preflight_costs_no_run_of_its_kind(self):
        _, verdicts, log = self.run_queue("preflight/lock")
        self.assertEqual((verdicts["preflight/lock"], verdicts["crate/value"]), ("fail", "blocked"))
        self.assertFalse([line for line in log if line.startswith("cargo")])

    def test_a_failed_test_blocks_nothing(self):
        status, verdicts, _ = self.run_queue("test -p crate/value")
        self.assertEqual((status, verdicts), (1, {**dict.fromkeys(CHECKS, "pass"), "crate/value": "red"}))

    def test_one_failure_of_a_batch_is_found(self):
        _, verdicts, _ = self.run_queue("lean/Laws")
        self.assertEqual([verdicts[check] for check in ("lean/Base", "lean/Laws", "lean/Spine", "link/read")],
                         ["pass", "fail", "blocked", "blocked"])

    def test_another_commit_is_refused(self):
        self.assertEqual(self.run_queue(commit="0" * 40), (2, {}, []))


if __name__ == "__main__":
    unittest.main()
