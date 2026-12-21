import copy
import hashlib
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

import upstream_evidence as upstream
from release_support import REPOSITORY

RECORD = "verification/verus/witnessed_time/evidence.json"
LAW = "law/src/witnessed_time.rs"
PIN = "verification/verus/toolchain.json"
RUNNER = "verification/verus/run.py"
DISCHARGE = {
    "unit": "verus/witnessed_time", "record": RECORD, "file": LAW, "functions": ["witness_passed"],
    "model": "rust/crates/reclaim/src/kernel_step.rs", "relied_by": ["verus/reclaim_kernel_step"],
}
TREE = {
    LAW: b"pub fn witness_passed(floor: Option<u64>, deadline: u64) -> bool { matches!(floor, Some(lo) if deadline <= lo) }\n",
    RUNNER: b"# runner\n",
    PIN: b'{"verus": "0.2026.11.22.1ce6a59", "rust": "1.100.0", "z3": "4.16.0"}\n',
}


def sha(data):
    return hashlib.sha256(data).hexdigest()


def record(at, tree=TREE, **fields):
    value = {
        "schema": 1, "unit": "verus/witnessed_time",
        "covers": [{"file": LAW, "functions": ["arm_deadline", "witness_passed"]}],
        "source": at,
        "inputs": {LAW: sha(tree[LAW]), RUNNER: sha(tree[RUNNER])},
        "callers": {}, "toolchain": {PIN: sha(tree[PIN])},
        "outcome": "passed", "premises": ["the caller supplies a keeper-witnessed floor"],
        "unchecked": [], "assumes": [], "result": "e" * 64,
    }
    value.update(fields)
    return json.dumps(value).encode()


class Logkeeper:
    """A throwaway Logkeeper history: each commit writes the given files over its parent's tree."""

    def __init__(self, directory):
        self.root = Path(directory)
        self.git("init", "-q")

    def git(self, *args):
        environment = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t",
                       "GIT_COMMITTER_EMAIL": "t@t", "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"}
        return subprocess.run(["git", *args], cwd=self.root, env=environment, check=True,
                              capture_output=True, text=True).stdout.strip()

    def commit(self, files):
        for path, data in files.items():
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", "c")
        return self.git("rev-parse", "HEAD")

    @property
    def git_dir(self):
        return self.root / ".git"


class UpstreamEvidenceTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.keeper = Logkeeper(directory.name)
        self.base = self.keeper.commit(TREE)

    def judged(self, revision):
        return upstream.judge(DISCHARGE, revision, upstream.Commit(self.keeper.git_dir, revision))

    def test_no_record_at_the_linked_commit_is_absent(self):
        judged = self.judged(self.base)
        self.assertEqual(judged["state"], "absent")
        self.assertIn(RECORD, judged["detail"])

    def test_without_a_git_database_or_the_commit_every_assumption_is_unknown(self):
        self.assertEqual(upstream.judge(DISCHARGE, self.base, None)["state"], "unknown")
        with self.assertRaises(upstream.Unavailable):
            upstream.Commit(self.keeper.git_dir, "1" * 40)
        entries = upstream.assumptions(REPOSITORY, "1" * 40, self.keeper.git_dir)
        self.assertTrue(entries)
        self.assertEqual({entry["state"] for entry in entries}, {"unknown"})
        self.assertTrue(all("lacks commit" in entry["detail"] for entry in entries))

    def test_a_record_of_an_earlier_source_with_unchanged_inputs_is_current(self):
        published = self.keeper.commit({RECORD: record(self.base)})
        later = self.keeper.commit({"README.md": b"unrelated\n"})
        judged = self.judged(later)
        self.assertEqual(judged["state"], "current")
        self.assertEqual((judged["source"], judged["result"]), (self.base, "e" * 64))
        self.assertIn(f"recorded at {self.base}", judged["detail"])
        self.assertEqual(self.judged(published)["state"], "current")

    def test_a_changed_input_at_the_linked_commit_is_stale(self):
        self.keeper.commit({RECORD: record(self.base)})
        edited = self.keeper.commit({LAW: TREE[LAW].replace(b"deadline <= lo", b"deadline < lo")})
        judged = self.judged(edited)
        self.assertEqual(judged["state"], "stale")
        self.assertIn(LAW, judged["detail"])

    def test_a_removed_input_is_stale(self):
        self.keeper.commit({RECORD: record(self.base)})
        self.keeper.git("rm", "-q", RUNNER)
        self.keeper.git("commit", "-q", "-m", "drop runner")
        self.assertEqual(self.judged(self.keeper.git("rev-parse", "HEAD"))["state"], "stale")

    def test_a_changed_toolchain_pin_is_toolchain_even_when_inputs_also_changed(self):
        self.keeper.commit({RECORD: record(self.base)})
        repinned = self.keeper.commit({PIN: b'{"verus": "other"}\n', LAW: b"changed\n"})
        self.assertEqual(self.judged(repinned)["state"], "toolchain")

    def test_failed_unsupported_and_foreign_records_never_discharge(self):
        for fields, state in [
            ({"outcome": "failed", "failure": {"case": "passed-one-early", "detail": "verified"}}, "failed"),
            ({"outcome": "unsupported"}, "unsupported"),
            ({"unit": "verus/budget"}, "conflict"),
        ]:
            with self.subTest(state=state):
                revision = self.keeper.commit({RECORD: record(self.base, **fields)})
                self.assertEqual(self.judged(revision)["state"], state)

    def test_a_record_that_covers_the_file_without_the_named_function_is_missing(self):
        covers = [{"file": LAW, "functions": ["arm_deadline"]}, {"file": "law/src/budget.rs", "functions": ["witness_passed"]}]
        revision = self.keeper.commit({RECORD: record(self.base, covers=covers)})
        judged = self.judged(revision)
        self.assertEqual(judged["state"], "missing")
        self.assertIn("witness_passed", judged["detail"])

    def test_an_unreadable_record_is_unknown_not_absent(self):
        for data in [b"{", b"[]", record(self.base, result="short"), record(self.base, inputs={}),
                     record(self.base, toolchain={}), record(self.base, source="HEAD"), b"{\"schema\": NaN}"]:
            with self.subTest(data=data[:40]):
                revision = self.keeper.commit({RECORD: data})
                self.assertEqual(self.judged(revision)["state"], "unknown")

    def test_every_checked_in_foreign_contract_declares_its_discharge_and_selecting_area(self):
        declared = upstream.discharges(REPOSITORY)
        self.assertEqual(declared["logkeeper-witness-passed"]["unit"], "verus/witnessed_time")
        self.assertEqual(declared["logkeeper-witness-passed"]["relied_by"], ["verus/reclaim_kernel_step"])
        self.assertEqual(declared["logkeeper-count-admits-one"]["unit"], "verus/budget")
        self.assertEqual(declared["logkeeper-count-admits-one"]["relied_by"], ["verus/pin_charge"])
        entries = upstream.assumptions(REPOSITORY, self.base)
        self.assertEqual([entry["contract"] for entry in entries], sorted(declared))
        self.assertTrue(all(entry["state"] == "unknown" and entry["revision"] == self.base for entry in entries))

    def test_a_leaf_without_a_well_formed_discharge_is_refused(self):
        leaves = json.loads((REPOSITORY / upstream.LEAVES).read_bytes())
        for mutate in [
            lambda leaf: leaf.pop("discharge"),
            lambda leaf: leaf["discharge"].update(record="verification/verus/budget/evidence.json"),
            lambda leaf: leaf["discharge"].update(functions=[]),
            lambda leaf: leaf["discharge"].update(functions=["b", "a"]),
            lambda leaf: leaf["discharge"].update(unit="lean/witnessed_time"),
            lambda leaf: leaf["discharge"].update(revision="1" * 40),
        ]:
            with self.subTest(), tempfile.TemporaryDirectory() as directory:
                repository = Path(directory)
                changed = copy.deepcopy(leaves)
                mutate(changed["logkeeper-witness-passed"])
                (repository / upstream.LEAVES).parent.mkdir(parents=True)
                (repository / upstream.LEAVES).write_text(json.dumps(changed))
                for area in ("reclaim_kernel_step", "pin_charge"):
                    manifest = repository / upstream.AREAS / area / "area.json"
                    manifest.parent.mkdir(parents=True, exist_ok=True)
                    manifest.write_bytes((REPOSITORY / upstream.AREAS / area / "area.json").read_bytes())
                with self.assertRaises(ValueError):
                    upstream.discharges(repository)


if __name__ == "__main__":
    unittest.main()
