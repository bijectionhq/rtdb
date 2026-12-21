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

WITNESS = "verus/witnessed_time"
BUDGET = "verus/budget"
LAW = "law/src/witnessed_time.rs"
BUDGET_LAW = "law/src/budget.rs"
AREA = "verification/verus/witnessed_time/area.json"
BUDGET_AREA = "verification/verus/budget/area.json"
PIN = upstream.PIN
DISCHARGE = {
    "unit": WITNESS, "file": LAW, "functions": ["witness_passed"],
    "model": "rust/crates/reclaim/src/kernel_step.rs", "relied_by": ["verus/reclaim_kernel_step"],
}
BUDGET_DISCHARGE = {
    "unit": BUDGET, "file": BUDGET_LAW, "functions": ["count_admits_one"],
    "model": "rust/crates/value/src/budget.rs", "relied_by": ["verus/pin_charge"],
}
TREE = {
    LAW: b"pub fn witness_passed(floor: Option<u64>, deadline: u64) -> bool { matches!(floor, Some(lo) if deadline <= lo) }\n",
    AREA: b'{"controls": {"passed-one-early": {}, "silence-passes": {}}}\n',
    BUDGET_LAW: b"pub fn count_admits_one(held: usize, limit: usize) -> bool { held < limit }\n",
    BUDGET_AREA: b'{"controls": {"undercount": {}}}\n',
    PIN: b'{"verus": "0.2026.11.22.1ce6a59", "rust": "1.100.0", "z3": "4.16.0"}\n',
}
CLOSURES = {WITNESS: [AREA, LAW], BUDGET: [BUDGET_AREA, BUDGET_LAW]}
COVERS = {WITNESS: [{"file": LAW, "functions": ["arm_deadline", "witness_passed"]}],
          BUDGET: [{"file": BUDGET_LAW, "functions": ["count_admits_one"]}]}
CASES = {WITNESS: ["baseline", "passed-one-early", "silence-passes"], BUDGET: ["baseline", "undercount"]}


def sha(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


class Logkeeper:
    """A throwaway Logkeeper: source commits on a branch, an append-only evidence store at `refs/logkeeper/evidence`
    built as unrelated history, and an SSH key that signs records."""

    def __init__(self, directory):
        self.root = Path(directory) / "source"
        self.store_files = Path(directory) / "store"
        self.root.mkdir()
        self.store_files.mkdir()
        self.git("init", "-q")
        self.key = Path(directory) / "signer"
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "verifier", "-f", str(self.key)], check=True)
        self.other = Path(directory) / "other"
        subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", "other", "-f", str(self.other)], check=True)

    def environment(self, **extra):
        return {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t",
                "GIT_COMMITTER_EMAIL": "t@t", "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", **extra}

    def git(self, *args, **extra):
        return subprocess.run(["git", *args], cwd=self.root, env=self.environment(**extra), check=True,
                              capture_output=True, text=True).stdout.strip()

    @property
    def git_dir(self):
        return self.root / ".git"

    def signers(self, key=None):
        public = (key or self.key).with_suffix(".pub").read_text().split()
        return f'verifier namespaces="{upstream.NAMESPACE}" {public[0]} {public[1]}\n'.encode()

    def commit(self, files):
        for path, data in files.items():
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", "c")
        return self.git("rev-parse", "HEAD")

    def sign(self, data, key=None):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "evidence.json"
            target.write_bytes(data)
            subprocess.run(["ssh-keygen", "-Y", "sign", "-f", str(key or self.key), "-n", upstream.NAMESPACE,
                            str(target)], check=True, capture_output=True)
            return target.with_suffix(".json.sig").read_bytes()

    def publish(self, unit, data, paths=None, signature=True, key=None, location=None):
        """Store one record's bytes beside its signature and its closure's `paths.json`; returns the store commit."""
        paths = CLOSURES[unit] if paths is None else paths
        listed = canonical(paths)
        record = json.loads(data)
        directory = self.store_files / (location or f"{unit}/{sha(listed)}/{record['closure']}/{record['result']}")
        directory.mkdir(parents=True, exist_ok=True)
        (self.store_files / unit / sha(listed) / "paths.json").write_bytes(listed)
        (directory / "evidence.json").write_bytes(data)
        if signature:
            (directory / "evidence.json.sig").write_bytes(self.sign(data, key))
        index = {"GIT_INDEX_FILE": str(self.root.parent / "store.index")}
        store = ["--git-dir", str(self.git_dir), "--work-tree", str(self.store_files)]
        subprocess.run(["git", *store, "add", "-A"], cwd=self.store_files, env=self.environment(**index),
                       check=True, capture_output=True)
        tree = self.git("write-tree", **index)
        parent = subprocess.run(["git", "rev-parse", "--verify", "--quiet", upstream.STORE], cwd=self.root,
                                env=self.environment(), capture_output=True, text=True).stdout.strip()
        commit = self.git("commit-tree", tree, *(["-p", parent] if parent else []), "-m", "publish")
        self.git("update-ref", upstream.STORE, commit)
        return commit


def record(of, at, tree=TREE, sealed=True, **fields):
    inputs = {path: sha(tree[path]) for path in CLOSURES[of]}
    value = {
        "schema": 2, "unit": of, "covers": COVERS[of], "source": at, "inputs": inputs,
        "closure": sha(canonical(inputs)), "callers": {}, "toolchain": {PIN: sha(tree[PIN])},
        "observed": {"verus": "0.2026.11.22.1ce6a59", "solver": None},
        "outcome": "passed", "cases": [{"name": name, "errors": 0} for name in CASES[of]],
        "premises": [], "unchecked": [], "assumes": [],
    }
    value.update(fields)
    if sealed:
        value["result"] = sha(canonical({key: item for key, item in value.items() if key != "result"}))
    return canonical(value)


def failed(unit, at, **fields):
    fields.setdefault("cases", [{"name": "baseline"}, {"name": "passed-one-early"}])
    return record(unit, at, outcome="failed", failure={"case": "passed-one-early", "detail": "verified"}, **fields)


class UpstreamEvidenceTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.keeper = Logkeeper(directory.name)
        self.base = self.keeper.commit({**TREE, upstream.SIGNERS: self.keeper.signers()})

    def judged(self, revision, discharge=DISCHARGE):
        return upstream.judge(upstream.Logkeeper(self.keeper.git_dir, revision), discharge, revision)

    def test_without_a_git_database_its_commit_or_its_store_every_assumption_is_unknown(self):
        for git_dir, revision, reason in [(None, self.base, "No Logkeeper Git database"),
                                          (self.keeper.git_dir, self.base, "lacks refs/logkeeper/evidence"),
                                          (self.keeper.git_dir, "1" * 40, "lacks commit")]:
            with self.subTest(reason=reason):
                judged = upstream.account(REPOSITORY, revision, git_dir)
                self.assertEqual(judged["evidence"], {"ref": upstream.STORE})
                self.assertEqual({entry["state"] for entry in judged["assumptions"]}, {"unknown"})
                self.assertTrue(all(reason in entry["detail"] for entry in judged["assumptions"]))

    def test_a_store_without_a_record_of_the_unit_is_absent(self):
        self.keeper.publish(BUDGET, record(BUDGET, self.base))
        judged = self.judged(self.base)
        self.assertEqual(judged["state"], "absent")
        self.assertFalse({"records", "premises", "toolchain"} & set(judged))

    def test_a_signed_complete_record_over_equal_closure_bytes_is_current_at_a_later_commit(self):
        data = record(WITNESS, self.base)
        store = self.keeper.publish(WITNESS, data)
        later = self.keeper.commit({"README.md": b"unrelated\n"})
        judged = self.judged(later)
        self.assertEqual(judged["state"], "current")
        closure = json.loads(data)["closure"]
        self.assertEqual(judged["records"], [{"source": self.base, "result": json.loads(data)["result"],
                                              "paths": sha(canonical(CLOSURES[WITNESS])), "closure": closure,
                                              "signer": "verifier", "observed": {"verus": "0.2026.11.22.1ce6a59"}}])
        self.assertEqual(judged["toolchain"], sha(TREE[PIN]))
        self.assertEqual(judged["premises"], [])
        self.assertIn(f"passed at {self.base} by verifier", judged["detail"])
        self.assertEqual(upstream.account(REPOSITORY, later, self.keeper.git_dir)["evidence"],
                         {"ref": upstream.STORE, "commit": store})

    def test_a_record_whose_closure_bytes_differ_at_the_linked_commit_is_stale(self):
        self.keeper.publish(WITNESS, record(WITNESS, self.base))
        edited = self.keeper.commit({LAW: TREE[LAW].replace(b"deadline <= lo", b"deadline < lo")})
        self.assertEqual(self.judged(edited)["state"], "stale")
        self.keeper.git("rm", "-q", LAW)
        self.keeper.git("commit", "-q", "-m", "drop law")
        self.assertEqual(self.judged(self.keeper.git("rev-parse", "HEAD"))["state"], "stale")

    def test_a_record_on_another_toolchain_pin_is_toolchain(self):
        self.keeper.publish(WITNESS, record(WITNESS, self.base))
        repinned = self.keeper.commit({PIN: b'{"verus": "other"}\n'})
        judged = self.judged(repinned)
        self.assertEqual(judged["state"], "toolchain")
        self.assertNotIn("records", judged)

    def test_an_unsigned_or_foreign_signed_record_or_an_empty_trust_root_is_untrusted(self):
        for publish, revision_files, reason in [
            (dict(signature=False), {}, "signed by a principal"),
            (dict(key="other"), {}, "signed by a principal"),
            (dict(), {upstream.SIGNERS: None}, "names no signer"),
        ]:
            with self.subTest(reason=reason, publish=publish), tempfile.TemporaryDirectory() as directory:
                self.keeper = Logkeeper(directory)
                base = self.keeper.commit({**TREE, upstream.SIGNERS: self.keeper.signers()})
                key = self.keeper.other if publish.get("key") == "other" else None
                self.keeper.publish(WITNESS, record(WITNESS, base), signature=publish.get("signature", True), key=key)
                revision = base
                if revision_files:
                    self.keeper.git("rm", "-q", upstream.SIGNERS)
                    self.keeper.git("commit", "-q", "-m", "no signer")
                    revision = self.keeper.git("rev-parse", "HEAD")
                judged = self.judged(revision)
                self.assertEqual(judged["state"], "untrusted")
                self.assertIn(reason, judged["detail"])

    def test_a_record_missing_a_declared_case_is_partial(self):
        for data in [record(WITNESS, self.base, cases=[{"name": "baseline"}, {"name": "passed-one-early"}]),
                     failed(WITNESS, self.base, cases=[{"name": "baseline"}, {"name": "silence-passes"}])]:
            with self.subTest(data=data[-60:]):
                self.keeper.publish(WITNESS, data)
                self.assertEqual(self.judged(self.base)["state"], "partial")

    def test_bytes_that_break_the_format_or_seal_are_unreadable_never_a_failed_claim(self):
        honest = json.loads(record(WITNESS, self.base))
        for data, result in [
            (json.dumps(honest, indent=1).encode(), None),
            (record(WITNESS, self.base, sealed=False, result="e" * 64, outcome="failed"), None),
            (record(WITNESS, self.base, schema=1), None),
            (record(WITNESS, self.base, unit=BUDGET), None),
            (record(WITNESS, self.base, outcome="unsupported"), None),
            (record(WITNESS, self.base, closure="0" * 64), None),
            (record(WITNESS, self.base, inputs={LAW: sha(TREE[LAW])}), None),
            (record(WITNESS, self.base, assumes=[BUDGET]), None),
            (record(WITNESS, self.base, observed={"verus": 1}), None),
            (record(WITNESS, self.base), "1" * 64),
        ]:
            with self.subTest(data=data[-60:]), tempfile.TemporaryDirectory() as directory:
                self.keeper = Logkeeper(directory)
                base = self.keeper.commit({**TREE, upstream.SIGNERS: self.keeper.signers()})
                location = f"{WITNESS}/{sha(canonical(CLOSURES[WITNESS]))}/{honest['closure']}/{result or json.loads(data)['result']}"
                self.keeper.publish(WITNESS, data, location=location)
                judged = self.judged(base)
                self.assertEqual(judged["state"], "unreadable")
                self.assertIn(judged["state"], upstream.RECORD_STATES)
                self.assertFalse({"records", "premises", "toolchain"} & set(judged))

    def test_the_nearest_miss_names_the_state_when_no_record_counts(self):
        self.keeper.publish(WITNESS, record(WITNESS, self.base), signature=False)
        self.keeper.publish(WITNESS, record(WITNESS, self.base, cases=[{"name": "baseline"}]))
        self.assertEqual(self.judged(self.base)["state"], "partial")
        self.keeper.publish(WITNESS, record(WITNESS, self.base, toolchain={PIN: "9" * 64}))
        self.assertEqual(self.judged(self.base)["state"], "toolchain")

    def test_failed_records_fail_the_claim_and_disagreeing_records_conflict(self):
        self.keeper.publish(WITNESS, failed(WITNESS, self.base))
        judged = self.judged(self.base)
        self.assertEqual(judged["state"], "failed")
        self.assertIn(judged["state"], upstream.CLAIM_STATES)
        self.assertEqual(len(judged["records"]), 1)
        self.keeper.publish(WITNESS, record(WITNESS, self.base))
        conflict = self.judged(self.base)
        self.assertEqual(conflict["state"], "conflict")
        self.assertNotIn("records", conflict)

    def test_passed_covering_records_that_leave_a_premise_to_rtdb_are_premised_never_current(self):
        premise = "Callers supply the complete charged counts, requested increments and installed limits"
        self.keeper.publish(BUDGET, record(BUDGET, self.base, premises=[premise]))
        judged = self.judged(self.base, BUDGET_DISCHARGE)
        self.assertEqual(judged["state"], "premised")
        self.assertIn(judged["state"], upstream.CLAIM_STATES)
        self.assertEqual(judged["premises"], [premise])
        self.assertEqual(len(judged["records"]), 1)
        self.assertIn(premise, judged["detail"])
        self.keeper.publish(BUDGET, record(BUDGET, self.base, observed={"verus": "rerun"}))
        self.assertEqual(self.judged(self.base, BUDGET_DISCHARGE)["state"], "premised")

    def test_reruns_that_all_passed_are_each_listed(self):
        self.keeper.publish(WITNESS, record(WITNESS, self.base))
        self.keeper.publish(WITNESS, record(WITNESS, self.base, observed={"verus": "rerun"}))
        judged = self.judged(self.base)
        self.assertEqual(judged["state"], "current")
        self.assertEqual([entry["result"] for entry in judged["records"]], sorted(entry["result"] for entry in judged["records"]))
        self.assertEqual(len(judged["records"]), 2)

    def test_records_that_do_not_cover_the_named_function_are_missing(self):
        covers = [{"file": LAW, "functions": ["arm_deadline"]}, {"file": BUDGET_LAW, "functions": ["witness_passed"]}]
        self.keeper.publish(WITNESS, record(WITNESS, self.base, covers=covers))
        judged = self.judged(self.base)
        self.assertEqual(judged["state"], "missing")
        self.assertIn("witness_passed", judged["detail"])

    def test_a_path_set_that_does_not_list_the_units_area_applies_to_nothing(self):
        paths = [LAW]
        inputs = {LAW: sha(TREE[LAW])}
        data = record(WITNESS, self.base, inputs=inputs, closure=sha(canonical(inputs)))
        self.keeper.publish(WITNESS, data, paths=paths)
        self.assertEqual(self.judged(self.base)["state"], "stale")

    def test_a_record_over_an_area_declaration_that_is_not_json_is_unreadable(self):
        self.keeper.publish(WITNESS, record(WITNESS, self.base))
        broken = {**TREE, AREA: b"not json\n"}
        revision = self.keeper.commit({AREA: broken[AREA]})
        self.keeper.publish(WITNESS, record(WITNESS, revision, tree=broken))
        self.assertEqual(self.judged(revision)["state"], "unreadable")

    def test_every_checked_in_foreign_contract_declares_its_discharge_and_selecting_area(self):
        declared = upstream.discharges(REPOSITORY)
        self.assertEqual(declared["logkeeper-witness-passed"]["unit"], WITNESS)
        self.assertEqual(declared["logkeeper-witness-passed"]["relied_by"], ["verus/reclaim_kernel_step"])
        self.assertEqual(declared["logkeeper-count-admits-one"]["unit"], BUDGET)
        self.assertEqual(declared["logkeeper-count-admits-one"]["relied_by"], ["verus/pin_charge"])
        entries = upstream.account(REPOSITORY, self.base)["assumptions"]
        self.assertEqual([entry["contract"] for entry in entries], sorted(declared))
        self.assertTrue(all(entry["state"] == "unknown" and entry["revision"] == self.base for entry in entries))

    def test_a_leaf_without_a_well_formed_discharge_is_refused(self):
        leaves = json.loads((REPOSITORY / upstream.LEAVES).read_bytes())
        for mutate in [
            lambda leaf: leaf.pop("discharge"),
            lambda leaf: leaf["discharge"].update(record="verification/verus/witnessed_time/evidence.json"),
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
