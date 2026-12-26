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
BUDGET_LAW = "primitives/src/budget.rs"
AREA = "verification/verus/witnessed_time/area.json"
BUDGET_AREA = "verification/verus/budget/area.json"
PIN = upstream.PIN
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
TRANSCRIPT = b"transcript\n"
OBSERVED = {"verus": "0.2026.11.22.1ce6a59", "rust": "1.100.0-aarch64-apple-darwin", "z3": "4.16.0"}
PREMISE = "the caller supplies a keeper-witnessed floor"
GENESIS_TIME = "2026-12-01T00:00:00Z"
LATER = "2026-12-02T00:00:00Z"
CASES = {WITNESS: ["baseline", "passed-one-early", "silence-passes"], BUDGET: ["baseline", "undercount"]}


def sha(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


class Logkeeper:
    """A throwaway Logkeeper: source commits on a branch, an evidence store at `refs/logkeeper/evidence` whose signed
    statements follow Logkeeper's format, and two SSH keys."""

    def __init__(self, directory):
        self.root = Path(directory) / "source"
        self.root.mkdir()
        self.git("init", "-q")
        self.keys = {}
        for name in ("verifier", "other"):
            self.keys[name] = Path(directory) / name
            subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", name, "-f", str(self.keys[name])], check=True)
        self.files, self.statements, self.head = {}, {}, None

    def environment(self, **extra):
        return {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@t", "GIT_COMMITTER_NAME": "t",
                "GIT_COMMITTER_EMAIL": "t@t", "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1", **extra}

    def git(self, *args, stdin=None, **extra):
        return subprocess.run(["git", *args], cwd=self.root, env=self.environment(**extra), check=True, input=stdin,
                              capture_output=True).stdout.decode().strip()

    @property
    def git_dir(self):
        return self.root / ".git"

    def public(self, name):
        return " ".join(self.keys[name].with_suffix(".pub").read_text().split()[:2])

    def signers(self, *names, options=""):
        return "".join(f'{name} namespaces="{upstream.NAMESPACE}"{options} {self.public(name)}\n' for name in names or ("verifier",)).encode()

    def retired(self, name, through):
        return json.dumps([{"signer": name, "key": self.public(name), "through": through}]).encode()

    def commit(self, files):
        for path, data in files.items():
            target = self.root / path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(data)
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", "c")
        return self.git("rev-parse", "HEAD")

    def sign(self, data, key):
        with tempfile.TemporaryDirectory() as directory:
            target = Path(directory) / "statement.json"
            target.write_bytes(data)
            subprocess.run(["ssh-keygen", "-Y", "sign", "-f", str(self.keys[key]), "-n", upstream.NAMESPACE, str(target)],
                           check=True, capture_output=True)
            return target.with_suffix(".json.sig").read_bytes()

    def store(self):
        """Commit the store's files as the whole tree of a new store commit, as any owner who may move the ref could."""
        index = {"GIT_INDEX_FILE": str(self.root.parent / "store.index")}
        self.git("read-tree", "--empty", **index)
        rows = "".join(f"100644 {self.git('hash-object', '-w', '--stdin', stdin=data)}\t{path}\n" for path, data in self.files.items())
        self.git("update-index", "--add", "--index-info", stdin=rows.encode(), **index)
        commit = self.git("commit-tree", self.git("write-tree", **index), "-m", "publish")
        self.git("update-ref", upstream.STORE, commit)
        return commit

    def ancestors(self, heads):
        found = set()
        for name in heads:
            found |= {name} | self.ancestors(self.statements[name]["predecessors"])
        return found

    def publish(self, *records, withdraw=(), signer="verifier", time=GENESIS_TIME, predecessors=None, key=None, **fields):
        """Store records under one signed statement that extends the head (or joins `predecessors`); returns its name."""
        predecessors = sorted(([self.head] if self.head else []) if predecessors is None else predecessors)
        ancestors, places = self.ancestors(predecessors), []
        for data in records:
            record = json.loads(data)
            listed = canonical(sorted(record["inputs"]))
            place = f"{record['unit']}/{sha(listed)}/{record['closure']}/{record['result']}"
            places.append(place)
            self.files[f"{record['unit']}/{sha(listed)}/paths.json"] = listed
            self.files[f"{place}/evidence.json"] = data
            for case in record["cases"]:
                for stream in ("stdout", "stderr"):
                    self.files[f"{place}/{case['name']}.{stream}"] = TRANSCRIPT
        tables = {}
        for name in ancestors:
            for kind in ("admitted", "withdrawn"):
                for place in self.statements[name][kind]:
                    area, rest = "/".join(place.split("/")[:2]), "/".join(place.split("/")[2:])
                    row = tables.setdefault(area, {}).setdefault(rest, {"admitted": [], "withdrawn": []})
                    row[kind] = sorted([*row[kind], name])
        statement = {
            "schema": 1, "genesis": (self.statements[predecessors[0]]["genesis"] or predecessors[0]) if predecessors else None,
            "predecessors": predecessors, "ancestors": sha(canonical(sorted(ancestors))),
            "units": {area: sha(canonical(table)) for area, table in tables.items()},
            "admitted": sorted(places), "withdrawn": {place: "wrong machine" for place in withdraw},
            "signer": signer, "time": time, **fields,
        }
        data = canonical(statement)
        name = sha(data)
        self.statements[name], self.head = statement, name
        self.files |= {f"history/{name}/statement.json": data, f"history/{name}/statement.json.sig": self.sign(data, key or signer),
                       "head": f"{name}\n".encode()}
        for kind in ("admitted", "withdrawn"):
            self.files |= {f"{place}/{kind}/{name}": b"" for place in statement[kind]}
        self.store()
        return name


def record(of, at, tree=TREE, **fields):
    inputs = {path: sha(tree[path]) for path in CLOSURES[of]}
    value = {
        "schema": 3, "unit": of, "covers": COVERS[of], "source": at, "inputs": inputs,
        "closure": sha(canonical(inputs)), "callers": {}, "toolchain": {PIN: sha(tree[PIN])},
        "observed": {**OBSERVED, "solver": None}, "outcome": "passed", "cases": cases(*CASES[of]),
        "premises": [{"functions": ["arm_deadline"], "statement": PREMISE}], "unchecked": [], "assumes": [],
    }
    value.update(fields)
    value["result"] = sha(canonical({key: item for key, item in value.items() if key != "result"}))
    return canonical(value)


def cases(*names):
    return [{"name": name, "stdout": sha(TRANSCRIPT), "stderr": sha(TRANSCRIPT)} for name in names]


def failed(unit, at, **fields):
    fields.setdefault("cases", cases("baseline", "passed-one-early"))
    return record(unit, at, outcome="failed", failure={"case": "passed-one-early", "detail": "verified"}, **fields)


def result(data):
    return json.loads(data)["result"]


def place(data):
    value = json.loads(data)
    return f"{value['unit']}/{sha(canonical(sorted(value['inputs'])))}/{value['closure']}/{value['result']}"


class UpstreamEvidenceTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repository = Path(directory.name) / "rtdb"
        for path in (upstream.LEAVES, *(f"{upstream.AREAS}/{area}/area.json" for area in ("reclaim_kernel_step", "pin_charge"))):
            (self.repository / path).parent.mkdir(parents=True, exist_ok=True)
            (self.repository / path).write_bytes((REPOSITORY / path).read_bytes())
        self.ship({})
        self.retain()
        self.fresh()

    def fresh(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.keeper = Logkeeper(directory.name)
        self.base = self.keeper.commit({**TREE, upstream.SIGNERS: self.keeper.signers()})

    def retain(self, trust=None, genesis=None, head=None):
        path = self.repository / upstream.RETAINED
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"trust_revision": trust, "checkpoint": {"genesis": genesis, "head": head}}))

    def ship(self, claims):
        path = self.repository / upstream.RELIANCE
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(claims))

    def accounted(self, revision=None, previous=()):
        earlier = [{"trust_revision": self.base, "checkpoint": kept} for kept in previous]
        judged = upstream.account(self.repository, revision or self.base, self.keeper.git_dir, earlier)
        return judged["evidence"], {entry["unit"]: entry for entry in judged["assumptions"]}

    def rewind(self, *names):
        """Leave in the store only what the statements `names`, whose last becomes the head, made."""
        places = tuple(f"{place}/" for name in names for place in self.keeper.statements[name]["admitted"])
        dropped = self.keeper.statements.keys() - set(names)
        self.keeper.files = {path: data for path, data in self.keeper.files.items()
                             if not any(name in path for name in dropped)
                             and (not path.startswith("verus/") or path.endswith("/paths.json") or path.startswith(places))}
        self.keeper.files["head"], self.keeper.head = f"{names[-1]}\n".encode(), names[-1]
        self.keeper.store()

    def judged(self, revision=None):
        return self.accounted(revision)[1][WITNESS]

    def test_without_a_git_database_its_commit_or_its_store_every_assumption_is_unknown(self):
        previous = {"genesis": "1" * 64, "head": "2" * 64}
        for git_dir, revision, reason in [(None, self.base, "No Logkeeper Git database"),
                                          (self.keeper.git_dir, self.base, "lacks refs/logkeeper/evidence"),
                                          (self.keeper.git_dir, "1" * 40, "lacks commit")]:
            with self.subTest(reason=reason):
                judged = upstream.account(self.repository, revision, git_dir, [{"trust_revision": revision, "checkpoint": previous}])
                self.assertEqual(judged["evidence"]["history"]["state"], "unread")
                self.assertNotIn("commit", judged["evidence"])
                self.assertEqual(judged["evidence"]["checkpoint"], previous)
                self.assertEqual({entry["state"] for entry in judged["assumptions"]}, {"unknown"})
                self.assertTrue(all(reason in entry["detail"] for entry in judged["assumptions"]))

    def test_a_history_that_admits_no_record_of_the_unit_is_absent(self):
        self.keeper.publish(record(BUDGET, self.base))
        judged = self.judged()
        self.assertEqual(judged["state"], "absent")
        self.assertEqual((judged["records"], judged["refused"], judged["premises"]), ([], [], []))
        self.assertNotIn("toolchain", judged)

    def test_an_admitted_complete_record_over_equal_closure_bytes_is_current_at_a_later_commit(self):
        data = record(WITNESS, self.base, unchecked=[{"file": LAW, "line": 3, "text": "assume(false)"}],
                      callers={"src/gone.rs": "1" * 64, LAW: sha(TREE[LAW])})
        head = self.keeper.publish(data)
        evidence, judged = self.accounted(self.keeper.commit({"README.md": b"unrelated\n"}))
        self.assertEqual(evidence["history"]["state"], "first-contact")
        self.assertEqual(evidence["checkpoint"], {"genesis": head, "head": head})
        self.assertEqual(evidence["statement"], {"genesis": head, "head": head, "signer": "verifier", "time": GENESIS_TIME})
        witness = judged[WITNESS]
        self.assertEqual(witness["state"], "current")
        self.assertEqual(witness["records"], [{
            "source": self.base, "result": result(data), "paths": sha(canonical(CLOSURES[WITNESS])),
            "closure": json.loads(data)["closure"], "outcome": "passed", "observed": OBSERVED,
            "admitted": [{"statement": head, "signer": "verifier", "time": GENESIS_TIME, "trusted": True}],
            "unchecked": [{"file": LAW, "line": 3, "text": "assume(false)"}], "callers_changed": ["src/gone.rs"]}])
        self.assertEqual(witness["toolchain"], sha(TREE[PIN]))
        self.assertEqual(witness["premises"], [{"sha256": sha(PREMISE.encode()), "functions": ["arm_deadline"],
                                                "statement": PREMISE, "results": [result(data)]}])

    def test_a_record_whose_closure_bytes_differ_at_the_linked_commit_is_stale(self):
        self.keeper.publish(record(WITNESS, self.base))
        self.assertEqual(self.judged(self.keeper.commit({LAW: b"pub fn witness_passed() {}\n"}))["state"], "stale")
        self.keeper.git("rm", "-q", LAW)
        self.keeper.git("commit", "-q", "-m", "drop law")
        self.assertEqual(self.judged(self.keeper.git("rev-parse", "HEAD"))["state"], "stale")

    def test_another_pin_or_a_pass_that_attests_other_tools_is_toolchain(self):
        self.keeper.publish(record(WITNESS, self.base))
        judged = self.judged(self.keeper.commit({PIN: b'{"verus": "other"}\n'}))
        self.assertEqual((judged["state"], judged["records"]), ("toolchain", []))
        self.assertEqual([entry["reason"] for entry in judged["refused"]], ["toolchain"])
        for observed in [{**OBSERVED, "z3": "4.15.0"}, {**OBSERVED, "rust": "1.100.01"}, {**OBSERVED, "verus": None}, {}]:
            with self.subTest(observed=observed):
                self.fresh()
                self.keeper.publish(record(WITNESS, self.base, observed=observed))
                self.assertEqual(self.judged()["state"], "toolchain")

    def test_a_record_missing_a_declared_case_is_partial(self):
        for shorten in [lambda at: record(WITNESS, at, cases=cases("baseline", "passed-one-early")),
                        lambda at: failed(WITNESS, at, cases=cases("baseline", "silence-passes"))]:
            self.fresh()
            self.keeper.publish(shorten(self.base))
            self.assertEqual(self.judged()["state"], "partial")

    def test_the_generated_mutants_of_an_area_that_registers_them_are_its_last_case(self):
        area = canonical({"controls": {"relaxed": {}}, "mutants": {}})
        passed = {"outcome": "passed", "cases": cases("baseline", "relaxed", "mutants")}
        self.assertTrue(upstream.complete(passed, area))
        self.assertFalse(upstream.complete({**passed, "cases": cases("baseline", "relaxed")}, area))
        self.assertFalse(upstream.complete(passed, canonical({"controls": {"relaxed": {}}})))
        self.assertTrue(upstream.complete({**passed, "outcome": "failed", "failure": {"case": "mutants"}}, area))

    def test_failed_records_fail_the_claim_and_a_disagreement_keeps_both_records(self):
        self.keeper.publish(failed(WITNESS, self.base))
        self.assertEqual(self.judged()["state"], "failed")
        self.keeper.publish(record(WITNESS, self.base))
        conflict = self.judged()
        self.assertEqual(conflict["state"], "conflict")
        self.assertEqual({entry["outcome"] for entry in conflict["records"]}, {"passed", "failed"})

    def test_passed_covering_records_that_leave_a_premise_on_a_relied_function_are_premised_never_current(self):
        for functions in ([], ["arm_deadline", "witness_passed"]):
            with self.subTest(functions=functions):
                self.fresh()
                premise = {"functions": functions, "statement": PREMISE}
                self.keeper.publish(record(WITNESS, self.base, premises=[premise]))
                self.keeper.publish(record(WITNESS, self.base, premises=[]))
                judged = self.judged()
                self.assertEqual(judged["state"], "premised")
                self.assertIn(judged["state"], upstream.CLAIM_STATES)
                self.assertEqual(len(judged["records"]), 2)
                self.assertIn(PREMISE, judged["detail"])

    def test_reruns_that_all_passed_are_each_listed(self):
        runs = [record(WITNESS, self.base), record(WITNESS, self.base, observed={**OBSERVED, "launcher": "a" * 64})]
        self.keeper.publish(*runs)
        judged = self.judged()
        self.assertEqual(judged["state"], "current")
        self.assertEqual([entry["result"] for entry in judged["records"]], sorted(map(result, runs)))
        self.assertEqual(judged["premises"][0]["results"], sorted(map(result, runs)))

    def test_records_that_do_not_cover_the_named_function_are_missing(self):
        covers = [{"file": LAW, "functions": ["arm_deadline"]}, {"file": BUDGET_LAW, "functions": ["witness_passed"]}]
        self.keeper.publish(record(WITNESS, self.base, covers=covers))
        judged = self.judged()
        self.assertEqual(judged["state"], "missing")
        self.assertIn("witness_passed", judged["detail"])

    def test_an_admitted_record_outside_the_format_is_unreadable_never_a_failed_claim(self):
        for fields in [{"schema": 2}, {"outcome": "unsupported"}, {"assumes": [BUDGET]}, {"observed": {"verus": 1}},
                       {"premises": [PREMISE]}, {"unchecked": ["assume"]}, {"callers": {LAW: "short"}}]:
            with self.subTest(fields=fields):
                self.fresh()
                self.keeper.publish(record(WITNESS, self.base, **fields))
                judged = self.judged()
                self.assertEqual((judged["state"], judged["records"]), ("unreadable", []))

    def test_a_retained_checkpoint_is_extended_by_every_later_or_joined_history(self):
        first = self.keeper.publish(record(WITNESS, self.base))
        ours = self.keeper.publish(record(BUDGET, self.base))
        theirs = self.keeper.publish(failed(WITNESS, self.base), predecessors=[first])
        joined = self.keeper.publish(predecessors=[ours, theirs], time=LATER)
        for head in (first, ours, theirs, joined):
            with self.subTest(head=head):
                evidence, judged = self.accounted(previous=[{"genesis": first, "head": head}])
                self.assertEqual(evidence["history"]["state"], "extends")
                self.assertEqual(evidence["checkpoint"], {"genesis": first, "head": joined})
                self.assertEqual((judged[WITNESS]["state"], judged[BUDGET]["state"]), ("conflict", "current"))

    def test_a_rewound_or_replaced_history_judges_nothing_and_keeps_the_checkpoint(self):
        first = self.keeper.publish(record(WITNESS, self.base))
        before = dict(self.keeper.files)
        second = self.keeper.publish(failed(WITNESS, self.base))
        kept = {"genesis": first, "head": second}

        def rewind():
            self.keeper.files, self.keeper.head = before, first
            self.keeper.store()

        def replace():
            self.keeper.files, self.keeper.head = {}, None
            self.keeper.publish(record(WITNESS, self.base), time=LATER)

        for change in (rewind, replace):
            change()
            for retain in ({"previous": [kept]}, {}):
                with self.subTest(change=change.__name__, retain=retain):
                    self.retain(**({} if retain else kept))
                    evidence, judged = self.accounted(**retain)
                    self.assertEqual(evidence["history"]["state"], "rewound")
                    self.assertEqual(evidence.get("checkpoint"), kept if retain else None)
                    self.assertEqual({entry["state"] for entry in judged.values()}, {"rewound"})

    def test_the_checkpoint_logkeeper_retains_at_the_trust_revision_is_met_too(self):
        first = self.keeper.publish(record(WITNESS, self.base))
        for head, state in ((first, "extends"), ("9" * 64, "rewound")):
            revision = self.keeper.commit({upstream.CHECKPOINT: canonical({"genesis": first, "head": head})})
            evidence, _ = self.accounted(revision)
            self.assertEqual(evidence["history"]["state"], state)
            self.assertEqual([entry["source"] for entry in evidence["history"]["retained"]], ["logkeeper"])

    def test_bytes_removed_from_the_signed_history_are_truncated(self):
        passed, refuted = record(WITNESS, self.base), failed(WITNESS, self.base)
        first = self.keeper.publish(refuted)
        self.keeper.publish(passed)
        whole = dict(self.keeper.files)
        everything = lambda path: path.startswith(place(refuted))
        for dropped, opened in [
            (everything, True),
            (lambda path: path == f"{place(refuted)}/admitted/{first}", True),
            (lambda path: path == f"{place(refuted)}/evidence.json", True),
            (lambda path: path == f"{place(refuted)}/baseline.stdout", True),
            (lambda path: path.endswith("/paths.json"), True),
            (lambda path: path.startswith(f"history/{first}/"), False),
        ]:
            self.keeper.files = {path: data for path, data in whole.items() if not dropped(path)}
            self.keeper.store()
            evidence, judged = self.accounted()
            self.assertEqual(evidence["history"]["state"], "first-contact" if opened else "truncated")
            self.assertEqual(judged[WITNESS]["state"], "truncated")
            self.assertEqual(judged[BUDGET]["state"], "absent" if opened else "truncated")

    def test_a_head_that_no_trusted_signer_signed_judges_nothing(self):
        self.keeper.publish(record(WITNESS, self.base), key="other")
        self.assertEqual(self.accounted()[0]["history"]["state"], "untrusted")
        self.fresh()
        self.keeper.publish(record(WITNESS, self.base))
        evidence, judged = self.accounted(self.keeper.commit({upstream.SIGNERS: b"# none\n"}))
        self.assertEqual((evidence["history"]["state"], judged[WITNESS]["state"]), ("untrusted", "untrusted"))
        self.assertIn("must commit the verification machine's key", judged[WITNESS]["detail"])
        self.assertNotIn("checkpoint", evidence)

    def test_a_malformed_head_statement_is_unreadable(self):
        self.keeper.publish(record(WITNESS, self.base), schema=2)
        self.assertEqual(self.accounted()[0]["history"]["state"], "unreadable")
        self.keeper.files["head"] = b"latest\n"
        self.keeper.store()
        self.assertEqual(self.accounted()[0]["history"]["state"], "unreadable")

    def test_a_retired_key_counts_only_within_its_boundary_and_a_removed_key_keeps_only_its_failures(self):
        first = self.keeper.publish(record(WITNESS, self.base), record(BUDGET, self.base), signer="other")
        self.keeper.publish()
        retired = self.keeper.commit({upstream.SIGNERS: self.keeper.signers(), upstream.RETIRED: self.keeper.retired("other", first)})
        evidence, judged = self.accounted(retired)
        self.assertEqual((evidence["history"]["state"], judged[WITNESS]["state"]), ("extends", "current"))
        self.assertEqual(evidence["history"]["retained"], [{"source": "logkeeper-retired", "head": first}])
        removed = self.keeper.commit({upstream.RETIRED: b"[]\n"})
        self.assertEqual(self.judged(removed)["refused"][0]["reason"], "untrusted")

        refuted = failed(WITNESS, self.base)
        self.keeper.publish(refuted, signer="other")
        self.keeper.publish()
        judged = self.judged(removed)
        self.assertEqual(judged["state"], "failed")
        self.assertFalse(judged["records"][0]["admitted"][0]["trusted"])
        self.assertNotEqual(judged["records"][0]["admitted"][0]["statement"], first)
        self.keeper.publish(withdraw=[place(refuted)])
        self.assertEqual({entry["reason"] for entry in self.judged(removed)["refused"]}, {"withdrawn", "untrusted"})

    def test_a_retired_key_extends_nothing_and_an_automatic_checkpoint_never_makes_its_fork_count(self):
        first = self.keeper.publish(record(BUDGET, self.base), signer="other")
        ours = self.keeper.publish(time=LATER)
        trust = self.keeper.commit({upstream.SIGNERS: self.keeper.signers(), upstream.RETIRED: self.keeper.retired("other", first)})
        fork = self.keeper.publish(record(WITNESS, self.base), signer="other", predecessors=[first])
        whole = dict(self.keeper.files)
        self.rewind(first, fork)
        self.assertEqual(self.accounted(trust)[0]["history"]["state"], "untrusted")
        self.keeper.files = whole
        joined = self.keeper.publish(predecessors=[ours, fork], time=LATER)
        for previous in ([], [{"genesis": first, "head": joined}]):
            with self.subTest(previous=previous):
                evidence, judged = self.accounted(trust, previous)
                self.assertEqual(evidence["checkpoint"], {"genesis": first, "head": joined})
                self.assertEqual((judged[WITNESS]["state"], judged[BUDGET]["state"]), ("untrusted", "current"))

    def test_a_retired_keys_withdrawal_outside_its_boundary_still_stops_a_pass_but_not_a_failure(self):
        passed, refuted = record(BUDGET, self.base), failed(WITNESS, self.base)
        first = self.keeper.publish(passed, refuted)
        self.keeper.publish(withdraw=[place(passed), place(refuted)], signer="other")
        self.keeper.publish()
        trust = self.keeper.commit({upstream.SIGNERS: self.keeper.signers(), upstream.RETIRED: self.keeper.retired("other", first)})
        judged = self.accounted(trust)[1]
        self.assertEqual((judged[BUDGET]["state"], judged[WITNESS]["state"]), ("withdrawn", "failed"))

    def test_a_retirement_boundary_the_history_lacks_is_rewound(self):
        self.keeper.publish(record(WITNESS, self.base))
        trust = self.keeper.commit({upstream.RETIRED: self.keeper.retired("other", "9" * 64)})
        evidence, judged = self.accounted(trust)
        self.assertEqual((evidence["history"]["state"], judged[WITNESS]["state"]), ("rewound", "rewound"))

    def test_a_malformed_trust_root_judges_nothing_and_a_timed_signer_line_names_nobody(self):
        first = self.keeper.publish(record(WITNESS, self.base))
        entry = json.loads(self.keeper.retired("other", first))[0]
        live = json.loads(self.keeper.retired("verifier", first))[0]
        for entries in ({}, [live], [entry, entry], [dict(entry, through="head")], [dict(entry, until=LATER)], [dict(entry, key="ssh-ed25519")]):
            with self.subTest(entries=entries):
                revision = self.keeper.commit({upstream.RETIRED: json.dumps(entries).encode()})
                self.assertEqual(self.accounted(revision)[0]["history"]["state"], "unreadable")
        for option in (',valid-before="20991231235959Z"', ',valid-after="20200101000000Z"', ",cert-authority"):
            with self.subTest(option=option):
                revision = self.keeper.commit({upstream.RETIRED: b"[]", upstream.SIGNERS: self.keeper.signers(options=option)})
                self.assertEqual(self.accounted(revision)[0]["history"]["state"], "untrusted")

    def test_a_trust_file_that_cannot_be_read_is_never_an_absent_one(self):
        self.keeper.publish(record(WITNESS, self.base))
        revision = self.keeper.commit({f"{upstream.RETIRED}/entry": b"[]"})
        evidence, judged = self.accounted(revision)
        self.assertEqual((evidence["history"]["state"], judged[WITNESS]["state"]), ("unread", "unknown"))

    def test_a_trusted_signer_who_drops_an_ancestors_record_is_truncated_on_first_contact(self):
        refuted = failed(WITNESS, self.base)
        first = self.keeper.publish(refuted)
        self.keeper.files = {path: data for path, data in self.keeper.files.items() if not path.startswith(f"{WITNESS}/")}
        self.keeper.publish(record(WITNESS, self.base), record(BUDGET, self.base), units={})
        evidence, judged = self.accounted()
        self.assertEqual(evidence["history"]["state"], "first-contact")
        self.assertIn(first, self.keeper.statements)
        self.assertEqual((judged[WITNESS]["state"], judged[BUDGET]["state"]), ("truncated", "current"))

    def test_releases_assembled_side_by_side_each_retain_a_head_the_next_history_must_hold(self):
        first = self.keeper.publish(record(BUDGET, self.base))
        ours = self.keeper.publish(record(WITNESS, self.base))
        theirs = self.keeper.publish(failed(WITNESS, self.base), predecessors=[first])
        self.keeper.publish(predecessors=[ours, theirs])
        previous = [{"genesis": first, "head": head} for head in (theirs, ours)]
        self.assertEqual(self.accounted(previous=previous)[1][WITNESS]["state"], "conflict")
        self.rewind(first, ours)
        self.assertEqual(self.accounted(previous=previous[1:])[0]["history"]["state"], "extends")
        evidence, _ = self.accounted(previous=previous)
        self.assertEqual((evidence["history"]["state"], evidence["checkpoint"]), ("rewound", previous[1]))
        self.assertEqual([entry["head"] for entry in evidence["history"]["retained"]], [theirs, ours])

    def test_a_reviewed_new_genesis_sets_earlier_releases_checkpoints_aside(self):
        old = {"genesis": "1" * 64, "head": "2" * 64}
        head = self.keeper.publish(record(WITNESS, self.base))
        self.assertEqual(self.accounted(previous=[old])[0]["history"]["state"], "rewound")
        self.retain(genesis=head, head=head)
        evidence, judged = self.accounted(previous=[old])
        self.assertEqual((evidence["history"]["state"], judged[WITNESS]["state"]), ("extends", "current"))
        self.assertEqual([entry["source"] for entry in evidence["history"]["retained"]], ["rtdb"])

    def test_the_trust_revision_is_the_later_commit_and_never_goes_back_behind_an_earlier_release(self):
        self.keeper.publish(record(WITNESS, self.base), signer="other")
        both = self.keeper.commit({upstream.SIGNERS: self.keeper.signers("verifier", "other")})
        revoked = self.keeper.commit({upstream.SIGNERS: self.keeper.signers()})
        self.retain(trust=both)
        self.assertEqual(self.accounted(self.base)[0]["trust_revision"], both)
        self.assertEqual(self.accounted(revoked)[0]["trust_revision"], revoked)
        self.assertEqual(self.accounted(revoked)[0]["history"]["state"], "untrusted")
        judged = upstream.account(self.repository, self.base, self.keeper.git_dir, [{"trust_revision": revoked}])
        self.assertEqual(judged["evidence"]["history"]["state"], "unread")
        self.assertIn("pin a later trust_revision", judged["evidence"]["history"]["detail"])

    def test_a_withdrawn_pass_does_not_count_beside_a_current_one(self):
        withdrawn, kept = record(WITNESS, self.base), record(WITNESS, self.base, observed={**OBSERVED, "launcher": "a" * 64})
        self.keeper.publish(withdrawn)
        self.keeper.publish(withdraw=[place(withdrawn)])
        self.assertEqual(self.judged()["state"], "withdrawn")
        self.keeper.publish(kept)
        judged = self.judged()
        self.assertEqual((judged["state"], [entry["result"] for entry in judged["records"]]), ("current", [result(kept)]))
        self.assertEqual([(entry["result"], entry["reason"]) for entry in judged["refused"]], [(result(withdrawn), "withdrawn")])

    def test_the_pinned_trust_revision_decides_the_signers_of_an_older_linked_commit(self):
        rotated = self.keeper.commit({upstream.SIGNERS: self.keeper.signers("other")})
        self.keeper.publish(record(WITNESS, self.base), signer="other")
        self.assertEqual(self.judged()["state"], "untrusted")
        self.retain(trust=rotated)
        evidence, judged = self.accounted()
        self.assertEqual((evidence["trust_revision"], judged[WITNESS]["state"]), (rotated, "current"))
        self.retain(trust="1" * 40)
        self.assertEqual(self.accounted()[0]["history"]["state"], "unread")

    def test_the_checked_in_retained_evidence_is_well_formed_and_a_malformed_one_is_refused(self):
        upstream.retained_evidence(REPOSITORY)
        for fields in [{"trust": "main"}, {"genesis": "1" * 64}, {"genesis": "1" * 64, "head": "2" * 40}]:
            self.retain(**fields)
            with self.assertRaises(ValueError):
                upstream.retained_evidence(self.repository)

    def test_reliance_names_the_calling_sources_and_never_claims_completeness(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "rust/crates/a/src"
            (source / "tests").mkdir(parents=True)
            (source / "lib.rs").write_text("fn f() { witness_passed(None, 1); }\n")
            (source / "doc.rs").write_text("/// See `witness_passed`.\nfn witness_passed_twice() {}\n")
            (source / "tests/case.rs").write_text("witness_passed(None, 1);\n")
            named = upstream.reliance(Path(directory), {"witness_passed", "count_admits_one"})
            self.assertEqual(upstream.relied(named, ["count_admits_one", "witness_passed"]), {
                "basis": "name-scan", "complete": False,
                "files": [{"file": "rust/crates/a/src/lib.rs", "functions": ["witness_passed"]}]})

    def test_every_checked_in_foreign_contract_declares_its_discharge_and_selecting_area(self):
        declared = upstream.discharges(REPOSITORY)
        self.assertEqual(declared["logkeeper-witness-passed"]["unit"], WITNESS)
        self.assertEqual(declared["logkeeper-witness-passed"]["relied_by"], ["verus/reclaim_kernel_step"])
        self.assertEqual(declared["logkeeper-count-admits-one"]["unit"], BUDGET)
        self.assertEqual(declared["logkeeper-count-admits-one"]["relied_by"], ["verus/pin_charge"])
        entries = upstream.account(REPOSITORY, self.base)["assumptions"]
        self.assertEqual([entry["contract"] for entry in entries], sorted(declared | upstream.shipped(REPOSITORY)))
        self.assertTrue(all(entry["state"] == "unknown" and entry["revision"] == self.base for entry in entries))

    def test_every_checked_in_shipped_claim_names_a_source_that_calls_its_functions_through_logkeeper(self):
        shipped, assumed = upstream.shipped(REPOSITORY), upstream.assumed(REPOSITORY)
        self.assertLessEqual({"judge_witness", "meet_floor", "record_at"},
                             {function for claim in shipped.values() for function in claim["functions"]})
        for name, claim in shipped.items():
            with self.subTest(name):
                self.assertEqual((claim["relied_by"], assumed[name]["reliance"]["basis"]), ([], "path-scan"))
                self.assertIn({"file": claim["model"], "functions": claim["functions"]}, assumed[name]["reliance"]["files"])

    def test_a_path_scan_lists_only_what_is_named_through_a_logkeeper_crate(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "rust/crates/a/src"
            source.mkdir(parents=True)
            (source / "call.rs").write_text("fn f() { logkeeper_law::stamp(None, 0); }\n")
            (source / "list.rs").write_text("pub use logkeeper_contract::{\n    api::{Head},\n    stamp,\n};\n")
            (source / "other.rs").write_text("use logkeeper_law::Lease;\nfn stamp() {}\n// logkeeper_law::stamp\n")
            named = upstream.reliance(Path(directory), {"stamp"}, upstream.path_words)
            self.assertEqual(named, {"stamp": ["rust/crates/a/src/call.rs", "rust/crates/a/src/list.rs"]})

    def test_a_shipped_claim_is_judged_alone_and_never_holds_or_discharges_another(self):
        claim = {"caller": "rust/crates/a/src/lib.rs", "discharge": {"unit": WITNESS, "file": LAW, "functions": ["witness_passed"]}}
        uncontrolled = {**claim, "discharge": {**claim["discharge"], "functions": ["stamp"]}}
        self.ship({"logkeeper-a": claim, "logkeeper-b": uncontrolled})
        self.keeper.publish(record(WITNESS, self.base))
        entries = upstream.account(self.repository, self.base, self.keeper.git_dir)["assumptions"]
        states = {entry["contract"]: (entry["relied_by"], entry["state"]) for entry in entries}
        self.assertEqual(states, {
            "logkeeper-a": ([], "current"), "logkeeper-b": ([], "missing"),
            "logkeeper-count-admits-one": (["verus/pin_charge"], "absent"),
            "logkeeper-witness-passed": (["verus/reclaim_kernel_step"], "current")})

    def test_a_malformed_or_repeated_shipped_claim_is_refused(self):
        claim = {"caller": "rust/crates/a/src/lib.rs", "discharge": {"unit": WITNESS, "file": LAW, "functions": ["stamp"]}}
        for claims in [
            {"logkeeper-a": {**claim, "relied_by": []}},
            {"logkeeper-a": {"discharge": claim["discharge"]}},
            {"logkeeper-a": {**claim, "caller": LAW}},
            {"logkeeper-a": {**claim, "discharge": {**claim["discharge"], "functions": []}}},
            {"logkeeper-witness-passed": claim},
        ]:
            with self.subTest(claims), self.assertRaises(ValueError):
                self.ship(claims)
                upstream.assumed(self.repository)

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
