import json
import subprocess
import tempfile
import unittest
from pathlib import Path

import upstream_evidence as upstream
from build import selected_logkeeper_revision
from release_support import REPOSITORY

LINKED = "a" * 40
OTHER = "b" * 40
VERSION = 34


class ContractTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        cls.keys = {name: Path(folder.name) / name for name in ("logkeeper-ci", "stranger")}
        for name, key in cls.keys.items():
            subprocess.run(["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C", name, "-f", str(key)], check=True)

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.repository = Path(folder.name)

    def write(self, path, value):
        target = self.repository / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(value if isinstance(value, str) else json.dumps(value), encoding="utf-8")
        return target

    def public(self, name):
        return " ".join(self.keys[name].with_suffix(".pub").read_text().split()[:2])

    def contract(self, pin=LINKED, **decided):
        self.write(upstream.CONTRACT, {
            "linked": {"revision": LINKED, "version": VERSION}, "keepers_behind": 0, "revisions": {OTHER: VERSION}, "attesters": {"logkeeper-ci": self.public("logkeeper-ci")}, **decided})
        return upstream.Contract(self.repository, pin)

    def attest(self, name="attestation.json", key="logkeeper-ci", namespace=upstream.NAMESPACE, **fields):
        document = self.write(name, {"schema": 1, "contract": VERSION, "revision": LINKED, "outcome": "passed",
                                     "attester": "logkeeper-ci", **fields})
        document.with_name(name + ".sig").unlink(missing_ok=True)
        subprocess.run(["ssh-keygen", "-Y", "sign", "-f", str(self.keys[key]), "-n", namespace, str(document)],
                       check=True, capture_output=True)
        return document

    def test_the_linked_version_is_stated_once_and_for_the_pinned_revision_alone(self):
        self.assertEqual(self.contract().of(LINKED), VERSION)
        self.assertEqual(upstream.linked_contract_ref(self.repository), LINKED)
        with self.assertRaisesRegex(ValueError, "another Logkeeper revision than the linked"):
            self.contract(pin=OTHER)
        with self.assertRaisesRegex(ValueError, "a second contract version"):
            self.contract(revisions={LINKED: VERSION})
        for linked in (None, {}, {"revision": LINKED}, {"revision": "main", "version": VERSION}, {"revision": LINKED, "version": 0},
                       {"revision": LINKED, "version": True}, {"revision": LINKED, "version": str(VERSION)},
                       {"revision": LINKED, "version": VERSION, "store": 1}):
            with self.subTest(linked), self.assertRaisesRegex(ValueError, "one full commit and its contract version"):
                self.contract(linked=linked)

    def test_a_malformed_decision_is_refused(self):
        for decided in (
            {"keepers_behind": 2}, {"keepers_behind": True}, {"revisions": {"main": VERSION}}, {"revisions": {OTHER: 0}},
            {"revisions": {LINKED: VERSION + 1}}, {"attesters": {"logkeeper-ci": "not a key!"}}, {"another": 1},
        ):
            with self.subTest(decided), self.assertRaises(ValueError):
                self.contract(**decided)

    def test_a_keeper_is_accepted_at_the_linked_version_or_one_behind_where_that_is_decided(self):
        for behind, version, accepted in ((0, 34, True), (0, 33, False), (0, 35, False), (1, 33, True), (1, 32, False), (1, 35, False)):
            contract = self.contract(keepers_behind=behind, revisions={OTHER: version})
            with self.subTest(behind=behind, version=version):
                if accepted:
                    self.assertEqual(contract.keeper(OTHER, "a keeper"), version)
                else:
                    with self.assertRaisesRegex(ValueError, "this release accepts"):
                        contract.keeper(OTHER, "a keeper")
        with self.assertRaisesRegex(ValueError, "states no contract version"):
            self.contract().keeper("c" * 40, "a keeper")

    def test_a_revision_without_an_attestation_is_unattested(self):
        contract = self.contract()
        entries = upstream.conformance(contract, {OTHER, LINKED}, [self.attest()])
        self.assertEqual([(entry["revision"], entry["contract"], entry["state"]) for entry in entries],
                         [(LINKED, VERSION, "attested"), (OTHER, VERSION, "unattested")])
        self.assertEqual(entries[0]["attester"], "logkeeper-ci")
        self.assertNotIn("attester", entries[1])

    def test_an_attestation_counts_only_for_its_signer_commit_contract_and_outcome(self):
        contract = self.contract()
        for diagnostic, attested in (
            ("the signature is not one of", {"key": "stranger"}),
            ("the signature is not one of", {"namespace": "logkeeper-evidence"}),
            ("trusts no attester", {"key": "stranger", "attester": "stranger"}),
            ("attests contract 33", {"contract": 33}),
            ("states no contract version", {"revision": "c" * 40}),
            ("does not meet its contract", {"outcome": "failed"}),
            ("no Logkeeper contract attestation", {"outcome": "unknown"}),
            ("no Logkeeper contract attestation", {"unit": "verus/budget"}),
            ("no Logkeeper contract attestation", {"schema": True}),
        ):
            with self.subTest(attested), self.assertRaisesRegex(ValueError, diagnostic):
                upstream.conformance(contract, {LINKED}, [self.attest(**attested)])

    def test_a_changed_document_or_one_that_the_release_does_not_ask_for_is_refused(self):
        contract = self.contract()
        document = self.attest()
        document.write_bytes(document.read_bytes() + b"\n")
        with self.assertRaisesRegex(ValueError, "the signature is not one of"):
            upstream.conformance(contract, {LINKED}, [document])
        with self.assertRaisesRegex(ValueError, "names no Logkeeper"):
            upstream.conformance(contract, {LINKED}, [self.attest(revision=OTHER)])
        with self.assertRaisesRegex(ValueError, "two attestations"):
            upstream.conformance(contract, {LINKED}, [self.attest("one.json"), self.attest("two.json")])

    def test_the_checked_in_contract_describes_the_linked_revision(self):
        linked = selected_logkeeper_revision(REPOSITORY)
        contract = upstream.Contract(REPOSITORY, linked)
        self.assertEqual([entry["state"] for entry in upstream.conformance(contract, {linked})], ["unattested"])


class RelianceTest(unittest.TestCase):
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

    def test_a_path_scan_lists_only_what_is_named_through_a_logkeeper_crate(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "rust/crates/a/src"
            source.mkdir(parents=True)
            (source / "call.rs").write_text("fn f() { logkeeper_law::stamp(None, 0); }\n")
            (source / "list.rs").write_text("pub use logkeeper_contract::{\n    api::{Head},\n    stamp,\n};\n")
            (source / "other.rs").write_text("use logkeeper_law::Lease;\nfn stamp() {}\n// logkeeper_law::stamp\n")
            named = upstream.reliance(Path(directory), {"stamp"}, upstream.path_words)
            self.assertEqual(named, {"stamp": ["rust/crates/a/src/call.rs", "rust/crates/a/src/list.rs"]})

    def test_every_checked_in_claim_names_functions_and_nothing_of_logkeepers_sources(self):
        entries = upstream.assumptions(REPOSITORY)
        self.assertEqual([entry["contract"] for entry in entries],
                         sorted(upstream.foreign(REPOSITORY) | upstream.shipped(REPOSITORY)))
        for entry in entries:
            with self.subTest(entry["contract"]):
                self.assertTrue((REPOSITORY / entry["model"]).is_file())
                self.assertEqual(set(entry), {"contract", "owner", "model", "relied_by", "functions", "reliance"})
                self.assertEqual(entry["reliance"]["basis"], "name-scan" if entry["relied_by"] else "path-scan")

    def test_a_malformed_or_repeated_claim_is_refused(self):
        claim = {"caller": "rust/crates/a/src/lib.rs", "functions": ["stamp"]}
        leaf = {"model": "rust/crates/a/src/lib.rs", "functions": ["witness_passed"]}
        for leaves, claims in (
            ({"logkeeper-w": leaf}, {"logkeeper-a": {**claim, "unit": "verus/budget"}}),
            ({"logkeeper-w": leaf}, {"logkeeper-a": {"functions": ["stamp"]}}),
            ({"logkeeper-w": leaf}, {"logkeeper-a": {**claim, "caller": "law/src/lease.rs"}}),
            ({"logkeeper-w": leaf}, {"logkeeper-a": {**claim, "functions": []}}),
            ({"logkeeper-w": leaf}, {"logkeeper-a": {**claim, "functions": ["b", "a"]}}),
            ({"logkeeper-w": leaf}, {"logkeeper-w": claim}),
            ({"logkeeper-w": {**leaf, "functions": []}}, {}),
            ({"logkeeper-unselected": leaf}, {}),
        ):
            with self.subTest(leaves=leaves, claims=claims), tempfile.TemporaryDirectory() as directory:
                repository = Path(directory)
                for path, value in ((upstream.LEAVES, leaves), (upstream.RELIANCE, claims),
                                    (f"{upstream.AREAS}/a/area.json", {"foreign_contracts": ["logkeeper-w"]})):
                    (repository / path).parent.mkdir(parents=True, exist_ok=True)
                    (repository / path).write_text(json.dumps(value))
                with self.assertRaises(ValueError):
                    upstream.assumptions(repository)


if __name__ == "__main__":
    unittest.main()
