import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import manifest as release
from build import locked_logkeeper_revision, selected_logkeeper_revision
from upstream_evidence import LEAVES, RELIANCE, RETAINED
from manifest import CAPABILITIES_LABEL, LOGKEEPER_LABEL, REVISION_LABEL, canonical, check, manifest_digest

REVISION = "a" * 40
LOGKEEPER = "b" * 40
HEAD = {"genesis": "1" * 64, "head": "2" * 64}
CAPABILITIES = {"api": "rtdb.adapter.v1", "features": ["cell.pool-roots", "route.moved"]}


def node_config(**labels):
    base = {REVISION_LABEL: REVISION, LOGKEEPER_LABEL: LOGKEEPER, CAPABILITIES_LABEL: json.dumps(CAPABILITIES)}
    return {"os": "linux", "architecture": "arm64", "config": {"Labels": {**base, **labels}}}


def sample():
    return {
        "schema_version": 3,
        "rtdb": {"revision": REVISION, "version": "0.1.0"},
        "node_image": {"reference": "registry.example/rtdb@sha256:" + "c" * 64, "digest": "sha256:" + "c" * 64,
                       "platform": "linux/arm64", "capabilities": copy.deepcopy(CAPABILITIES)},
        "issuer": {"file": "rtdb-identity-issuer-0.1.0-linux-arm64.zip", "sha256": "d" * 64},
        "modules": {"source": "git::https://github.com/bijectionhq/rtdb.git", "revision": REVISION,
                    "cell": {"path": "aws/terraform/rtdb-cell", "tree": "e" * 40},
                    "pool": {"path": "aws/terraform/rtdb-pool", "tree": "f" * 40}},
        "pool_classes": copy.deepcopy(release.pool_classes(release.REPOSITORY)),
        "logkeeper": {"revision": LOGKEEPER,
                      "module": {"source": "git::https://github.com/bijectionhq/logkeeper.git//deploy/terraform/logkeeper-cluster", "ref": LOGKEEPER},
                      "keeper_image": {"digest": "sha256:" + "9" * 64}},
        "proof": {"logkeeper": {"declared": "7" * 40, "resolved": "8" * 40},
                  "evidence": {"ref": "refs/logkeeper/evidence", "commit": "6" * 40, "trust_revision": LOGKEEPER,
                               "statement": {**HEAD, "signer": "verifier", "time": "2026-12-01T00:00:00Z"}, "checkpoint": dict(HEAD),
                               "history": {"state": "first-contact", "detail": "no checkpoint", "retained": []}}, "assumptions": [
            assumption("logkeeper-count-admits-one", "verus/budget", "primitives/src/budget.rs", "count_admits_one"),
            assumption("logkeeper-witness-passed", "verus/witnessed_time", "law/src/witnessed_time.rs", "witness_passed"),
        ]},
    }


def assumption(contract, unit, file, function):
    return {
        "contract": contract, "relied_by": ["verus/reclaim_kernel_step"], "model": "rust/crates/reclaim/src/kernel_step.rs",
        "owner": "https://github.com/bijectionhq/logkeeper.git", "unit": unit, "revision": LOGKEEPER,
        "file": file, "functions": [function],
        "reliance": {"basis": "name-scan", "complete": False,
                     "files": [{"file": "rust/crates/reclaim/src/kernel_step.rs", "functions": [function]}]},
        "state": "absent", "detail": "Logkeeper's evidence store holds no record of the unit",
        "records": [], "refused": [], "premises": [],
    }


class ManifestTest(unittest.TestCase):
    def test_the_manifest_address_hashes_the_exact_published_file(self):
        manifest = sample()
        quota = 2**53 + 1
        manifest["pool_classes"]["default"]["limits"]["quota_bytes"] = quota
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            address = release.write_manifest(output, manifest)
            payload = (output / f"rtdb-release-manifest-{address.removeprefix('sha256:')}.json").read_bytes()
            self.assertEqual(payload, canonical(manifest))
            self.assertEqual(address, "sha256:" + hashlib.sha256(payload).hexdigest())
            self.assertEqual(json.loads(payload)["pool_classes"]["default"]["limits"]["quota_bytes"], quota)
            self.assertNotEqual(manifest_digest(payload + b"\n"), address)

    def test_the_manifest_writer_refuses_an_invalid_document_before_creating_output(self):
        manifest = sample()
        manifest["node_image"]["capabilities"]["features"].reverse()
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            with self.assertRaisesRegex(ValueError, "must be sorted"):
                release.write_manifest(output, manifest)
            self.assertFalse(output.exists())

    def test_the_schema_refuses_a_missing_unknown_or_malformed_entry(self):
        for mutate in [
            lambda m: m.pop("issuer"),
            lambda m: m.update(extra=1),
            lambda m: m["node_image"].update(platform="linux/amd64"),
            lambda m: m["node_image"]["capabilities"].update(api="rtdb.data.v1"),
            lambda m: m["node_image"]["capabilities"]["features"].append("Not A Feature"),
            lambda m: m["logkeeper"]["keeper_image"].update(digest="latest"),
            lambda m: m["modules"]["cell"].update(path="aws/terraform/rtdb-cluster"),
            lambda m: m.update(schema_version=2),
            lambda m: m.pop("pool_classes"),
            lambda m: m["pool_classes"].pop("default"),
            lambda m: m["pool_classes"].update(other=copy.deepcopy(m["pool_classes"]["default"])),
            lambda m: m["pool_classes"]["default"]["limits"].pop("quota_bytes"),
            lambda m: m["pool_classes"]["default"]["limits"].update(max_record_bytes=0),
            lambda m: m["pool_classes"]["default"]["node"].update(memory="4096"),
            lambda m: m["pool_classes"]["default"].update(sources={}),
            lambda m: m["pool_classes"]["default"].pop("followers"),
            lambda m: m["pool_classes"]["default"]["followers"].pop("target"),
            lambda m: m["pool_classes"]["default"]["followers"].update(min=-1),
            lambda m: m["pool_classes"]["default"]["followers"].update(max=0),
            lambda m: m["pool_classes"]["default"]["followers"].update(count=2),
            lambda m: m.pop("proof"),
            lambda m: m["proof"].pop("logkeeper"),
            lambda m: m["proof"]["logkeeper"].update(resolved="HEAD"),
            lambda m: m["proof"]["assumptions"][0].update(state="passed"),
            lambda m: m["proof"]["assumptions"][0].update(owner="https://github.com/bijectionhq/rtdb.git"),
            lambda m: m["proof"]["assumptions"][0].update(record="evidence.json"),
            lambda m: m["proof"]["assumptions"][0].update(result="short"),
            lambda m: m["proof"]["assumptions"][0].pop("detail"),
            lambda m: m["proof"]["assumptions"][0].update(revision_of_proof="1" * 40),
        ]:
            manifest = sample()
            mutate(manifest)
            with self.assertRaises(ValueError):
                check(manifest)

    def test_each_state_carries_the_records_it_rests_on(self):
        counted = {"source": "a" * 40, "result": "b" * 64, "paths": "c" * 64, "closure": "d" * 64, "outcome": "passed",
                   "admitted": [{"statement": "2" * 64, "signer": "verifier", "time": "2026-12-01T00:00:00Z", "trusted": True}],
                   "observed": {"verus": "0.2026.11.22.1ce6a59", "z3": "4.16.0"},
                   "unchecked": [], "callers_changed": []}
        refuted = dict(counted, result="f" * 64, outcome="failed")
        statement = "the caller supplies the charged count"
        premise = {"sha256": hashlib.sha256(statement.encode()).hexdigest(), "functions": [], "statement": statement, "results": ["b" * 64]}
        manifest = sample()
        manifest["proof"]["assumptions"][0].update(records=[counted], premises=[premise], toolchain="e" * 64, state="premised")
        manifest["proof"]["assumptions"][1].update(records=[counted, refuted], toolchain="e" * 64, state="conflict",
                                                   refused=[{"paths": "c" * 64, "closure": "d" * 64, "result": "0" * 64, "outcome": "passed", "reason": "untrusted"}])
        check(manifest)
        for mutate in [
            lambda first, second: first.pop("records"),
            lambda first, second: first.update(records=[]),
            lambda first, second: first.update(records=[counted, refuted]),
            lambda first, second: first.update(state="failed"),
            lambda first, second: first.update(state="current"),
            lambda first, second: first.update(premises=[]),
            lambda first, second: first.update(state="untrusted"),
            lambda first, second: first.update(state="rewound"),
            lambda first, second: first.pop("toolchain"),
            lambda first, second: first.update(assumes=[]),
            lambda first, second: first["records"][0].pop("admitted"),
            lambda first, second: first["records"][0]["admitted"][0].update(trusted=False),
            lambda first, second: first["records"][0]["observed"].update(solver=None),
            lambda first, second: first["premises"][0].update(statement="another obligation"),
            lambda first, second: first["premises"][0].update(results=["f" * 64]),
            lambda first, second: first["reliance"].update(complete=True),
            lambda first, second: second.update(records=[counted]),
            lambda first, second: second["refused"][0].update(reason="stale"),
        ]:
            changed = copy.deepcopy(manifest)
            mutate(*changed["proof"]["assumptions"])
            with self.assertRaises(ValueError):
                check(changed)
        absent = sample()
        absent["proof"]["assumptions"][0].update(toolchain="e" * 64)
        with self.assertRaises(ValueError):
            check(absent)

    def test_only_a_sound_history_judges_records_or_moves_the_checkpoint(self):
        old = {"genesis": "1" * 64, "head": "3" * 64}
        previous = [{"source": "previous-release", **old}]

        def under(state, assumed, retained=(), **fields):
            manifest = sample()
            evidence = manifest["proof"]["evidence"]
            evidence["history"] = {"state": state, "detail": state, "retained": list(retained)}
            for key, value in fields.items():
                evidence.pop(key) if value is None else evidence.update({key: value})
            for entry in manifest["proof"]["assumptions"]:
                entry["state"] = assumed
            return manifest

        unread = {"commit": None, "statement": None}
        for manifest in [
            under("extends", "absent", previous),
            under("extends", "truncated", previous),
            under("extends", "absent", [{"source": "logkeeper-retired", "head": "3" * 64}]),
            under("rewound", "rewound", [{"source": "previous-release", **HEAD}, *previous], checkpoint=old, statement=None),
            under("unread", "unknown", checkpoint=None, **unread),
            under("unread", "unknown", previous, checkpoint=old, **unread),
            under("rewound", "rewound", previous, checkpoint=old, statement=None),
            under("rewound", "rewound", [{"source": "rtdb", **old}], checkpoint=None, statement=None),
            under("untrusted", "untrusted", checkpoint=None, statement=None),
        ]:
            check(manifest)
        for manifest in [
            under("extends", "absent"),
            under("first-contact", "absent", previous),
            under("extends", "absent", previous * 2),
            under("extends", "absent", [{"source": "previous-release", "head": "3" * 64}]),
            under("extends", "absent", [{"source": "logkeeper-retired", **old}]),
            under("extends", "absent", [{"source": "rtdb", **old}, {"source": "rtdb", **HEAD}]),
            under("rewound", "rewound", [{"source": "previous-release", **HEAD}, *previous], checkpoint=HEAD, statement=None),
            under("first-contact", "absent", checkpoint=None),
            under("first-contact", "absent", statement=None),
            under("rewound", "rewound", previous, statement=None),
            under("rewound", "absent", previous, checkpoint=old, statement=None),
            under("unread", "absent", checkpoint=None, **unread),
            under("unread", "unknown", checkpoint=None, statement=None),
            under("forged", "absent"),
        ]:
            with self.assertRaises(ValueError):
                check(manifest)

    def test_a_previous_manifest_is_read_only_under_the_address_of_its_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            address = release.write_manifest(output, sample())
            path = output / f"rtdb-release-manifest-{address.removeprefix('sha256:')}.json"
            self.assertEqual(release.read_manifest(path), sample())
            path.write_bytes(path.read_bytes().replace(b"6" * 40, b"4" * 40))
            with self.assertRaisesRegex(ValueError, "digest of its bytes"):
                release.read_manifest(path)

    def test_every_entry_comes_from_one_source_revision(self):
        for mutate in [
            lambda m: m["modules"].update(revision="1" * 40),
            lambda m: m["logkeeper"]["module"].update(ref="2" * 40),
            lambda m: m["node_image"].update(digest="sha256:" + "3" * 64),
            lambda m: m["issuer"].update(file="rtdb-identity-issuer-0.2.0-linux-arm64.zip"),
            lambda m: m["node_image"]["capabilities"].update(features=["route.moved", "cell.pool-roots"]),
            lambda m: m["proof"]["assumptions"][1].update(revision="1" * 40),
            lambda m: m["proof"]["assumptions"].reverse(),
            lambda m: m["proof"]["assumptions"].append(dict(m["proof"]["assumptions"][0], state="unknown")),
        ]:
            manifest = sample()
            mutate(manifest)
            with self.assertRaises(ValueError):
                check(manifest)

    def test_the_node_image_must_carry_its_revisions_capabilities_label(self):
        reference = "registry.example/rtdb@sha256:" + "c" * 64
        image = release.node_image(reference, node_config(), REVISION, LOGKEEPER, CAPABILITIES)
        self.assertEqual(image["capabilities"], CAPABILITIES)
        for config in [
            node_config(**{CAPABILITIES_LABEL: json.dumps({"api": "rtdb.adapter.v1", "features": []})}),
            node_config(**{CAPABILITIES_LABEL: "not json"}),
            node_config(**{REVISION_LABEL: "1" * 40}),
            node_config(**{LOGKEEPER_LABEL: "1" * 40}),
            {**node_config(), "architecture": "amd64"},
        ]:
            with self.assertRaises(ValueError):
                release.node_image(reference, config, REVISION, LOGKEEPER, CAPABILITIES)
        with self.assertRaises(ValueError):
            release.node_image("registry.example/rtdb:latest", node_config(), REVISION, LOGKEEPER, CAPABILITIES)

    def test_the_keeper_image_must_be_built_from_the_locked_logkeeper_revision(self):
        index = {"linux/arm64": {"os": "linux", "architecture": "arm64", "config": {"Labels": {REVISION_LABEL: LOGKEEPER}}}}
        self.assertEqual(release.keeper_image("sha256:" + "9" * 64, index, LOGKEEPER), {"digest": "sha256:" + "9" * 64})
        with self.assertRaises(ValueError):
            release.keeper_image("sha256:" + "9" * 64, index, "1" * 40)

    def test_the_checked_in_capabilities_are_well_formed(self):
        capabilities = release.declared_capabilities(release.CAPABILITIES)
        self.assertEqual(capabilities["api"], "rtdb.adapter.v1")
        self.assertIn("ingress.store-client-security-group", capabilities["features"])
        self.assertIn("cell.pool-agnostic-policy", capabilities["features"])

    def test_the_default_pool_class_is_published_from_the_pool_modules_one_file_with_a_source_for_each_number(self):
        published = json.loads((release.REPOSITORY / release.MODULES["pool"] / release.POOL_CLASSES).read_text())
        classes = release.pool_classes(release.REPOSITORY)
        self.assertEqual(classes, published["classes"])
        self.assertEqual(sorted(classes), ["default"])
        cited = {f"limits.{name}" for entry in classes.values() for name in entry["limits"]} | {"node", "worker", "followers"}
        self.assertEqual(cited, set(published["sources"]))
        manifest = sample()
        manifest["pool_classes"]["default"]["worker"].update(min=9, max=8)
        with self.assertRaises(ValueError):
            check(manifest)
        manifest = sample()
        manifest["pool_classes"]["default"]["followers"].update(min=13, max=12)
        with self.assertRaises(ValueError):
            check(manifest)
        manifest = sample()
        manifest["pool_classes"]["default"]["followers"].update(min=0)
        check(manifest)
        self.assertEqual({entry["followers"]["min"] for entry in classes.values()}, {0})

    def test_the_cell_module_and_observer_share_the_product_logkeeper_revision(self):
        revision = selected_logkeeper_revision(release.REPOSITORY)
        self.assertEqual(release.composed_logkeeper_ref(release.REPOSITORY), revision)
        self.assertEqual(locked_logkeeper_revision(release.REPOSITORY / "bench/Cargo.lock"), revision)
        self.assertEqual(release.persisted_logkeeper_ref(release.REPOSITORY), revision)

    def test_a_proof_package_on_another_logkeeper_is_recorded_apart_from_the_linked_revision(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = Path(directory)
            proof = repository / "verification/rtdb"
            proof.mkdir(parents=True)
            upstream_proof = release.REPOSITORY / "verification/rtdb"
            resolved = release.proof_logkeeper_selection(release.REPOSITORY)["resolved"]
            declared = release.proof_logkeeper_selection(release.REPOSITORY)["declared"]
            (proof / "lake-manifest.json").write_bytes((upstream_proof / "lake-manifest.json").read_bytes())
            (proof / "lakefile.lean").write_text((upstream_proof / "lakefile.lean").read_text().replace(declared, "1" * 40))
            for path in (LEAVES, RELIANCE, RETAINED, *(f"verification/verus/{area}/area.json" for area in ("pin_charge", "reclaim_kernel_step"))):
                (repository / path).parent.mkdir(parents=True, exist_ok=True)
                (repository / path).write_bytes((release.REPOSITORY / path).read_bytes())
            recorded = release.proof(repository, LOGKEEPER)
            self.assertEqual(recorded["logkeeper"], {"declared": "1" * 40, "resolved": resolved})
            self.assertEqual({entry["revision"] for entry in recorded["assumptions"]}, {LOGKEEPER})
            self.assertEqual({entry["state"] for entry in recorded["assumptions"]}, {"unknown"})
            self.assertEqual(recorded["evidence"]["history"]["state"], "unread")
            self.assertNotIn("commit", recorded["evidence"])
            manifest = sample()
            manifest["proof"] = recorded
            check(manifest)
            with self.assertRaisesRegex(ValueError, "same exact Logkeeper commit"):
                release.proof_logkeeper_ref(repository)

    def test_a_matching_last_revision_cannot_hide_a_conflicting_first_revision(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = Path(directory)
            ledger = repository / release.PERSISTED
            ledger.parent.mkdir(parents=True)
            ledger.write_text('{"revision": "' + REVISION + '", "revision": "' + LOGKEEPER + '"}')
            with self.assertRaisesRegex(ValueError, "duplicate.*revision"):
                release.persisted_logkeeper_ref(repository)

            proof = repository / "verification/rtdb"
            proof.mkdir(parents=True)
            upstream = release.REPOSITORY / "verification/rtdb"
            (proof / "lakefile.lean").write_bytes((upstream / "lakefile.lean").read_bytes())
            manifest = (upstream / "lake-manifest.json").read_text()
            (proof / "lake-manifest.json").write_text(manifest.replace('"rev":', '"rev": "' + REVISION + '", "rev":', 1))
            with self.assertRaisesRegex(ValueError, "duplicate.*rev"):
                release.proof_logkeeper_ref(repository)

    def test_an_inherited_or_duplicated_package_cannot_supply_the_direct_import(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = Path(directory)
            proof = repository / "verification/rtdb"
            proof.mkdir(parents=True)
            upstream = release.REPOSITORY / "verification/rtdb"
            (proof / "lakefile.lean").write_bytes((upstream / "lakefile.lean").read_bytes())
            manifest = json.loads((upstream / "lake-manifest.json").read_bytes())
            keeper = next(package for package in manifest["packages"] if package["name"] == "logkeeper")
            for packages in ([], [dict(keeper, inherited=True)], [keeper, keeper]):
                with self.subTest(packages=packages):
                    (proof / "lake-manifest.json").write_text(json.dumps(dict(manifest, packages=packages)))
                    with self.assertRaisesRegex(ValueError, "proof declaration and manifest"):
                        release.proof_logkeeper_ref(repository)

    def test_the_proof_pin_checks_both_the_declaration_and_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            repository = Path(directory)
            proof = repository / "verification/rtdb"
            proof.mkdir(parents=True)
            upstream_proof = release.REPOSITORY / "verification/rtdb"
            revision = release.proof_logkeeper_ref(release.REPOSITORY)
            (proof / "lake-manifest.json").write_bytes((upstream_proof / "lake-manifest.json").read_bytes())
            (proof / "lakefile.lean").write_text((upstream_proof / "lakefile.lean").read_text().replace(revision, "1" * 40))
            with self.assertRaisesRegex(ValueError, "proof declaration and manifest"):
                release.proof_logkeeper_ref(repository)


if __name__ == "__main__":
    unittest.main()
