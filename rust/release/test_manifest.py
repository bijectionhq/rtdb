import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import manifest as release
from build import locked_logkeeper_revision, selected_logkeeper_revision
from upstream_evidence import CONTRACT, Contract
from manifest import CAPABILITIES_LABEL, LOGKEEPER_LABEL, REVISION_LABEL, canonical, check, manifest_digest

REVISION = "a" * 40
LOGKEEPER = "b" * 40
KEEPER = "7" * 40
CONTRACT_VERSION = 34
CAPABILITIES = {"api": "rtdb.adapter.v1", "features": ["cell.composed-pools", "route.moved"]}


def node_config(**labels):
    base = {REVISION_LABEL: REVISION, LOGKEEPER_LABEL: LOGKEEPER, CAPABILITIES_LABEL: json.dumps(CAPABILITIES)}
    return {"os": "linux", "architecture": "arm64", "config": {"Labels": {**base, **labels}}}


def sample():
    return {
        "schema_version": 5,
        "rtdb": {"revision": REVISION, "version": "0.1.0"},
        "node_image": {"reference": "registry.example/rtdb@sha256:" + "c" * 64, "digest": "sha256:" + "c" * 64,
                       "platform": "linux/arm64", "capabilities": copy.deepcopy(CAPABILITIES)},
        "issuer": {"file": "rtdb-identity-issuer-0.1.0-linux-arm64.zip", "sha256": "d" * 64},
        "modules": {"source": "git::https://github.com/bijectionhq/rtdb.git", "revision": REVISION,
                    "cell": {"path": "aws/terraform/rtdb-cell", "tree": "e" * 40},
                    "pool": {"path": "aws/terraform/rtdb-pool", "tree": "f" * 40}},
        "pool_classes": copy.deepcopy(release.pool_classes(release.REPOSITORY)),
        "logkeeper": {"contract": CONTRACT_VERSION, "accepted": {"minimum": CONTRACT_VERSION, "maximum": CONTRACT_VERSION},
                      "revision": LOGKEEPER,
                      "module": {"source": "git::https://github.com/bijectionhq/logkeeper.git//deploy/terraform/logkeeper-cluster",
                                 "ref": LOGKEEPER, "contract": CONTRACT_VERSION},
                      "keeper_image": {"digest": "sha256:" + "9" * 64, "revision": KEEPER, "contract": CONTRACT_VERSION}},
        "proof": {"logkeeper": {"declared": LOGKEEPER, "resolved": LOGKEEPER, "contract": CONTRACT_VERSION},
                  "assumptions": [assumption("logkeeper-count-admits-one", "count_admits_one"),
                                  assumption("logkeeper-witness-passed", "witness_passed")],
                  "conformance": [{"revision": KEEPER, "contract": CONTRACT_VERSION, "state": "unattested"},
                                  {"revision": LOGKEEPER, "contract": CONTRACT_VERSION, "state": "attested",
                                   "attester": "logkeeper-ci", "sha256": "2" * 64}]},
    }


def assumption(contract, function):
    return {
        "contract": contract, "relied_by": ["verus/reclaim_kernel_step"], "model": "rust/crates/reclaim/src/kernel_step.rs",
        "owner": "https://github.com/bijectionhq/logkeeper.git", "functions": [function],
        "reliance": {"basis": "name-scan", "complete": False,
                     "files": [{"file": "rust/crates/reclaim/src/kernel_step.rs", "functions": [function]}]},
    }


def source(directory, ledger=LOGKEEPER, version=CONTRACT_VERSION, declared=LOGKEEPER, resolved=LOGKEEPER, fleet=LOGKEEPER, **decided):
    """The files of a checkout that select a Logkeeper revision or a contract version."""
    repository = Path(directory)
    upstream = "https://github.com/bijectionhq/logkeeper"
    for path, text in {
        release.PERSISTED: json.dumps({"revision": ledger, "names": {"wire.literal": [f"logkeeper LOG_FORMAT={version}", "logkeeper/fence/v1"]}}),
        CONTRACT: json.dumps({"keepers_behind": 0, "revisions": {}, "attesters": {}, **decided}),
        "verification/rtdb/lakefile.lean": f'require logkeeper from git "{upstream}" @\n  "{declared}" / "verification/lean"\n',
        "verification/rtdb/lake-manifest.json": json.dumps({"packages": [{
            "url": upstream, "type": "git", "subDir": "verification/lean", "rev": resolved, "inputRev": resolved,
            "name": "logkeeper", "inherited": False}]}),
        "aws/terraform/rtdb-cell/keepers.tf": 'module "keepers" {\n  source = "./keeper-fleet"\n}\n',
        "aws/terraform/rtdb-cell/keeper-fleet/UPSTREAM": f"{release.LOGKEEPER_MODULE}?ref={fleet}\n",
    }.items():
        (repository / path).parent.mkdir(parents=True, exist_ok=True)
        (repository / path).write_text(text, encoding="utf-8")
    return repository


def keeper_config(revision):
    return {"linux/arm64": {"os": "linux", "architecture": "arm64", "config": {"Labels": {REVISION_LABEL: revision}}}}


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
            lambda m: m["pool_classes"]["default"]["node"].pop("disk_cache_max_size_bytes"),
            lambda m: m["pool_classes"]["default"].update(sources={}),
            lambda m: m["pool_classes"]["default"].pop("followers"),
            lambda m: m["pool_classes"]["default"]["followers"].pop("target"),
            lambda m: m["pool_classes"]["default"]["followers"].update(min=-1),
            lambda m: m["pool_classes"]["default"]["followers"].update(max=0),
            lambda m: m["pool_classes"]["default"]["followers"].update(count=2),
            lambda m: m.pop("proof"),
            lambda m: m["proof"].pop("logkeeper"),
            lambda m: m["proof"]["logkeeper"].update(resolved="HEAD"),
            lambda m: m["proof"].pop("conformance"),
            lambda m: m["proof"].update(evidence={}),
            lambda m: m["proof"]["conformance"][0].update(state="failed"),
            lambda m: m["proof"]["assumptions"][0].update(unit="verus/budget"),
            lambda m: m["proof"]["assumptions"][0].update(file="law/src/lease.rs"),
            lambda m: m["proof"]["assumptions"][0].update(owner="https://github.com/bijectionhq/rtdb.git"),
            lambda m: m["proof"]["assumptions"][0].pop("functions"),
        ]:
            manifest = sample()
            mutate(manifest)
            with self.assertRaises(ValueError):
                check(manifest)

    def test_the_keepers_and_the_proofs_fit_the_linked_contract(self):
        behind = sample()
        behind["logkeeper"]["accepted"]["minimum"] = CONTRACT_VERSION - 1
        behind["logkeeper"]["keeper_image"]["contract"] = CONTRACT_VERSION - 1
        behind["proof"]["conformance"][0]["contract"] = CONTRACT_VERSION - 1
        for manifest in (sample(), behind):
            check(manifest)
        for mutate in [
            lambda m: m["logkeeper"].update(accepted={"minimum": CONTRACT_VERSION - 2, "maximum": CONTRACT_VERSION}),
            lambda m: m["logkeeper"].update(accepted={"minimum": CONTRACT_VERSION, "maximum": CONTRACT_VERSION + 1}),
            lambda m: m["logkeeper"]["keeper_image"].update(contract=CONTRACT_VERSION - 1),
            lambda m: m["logkeeper"]["module"].update(contract=CONTRACT_VERSION + 1),
            lambda m: m["logkeeper"].update(contract=CONTRACT_VERSION + 1),
            lambda m: m["proof"]["logkeeper"].update(contract=CONTRACT_VERSION - 1),
            lambda m: m["proof"]["logkeeper"].update(resolved="8" * 40),
            lambda m: m["proof"]["conformance"].reverse(),
            lambda m: m["proof"]["conformance"].pop(),
            lambda m: m["proof"]["conformance"][0].update(contract=CONTRACT_VERSION - 1),
            lambda m: m["proof"]["conformance"][0].update(state="attested"),
            lambda m: m["proof"]["conformance"][1].update(state="unattested"),
            lambda m: m["proof"]["conformance"][1].pop("sha256"),
        ]:
            manifest = sample()
            mutate(manifest)
            with self.assertRaises(ValueError):
                check(manifest)

    def test_every_entry_comes_from_one_source_revision(self):
        for mutate in [
            lambda m: m["modules"].update(revision="1" * 40),
            lambda m: m["node_image"].update(digest="sha256:" + "3" * 64),
            lambda m: m["issuer"].update(file="rtdb-identity-issuer-0.2.0-linux-arm64.zip"),
            lambda m: m["node_image"]["capabilities"].update(features=["route.moved", "cell.composed-pools"]),
            lambda m: m["proof"]["assumptions"].reverse(),
            lambda m: m["proof"]["assumptions"].append(dict(m["proof"]["assumptions"][0], functions=["other"])),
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

    def test_the_keeper_image_may_have_another_commit_and_must_have_an_accepted_contract(self):
        image = "sha256:" + "9" * 64
        with tempfile.TemporaryDirectory() as directory:
            for behind, version, accepted in ((0, 34, True), (0, 33, False), (1, 33, True), (1, 32, False), (1, 35, False)):
                with self.subTest(behind=behind, version=version):
                    contract = Contract(source(directory, keepers_behind=behind, revisions={KEEPER: version}), LOGKEEPER)
                    if accepted:
                        self.assertEqual(release.keeper_image(image, keeper_config(KEEPER), contract),
                                         {"digest": image, "revision": KEEPER, "contract": version})
                    else:
                        with self.assertRaisesRegex(ValueError, f"has Logkeeper contract {version}"):
                            release.keeper_image(image, keeper_config(KEEPER), contract)
            contract = Contract(source(directory), LOGKEEPER)
            self.assertEqual(release.keeper_image(image, keeper_config(LOGKEEPER), contract)["contract"], CONTRACT_VERSION)
            with self.assertRaisesRegex(ValueError, "states no contract version"):
                release.keeper_image(image, keeper_config(KEEPER), contract)
            with self.assertRaisesRegex(ValueError, "no full Logkeeper revision"):
                release.keeper_image(image, keeper_config("main"), contract)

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
        cited = {f"limits.{name}" for entry in classes.values() for name in entry["limits"]} | {"node", "worker", "followers", "metrics_agent.port"}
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

    def test_the_checked_in_sources_target_one_logkeeper_contract(self):
        revision = selected_logkeeper_revision(release.REPOSITORY)
        contract = Contract(release.REPOSITORY, revision)
        self.assertEqual(locked_logkeeper_revision(release.REPOSITORY / "bench/Cargo.lock"), revision)
        self.assertEqual(release.persisted_logkeeper_ref(release.REPOSITORY), revision)
        contract.keeper(release.composed_logkeeper_ref(release.REPOSITORY), "the keeper fleet")
        self.assertEqual(release.proof_target(release.REPOSITORY, contract)["contract"], contract.version)

    def test_the_proofs_may_have_another_commit_and_must_have_the_linked_contract(self):
        lean = "8" * 40
        with tempfile.TemporaryDirectory() as directory:
            repository = source(directory, declared=lean, resolved=lean, revisions={lean: CONTRACT_VERSION})
            self.assertEqual(release.proof_target(repository, Contract(repository, LOGKEEPER)),
                             {"declared": lean, "resolved": lean, "contract": CONTRACT_VERSION})
            for declared, resolved in ((lean, lean), (LOGKEEPER, lean), (lean, LOGKEEPER)):
                with self.subTest(declared=declared, resolved=resolved):
                    # The accepted keepers do not widen what the proofs may target.
                    repository = source(directory, declared=declared, resolved=resolved, keepers_behind=1,
                                        revisions={lean: CONTRACT_VERSION - 1})
                    with self.assertRaisesRegex(ValueError, "targets Logkeeper contract 33, and RTDB links contract 34"):
                        release.proof_target(repository, Contract(repository, LOGKEEPER))
            repository = source(directory, resolved=lean)
            with self.assertRaisesRegex(ValueError, "states no contract version"):
                release.proof_target(repository, Contract(repository, LOGKEEPER))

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
                release.proof_logkeeper_selection(repository)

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
                        release.proof_logkeeper_selection(repository)


if __name__ == "__main__":
    unittest.main()
