import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import manifest as release
from build import LOGKEEPER_GIT, locked_logkeeper_revision, selected_logkeeper_revision
from evidence import CLIENT_CONTRACT, FOREIGN_CONTRACTS, check_logkeeper_exports
from upstream_evidence import CONTRACT, LEAVES, RELIANCE, Contract, linked_contract_ref
from release_support import git
from manifest import CAPABILITIES_LABEL, LOGKEEPER_LABEL, REVISION_LABEL, canonical, check, manifest_digest

REVISION = "a" * 40
LOGKEEPER = "b" * 40
CONTRACT_VERSION = 34
CAPABILITIES = {"api": "rtdb.adapter.v1", "features": ["cell.composed-pools", "route.moved"]}


def node_config(**labels):
    base = {REVISION_LABEL: REVISION, LOGKEEPER_LABEL: LOGKEEPER, CAPABILITIES_LABEL: json.dumps(CAPABILITIES)}
    return {"os": "linux", "architecture": "arm64", "config": {"Labels": {**base, **labels}}}


def sample():
    return {
        "schema_version": 6,
        "rtdb": {"revision": REVISION, "version": "0.1.0"},
        "node_image": {"reference": "registry.example/rtdb@sha256:" + "c" * 64, "digest": "sha256:" + "c" * 64,
                       "platform": "linux/arm64", "capabilities": copy.deepcopy(CAPABILITIES)},
        "issuer": {"file": "rtdb-identity-issuer-0.1.0-linux-arm64.zip", "sha256": "d" * 64},
        "modules": {"source": "git::https://github.com/bijectionhq/rtdb.git", "revision": REVISION,
                    "cell": {"path": "aws/terraform/rtdb-cell", "tree": "e" * 40},
                    "pool": {"path": "aws/terraform/rtdb-pool", "tree": "f" * 40}},
        "pool_classes": copy.deepcopy(release.pool_classes(release.REPOSITORY)),
        "logkeeper": {"repository": LOGKEEPER_GIT, "contract_version": CONTRACT_VERSION, "revision": LOGKEEPER},
    }


def commit(root, files):
    root.mkdir(exist_ok=True)
    if not (root / ".git").exists():
        git(root, "init", "-q")
    for name, content in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    git(root, "add", ".")
    git(root, "-c", "commit.gpgSign=false", "-c", "user.name=Release", "-c", "user.email=release@example.org", "commit", "-qm", "contracts")
    return git(root, "rev-parse", "HEAD")


def export():
    return {"schema": "logkeeper/foreign-contracts/v1", "owner": "logkeeper", "language": "Verus",
            "contracts": {name: {"crate": "example", "signature": "fn observed() -> bool", "ensures": "out"}
                          for name in ("selected", "leaf")}}


def source(directory, declared=LOGKEEPER, resolved=LOGKEEPER, **decided):
    """The files of a checkout that select a Logkeeper revision or a contract version."""
    repository = Path(directory)
    upstream = "https://github.com/bijectionhq/logkeeper"
    for path, text in {
        CONTRACT: json.dumps({"linked": {"revision": LOGKEEPER, "version": CONTRACT_VERSION}, "keepers_behind": 0, "revisions": {},
                              "attesters": {}, **decided}),
        "verification/rtdb/lakefile.lean": f'require logkeeper from git "{upstream}" @\n  "{declared}" / "verification/lean"\n',
        "verification/rtdb/lake-manifest.json": json.dumps({"packages": [{
            "url": upstream, "type": "git", "subDir": "verification/lean", "rev": resolved, "inputRev": resolved,
            "name": "logkeeper", "inherited": False}]}),
    }.items():
        (repository / path).parent.mkdir(parents=True, exist_ok=True)
        (repository / path).write_text(text, encoding="utf-8")
    return repository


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
            lambda m: m.pop("logkeeper"),
            lambda m: m["logkeeper"].pop("repository"),
            lambda m: m["logkeeper"].pop("revision"),
            lambda m: m["logkeeper"].pop("contract_version"),
            lambda m: m["logkeeper"].update(repository="https://example.org/repo.git"),
            lambda m: m["logkeeper"].update(revision="HEAD"),
            lambda m: m["logkeeper"].update(contract_version=True),
            lambda m: m["logkeeper"].update(contract_version=0),
            lambda m: m["logkeeper"].update(module={}),
            lambda m: m["logkeeper"].update(keeper_image={"digest": "sha256:" + "9" * 64}),
            lambda m: m["logkeeper"].update(accepted={}),
            lambda m: m["logkeeper"].update(functions=[]),
            lambda m: m.update(proof={}),
            lambda m: m.update(schema_version=5),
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

    def test_assembly_uses_only_the_pinned_public_contracts(self):
        with tempfile.TemporaryDirectory() as directory:
            objects = Path(directory) / "logkeeper"
            pin = commit(objects, {FOREIGN_CONTRACTS: json.dumps(export()), CLIENT_CONTRACT: "logkeeper::LogBackend"})
            (objects / FOREIGN_CONTRACTS).write_text("{}")
            (objects / CLIENT_CONTRACT).write_text("")
            root = Path(directory) / "rtdb"
            packages = ("logkeeper", "logkeeper-contract")
            revision = commit(root, {
                "Cargo.toml": "[workspace.dependencies]\n" + "".join(
                    f'{name} = {{ git = "{LOGKEEPER_GIT}", rev = "{pin}" }}\n' for name in packages),
                "Cargo.lock": "".join(
                    f'[[package]]\nname = "{name}"\nsource = "git+{LOGKEEPER_GIT}?rev={pin}#{pin}"\n' for name in packages),
                CONTRACT: json.dumps({"linked": {"revision": pin, "version": CONTRACT_VERSION},
                                      "keepers_behind": 0, "revisions": {}, "attesters": {}}),
                "rust/release/capabilities.json": json.dumps(CAPABILITIES),
                "aws/terraform/rtdb-cell/main.tf": "",
                "aws/terraform/rtdb-pool/pool-classes.json": json.dumps({
                    "schema_version": 3, "classes": sample()["pool_classes"]}),
                LEAVES: json.dumps({"leaf": {}}),
                "verification/rtdb/dependencies/demo/area.json": json.dumps({
                    "contract_dependencies": {FOREIGN_CONTRACTS: ["selected"]}}),
            })
            issuer = Path(directory) / sample()["issuer"]["file"]
            issuer.write_bytes(b"issuer")
            config = node_config(**{REVISION_LABEL: revision, LOGKEEPER_LABEL: pin})
            result = release.assemble(root, "0.1.0", sample()["node_image"]["reference"], config, issuer, objects)
            check(result)
            self.assertEqual(result["logkeeper"], {
                "repository": LOGKEEPER_GIT, "contract_version": CONTRACT_VERSION, "revision": pin})
            self.assertNotIn("proof", result)
            commit(root, {CONTRACT: (root / CONTRACT).read_text().replace(pin, LOGKEEPER)})
            with self.assertRaisesRegex(ValueError, "linked revision"):
                release.assemble(root, "0.1.0", sample()["node_image"]["reference"], config, issuer, objects)

    def test_public_contracts_reject_wrong_exports_and_missing_selections(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            objects = root / "logkeeper"
            commit(root, {LEAVES: json.dumps({"leaf": {}}),
                          "verification/rtdb/dependencies/demo/area.json": json.dumps({
                              "contract_dependencies": {FOREIGN_CONTRACTS: ["selected"]}})})
            missing = commit(objects, {CLIENT_CONTRACT: "logkeeper::LogBackend"})
            with self.assertRaisesRegex(ValueError, "missing Logkeeper contract input"):
                check_logkeeper_exports(root, objects, missing)
            for mutate in (
                lambda e: e.update(schema="unknown"),
                lambda e: e.update(owner="other"),
                lambda e: e.update(language="other"),
                lambda e: e["contracts"].pop("selected"),
                lambda e: e["contracts"].pop("leaf"),
                lambda e: e["contracts"]["selected"].pop("signature"),
                lambda e: e["contracts"]["selected"].update(ensures=""),
            ):
                document = export()
                mutate(document)
                pin = commit(objects, {FOREIGN_CONTRACTS: json.dumps(document), CLIENT_CONTRACT: "logkeeper::LogBackend"})
                with self.assertRaises(ValueError):
                    check_logkeeper_exports(root, objects, pin)
            pin = commit(objects, {FOREIGN_CONTRACTS: json.dumps(export()), CLIENT_CONTRACT: "logkeeper::LogBackendImpl"})
            with self.assertRaisesRegex(ValueError, "LogBackend"):
                check_logkeeper_exports(root, objects, pin)

    def test_no_shipped_function_claims(self):
        self.assertEqual(json.loads((release.REPOSITORY / RELIANCE).read_bytes()), {})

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
        self.assertEqual(locked_logkeeper_revision(release.REPOSITORY / "bench/Cargo.lock", {"logkeeper-law"}), revision)
        self.assertEqual(linked_contract_ref(release.REPOSITORY), revision)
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
            contract = repository / CONTRACT
            contract.parent.mkdir(parents=True)
            contract.write_text('{"linked": {"revision": "' + REVISION + '", "revision": "' + LOGKEEPER + '", "version": 34}}')
            with self.assertRaisesRegex(ValueError, "duplicate.*revision"):
                linked_contract_ref(repository)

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
