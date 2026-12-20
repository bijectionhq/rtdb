import copy
import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import manifest as release
from build import locked_logkeeper_revision, selected_logkeeper_revision
from manifest import CAPABILITIES_LABEL, LOGKEEPER_LABEL, REVISION_LABEL, canonical, check, manifest_digest

REVISION = "a" * 40
LOGKEEPER = "b" * 40
CAPABILITIES = {"api": "rtdb.adapter.v1", "features": ["cell.pool-roots", "route.moved"]}


def node_config(**labels):
    base = {REVISION_LABEL: REVISION, LOGKEEPER_LABEL: LOGKEEPER, CAPABILITIES_LABEL: json.dumps(CAPABILITIES)}
    return {"os": "linux", "architecture": "arm64", "config": {"Labels": {**base, **labels}}}


def sample():
    return {
        "schema_version": 1,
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
    }


class ManifestTest(unittest.TestCase):
    def test_the_manifest_address_hashes_the_exact_published_file(self):
        manifest = sample()
        quota = 2**53 + 1
        manifest["pool_classes"]["cell"]["limits"]["quota_bytes"] = quota
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "out"
            address = release.write_manifest(output, manifest)
            payload = (output / f"rtdb-release-manifest-{address.removeprefix('sha256:')}.json").read_bytes()
            self.assertEqual(payload, canonical(manifest))
            self.assertEqual(address, "sha256:" + hashlib.sha256(payload).hexdigest())
            self.assertEqual(json.loads(payload)["pool_classes"]["cell"]["limits"]["quota_bytes"], quota)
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
            lambda m: m["pool_classes"].pop("installation"),
            lambda m: m["pool_classes"]["cell"]["limits"].pop("quota_bytes"),
            lambda m: m["pool_classes"]["cell"]["limits"].update(max_record_bytes=0),
            lambda m: m["pool_classes"]["cell"]["node"].update(memory="4096"),
            lambda m: m["pool_classes"]["cell"].update(sources={}),
            lambda m: m["pool_classes"]["cell"].pop("followers"),
            lambda m: m["pool_classes"]["installation"]["followers"].pop("target"),
            lambda m: m["pool_classes"]["installation"]["followers"].update(min=-1),
            lambda m: m["pool_classes"]["installation"]["followers"].update(max=0),
            lambda m: m["pool_classes"]["installation"]["followers"].update(count=2),
        ]:
            manifest = sample()
            mutate(manifest)
            with self.assertRaises(ValueError):
                check(manifest)

    def test_every_entry_comes_from_one_source_revision(self):
        for mutate in [
            lambda m: m["modules"].update(revision="1" * 40),
            lambda m: m["logkeeper"]["module"].update(ref="2" * 40),
            lambda m: m["node_image"].update(digest="sha256:" + "3" * 64),
            lambda m: m["issuer"].update(file="rtdb-identity-issuer-0.2.0-linux-arm64.zip"),
            lambda m: m["node_image"]["capabilities"].update(features=["route.moved", "cell.pool-roots"]),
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

    def test_every_pool_class_is_published_from_the_pool_modules_one_file_with_a_source_for_each_number(self):
        published = json.loads((release.REPOSITORY / release.MODULES["pool"] / release.POOL_CLASSES).read_text())
        classes = release.pool_classes(release.REPOSITORY)
        self.assertEqual(classes, published["classes"])
        self.assertEqual(sorted(classes), ["cell", "installation"])
        cited = {f"limits.{name}" for entry in classes.values() for name in entry["limits"]} | {"node", "worker", "followers", "classes"}
        self.assertEqual(cited, set(published["sources"]))
        manifest = sample()
        manifest["pool_classes"]["installation"]["worker"].update(min=9, max=8)
        with self.assertRaises(ValueError):
            check(manifest)
        manifest = sample()
        manifest["pool_classes"]["cell"]["followers"].update(min=13, max=12)
        with self.assertRaises(ValueError):
            check(manifest)
        manifest = sample()
        manifest["pool_classes"]["installation"]["followers"].update(min=0)
        check(manifest)
        self.assertEqual({entry["followers"]["min"] for entry in classes.values()}, {0})

    def test_the_cell_module_observer_and_proofs_share_the_product_logkeeper_revision(self):
        revision = selected_logkeeper_revision(release.REPOSITORY)
        self.assertEqual(release.composed_logkeeper_ref(release.REPOSITORY), revision)
        self.assertEqual(locked_logkeeper_revision(release.REPOSITORY / "bench/Cargo.lock"), revision)
        self.assertEqual(release.proof_logkeeper_ref(release.REPOSITORY), revision)
        self.assertEqual(release.persisted_logkeeper_ref(release.REPOSITORY), revision)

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
