import json
import subprocess
import tempfile
import unittest
from unittest import mock
from pathlib import Path

import build as release
from build import HERE, capture_driver_inputs, extract_artifacts, immutable_image, jvm_recipe, selected_features, selected_jvm_variant, verify_driver_inputs


class ExtractionCommands:
    def __init__(self, directory, fail_copy=False, fail_volume_remove=False, fail_create_ack=False):
        self.directory = directory
        self.calls = []
        self.container = False
        self.volumes = set()
        self.fail_copy = fail_copy
        self.fail_volume_remove = fail_volume_remove
        self.fail_create_ack = fail_create_ack
        self.name = None
        self.exited = False
        self.executable_count = 0

    def run(self, name, argv, required=True, timeout=None):
        self.calls.append((name, argv))
        output = self.directory / f"command-{len(self.calls)}.json"
        content = ""
        if name == "artifact-container":
            self.name = argv[argv.index("--name") + 1]
            self.executable_count = argv[-1].count(" --build-info")
            self.container = True
            self.volumes.add("anonymous-volume")
            if self.fail_create_ack:
                raise RuntimeError("create acknowledgement lost")
        elif name == "inspect-artifact-container":
            if not self.container:
                raise RuntimeError("container absent")
            content = json.dumps([{"Image": "image", "Config": {"Labels": {"io.rtdb.release": self.name}},
                                  "State": {"Running": False, "Status": "exited" if self.exited else "created", "ExitCode": 0},
                                  "Mounts": [{"Type": "volume", "Name": value} for value in self.volumes]}])
        elif name == "artifact-build-info":
            self.exited = True
            content = (json.dumps({"schema_version": 1}) + "\n") * self.executable_count
        elif name.startswith("extract-"):
            if self.fail_copy:
                raise RuntimeError("copy failed")
            Path(argv[-1]).write_bytes(b"artifact")
        elif name == "remove-artifact-container":
            self.container = False
        elif name.startswith("remove-artifact-volume-"):
            if self.fail_volume_remove:
                raise RuntimeError("volume remove failed")
            self.volumes.remove(argv[-1])
        elif name == "check-artifact-container":
            content = self.name if self.container else ""
        elif name.startswith("check-artifact-volume-"):
            content = "\n".join(sorted(self.volumes))
        else:
            raise AssertionError(name)
        output.write_text(content)
        return {"completed": True, "exit_code": 0}, output


class ReleaseSelectionTests(unittest.TestCase):
    def test_logkeeper_revision_requires_every_package_at_the_same_commit(self):
        names = ("keyhome", "logkeeper-net", "logkeeper-contract", "logkeeper")
        revision = "a" * 40
        url = "git+https://github.com/bijectionhq/logkeeper.git"

        def lock_entry(name, selected=revision, resolved=revision):
            return f'[[package]]\nname = "{name}"\nsource = "{url}?rev={selected}#{resolved}"\n'

        with tempfile.TemporaryDirectory() as directory:
            lockfile = Path(directory) / "Cargo.lock"
            locked = "".join(lock_entry(name) for name in names)
            lockfile.write_text(locked)
            self.assertEqual(release.locked_logkeeper_revision(lockfile), revision)
            for invalid in (
                locked + lock_entry("logkeeper"),
                locked.removesuffix(lock_entry("logkeeper")),
                locked.replace(lock_entry("logkeeper"), lock_entry("logkeeper", revision, "b" * 40)),
                locked.replace(lock_entry("logkeeper-net"), lock_entry("logkeeper-net", "b" * 40, "b" * 40)),
                locked.replace(lock_entry("keyhome"), '[[package]]\nname = "keyhome"\n'),
            ):
                lockfile.write_text(invalid)
                with self.assertRaisesRegex(ValueError, "Cargo.lock"):
                    release.locked_logkeeper_revision(lockfile)

    def test_native_git_fetch_reuses_exact_commits_without_history(self):
        with tempfile.TemporaryDirectory() as directory:
            source, cache = (Path(directory) / name for name in ("source", "cache"))

            def git(path, *args):
                return subprocess.check_output(["git", "-C", path, *args], text=True, stderr=subprocess.PIPE).strip()

            source.mkdir()
            cache.mkdir()
            git(source, "init")
            git(cache, "init", "--bare")
            for message in ("first", "second"):
                git(source, "-c", "user.name=Release fixture", "-c", "user.email=release@example.invalid",
                    "commit", "--allow-empty", "-m", message)
            revision = git(source, "rev-parse", "HEAD")
            subprocess.run([HERE / "build-git/git", "fetch", "--no-tags", "--force",
                            source.as_uri(), f"+{revision}:refs/commit/{revision}"],
                           cwd=cache, check=True, capture_output=True)
            self.assertEqual(git(cache, "rev-parse", f"refs/commit/{revision}"), revision)
            self.assertEqual(git(cache, "rev-list", "--count", revision), "1")

    def test_multi_image_hosted_protocol_matches_compiled_protocol(self):
        labels = {"io.rtdb.hosted-protocol": "231", "io.rtdb.hosted-config-fields": '{"query":{"spillLimitBytes":true}}'}
        image = {"Config": {"Labels": labels}}
        compiled = {"hosted_protocol": 231, "hosted_configuration_fields": {"query": {"spillLimitBytes": True}}}
        release.verify_hosted_protocol(image, compiled)
        for protocol in [None, 227, True]:
            with self.assertRaises(ValueError):
                release.verify_hosted_protocol(image, {**compiled, "hosted_protocol": protocol})
        with self.assertRaises(ValueError):
            release.verify_hosted_protocol({}, compiled)
        for fields in [None, {"query": {}}, "query"]:
            with self.assertRaises(ValueError):
                release.verify_hosted_protocol(image, {**compiled, "hosted_configuration_fields": fields})

    def test_multi_image_attests_its_revisions_declared_capabilities(self):
        declared = {"api": "rtdb.adapter.v1", "features": ["cell.pool-roots", "route.moved"]}
        labels = {"io.rtdb.capabilities": json.dumps(declared, sort_keys=True, separators=(",", ":"))}
        image = {"Config": {"Labels": labels}}
        release.verify_capabilities(image, declared)
        for attestation in [None, "not json", json.dumps({"api": "rtdb.adapter.v1", "features": []})]:
            labels["io.rtdb.capabilities"] = attestation
            with self.assertRaises(ValueError):
                release.verify_capabilities(image, declared)

    def test_declared_capabilities_are_sorted_unique_dotted_features_of_the_adapter_api(self):
        self.assertEqual(release.declared_capabilities(HERE / "capabilities.json")["api"], "rtdb.adapter.v1")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "capabilities.json"
            for wrong in [{"api": "rtdb.data.v1", "features": []}, {"api": "rtdb.adapter.v1", "features": ["b.x", "a.x"]},
                          {"api": "rtdb.adapter.v1", "features": ["a.x", "a.x"]}, {"api": "rtdb.adapter.v1", "features": ["Moved"]},
                          {"api": "rtdb.adapter.v1", "features": ["a.x", {}]}, None,
                          {"api": "rtdb.adapter.v1", "features": [], "extra": 1}]:
                path.write_text(json.dumps(wrong))
                with self.assertRaises(ValueError):
                    release.declared_capabilities(path)

    def test_base_images_require_content_digests(self):
        pinned = "registry.example/runtime:bookworm@sha256:" + "a" * 64
        self.assertEqual(immutable_image(pinned), pinned)
        for value in ["rust:1.94.1-bookworm", "sha256:" + "a" * 64, "runtime@sha256:short", "runtime @sha256:" + "a" * 64]:
            with self.assertRaises(ValueError):
                immutable_image(value)

    def test_matrix_rejects_unadvertised_platform_or_feature_variant(self):
        matrix = json.loads((HERE / "matrix.json").read_bytes())
        for platform in matrix["platforms"]:
            self.assertEqual(selected_features(matrix, "multi", platform), ["rtdb-cli/cloudwatch"])
        for variant, platform in [("local", "linux/amd64"), ("all-backends", "linux/arm64"), ("multi", "linux/mips")]:
            with self.assertRaises(ValueError):
                selected_features(matrix, variant, platform)

    def test_jvm_recipe_replaces_only_the_known_runtime_base(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "Dockerfile"
            original = "ARG BUILDER_IMAGE\nFROM ${BUILDER_IMAGE} AS jlink\nFROM alpine:3.23.7\nCOPY server.jar /server.jar\n"
            path.write_text(original)
            base = "alpine@sha256:" + "b" * 64
            self.assertEqual(jvm_recipe(path, base), original.replace("FROM alpine:3.23.7", "FROM " + base))
            self.assertEqual(path.read_text(), original)
            path.write_text(original.replace("alpine:3.23.7", "alpine:3.24.0"))
            with self.assertRaises(ValueError):
                jvm_recipe(path, base)

    def test_multi_selection_rejects_features_for_other_crates(self):
        matrix = json.loads((HERE / "matrix.json").read_bytes())
        matrix["variants"]["multi"].append("rtdb-server/all-backends")
        with self.assertRaisesRegex(ValueError, "feature selection is invalid"):
            selected_features(matrix, "multi", "linux/amd64")

    def test_multi_packaging_extracts_its_executable_and_compiled_provenance(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            artifacts = extract_artifacts(ExtractionCommands(root), {"Id": "image"}, "rust", root)
            self.assertEqual({value["path"] for value in artifacts}, {
                "artifacts/build.json", "artifacts/rtdb",
                "artifacts/rtdb-build-info.json", "artifacts/tzdb.dat",
            })

    def test_tzdb_override_is_copied_and_bound_independently_of_later_source_changes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            context = root / "context"
            context.mkdir()
            source = root / "selected.dat"
            source.write_bytes(b"original database")
            selected = release.retain_tzdb(context, source)
            source.write_bytes(b"changed database")
            self.assertEqual((context / "release-tzdb.dat").read_bytes(), b"original database")
            self.assertEqual(selected, {"sha256": release.digest(context / "release-tzdb.dat"), "bytes": 17, "selection": "override"})
            source.write_bytes(b"x" * (1024 * 1024 + 1))
            with self.assertRaisesRegex(ValueError, "at most one MiB"):
                release.retain_tzdb(context, source)

    def test_compiled_executable_reports_must_match_selected_tzdb_and_revision(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "tzdb.dat").write_bytes(b"selected database")
            metadata = {"revision": "a" * 40, "version": "0.1.0", "tzdb": {"sha256": release.digest(root / "tzdb.dat"), "bytes": 17}}
            report = {"schema_version": 1, "engine": "rust", "version": "0.1.0", "revision": "a" * 40, "tzdb_version": "2026e", "tzdb_sha256": metadata["tzdb"]["sha256"]}
            (root / "rtdb-build-info.json").write_text(json.dumps(report))
            self.assertEqual(release.verify_native_build_info({"artifacts/" + path.name: path for path in root.iterdir()}, metadata), report)
            for field, value in [("revision", "b" * 40), ("tzdb_sha256", "b" * 64), ("tzdb_version", "")]:
                (root / "rtdb-build-info.json").write_text(json.dumps({**report, field: value}))
                with self.assertRaises(ValueError):
                    release.verify_native_build_info({"artifacts/" + path.name: path for path in root.iterdir()}, metadata)
            (root / "rtdb-build-info.json").write_text(json.dumps(report))
            (root / "tzdb.dat").write_bytes(b"altered database")
            with self.assertRaisesRegex(ValueError, "packaged TZDB bytes"):
                release.verify_native_build_info({"artifacts/" + path.name: path for path in root.iterdir()}, metadata)

    def test_failed_compiled_metadata_probe_still_drains_owned_extraction_resources(self):
        class FailedProbe(ExtractionCommands):
            def run(self, name, argv, required=True, timeout=None):
                if name == "artifact-build-info":
                    raise RuntimeError("probe failed")
                return super().run(name, argv, required, timeout)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commands = FailedProbe(root)
            with self.assertRaisesRegex(RuntimeError, "probe failed"):
                extract_artifacts(commands, {"Id": "image"}, "rust", root)
            self.assertFalse(commands.container)
            self.assertFalse(commands.volumes)

    def test_jvm_variants_match_pinned_shadow_jar_projects_and_actual_backends(self):
        matrix = json.loads((HERE / "matrix.json").read_bytes())
        expected = {"standalone": {"local", "pg-source"},
                    "aws": {"local", "kafka", "kafka-connect", "s3", "pg-source"},
                    "azure": {"local", "kafka", "kafka-connect", "azure", "pg-source"},
                    "google-cloud": {"local", "kafka", "kafka-connect", "gcs", "pg-source"}}
        for variant, capabilities in expected.items():
            selected = selected_jvm_variant(matrix, variant, "linux/amd64")
            self.assertEqual(selected["gradle_task"], f":docker:{variant}:shadowJar")
            self.assertEqual(selected["docker_variant"], variant)
            self.assertEqual(set(selected["capabilities"]), capabilities)
        with self.assertRaises(ValueError):
            selected_jvm_variant(matrix, "all-backends", "linux/amd64")

    def test_driver_input_changes_in_a_separate_checkout_invalidate_packaging(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "matrix.json"
            source.write_text("original")
            state = {"revision": "driver-revision", "dirty": ""}
            def git(repository, *args):
                self.assertEqual(repository, root)
                return state["dirty"] if args[0] == "status" else "tree" if args[-1] == "HEAD^{tree}" else state["revision"]
            with mock.patch.object(release, "git", side_effect=git):
                captured = capture_driver_inputs(root, [source])
                verify_driver_inputs(root, captured)
                source.write_text("changed")
                with self.assertRaisesRegex(ValueError, "input changed"):
                    verify_driver_inputs(root, captured)
                source.write_text("original")
                state["revision"] = "new-driver-revision"
                with self.assertRaisesRegex(ValueError, "checkout changed"):
                    verify_driver_inputs(root, captured)

    def test_extraction_removes_and_verifies_anonymous_volumes_after_the_container(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commands = ExtractionCommands(root)
            artifacts = extract_artifacts(commands, {"Id": "image"}, "jvm", root)
            self.assertEqual([value["path"] for value in artifacts], ["artifacts/xtdb.jar"])
            self.assertFalse(commands.container)
            self.assertFalse(commands.volumes)
            actions = [name for name, _ in commands.calls]
            self.assertLess(actions.index("remove-artifact-container"), actions.index("remove-artifact-volume-0"))
            lifecycle = json.loads((root / "extraction-lifecycle.json").read_bytes())
            self.assertTrue(lifecycle["drained"])
            self.assertEqual(lifecycle["volumes"], ["anonymous-volume"])

    def test_failed_extraction_preserves_primary_and_volume_cleanup_errors(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commands = ExtractionCommands(root, fail_copy=True, fail_volume_remove=True)
            with self.assertRaises(BaseExceptionGroup) as caught:
                extract_artifacts(commands, {"Id": "image"}, "jvm", root)
            self.assertEqual(str(caught.exception.exceptions[0]), "copy failed")
            self.assertTrue(any(str(error) == "volume remove failed" for error in caught.exception.exceptions))
            self.assertFalse(commands.container)
            self.assertTrue(commands.volumes)
            lifecycle = json.loads((root / "extraction-lifecycle.json").read_bytes())
            self.assertFalse(lifecycle["drained"])
            self.assertEqual(lifecycle["primary_error"], "copy failed")
            self.assertTrue(any(name.startswith("check-artifact-volume-") for name, _ in commands.calls))

    def test_lost_create_acknowledgement_still_captures_and_removes_owned_volumes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commands = ExtractionCommands(root, fail_create_ack=True)
            with self.assertRaisesRegex(RuntimeError, "create acknowledgement lost"):
                extract_artifacts(commands, {"Id": "image"}, "jvm", root)
            self.assertFalse(commands.container)
            self.assertFalse(commands.volumes)

    def test_extraction_does_not_remove_a_container_whose_ownership_cannot_be_verified(self):
        class OtherOwner(ExtractionCommands):
            def run(self, name, argv, required=True, timeout=None):
                status, output = super().run(name, argv, required, timeout)
                if name == "inspect-artifact-container":
                    record = json.loads(output.read_bytes())
                    record[0]["Config"]["Labels"]["io.rtdb.release"] = "different-owner"
                    output.write_text(json.dumps(record))
                return status, output
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commands = OtherOwner(root)
            with self.assertRaises(BaseExceptionGroup):
                extract_artifacts(commands, {"Id": "image"}, "jvm", root)
            self.assertTrue(commands.container)
            self.assertTrue(commands.volumes)
            self.assertFalse(any(name.startswith("remove-artifact") for name, _ in commands.calls))



class NativeImageTests(unittest.TestCase):
    def test_multi_build_and_image_follow_the_release_selection(self):
        matrix = json.loads((HERE / "matrix.json").read_bytes())
        features = ",".join(selected_features(matrix, "multi", "linux/amd64"))
        dockerfile = (HERE / "Dockerfile").read_text()
        self.assertIn(f"ARG RTDB_FEATURES={features}\n", dockerfile)
        build = dockerfile.split("FROM build-environment AS multi-build\n", 1)[1]
        self.assertIn('-p rtdb-cli --features "$RTDB_FEATURES"', build)
        runtime = dockerfile.split("FROM runtime-environment AS multi\n", 1)[1]
        self.assertEqual(runtime.count("COPY --from="), 1)
        self.assertIn("COPY --from=multi-build /source/target/release/rtdb /usr/local/bin/rtdb\n", runtime)
        self.assertIn('ENTRYPOINT ["/usr/local/bin/rtdb-entrypoint"]', runtime)


if __name__ == "__main__":
    unittest.main()
