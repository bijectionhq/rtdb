import json
import re
import subprocess
import tempfile
import unittest
from unittest import mock
from pathlib import Path

import build as release
from build import HERE, capture_driver_inputs, extract_artifacts, immutable_image, selected_features, verify_driver_inputs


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
        names = ("logkeeper-net", "logkeeper-contract", "logkeeper")
        revision = "a" * 40

        def lock_entry(name, selected=revision, resolved=revision):
            url = "git+" + release.package_repository(name)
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
                locked + '[[package]]\nname = "keyhome"\n',
            ):
                lockfile.write_text(invalid)
                with self.assertRaisesRegex(ValueError, "Cargo.lock"):
                    release.locked_logkeeper_revision(lockfile)
            other = lambda name, selected: lock_entry(name, selected, selected)
            lockfile.write_text(locked + other("dst-engine", "b" * 40) + other("fault-sites", "b" * 40))
            self.assertEqual(release.locked_logkeeper_revision(lockfile), revision)
            for simulation in (
                other("dst-engine", "b" * 40) + other("fault-sites", "c" * 40),
                other("dst-engine", "b" * 40) * 2,
                lock_entry("dst-engine", "b" * 40, "c" * 40),
            ):
                lockfile.write_text(locked + simulation)
                with self.assertRaisesRegex(ValueError, "Cargo.lock"):
                    release.locked_logkeeper_revision(lockfile)

    def test_product_label_requires_the_declared_packages_in_the_same_snapshot(self):
        revision = "a" * 40
        git = "https://github.com/bijectionhq/logkeeper.git"
        packages = ("logkeeper", "logkeeper-contract", "keyhome")
        declarations = [
            f'{name} = {{ git = "{release.package_repository(name)}", rev = "{revision}" }}\n' for name in packages
        ]
        locked = [
            f'[[package]]\nname = "{name}"\nsource = "git+{release.package_repository(name)}?rev={revision}#{revision}"\n'
            for name in packages
        ]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest = root / "Cargo.toml"
            lock = root / "Cargo.lock"
            header = "[workspace.dependencies]\n"
            source = header + "".join(declarations)
            manifest.write_text(source)
            lock.write_text("".join(reversed(locked)))
            self.assertEqual(release.selected_logkeeper_revision(root), revision)
            for invalid in (
                header,
                source.replace(declarations[0], ""),
                source.replace(git, "https://example.invalid/other.git", 1),
                source.replace(revision, "b" * 40, 1),
                source.replace(revision, "b" * 40),
                source.replace(declarations[2], 'keyhome = "1"\n'),
            ):
                manifest.write_text(invalid)
                with self.assertRaises(ValueError):
                    release.selected_logkeeper_revision(root)
            engine = f'dst-engine = {{ git = "{release.DATUM_GIT}", rev = "{revision}" }}\n'
            manifest.write_text(source + engine + engine.replace("dst-engine", "fault-sites"))
            lock.write_text("".join(locked) + "".join(locked[2].replace("keyhome", name) for name in ("dst-engine", "fault-sites")))
            self.assertEqual(release.selected_logkeeper_revision(root), revision)
            manifest.write_text(source + engine + engine.replace("dst-engine", "fault-sites").replace(revision, "c" * 40))
            with self.assertRaisesRegex(ValueError, "fault-sites"):
                release.selected_logkeeper_revision(root)
            manifest.write_text(source)
            lock.write_text("".join(locked[:2]))
            with self.assertRaisesRegex(ValueError, "keyhome"):
                release.selected_logkeeper_revision(root)

    def test_datum_pin_is_independent_and_must_match_every_declared_lock_entry(self):
        revision = "a" * 40
        pins = {"logkeeper": revision, "logkeeper-contract": revision,
                "bijection-effects": "b" * 40, "bijection-sim-wire": "b" * 40}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "Cargo.toml").write_text("[workspace.dependencies]\n" + "".join(
                f'{name} = {{ git = "{release.package_repository(name)}", rev = "{pin}" }}\n' for name, pin in pins.items()
            ))
            lock = root / "Cargo.lock"
            entries = {name: f'[[package]]\nname = "{name}"\nsource = "git+{release.package_repository(name)}?rev={pin}#{pin}"\n'
                       for name, pin in pins.items()}
            locked = "".join(entries.values())
            lock.write_text(locked)
            self.assertEqual(release.selected_logkeeper_revision(root), revision)
            for name in ("bijection-effects", "bijection-sim-wire"):
                for invalid in (locked.replace(entries[name], entries[name].replace(pins[name], revision)), locked.replace(entries[name], ""), locked + entries[name]):
                    lock.write_text(invalid)
                    with self.assertRaisesRegex(ValueError, name):
                        release.selected_logkeeper_revision(root)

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

    def test_multi_image_attests_its_revision_capabilities_and_configuration_fields(self):
        capabilities = {"api": "rtdb.adapter.v1", "features": ["cell.composed-pools", "route.moved"]}
        hosted_fields = {"query": {"spillLimitBytes": True}}
        labels = {"io.rtdb.capabilities": json.dumps(capabilities), "io.rtdb.hosted-config-fields": json.dumps(hosted_fields)}
        release.verify_source_labels({"Config": {"Labels": labels}}, capabilities, hosted_fields)
        for label in labels:
            for attestation in (None, "not json", "{}"):
                with self.subTest(label=label, attestation=attestation):
                    changed = {**labels, label: attestation}
                    with self.assertRaisesRegex(ValueError, label):
                        release.verify_source_labels({"Config": {"Labels": changed}}, capabilities, hosted_fields)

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
        for value in ["rust:1.100.0-bookworm", "sha256:" + "a" * 64, "runtime@sha256:short", "runtime @sha256:" + "a" * 64]:
            with self.assertRaises(ValueError):
                immutable_image(value)

    def test_matrix_rejects_an_unadvertised_platform(self):
        matrix = json.loads((HERE / "matrix.json").read_bytes())
        for platform in matrix["platforms"]:
            self.assertEqual(selected_features(matrix, platform), ["rtdb-cli/cloudwatch"])
        with self.assertRaises(ValueError):
            selected_features(matrix, "linux/mips")

    def test_multi_selection_rejects_features_for_other_crates(self):
        matrix = json.loads((HERE / "matrix.json").read_bytes())
        matrix["features"].append("rtdb-host/cloudwatch")
        with self.assertRaisesRegex(ValueError, "feature selection is invalid"):
            selected_features(matrix, "linux/amd64")

    def test_multi_packaging_extracts_its_executable_and_compiled_provenance(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            artifacts = extract_artifacts(ExtractionCommands(root), {"Id": "image"}, root)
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
            metadata = {"revision": "a" * 40, "logkeeper_revision": "c" * 40, "version": "0.1.0", "tzdb": {"sha256": release.digest(root / "tzdb.dat"), "bytes": 17}}
            report = {"schema_version": 1, "engine": "rust", "version": "0.1.0", "revision": "a" * 40, "logkeeper_revision": "c" * 40, "tzdb_version": "2026e", "tzdb_sha256": metadata["tzdb"]["sha256"]}
            (root / "rtdb-build-info.json").write_text(json.dumps(report))
            self.assertEqual(release.verify_native_build_info({"artifacts/" + path.name: path for path in root.iterdir()}, metadata), report)
            for field, value in [("revision", "b" * 40), ("logkeeper_revision", "b" * 40), ("logkeeper_revision", None), ("tzdb_sha256", "b" * 64), ("tzdb_version", "")]:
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
                extract_artifacts(commands, {"Id": "image"}, root)
            self.assertFalse(commands.container)
            self.assertFalse(commands.volumes)

    def test_driver_input_changes_invalidate_packaging(self):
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
            artifacts = extract_artifacts(commands, {"Id": "image"}, root)
            self.assertIn("artifacts/rtdb", {value["path"] for value in artifacts})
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
                extract_artifacts(commands, {"Id": "image"}, root)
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
                extract_artifacts(commands, {"Id": "image"}, root)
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
                extract_artifacts(commands, {"Id": "image"}, root)
            self.assertTrue(commands.container)
            self.assertTrue(commands.volumes)
            self.assertFalse(any(name.startswith("remove-artifact") for name, _ in commands.calls))



class ToolchainTests(unittest.TestCase):
    def test_one_rust_version_builds_the_image_the_tests_and_a_local_checkout(self):
        versions = {}
        for path, pattern in {
            "rust-toolchain.toml": r'(?m)^channel = "([0-9.]+)"$',
            "Cargo.toml": r'(?m)^rust-version = "([0-9.]+)"$',
            "bench/filesystem-observer/Cargo.toml": r'(?m)^rust-version = "([0-9.]+)"$',
            "rust/release/Dockerfile": r'rustc --version \| cut -d \' \' -f 2\)" = ([0-9.]+)',
            "rust/release/README.adoc": r"official Rust ([0-9.]+) Bookworm image",
            "rust/README.adoc": r"Install Rust ([0-9.]+) or later",
        }.items():
            found = re.findall(pattern, (release.REPOSITORY / path).read_text())
            self.assertEqual(len(found), 1, path)
            versions[path] = found[0]
        for path in sorted((release.REPOSITORY / ".github/workflows").glob("*.yml")):
            for version in re.findall(r"(?:toolchain install |cargo \+|RUSTUP_TOOLCHAIN: ')([0-9.]+)", path.read_text()):
                versions[f"{path.name} {len(versions)}"] = version
        self.assertEqual(len(set(versions.values())), 1, versions)

    def test_the_text_analyzers_ask_no_table_of_the_standard_library(self):
        crate = release.REPOSITORY / "rust/crates/text/src"
        asks = re.compile(r"[.:](?:to_lowercase|to_uppercase|is_alphanumeric|is_alphabetic|is_numeric|is_lowercase|is_uppercase)\b")
        for path in sorted(crate.rglob("*.rs")):
            for line in path.read_text().splitlines():
                self.assertNotRegex(line.replace("letters::", ""), asks, path)


class NativeImageTests(unittest.TestCase):
    def test_release_source_covers_the_cargo_context_and_rust_protos(self):
        for path in release.RUST_SOURCE:
            self.assertTrue((release.REPOSITORY / path).exists(), path)
        self.assertIn(".cargo", release.RUST_SOURCE)
        self.assertIn("rust", release.RUST_SOURCE)
        self.assertTrue((release.REPOSITORY / "rust/proto/rtdb.v1.proto").is_file())
        self.assertIn("COPY .cargo/ ./.cargo/\n", (HERE / "Dockerfile").read_text())

    def test_multi_build_and_image_follow_the_release_selection(self):
        matrix = json.loads((HERE / "matrix.json").read_bytes())
        self.assertEqual(selected_features(matrix, "linux/amd64"), ["rtdb-cli/cloudwatch"])
        dockerfile = (HERE / "Dockerfile").read_text()
        self.assertIn("ARG RTDB_FEATURES\n", dockerfile)
        build = dockerfile.split("FROM build-environment AS multi-build\n", 1)[1]
        self.assertIn('-p rtdb-cli --features "$RTDB_FEATURES"', build)
        runtime = dockerfile.split("FROM runtime-environment AS multi\n", 1)[1]
        self.assertEqual(runtime.count("COPY --from="), 3)
        self.assertRegex(dockerfile, r"(?m)^FROM docker\.io/prom/prometheus:v3\.[0-9.]+@sha256:[0-9a-f]{64} AS metrics-agent$")
        self.assertIn("COPY --from=metrics-agent /bin/prometheus /usr/local/bin/rtdb-metrics-agent\n", runtime)
        self.assertIn("COPY --from=multi-build /source/target/release/rtdb /usr/local/bin/rtdb\n", runtime)
        self.assertIn('ENTRYPOINT ["/usr/local/bin/rtdb-entrypoint"]', runtime)


if __name__ == "__main__":
    unittest.main()
