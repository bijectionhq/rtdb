"""Fixture tests for the production feature guard."""

from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import production_features
from meta_from_manifests import metadata


def dep(name, features=(), optional=False, kind=None, default=True):
    return {"name": name, "rename": None, "kind": kind, "optional": optional, "target": None,
            "features": list(features), "uses_default_features": default}


def meta(**packages):
    listed = [{"id": name, "name": name, "dependencies": deps, "features": features}
              for name, (deps, features) in packages.items()]
    return {"workspace_members": [package["id"] for package in listed], "packages": listed}


def clean(**extra):
    return dict(
        {"rtdb-cli": ([dep("rtdb-host")], {"cloudwatch": ["rtdb-host/cloudwatch"]}),
         "rtdb-ffi": ([dep("rtdb-embedded")], {}),
         "rtdb-ffi-sql": ([dep("rtdb-embedded")], {}),
         "rtdb-ffi-ephemeral": ([dep("rtdb-engine-memory")], {}),
         "rtdb-engine-memory": ([dep("rtdb-log"), dep("rtdb-local-log")], {"sim": ["rtdb-local-log/sim"]}),
         "rtdb-embedded": ([dep("rtdb-local-log")], {"sim": ["rtdb-local-log/sim"], "test-support": []}),
         "rtdb-local-log": ([dep("logkeeper"), dep("logkeeper-local")], {"sim": ["logkeeper-local/sim"]}),
         "rtdb-identity-issuer": ([dep("rtdb-identity")], {}),
         "rtdb-host": ([dep("rtdb-log")], {"cloudwatch": [], "memory": ["rtdb-log/test-support"], "sim": ["memory"]}),
         "rtdb-log": ([dep("logkeeper"), dep("logkeeper-testkit", optional=True)], {"test-support": ["dep:logkeeper-testkit"]})},
        **extra)


class ProductionFeatures(unittest.TestCase):
    def test_the_split_media_features_pass(self):
        self.assertEqual(production_features.problems(meta(**clean())), [])

    def test_history_forwards_verus_to_schema_only_with_replication(self):
        packages = production_features.workspace_packages(metadata(production_features.REPO))
        history = "rtdb-history"
        for features in ((), ("verus",), ("replication",), ("replication", "verus")):
            with self.subTest(features=features):
                links = production_features.closure(packages, history, root_features=features)
                for dep in ("rtdb-schema", "bincode"):
                    self.assertEqual((history, dep) in links.active, "replication" in features)
                self.assertEqual(("rtdb-schema", "verus") in links.requests, set(features) == {"replication", "verus"})

    def test_log_cannot_enable_replication_through_frame_evidence(self):
        packages = clean()
        packages["rtdb-log"][0].append(dep("rtdb-frame-evidence"))
        packages["rtdb-frame-evidence"] = ([dep("rtdb-history", ["replication"])], {})
        packages["rtdb-history"] = ([dep("rtdb-schema", optional=True)], {"replication": ["dep:rtdb-schema"]})
        self.assertCountEqual(production_features.problems(meta(**packages)), [
            "rtdb-frame-evidence links rtdb-schema by default",
            "rtdb-log links rtdb-schema by default",
        ])

    def test_operator_client_keeps_the_serving_stack_out_of_every_feature_set(self):
        packages = production_features.workspace_packages(metadata(production_features.REPO))
        excluded = {
            "rtdb-cell", "rtdb-database", "rtdb-query", "rtdb-writer", "rtdb-fold-persisted",
            "rtdb-eval", "rtdb-sql", "rtdb-unit-store", "parquet", "regex", "zstd",
        }
        for features in ((), None):
            with self.subTest(root_features=features):
                links = production_features.closure(packages, "rtdb-operator-client", root_features=features)
                self.assertFalse(links.reached & excluded)

    def test_directory_reads_share_section_operators_without_the_persisted_executor(self):
        packages = production_features.workspace_packages(metadata(production_features.REPO))
        persisted = {"rtdb-catalog", "rtdb-fold-persisted", "rtdb-query-scan", "rtdb-unit-store"}
        relational = {"rtdb-eval", "rtdb-lang", "rtdb-plan", "regex"}
        operator_inputs = {"async-lock", "num-bigint", "num-rational", "num-traits", "rtdb-arrow-ipc", "rtdb-scratch", "serde_json"}
        for features in ((), ("verus",)):
            sections = production_features.closure(packages, "rtdb-query", root_features=features)
            self.assertFalse(any(("rtdb-query", dep) in sections.active for dep in operator_inputs))
            self.assertFalse(sections.reached & (persisted | relational | {"parquet", "keyhome"}))
        for features in (("persisted",), ("test-support",)):
            executor = production_features.closure(packages, "rtdb-query", root_features=features)
            self.assertTrue(all(("rtdb-query", dep) in executor.active for dep in operator_inputs))
            self.assertTrue(persisted | relational <= executor.reached)
        for root in ("rtdb-embedded", "rtdb-ffi", "rtdb-ffi-sql"):
            with self.subTest(root=root):
                links = production_features.closure(packages, root)
                self.assertFalse(links.reached & relational)
                self.assertIn(("rtdb-query", "rtdb-typed-plan"), links.active)
                self.assertIn(("rtdb-query", "rtdb-storage-encoding"), links.active)
                self.assertIn(("rtdb-embedded", "rtdb-tx"), links.active)
                self.assertNotIn(("rtdb-query", "persisted"), links.requests)
                self.assertFalse(links.reached & {"rtdb-query-scan", "rtdb-writer", "parquet", "keyhome"})
        hosted = production_features.closure(packages, "rtdb-engine", root_features=())
        self.assertIn(("rtdb-query", "persisted"), hosted.requests)
        self.assertTrue(persisted | {"parquet", "keyhome"} <= hosted.reached)

    def test_witness_verdicts_and_writer_predicates_are_test_dependencies(self):
        packages = production_features.workspace_packages(metadata(production_features.REPO))
        for root, target in (("rtdb-embedded", "rtdb-tx-contract"), ("rtdb-writer", "rtdb-read")):
            links = production_features.closure(packages, root, root_features=())
            self.assertNotIn((root, target), links.active)
            self.assertTrue(any(dep["kind"] == "dev" and dep["name"] == target for dep in packages[root]["dependencies"]))
        support = production_features.closure(packages, "rtdb-embedded", root_features=("test-support",))
        self.assertIn(("rtdb-embedded", "rtdb-tx-contract"), support.active)

    def test_embedded_reference_and_adapter_dispatch_request_only_their_own_features(self):
        packages = production_features.workspace_packages(metadata(production_features.REPO))
        embedded = packages["rtdb-embedded"]
        history = {dep["kind"]: dep["features"] for dep in embedded["dependencies"] if dep["name"] == "rtdb-history"}
        self.assertNotIn("replication", history[None])
        self.assertIn("replication", history["dev"])
        self.assertIn("rtdb-history/replication", embedded["features"]["test-support"])
        wire = next(dep for dep in packages["rtdb-adapter-server"]["dependencies"] if dep["name"] == "rtdb-wire")
        self.assertNotIn("grpc", wire["features"])

    def test_catalog_successor_readers_opt_into_the_publication_key_home(self):
        packages = production_features.workspace_packages(metadata(production_features.REPO))
        fold = "rtdb-fold-persisted"
        for root in (fold, "rtdb-embedded", "rtdb-ffi", "rtdb-ffi-sql"):
            with self.subTest(root=root):
                links = production_features.closure(packages, root, root_features=())
                self.assertIn(fold, links.reached)
                self.assertNotIn("keyhome", links.reached)
        for root in ("rtdb-host", "rtdb-erasure"):
            with self.subTest(root=root):
                links = production_features.closure(packages, root, root_features=())
                self.assertIn((fold, "key-home"), links.requests)
                self.assertIn("keyhome", links.reached)

    def test_directory_roots_reject_transitive_publication_and_snapshot_dependencies(self):
        packages = clean()
        packages["rtdb-embedded"][0].append(dep("rtdb-keys", ["key-home"]))
        packages["rtdb-keys"] = ([dep("keyhome", optional=True)], {"key-home": ["dep:keyhome"]})
        packages["rtdb-embedded"][0].append(dep("rtdb-fold-persisted", ["parquet"]))
        packages["rtdb-fold-persisted"] = ([dep("parquet", optional=True)], {"parquet": ["dep:parquet"]})
        self.assertCountEqual(production_features.problems(meta(**packages)), [
            f"{root} links {package} by default"
            for root in ("rtdb-embedded", "rtdb-ffi", "rtdb-ffi-sql")
            for package in ("keyhome", "parquet")
        ])

    def test_embedded_storage_compression_does_not_enable_arrow_compression(self):
        packages = clean()
        packages["rtdb-embedded"][0].extend([dep("zstd"), dep("rtdb-ipc")])
        packages["rtdb-ipc"] = ([dep("rtdb-arrow-ipc")], {})
        self.assertEqual(production_features.problems(meta(**packages)), [])
        packages["rtdb-ipc"][0][0]["features"].append("zstd")
        self.assertCountEqual(production_features.problems(meta(**packages)), [
            f"{root} enables rtdb-arrow-ipc/zstd by default"
            for root in ("rtdb-embedded", "rtdb-ffi", "rtdb-ffi-sql")
        ])

    def test_arrow_is_opt_in_across_the_client_and_model(self):
        packages = clean()
        packages["rtdb-client-api"] = ([dep("rtdb-read")], {"arrow": ["rtdb-read/arrow"]})
        packages["rtdb-read"] = (
            [dep("index"), dep("rtdb-columnar", optional=True), dep("arrow-schema", kind="dev")],
            {"arrow": ["dep:rtdb-columnar"]},
        )
        packages["index"] = ([], {})
        self.assertEqual(production_features.problems(meta(**packages)), [])
        graph = production_features.workspace_packages(meta(**packages))
        links = production_features.closure(graph, "rtdb-client-api", root_features=("arrow",))
        self.assertIn("rtdb-columnar", links.reached)

        packages["index"][0].append(dep("arrow-buffer"))
        packages["rtdb-client-api"][1]["default"] = ["arrow"]
        self.assertCountEqual(production_features.problems(meta(**packages)), [
            "rtdb-read links arrow-buffer by default",
            "rtdb-client-api links arrow-buffer by default",
            "rtdb-client-api links rtdb-columnar by default",
            "rtdb-client-api has nonempty default features",
        ])

    def test_adapter_and_server_settings_reject_transitive_query_execution(self):
        packages = clean()
        packages["rtdb-host-config"] = (
            [dep("rtdb-adapter-services", optional=True), dep("rtdb-plan", optional=True)],
            {"servers": ["dep:rtdb-adapter-services"], "role-sql": ["dep:rtdb-plan"]},
        )
        packages["rtdb-adapter-services"] = ([dep("rtdb-query")], {})
        packages["rtdb-query"] = ([dep("rtdb-plan", optional=True)], {"persisted": ["dep:rtdb-plan"]})
        self.assertEqual(production_features.problems(meta(**packages)), [])
        packages["rtdb-adapter-services"][0][0]["features"].append("persisted")
        self.assertCountEqual(production_features.problems(meta(**packages)), [
            "rtdb-adapter-services links rtdb-plan by default",
            "rtdb-adapter-services enables rtdb-query/persisted by default",
            "rtdb-host-config/servers enables rtdb-query/persisted",
            "rtdb-host-config/servers links rtdb-plan",
        ])

    def test_only_evaluators_request_execution_and_protocols(self):
        packages = clean()
        packages["rtdb-sql"] = ([dep("rtdb-lang"), dep("arrow-schema", kind="dev")], {})
        packages["rtdb-lang"] = ([dep("regex", optional=True)], {"eval": ["dep:regex"]})
        packages["rtdb-deploy"] = ([dep("rtdb-host-config")], {})
        packages["rtdb-host-config"] = ([dep("rtdb-sql", optional=True)], {"role-sql": ["dep:rtdb-sql"]})
        packages["rtdb-host"][0].append(dep("rtdb-host-config", ["role-sql"]))
        packages["rtdb-history"] = ([dep("prost", kind="dev")], {})
        packages["rtdb-cli"][0].append(dep("rtdb-lang", ["eval"]))
        self.assertEqual(production_features.problems(meta(**packages)), [])
        packages["rtdb-sql"][0][0]["features"].append("eval")
        packages["rtdb-deploy"][0].append(dep("rtdb-host"))
        packages["rtdb-host"][1].update(servers=[], default=["servers"])
        packages["rtdb-history"][0].append(dep("prost"))
        self.assertCountEqual(production_features.problems(meta(**packages)), [
            "rtdb-sql links regex by default", "rtdb-host has nonempty default features",
            "rtdb-deploy links rtdb-host by default", "rtdb-deploy links rtdb-sql by default",
            "rtdb-deploy links rtdb-lang by default", "rtdb-history links prost by default",
        ])

    def test_format_and_transport_are_checked_at_each_library_default(self):
        packages = clean()
        packages["rtdb-format-keys"] = ([dep("prost")], {})
        packages["rtdb-unit-store"] = ([dep("rtdb-format", optional=True)], {"arrow": ["dep:rtdb-format"]})
        packages["rtdb-cell-membership"] = ([dep("rtdb-identity", optional=True)], {"network": ["dep:rtdb-identity"]})
        packages["rtdb-identity"] = ([dep("rustls")], {})
        packages["rtdb-host"][0].extend([dep("rtdb-unit-store", ["arrow"]), dep("rtdb-cell-membership", ["network"])])
        self.assertEqual(production_features.problems(meta(**packages)), ["rtdb-format-keys links prost by default"])
        packages["rtdb-unit-store"][1]["default"] = ["arrow"]
        packages["rtdb-cell-membership"][1]["default"] = ["network"]
        packages["rtdb-log"][0].append(dep("zstd"))
        self.assertCountEqual(production_features.problems(meta(**packages)), [
            "rtdb-format-keys links prost by default", "rtdb-unit-store links rtdb-format by default",
            "rtdb-cell-membership links rtdb-identity by default", "rtdb-cell-membership links rustls by default",
            "rtdb-log links zstd by default",
            "rtdb-unit-store has nonempty default features", "rtdb-cell-membership has nonempty default features",
        ])

    def test_weak_features_follow_only_the_declaring_crates_active_edge(self):
        packages = {
            "root": {"dependencies": [dep("reader"), dep("transport")]},
            "reader": {"dependencies": [dict(dep("transport", optional=True), rename="net")]},
        }
        for features in (["net?/sim"], ["net?/sim", "dep:net"], ["dep:net", "net?/sim"]):
            packages["reader"]["features"] = {"default": features}
            links = production_features.closure(packages, "root")
            self.assertEqual(("transport", "sim") in links.requests, "dep:net" in features)
            self.assertEqual(("reader", "net") in links.active, "dep:net" in features)
        packages["root"]["dependencies"] = [dep("reader")]
        packages["reader"]["features"] = {"default": ["net?/sim"]}
        self.assertNotIn("transport", production_features.closure(packages, "root").reached)

    def test_the_binary_enabling_memory_media_is_refused(self):
        packages = clean()
        packages["rtdb-cli"][0][0] = dep("rtdb-host", ["memory"])
        self.assertEqual(production_features.problems(meta(**packages)), [
            "rtdb-cli reaches memory media feature rtdb-host/memory",
            "rtdb-cli reaches simulation or test feature rtdb-log/test-support",
            "rtdb-cli links test package logkeeper-testkit",
        ])

    def test_the_binary_enabling_the_database_in_memory_is_refused(self):
        packages = clean()
        packages["rtdb-host"][0].append(dep("rtdb-engine-memory"))
        self.assertEqual(production_features.problems(meta(**packages)), [
            "rtdb-cli links the embedded engine package rtdb-engine-memory",
            "rtdb-cli links the embedded engine package rtdb-local-log",
        ])

    def test_a_feature_chain_into_logkeeper_sim_is_refused_for_every_root(self):
        packages = clean()
        packages["rtdb-engine-memory"][1]["default"] = ["sim"]
        found = production_features.problems(meta(**packages))
        self.assertIn("rtdb-ffi-ephemeral reaches simulation or test feature rtdb-engine-memory/sim", found)
        self.assertIn("rtdb-ffi-ephemeral reaches simulation or test feature rtdb-local-log/sim", found)
        self.assertIn("rtdb-ffi-ephemeral reaches simulation or test feature logkeeper-local/sim", found)
        self.assertFalse(any(problem.startswith("rtdb-cli") for problem in found))

    def test_host_links_server_and_memory_dependencies_only_for_their_features(self):
        packages = production_features.workspace_packages(metadata(production_features.REPO))
        host = "rtdb-host"
        shared = {"rtdb-crypto", "rtdb-cell-ingress", "rtdb-wire"}
        server_only = {"rtdb-database", "bytes", "http", "sha2"}
        for features, expected in [
            ((), set()), (("verus",), set()), (("servers",), shared | server_only),
            (("memory",), shared), (("sim", "dst-fast-crypto"), shared),
        ]:
            with self.subTest(features=features):
                links = production_features.closure(packages, host, root_features=features)
                direct = {dep for owner, dep in links.active if owner == host}
                self.assertEqual(direct & (shared | server_only), expected)

    def test_optional_dependencies_follow_their_consuming_features(self):
        packages = production_features.workspace_packages(metadata(production_features.REPO))
        for root, target, feature in (
            ("rtdb-host", "bijection-object-store", "memory"),
            ("rtdb-host", "rtdb-format", "sim"),
            ("rtdb-cell-custody", "uuid", "keeper"),
            ("rtdb-auth", "bytes", "oidc"),
            ("rtdb-auth", "serde_json", "oidc"),
            ("rtdb-auth", "serde_json", "test-support"),
            ("rtdb-effects", "futures-util", "host"),
            ("rtdb-index", "rtdb-scalar", "verus"),
        ):
            with self.subTest(root=root, feature=feature):
                for features in ((), ("verus",), (feature,)):
                    links = production_features.closure(packages, root, root_features=features)
                    self.assertEqual((root, target) in links.active, feature in features)

    def test_fast_crypto_is_a_simulation_feature(self):
        packages = clean()
        packages["rtdb-host"][0].append(dep("rtdb-crypto", ["dst-fast-crypto"]))
        packages["rtdb-crypto"] = ([], {"dst-fast-crypto": ["test-support"], "test-support": []})
        self.assertEqual(production_features.problems(meta(**packages)), [
            "rtdb-host directly links rtdb-crypto by default",
            "rtdb-cli reaches simulation or test feature rtdb-crypto/dst-fast-crypto",
            "rtdb-cli reaches simulation or test feature rtdb-crypto/test-support",
        ])

    def test_a_bare_build_selects_every_crate_but_the_harnesses(self):
        with tempfile.TemporaryDirectory() as temp:
            repo = Path(temp)
            for name in ("host", "log", "sim"):
                (repo / "rust/crates" / name).mkdir(parents=True)
                (repo / "rust/crates" / name / "Cargo.toml").write_text(f'[package]\nname = "rtdb-{name}"\n')
            def found(*members):
                listed = ", ".join(f'"rust/crates/{name}"' for name in members)
                (repo / "Cargo.toml").write_text(f'[workspace]\nmembers = ["rust/crates/*"]\ndefault-members = [{listed}]\n')
                return production_features.default_member_problems(repo)
            self.assertEqual(found("host", "log"), [])
            self.assertEqual(found("host", "sim"), [
                "default-members lacks rust/crates/log", "default-members names rust/crates/sim",
            ])

    def test_a_root_feature_counts_as_production(self):
        packages = clean()
        packages["rtdb-cli"][1]["cloudwatch"] = ["rtdb-host/sim"]
        self.assertIn("rtdb-cli reaches simulation or test feature rtdb-host/sim",
                      production_features.problems(meta(**packages)))

    def test_a_default_feature_of_the_embedded_library_that_reaches_simulation_is_refused(self):
        packages = clean()
        packages["rtdb-embedded"][1]["default"] = ["sim"]
        found = production_features.problems(meta(**packages))
        self.assertIn("rtdb-embedded reaches simulation or test feature logkeeper-local/sim", found)

    def test_a_normal_edge_of_the_embedded_library_to_a_test_feature_is_refused(self):
        packages = clean()
        packages["rtdb-embedded"][0].append(dep("rtdb-effects", ["deterministic"]))
        self.assertEqual(production_features.problems(meta(**packages)), [
            "rtdb-ffi reaches simulation or test feature rtdb-effects/deterministic",
            "rtdb-ffi-sql reaches simulation or test feature rtdb-effects/deterministic",
            "rtdb-embedded reaches simulation or test feature rtdb-effects/deterministic",
        ])

    def test_each_shipped_artifact_must_exist(self):
        packages = clean()
        del packages["rtdb-identity-issuer"]
        self.assertEqual(production_features.problems(meta(**packages)), [
            "production root rtdb-identity-issuer is not a workspace package",
        ])

    def test_a_normal_edge_to_a_test_package_is_refused(self):
        packages = clean()
        packages["rtdb-log"][0][1]["optional"] = False
        found = production_features.problems(meta(**packages))
        self.assertIn("rtdb-cli links test package logkeeper-testkit", found)
        self.assertIn("rtdb-ffi-ephemeral links test package logkeeper-testkit", found)

    def test_only_the_embedding_library_ships_the_embedded_engine(self):
        packages = clean(**{"rtdb-embedded": ([dep("rtdb-local-log")], {}), "rtdb-local-log": ([], {})})
        packages["rtdb-ffi"][0].append(dep("rtdb-embedded"))
        self.assertEqual(production_features.problems(meta(**packages)), [])
        packages["rtdb-host"][0].append(dep("rtdb-local-log"))
        self.assertEqual(production_features.problems(meta(**packages)), [
            "rtdb-cli links the embedded engine package rtdb-local-log",
        ])


if __name__ == "__main__":
    unittest.main()
