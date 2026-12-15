from contextlib import redirect_stderr
from copy import deepcopy
from io import StringIO
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
import tomllib
import unittest

from call_graph import check, compiled_graph, main, validate_policy


REPOSITORY = Path(__file__).resolve().parents[2]
POLICY = REPOSITORY / "verification/authz/policy.json"


def policy():
    return {"profiles": {"hosted": {
        "artifact": "rtdb",
        "features": ["hosted"],
        "crate_features": {"rtdb": ["hosted"]},
        "entrypoints": {"receive": "client", "compact": "host", "health": "public"},
        "constructors": {
            "Authorized": {"authorize": ["client"]},
            "AnswerRelease": {"finalize": ["client"]},
            "MaintenanceRead": {"mint_job": ["host"]},
        },
        "boundaries": {
            "read_with_permit": {"authority": "permit", "consumes": "Authorized<ReadTarget>", "allows": ["read"]},
            "release_with_permit": {"authority": "permit", "consumes": "AnswerRelease", "allows": ["release"]},
            "read_with_job": {"authority": "internal", "consumes": "MaintenanceRead", "allows": ["read"]},
            "read_store": {"effect": "read"},
            "send": {"effect": "release"},
            "send_health": {"effect": "public-release"},
        },
    }}}


def graph():
    compiled = {
        "profile": "hosted", "artifact": "rtdb", "features": ["hosted"], "entrypoints": ["receive", "compact", "health"],
        "functions": {
            "receive": {"calls": ["authorize", "read_with_permit", "finalize", "release_with_permit"]},
            "authorize": {"calls": [], "constructs": ["Authorized"]},
            "read_with_permit": {"calls": ["read_store"], "consumes": "Authorized<ReadTarget>"},
            "read_store": {"calls": [], "effect": "read"},
            "finalize": {"calls": [], "constructs": ["AnswerRelease"]},
            "release_with_permit": {"calls": ["send"], "consumes": "AnswerRelease"},
            "send": {"calls": [], "effect": "release"},
            "compact": {"calls": ["mint_job", "read_with_job"]},
            "mint_job": {"calls": [], "constructs": ["MaintenanceRead"]},
            "read_with_job": {"calls": ["read_store"], "consumes": "MaintenanceRead"},
            "health": {"calls": ["send_health"]},
            "send_health": {"calls": [], "effect": "public-release"},
        },
    }
    for node in compiled["functions"].values():
        node.setdefault("constructs", [])
    return compiled


class CallGraphTests(unittest.TestCase):
    def test_exact_consumers_mediate_their_effect_subtrees(self):
        self.assertEqual(check(graph(), policy()), ({}, {}))

    def test_mutant_read_store_without_its_permit(self):
        compiled = graph()
        compiled["functions"]["receive"]["calls"].append("read_store")
        failures, _ = check(compiled, policy())
        self.assertEqual(failures["read_store", "unmediated-read"], ("receive", "read_store"))

    def test_mutant_cached_reply_goes_directly_to_egress(self):
        compiled = graph()
        compiled["functions"]["receive"]["calls"] = ["send"]
        failures, _ = check(compiled, policy())
        self.assertIn(("send", "unmediated-release"), failures)

    def test_mutant_public_probe_uses_an_operator_database_read(self):
        compiled = graph()
        compiled["functions"]["health"]["calls"].append("read_with_permit")
        failures, _ = check(compiled, policy())
        self.assertIn(("read_with_permit", "public-entered-permit"), failures)
        self.assertEqual(failures["read_store", "public-entered-read"], ("health", "read_with_permit", "read_store"))

    def test_mutant_public_probe_uses_a_protected_sink(self):
        compiled = graph()
        compiled["functions"]["health"]["calls"] = ["send"]
        failures, _ = check(compiled, policy())
        self.assertEqual(failures["send", "public-entered-release"], ("health", "send"))

    def test_mutant_a_cached_client_response_uses_the_public_sink(self):
        compiled = graph()
        compiled["functions"]["receive"]["calls"] = ["send_health"]
        failures, _ = check(compiled, policy())
        self.assertEqual(failures["send_health", "client-entered-public-release"], ("receive", "send_health"))

    def test_mutant_client_enters_internal_job(self):
        compiled = graph()
        compiled["functions"]["receive"]["calls"].append("compact")
        failures, _ = check(compiled, policy())
        self.assertIn(("read_with_job", "client-entered-internal"), failures)
        self.assertIn(("read_store", "unmediated-read"), failures)

    def test_mutant_deferred_call_reuses_stale_admission(self):
        compiled = graph()
        compiled["functions"]["read_with_permit"].update(calls=[], dispatches=["read_store"])
        failures, _ = check(compiled, policy())
        self.assertIn(("read_store", "unmediated-read"), failures)

    def test_mutant_feature_unification_substitutes_an_unsealed_constructor(self):
        compiled = graph()
        nodes = compiled["functions"]
        nodes["fixture_constructor"] = {"calls": [], "constructs": ["Authorized"]}
        nodes["receive"]["calls"].append("fixture_constructor")
        failures, _ = check(compiled, policy())
        self.assertEqual(failures["fixture_constructor", "unreviewed-constructor:Authorized"],
                         ("receive", "fixture_constructor"))

    def test_mutant_consumer_accepts_an_unsealed_database_id(self):
        compiled = graph()
        compiled["functions"]["read_with_permit"]["consumes"] = "DatabaseId"
        with self.assertRaisesRegex(ValueError, "does not consume"):
            check(compiled, policy())

    def test_mutant_client_calls_the_host_mint_directly(self):
        compiled = graph()
        compiled["functions"]["receive"]["calls"].append("mint_job")
        failures, _ = check(compiled, policy())
        self.assertEqual(failures["mint_job", "unreviewed-constructor:MaintenanceRead"], ("receive", "mint_job"))

    def test_mutant_omits_a_consumed_token_from_the_constructor_inventory(self):
        reviewed = policy()
        del reviewed["profiles"]["hosted"]["constructors"]["Authorized"]
        with self.assertRaisesRegex(ValueError, "every consumed authority type"):
            check(graph(), reviewed)

    def test_pre_constructor_export_cannot_qualify(self):
        reviewed = policy()
        with TemporaryDirectory() as work:
            reports = Path(work)
            (reports / "old.json").write_text(json.dumps({
                "crate": "rtdb", "features": ["hosted"],
                "functions": {symbol: {"exported": False, "owned_args": [], "calls": [], "unresolved": []}
                              for symbol in graph()["functions"]},
            }))
            with self.assertRaisesRegex(ValueError, "missing compiler constructor evidence"):
                compiled_graph(reports, "hosted", reviewed)

    def test_mutant_alternate_listener_escapes_inventory(self):
        compiled = graph()
        compiled["entrypoints"].append("extra_listener")
        with self.assertRaisesRegex(ValueError, "unclassified entrypoint"):
            check(compiled, policy())

    def test_mutant_protocol_callbacks_escape_the_profile_inventory(self):
        reviewed = policy()
        nodes = graph()["functions"]
        for node in nodes.values():
            node.update(exported=False, c_abi=False, owned_args=[node["consumes"]] if "consumes" in node else [],
                        implements=None, unresolved=[])
        for implemented in (
            "rtdb_cell::peer::Handler::handle",
            "rtdb_cell::peer::ExtensionProtocol::serve",
            "rtdb_cell::peer::node::AdapterIngress::accept_cell_ingress",
            "arrow_flight::r#gen::flight_service_server::FlightService::do_get",
            "tonic::server::service::UnaryService::call",
            "tonic::server::service::StreamingService::call",
        ):
            with self.subTest(implemented=implemented), TemporaryDirectory() as work:
                nodes["extra_listener"] = {
                    "exported": False, "c_abi": False, "implements": implemented, "owned_args": [],
                    "constructs": [], "calls": ["read_store"], "unresolved": [],
                }
                reports = Path(work)
                (reports / "hosted.json").write_text(json.dumps({
                    "crate": "rtdb", "features": ["hosted"], "functions": nodes,
                }))
                with self.assertRaisesRegex(ValueError, "unclassified compiled entrypoints: extra_listener"):
                    compiled_graph(reports, "hosted", reviewed)

                entrypoints = reviewed["profiles"]["hosted"]["entrypoints"]
                entrypoints["extra_listener"] = "client"
                try:
                    failures, opened = check(compiled_graph(reports, "hosted", reviewed), reviewed)
                    self.assertEqual(opened, {})
                    self.assertEqual(failures[("read_store", "unmediated-read")], ("extra_listener", "read_store"))
                finally:
                    del entrypoints["extra_listener"]

    def test_mutant_a_function_table_callback_escapes_the_profile_inventory(self):
        reviewed = policy()
        profile = reviewed["profiles"]["hosted"]
        profile["external_leaves"] = ["write_c_output"]
        profile["boundaries"]["write_c_output"] = {"effect": "release"}
        nodes = graph()["functions"]
        for node in nodes.values():
            node.update(exported=False, c_abi=False, implements=None, unresolved=[],
                        owned_args=[node["consumes"]] if "consumes" in node else [])
        nodes["cursor_schema"] = {"exported": False, "implements": None, "owned_args": [],
                                  "constructs": [], "calls": ["write_c_output"], "unresolved": []}
        with TemporaryDirectory() as work:
            reports = Path(work)
            report = reports / "hosted.json"
            crate = {"crate": "rtdb", "features": ["hosted"], "functions": nodes}
            report.write_text(json.dumps(crate))
            with self.assertRaisesRegex(ValueError, "cursor_schema is missing compiler C ABI evidence"):
                compiled_graph(reports, "hosted", reviewed)

            nodes["cursor_schema"]["c_abi"] = True
            report.write_text(json.dumps(crate))
            with self.assertRaisesRegex(ValueError, "unclassified compiled entrypoints: cursor_schema"):
                compiled_graph(reports, "hosted", reviewed)

            profile["entrypoints"]["cursor_schema"] = "client"
            failures, opened = check(compiled_graph(reports, "hosted", reviewed), reviewed)
            self.assertEqual(opened, {})
            self.assertEqual(failures[("write_c_output", "unmediated-release")], ("cursor_schema", "write_c_output"))

            profile["entrypoints"]["write_c_output"] = "client"
            with self.assertRaisesRegex(ValueError, "entrypoint declared as an external leaf"):
                compiled_graph(reports, "hosted", reviewed)

    def test_indirect_edge_needs_an_exact_open_path(self):
        compiled = graph()
        compiled["functions"]["receive"]["unresolved"] = ["handler::poll"]
        reviewed = policy()
        failures, opened = check(compiled, reviewed)
        self.assertIn(("receive", "unresolved:handler::poll"), failures)
        self.assertEqual(opened, {})
        reviewed["profiles"]["hosted"]["open"] = {"receive": ["unresolved:handler::poll"]}
        failures, opened = check(compiled, reviewed)
        self.assertEqual(failures, {})
        self.assertIn(("receive", "unresolved:handler::poll"), opened)
        with self.assertRaisesRegex(ValueError, "remove stale OPEN"):
            check(graph(), reviewed)

    def test_mutant_a_detached_test_graph_cannot_qualify_an_artifact(self):
        with TemporaryDirectory() as work, redirect_stderr(StringIO()):
            root = Path(work)
            policy_path = root / "policy.json"
            policy_path.write_text(json.dumps(policy()))
            graph_path = root / "fixture.json"
            graph_path.write_text(json.dumps(graph()))
            with self.assertRaises(SystemExit) as refused:
                main([str(policy_path), str(graph_path)])
            self.assertEqual(refused.exception.code, 2)

    def test_mutant_an_unreviewed_compiled_crate_cannot_hide_its_listener(self):
        reviewed = policy()
        with TemporaryDirectory() as work:
            reports = Path(work)
            (reports / "extra.json").write_text(json.dumps({
                "crate": "unreviewed",
                "features": [],
                "functions": {"serve": {"exported": True, "owned_args": [], "calls": [], "unresolved": []}},
            }))
            with self.assertRaisesRegex(ValueError, "unreviewed workspace crate unreviewed"):
                compiled_graph(reports, "hosted", reviewed)


class PolicySchemaTests(unittest.TestCase):
    def test_mutant_profile_carries_an_unknown_field(self):
        reviewed = policy()
        reviewed["profiles"]["hosted"]["listeners"] = {}
        with self.assertRaisesRegex(ValueError, "missing or unknown policy fields"):
            validate_policy(reviewed)

    def test_mutant_boundary_is_both_an_effect_and_a_consumer(self):
        reviewed = policy()
        reviewed["profiles"]["hosted"]["boundaries"]["read_store"]["authority"] = "permit"
        with self.assertRaisesRegex(ValueError, "exactly a terminal effect or an authority consumer"):
            validate_policy(reviewed)

    def test_mutant_consumer_allows_nothing(self):
        reviewed = policy()
        reviewed["profiles"]["hosted"]["boundaries"]["read_with_permit"]["allows"] = []
        with self.assertRaisesRegex(ValueError, "list of distinct names"):
            validate_policy(reviewed)

    def test_mutant_host_origin_constructs_a_client_permit(self):
        reviewed = policy()
        reviewed["profiles"]["hosted"]["constructors"]["Authorized"]["authorize"] = ["client", "host"]
        with self.assertRaisesRegex(ValueError, "invalid origin for constructing Authorized"):
            validate_policy(reviewed)

    def test_mutant_artifact_features_drift_from_its_crate(self):
        reviewed = policy()
        reviewed["profiles"]["hosted"]["crate_features"]["rtdb"] = []
        with self.assertRaisesRegex(ValueError, "artifact features differ"):
            validate_policy(reviewed)

    def test_mutant_entrypoint_has_an_unknown_origin(self):
        reviewed = policy()
        reviewed["profiles"]["hosted"]["entrypoints"]["receive"] = "operator"
        with self.assertRaisesRegex(ValueError, "invalid entrypoint origin"):
            validate_policy(reviewed)


def workspace_crates():
    """Map each compiled workspace crate name to its manifest's declared features."""
    crates = {}
    for manifest in sorted((REPOSITORY / "rust/crates").glob("*/Cargo.toml")):
        package = tomllib.loads(manifest.read_text())
        features = set(package.get("features", {})) | {"default"}
        names = [target["name"] for target in package.get("bin", [])]
        if (manifest.parent / "src/lib.rs").exists():
            names.append(package["package"]["name"].replace("-", "_"))
        for name in names:
            crates[name] = features
    return crates


class ReleasePolicyTests(unittest.TestCase):
    reviewed = json.loads(POLICY.read_text())

    def test_checked_in_policy_has_the_reviewed_structure(self):
        validate_policy(deepcopy(self.reviewed))

    def test_release_profile_audits_the_release_image_features(self):
        matrix = json.loads((REPOSITORY / "rust/release/matrix.json").read_text())
        cli = tomllib.loads((REPOSITORY / "rust/crates/cli/Cargo.toml").read_text())
        release = self.reviewed["profiles"]["release"]
        self.assertEqual(release["artifact"], cli["bin"][0]["name"])
        self.assertEqual(sorted(release["features"]),
                         sorted(feature.removeprefix("rtdb-cli/") for feature in matrix["features"]))

    def test_every_audited_crate_and_feature_is_declared_in_the_workspace(self):
        crates = workspace_crates()
        for profile, expected in self.reviewed["profiles"].items():
            for crate, features in expected["crate_features"].items():
                with self.subTest(profile=profile, crate=crate):
                    self.assertIn(crate, crates)
                    self.assertLessEqual(set(features), crates[crate])

    def test_no_profile_compiles_a_test_only_feature(self):
        for profile, expected in self.reviewed["profiles"].items():
            for crate, features in expected["crate_features"].items():
                with self.subTest(profile=profile, crate=crate):
                    self.assertEqual([feature for feature in features if feature.startswith("test-")], [])

    def test_ci_exports_and_checks_every_profile(self):
        workflow = (REPOSITORY / ".github/workflows/rtdb.yml").read_text()
        checked = re.findall(r"call_graph\.py verification/authz/policy\.json --mir (\S+) ", workflow)
        self.assertEqual(sorted(checked), sorted(self.reviewed["profiles"]))


if __name__ == "__main__":
    unittest.main()
