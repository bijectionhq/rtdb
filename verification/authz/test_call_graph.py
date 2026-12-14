from contextlib import redirect_stderr
from io import StringIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from call_graph import check, compiled_graph, main


def policy():
    return {"profiles": {"hosted": {
        "artifact": "rtdb",
        "features": ["hosted"],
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
        reviewed["profiles"]["hosted"]["crate_features"] = {"rtdb": ["hosted"]}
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
        reviewed["profiles"]["hosted"]["crate_features"] = {"rtdb": ["hosted"]}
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
        profile["crate_features"] = {"rtdb": ["hosted"]}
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
        reviewed["profiles"]["hosted"]["crate_features"] = {"rtdb": ["hosted"]}
        with TemporaryDirectory() as work:
            reports = Path(work)
            (reports / "extra.json").write_text(json.dumps({
                "crate": "unreviewed",
                "features": [],
                "functions": {"serve": {"exported": True, "owned_args": [], "calls": [], "unresolved": []}},
            }))
            with self.assertRaisesRegex(ValueError, "unreviewed workspace crate unreviewed"):
                compiled_graph(reports, "hosted", reviewed)


if __name__ == "__main__":
    unittest.main()
