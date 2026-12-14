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
        "entrypoints": {"receive": "client", "compact": "host"},
        "boundaries": {
            "read_with_permit": {"authority": "permit", "consumes": "Authorized<ReadTarget>", "allows": ["read"]},
            "release_with_permit": {"authority": "permit", "consumes": "AnswerRelease", "allows": ["release"]},
            "read_with_job": {"authority": "internal", "consumes": "MaintenanceRead", "allows": ["read"]},
            "read_store": {"effect": "read"},
            "send": {"effect": "release"},
        },
    }}}


def graph():
    return {
        "profile": "hosted", "artifact": "rtdb", "features": ["hosted"], "entrypoints": ["receive", "compact"],
        "functions": {
            "receive": {"calls": ["authorize", "read_with_permit", "release_with_permit"]},
            "authorize": {"calls": []},
            "read_with_permit": {"calls": ["read_store"], "consumes": "Authorized<ReadTarget>"},
            "read_store": {"calls": [], "effect": "read"},
            "release_with_permit": {"calls": ["send"], "consumes": "AnswerRelease"},
            "send": {"calls": [], "effect": "release"},
            "compact": {"calls": ["read_with_job"]},
            "read_with_job": {"calls": ["read_store"], "consumes": "MaintenanceRead"},
        },
    }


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
        compiled["functions"]["read_with_permit"]["consumes"] = "DatabaseId"
        with self.assertRaisesRegex(ValueError, "does not consume"):
            check(compiled, policy())

    def test_mutant_alternate_listener_escapes_inventory(self):
        compiled = graph()
        compiled["entrypoints"].append("extra_listener")
        with self.assertRaisesRegex(ValueError, "unclassified entrypoint"):
            check(compiled, policy())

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
