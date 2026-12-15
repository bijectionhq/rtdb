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
        "authority_types": {"MaintenanceRead": {"internal": ["read"], "review": "one host maintenance job"}},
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


def exported(nodes):
    """Gives each fixture node every field of the compiler export the checker requires."""
    for node in nodes.values():
        for field, empty in (("exported", False), ("c_abi", False), ("implements", None), ("self_types", []),
                             ("owned_args", [node["consumes"]] if "consumes" in node else []), ("constructs", []),
                             ("async_body", None), ("calls", []), ("crates", {}), ("flows", []), ("unresolved", [])):
            node.setdefault(field, deepcopy(empty))
    return nodes


def write_export(directory, nodes):
    (directory / "hosted.json").write_text(json.dumps({"crate": "rtdb", "features": ["hosted"], "functions": nodes}))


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
        nodes = exported(graph()["functions"])
        for implemented in (
            "rtdb_cell::peer::Handler::handle",
            "rtdb_cell::peer::ExtensionProtocol::serve",
            "rtdb_cell::peer::node::AdapterIngress::accept_cell_ingress",
            "arrow_flight::r#gen::flight_service_server::FlightService::do_get",
            "tonic::server::service::UnaryService::call",
            "tonic::server::service::StreamingService::call",
        ):
            with self.subTest(implemented=implemented), TemporaryDirectory() as work:
                nodes["extra_listener"] = {"implements": implemented, "calls": ["read_store"]}
                exported(nodes)
                reports = Path(work)
                write_export(reports, nodes)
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
        nodes = exported(graph()["functions"])
        nodes["cursor_schema"] = {"exported": False, "implements": None, "self_types": [], "owned_args": [], "async_body": None,
                                  "constructs": [], "calls": ["write_c_output"], "crates": {"write_c_output": "libc"},
                                  "flows": [], "unresolved": []}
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


class TypeFlowTests(unittest.TestCase):
    def compiled(self, nodes, reviewed):
        with TemporaryDirectory() as work:
            write_export(Path(work), exported(nodes))
            return compiled_graph(Path(work), "hosted", reviewed)

    def test_export_without_type_flow_evidence_cannot_qualify(self):
        nodes = exported(graph()["functions"])
        del nodes["receive"]["flows"]
        with TemporaryDirectory() as work, self.assertRaisesRegex(ValueError, "receive is missing compiler type-flow evidence"):
            write_export(Path(work), nodes)
            compiled_graph(Path(work), "hosted", policy())

    def test_export_without_async_body_evidence_cannot_qualify(self):
        nodes = exported(graph()["functions"])
        del nodes["read_with_job"]["async_body"]
        with TemporaryDirectory() as work, self.assertRaisesRegex(ValueError, "missing compiler async body evidence"):
            write_export(Path(work), nodes)
            compiled_graph(Path(work), "hosted", policy())

    def test_mutant_external_code_reads_through_a_flowing_workspace_type(self):
        reviewed = policy()
        nodes = graph()["functions"]
        nodes["<rtdb::Store as core::fmt::Display>::fmt"] = {
            "implements": "core::fmt::Display::fmt", "self_types": ["rtdb::Store"], "calls": ["read_store"],
        }
        nodes["receive"].update(flows=["rtdb::Store"], crates={"alloc::fmt::format": "alloc"})
        nodes["receive"]["calls"].append("alloc::fmt::format")
        failures, _ = check(self.compiled(deepcopy(nodes), reviewed), reviewed)
        self.assertIn(("receive", "unresolved:external:alloc::fmt::format"), failures)

        reviewed["profiles"]["hosted"]["external_crates"] = {"alloc": "reaches workspace code only through flows"}
        failures, _ = check(self.compiled(nodes, reviewed), reviewed)
        self.assertNotIn(("receive", "unresolved:external:alloc::fmt::format"), failures)
        self.assertEqual(failures["read_store", "unmediated-read"],
                         ("receive", "<rtdb::Store as core::fmt::Display>::fmt", "read_store"))

    def test_generic_dispatch_on_a_workspace_trait_needs_closed_dispatch(self):
        reviewed = policy()
        nodes = graph()["functions"]
        nodes["<rtdb::Disk as rtdb::Store>::load"] = {"implements": "rtdb::Store::load", "calls": ["read_store"]}
        nodes["receive"]["unresolved"] = ["bb1:generic:core::clone::Clone::clone", "bb2:generic:rtdb::Store::load"]
        failures, _ = check(self.compiled(deepcopy(nodes), reviewed), reviewed)
        self.assertIn(("receive", "unresolved:bb2:generic:rtdb::Store::load"), failures)
        self.assertNotIn(("receive", "unresolved:bb1:generic:core::clone::Clone::clone"), failures)

        reviewed["profiles"]["hosted"]["closed_dispatch"] = ["rtdb::Store::load"]
        failures, _ = check(self.compiled(nodes, reviewed), reviewed)
        self.assertEqual(failures["read_store", "unmediated-read"],
                         ("receive", "<rtdb::Disk as rtdb::Store>::load", "read_store"))

    def test_mutant_a_workspace_type_escapes_as_an_external_trait_object(self):
        reviewed = policy()
        nodes = graph()["functions"]
        nodes["receive"]["unresolved"] = [
            "bb3:unsize:tokio:tokio::io::AsyncWrite", "bb4:unsize:rtdb:rtdb::Store",
            "bb5:dispatch:tokio::io::AsyncWrite::poll_write",
        ]
        failures, _ = check(self.compiled(nodes, reviewed), reviewed)
        self.assertIn(("receive", "unresolved:bb3:unsize:tokio:tokio::io::AsyncWrite"), failures)
        self.assertNotIn(("receive", "unresolved:bb4:unsize:rtdb:rtdb::Store"), failures)
        self.assertNotIn(("receive", "unresolved:bb5:dispatch:tokio::io::AsyncWrite::poll_write"), failures)


def relay_policy(*, relayed=True):
    reviewed = policy()
    profile = reviewed["profiles"]["hosted"]
    profile["entrypoints"]["control"] = "host"
    profile["constructors"]["Authorized"]["authorize"] = ["client", "relayed"]
    profile["boundaries"]["record_copy"] = {"authority": "permit", "consumes": "Authorized<CopyTarget>", "allows": ["order"]}
    profile["boundaries"]["order_store"] = {"effect": "order"}
    if relayed:
        profile["relays"] = {"copy_export": {"from": "host", "review": "verifies the client-signed request on this path"}}
    return reviewed


def relay_graph():
    compiled = graph()
    compiled["entrypoints"].append("control")
    compiled["functions"].update({
        "control": {"calls": ["copy_export"], "constructs": []},
        "copy_export": {"calls": ["authorize", "record_copy"], "constructs": []},
        "record_copy": {"calls": ["order_store"], "consumes": "Authorized<CopyTarget>", "constructs": []},
        "order_store": {"calls": [], "effect": "order", "constructs": []},
    })
    return compiled


class RelayTests(unittest.TestCase):
    def test_reviewed_relay_constructs_and_consumes_the_client_permit_it_verified(self):
        self.assertEqual(check(relay_graph(), relay_policy()), ({}, {}))

    def test_mutant_host_relays_a_client_permit_without_a_reviewed_verifier(self):
        failures, _ = check(relay_graph(), relay_policy(relayed=False))
        self.assertEqual(failures["authorize", "unreviewed-constructor:Authorized"], ("control", "copy_export", "authorize"))
        self.assertIn(("record_copy", "host-entered-permit"), failures)
        self.assertIn(("order_store", "unmediated-order"), failures)

    def test_mutant_host_mints_the_client_permit_beside_its_verifier(self):
        compiled = relay_graph()
        compiled["functions"]["control"]["calls"].append("authorize")
        failures, _ = check(compiled, relay_policy())
        self.assertEqual(failures["authorize", "unreviewed-constructor:Authorized"], ("control", "authorize"))

    def test_mutant_relay_uses_a_constructor_reviewed_only_for_clients(self):
        reviewed = relay_policy()
        reviewed["profiles"]["hosted"]["constructors"]["Authorized"]["authorize"] = ["client"]
        failures, _ = check(relay_graph(), reviewed)
        self.assertIn(("authorize", "unreviewed-constructor:Authorized"), failures)

    def test_mutant_host_admission_carries_into_the_relay(self):
        compiled = relay_graph()
        compiled["functions"]["control"]["calls"] = []
        compiled["functions"]["read_with_job"]["calls"].append("copy_export")
        compiled["functions"]["copy_export"]["calls"].append("read_store")
        failures, _ = check(compiled, relay_policy())
        self.assertEqual(failures["read_store", "unmediated-read"], ("compact", "read_with_job", "copy_export", "read_store"))

    def test_mutant_relay_enters_host_maintenance(self):
        compiled = relay_graph()
        compiled["functions"]["copy_export"]["calls"].append("read_with_job")
        failures, _ = check(compiled, relay_policy())
        self.assertIn(("read_with_job", "relayed-entered-internal"), failures)

    def test_client_entry_to_the_verifier_stays_a_client_entry(self):
        compiled = relay_graph()
        compiled["functions"]["receive"]["calls"].append("copy_export")
        reviewed = relay_policy()
        reviewed["profiles"]["hosted"]["constructors"]["Authorized"]["authorize"] = ["client"]
        failures, _ = check(compiled, reviewed)
        self.assertEqual(set(failures), {("authorize", "unreviewed-constructor:Authorized")})
        self.assertEqual(failures["authorize", "unreviewed-constructor:Authorized"], ("control", "copy_export", "authorize"))

    def test_mutant_relay_verifier_is_absent_from_the_export(self):
        compiled = relay_graph()
        del compiled["functions"]["copy_export"]
        compiled["functions"]["control"]["calls"] = []
        with self.assertRaisesRegex(ValueError, "absent relay verifier"):
            check(compiled, relay_policy())


def spend_policy():
    reviewed = policy()
    profile = reviewed["profiles"]["hosted"]
    profile["authority_types"]["PageRelease"] = {"allows": ["release"], "review": "minted only by its permit's consumer"}
    profile["constructors"]["PageRelease"] = {"bounded": ["client"]}
    profile["boundaries"]["into_page_release"] = {
        "authority": "permit", "consumes": "Authorized<PageTarget>", "allows": ["release"],
    }
    profile["boundaries"]["admit"] = {"effect": "release", "spends": "PageRelease"}
    return reviewed


def spend_graph():
    compiled = graph()
    compiled["entrypoints"].append("stream")
    compiled["functions"].update({
        "stream": {"calls": ["authorize", "into_page_release", "admit"], "constructs": []},
        "into_page_release": {"calls": ["bounded"], "consumes": "Authorized<PageTarget>", "constructs": []},
        "bounded": {"calls": [], "constructs": ["PageRelease"]},
        "admit": {"calls": [], "effect": "release", "spends": "PageRelease", "constructs": []},
    })
    return compiled


def spend_profile():
    reviewed = spend_policy()
    reviewed["profiles"]["hosted"]["entrypoints"]["stream"] = "client"
    return reviewed


class AuthorityTypeTests(unittest.TestCase):
    def test_an_effect_spending_a_release_minted_by_its_permit_consumer_is_mediated(self):
        self.assertEqual(check(spend_graph(), spend_profile()), ({}, {}))

    def test_mutant_the_release_is_minted_beside_its_permit_consumer(self):
        compiled = spend_graph()
        compiled["functions"]["stream"]["calls"].append("bounded")
        failures, _ = check(compiled, spend_profile())
        self.assertEqual(failures["bounded", "unadmitted-mint:PageRelease"], ("stream", "bounded"))

    def test_mutant_an_unreviewed_function_mints_the_release(self):
        compiled = spend_graph()
        compiled["functions"]["into_page_release"]["constructs"] = ["PageRelease"]
        failures, _ = check(compiled, spend_profile())
        self.assertEqual(failures["into_page_release", "unreviewed-constructor:PageRelease"], ("stream", "into_page_release"))

    def test_mutant_the_release_effect_borrows_its_authority(self):
        compiled = spend_graph()
        del compiled["functions"]["admit"]["spends"]
        with self.assertRaisesRegex(ValueError, "admit does not take its reviewed authority type by value"):
            check(compiled, spend_profile())

    def test_mutant_a_release_effect_without_its_authority_stays_unmediated(self):
        compiled = spend_graph()
        compiled["functions"]["stream"]["calls"].append("send")
        failures, _ = check(compiled, spend_profile())
        self.assertEqual(failures["send", "unmediated-release"], ("stream", "send"))

    def test_mutant_a_public_entry_cannot_mint_the_release(self):
        compiled = spend_graph()
        compiled["functions"]["health"]["calls"].append("into_page_release")
        failures, _ = check(compiled, spend_profile())
        self.assertIn(("into_page_release", "public-entered-permit"), failures)
        self.assertIn(("bounded", "unadmitted-mint:PageRelease"), failures)

    def test_compiled_graph_takes_the_spent_type_only_from_owned_arguments(self):
        reviewed = spend_profile()
        nodes = exported(deepcopy(spend_graph()["functions"]))
        nodes["admit"]["owned_args"] = ["PageRelease"]
        for symbol in reviewed["profiles"]["hosted"]["entrypoints"]:
            nodes[symbol]["exported"] = True
        with TemporaryDirectory() as directory:
            write_export(Path(directory), nodes)
            compiled = compiled_graph(Path(directory), "hosted", reviewed)
            self.assertEqual(compiled["functions"]["admit"]["spends"], "PageRelease")
            nodes["admit"]["owned_args"] = []
            write_export(Path(directory), nodes)
            compiled = compiled_graph(Path(directory), "hosted", reviewed)
            self.assertNotIn("spends", compiled["functions"]["admit"])


class HostLifecycleTests(unittest.TestCase):
    host = "<rtdb_cell::peer::node::NodeHandler as rtdb_cell::peer::Handler>::handle"
    token = "rtdb_cell::peer::node::HostLifecycleRead"
    mint = token + "::<T>::admitted"
    seal = "rtdb_cell::lifecycle::acts::LifecycleActs::seal_peer_terminal"
    recover = "rtdb_cell::lifecycle::seats::fence_recovery::<impl rtdb_cell::lifecycle::seats::Seats>::recover_fences"

    def setUp(self):
        release = json.loads(POLICY.read_text())["profiles"]["release"]
        consumers = {
            self.seal: f"{self.token}<rtdb_cell::lifecycle::acts::TerminalSeal>",
            self.recover: f"{self.token}<rtdb_cell::fence_recovery_wire::FenceRecoveryRequest>",
        }
        boundaries = {key: rule for key, rule in release["boundaries"].items()
                      if rule.get("consumes", "").split("<")[0] == self.token}
        self.assertEqual(boundaries, {key: {"authority": "internal", "consumes": ty, "allows": ["read"]}
                                      for key, ty in consumers.items()})
        self.assertEqual(release["constructors"][self.token], {self.mint: ["host"]})
        self.assertEqual(release["authority_types"][self.token]["internal"], ["read"])
        self.assertEqual(release["entrypoints"][self.host], "host")
        self.nodes = {
            self.host: {"calls": [self.mint, self.seal, self.recover, "seal_body", "recovery_body"]},
            self.mint: {"constructs": [self.token]},
            self.seal: {"owned_args": [consumers[self.seal]], "calls": ["seal_body"],
                        "async_body": {"symbol": "seal_body", "owned": [consumers[self.seal]]}},
            self.recover: {"owned_args": [consumers[self.recover]], "calls": ["recovery_body"],
                           "async_body": {"symbol": "recovery_body", "owned": [consumers[self.recover]]}},
            "seal_body": {"calls": ["seal_terminal"]},
            "recovery_body": {"calls": ["sealed_reader_at_head"]},
            "seal_terminal": {"unresolved": ["bb1:dispatch:rtdb_blob::store::BlobStore::get_tagged"]},
            "sealed_reader_at_head": {"calls": ["head_fresh"]},
            "head_fresh": {"unresolved": ["bb2:dispatch:rtdb_blob::store::BlobStore::read"]},
            "serve": {}, "probe": {}, "relay": {},
        }
        self.stores = set()
        for store in ("rtdb_s3::blob_store::S3BlobStore", "rtdb_store_fs::blob_store::FsBlobStore"):
            for method in ("read", "get_tagged"):
                key = f"<{store} as rtdb_blob::store::BlobStore>::{method}"
                self.stores.add(key)
                boundaries[key] = release["boundaries"][key]
                self.nodes[key] = {"implements": f"rtdb_blob::store::BlobStore::{method}"}
        self.reviewed = {"profiles": {"hosted": {
            "artifact": "rtdb", "features": ["hosted"], "crate_features": {"rtdb": ["hosted"], "rtdb_blob": []},
            "entrypoints": {self.host: "host", "serve": "client", "probe": "public"},
            "relays": {"relay": {"from": "host", "review": "client request verified here"}},
            "authority_types": {self.token: release["authority_types"][self.token]},
            "constructors": {self.token: release["constructors"][self.token]},
            "boundaries": boundaries, "closed_dispatch": release["closed_dispatch"],
        }}}

    def inspect_graph(self):
        with TemporaryDirectory() as work:
            directory = Path(work)
            write_export(directory, exported(deepcopy(self.nodes)))
            (directory / "blob.json").write_text(json.dumps({"crate": "rtdb_blob", "features": [], "functions": {}}))
            return check(compiled_graph(directory, "hosted", self.reviewed), self.reviewed)

    def test_only_the_two_consumers_cover_the_four_dispatched_reads(self):
        self.assertEqual(self.inspect_graph(), ({}, {}))
        self.nodes[self.host]["calls"].extend(["seal_terminal", "sealed_reader_at_head"])
        failures, _ = self.inspect_graph()
        self.assertEqual(set(failures), {(store, "unmediated-read") for store in self.stores})

    def test_neither_a_borrow_nor_another_operation_is_the_consumed_request(self):
        for consumer, other in ((self.seal, self.recover), (self.recover, self.seal)):
            original = self.nodes[consumer]["owned_args"]
            for args in ([], self.nodes[other]["owned_args"]):
                self.nodes[consumer]["owned_args"] = args
                with self.subTest(consumer=consumer, args=args), self.assertRaisesRegex(ValueError, "does not consume"):
                    self.inspect_graph()
            self.nodes[consumer]["owned_args"] = original

    def test_non_host_paths_cannot_construct_or_consume_the_host_request(self):
        self.nodes[self.host]["calls"].append("relay")
        for entry, origin in (("serve", "client"), ("probe", "public"), ("relay", "relayed")):
            self.nodes[entry]["calls"] = [self.mint, self.seal, self.recover]
            failures, _ = self.inspect_graph()
            self.assertIn((self.mint, f"unreviewed-constructor:{self.token}"), failures)
            for consumer in (self.seal, self.recover):
                self.assertIn((consumer, f"{origin}-entered-internal"), failures)
            self.nodes[entry]["calls"] = []

    def test_an_alternate_host_constructor_is_rejected(self):
        self.nodes[self.host]["constructs"] = [self.token]
        failures, _ = self.inspect_graph()
        self.assertIn((self.host, f"unreviewed-constructor:{self.token}"), failures)

    def test_a_body_must_capture_its_own_consumers_exact_authority(self):
        for body in ({"symbol": "seal_body", "owned": []}, self.nodes[self.recover]["async_body"]):
            self.nodes[self.seal]["async_body"] = body
            with self.subTest(body=body), self.assertRaisesRegex(ValueError, "lacks its reviewed authority"):
                self.inspect_graph()

    def test_a_separate_poller_and_deferred_body_have_no_callers_admission(self):
        self.nodes[self.host]["calls"].append("other_task")
        self.nodes["other_task"] = {"calls": ["seal_body"]}
        self.reviewed["profiles"]["hosted"]["dispatches"] = {self.host: ["recovery_body"]}
        failures, _ = self.inspect_graph()
        self.assertEqual(set(failures), {(store, "unmediated-read") for store in self.stores})


class PolicySchemaTests(unittest.TestCase):
    def test_internal_authority_cannot_be_spent_as_a_portable_effect(self):
        reviewed = policy()
        reviewed["profiles"]["hosted"]["boundaries"]["read_store"]["spends"] = "MaintenanceRead"
        with self.assertRaisesRegex(ValueError, "must spend a reviewed authority type"):
            validate_policy(reviewed)

    def test_internal_authority_requires_a_review_and_matching_host_consumers(self):
        reviewed = policy()
        profile = reviewed["profiles"]["hosted"]
        consumer = profile["boundaries"].pop("read_with_job")
        with self.assertRaisesRegex(ValueError, "internal authority without a consumer"):
            validate_policy(reviewed)
        for change in ({"allows": ["read", "release"]}, {"authority": "permit"}, {"consumes": "Authorized<ReadTarget>"}):
            profile["boundaries"]["read_with_job"] = consumer | change
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "internal authority"):
                validate_policy(reviewed)
        profile["boundaries"]["read_with_job"] = consumer
        del profile["authority_types"]
        with self.assertRaisesRegex(ValueError, "internal authority"):
            validate_policy(reviewed)

    def test_internal_constructors_cannot_be_reviewed_for_client_or_relay_origins(self):
        for origin in ("client", "relayed", "public"):
            reviewed = policy()
            reviewed["profiles"]["hosted"]["constructors"]["MaintenanceRead"]["mint_job"].append(origin)
            with self.subTest(origin=origin), self.assertRaisesRegex(ValueError, "invalid origin"):
                validate_policy(reviewed)

    def test_mutant_profile_carries_an_unknown_field(self):
        reviewed = policy()
        reviewed["profiles"]["hosted"]["listeners"] = {}
        with self.assertRaisesRegex(ValueError, "missing or unknown policy fields"):
            validate_policy(reviewed)

    def test_mutant_boundary_is_both_an_effect_and_a_consumer(self):
        reviewed = policy()
        reviewed["profiles"]["hosted"]["boundaries"]["read_store"]["authority"] = "permit"
        with self.assertRaisesRegex(ValueError, "exactly a terminal effect, an effect spending an authority type, or an authority consumer"):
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

    def test_mutant_external_crate_is_a_workspace_crate_or_unreviewed(self):
        for crates in ({"rtdb": "the artifact crate"}, {"tokio": ""}):
            reviewed = policy()
            reviewed["profiles"]["hosted"]["external_crates"] = crates
            with self.subTest(crates=crates), self.assertRaisesRegex(ValueError, "must be outside the workspace"):
                validate_policy(reviewed)

    def test_mutant_relay_is_unreviewed_an_entrypoint_or_entered_from_a_client(self):
        for relays in ({"copy_export": {"from": "host", "review": ""}}, {"copy_export": {"from": "client", "review": "r"}},
                       {"receive": {"from": "host", "review": "r"}}, {"copy_export": {"from": "host"}}):
            reviewed = relay_policy()
            reviewed["profiles"]["hosted"]["relays"] = relays
            with self.subTest(relays=relays), self.assertRaisesRegex(ValueError, "must be a non-entrypoint verifier"):
                validate_policy(reviewed)

    def test_mutant_an_effect_spends_an_unreviewed_or_unfitting_authority_type(self):
        for spends, effect in (("Unreviewed", "release"), ("PageRelease", "read")):
            reviewed = spend_policy()
            reviewed["profiles"]["hosted"]["boundaries"]["admit"] = {"effect": effect, "spends": spends}
            with self.subTest(spends=spends, effect=effect), \
                    self.assertRaisesRegex(ValueError, "must spend a reviewed authority type that carries its effect"):
                validate_policy(reviewed)

    def test_mutant_an_authority_type_is_unreviewed_generic_or_carries_nothing(self):
        for name, carried in (("PageRelease", {"allows": ["release"]}), ("PageRelease", {"allows": [], "review": "x"}),
                              ("Page<Release>", {"allows": ["release"], "review": "x"})):
            reviewed = spend_policy()
            reviewed["profiles"]["hosted"]["authority_types"][name] = carried
            with self.subTest(name=name, carried=carried), self.assertRaises(ValueError):
                validate_policy(reviewed)

    def test_mutant_an_authority_type_has_no_reviewed_constructors(self):
        reviewed = spend_policy()
        del reviewed["profiles"]["hosted"]["constructors"]["PageRelease"]
        with self.assertRaisesRegex(ValueError, "must review constructors for every consumed authority type"):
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
