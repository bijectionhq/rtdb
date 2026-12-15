#!/usr/bin/env python3
"""Check resolved, feature-specific call graphs for protected effects and release."""

import argparse
from collections import defaultdict, deque
from dataclasses import dataclass
import json
import re
from pathlib import Path
import sys


PROTECTED_EFFECTS = frozenset({"read", "stage", "order", "release"})
EFFECTS = PROTECTED_EFFECTS | {"public-release"}
ORIGINS = frozenset({"public", "client", "host"})
# A reviewed relay verifier re-enters the client premise for the client authority it verified on the same path.
RELAYED = "relayed"
PREMISES = {"client": "permit", RELAYED: "permit", "host": "internal"}
RELAY_SOURCES = frozenset({"host"})
PROFILE_FIELDS = frozenset({"artifact", "features", "crate_features", "entrypoints", "boundaries", "constructors"})
OPTIONAL_PROFILE_FIELDS = frozenset({
    "external_leaves", "external_crates", "closed_dispatch", "dispatches", "open", "relays", "authority_types",
})

# The compiler reports the declaring trait for transport implementations,
# including callbacks introduced by a feature during assembly.
# Each name is the exporter's canonical definition path, which spells a segment
# that is reserved in the compiling crate's edition as a raw identifier.
REQUEST_TRAITS = {
    "arrow_flight::r#gen::flight_service_server::FlightService": None,
    "rtdb_cell::peer::ExtensionProtocol": frozenset({"serve"}),
    "rtdb_cell::peer::Handler": frozenset({"handle", "admit_adapter"}),
    "rtdb_cell::peer::node::AdapterIngress": frozenset({"peer", "accept_cell_ingress"}),
    "tonic::server::service::ClientStreamingService": frozenset({"call"}),
    "tonic::server::service::ServerStreamingService": frozenset({"call"}),
    "tonic::server::service::StreamingService": frozenset({"call"}),
    "tonic::server::service::UnaryService": frozenset({"call"}),
}


@dataclass(frozen=True)
class State:
    function: str
    origin: str
    admitted: frozenset


def fail(message):
    raise ValueError(message)


def effects(values, path):
    selected = frozenset(values)
    if not selected <= PROTECTED_EFFECTS or len(selected) != len(values):
        fail(f"{path} has invalid effect names")
    return selected


def names(values, path, *, empty=True):
    if (type(values) is not list or not all(type(value) is str and value for value in values)
            or len(set(values)) != len(values) or not (empty or values)):
        fail(f"{path} must be a list of distinct names")
    return values


def mapping(value, path, *, empty=True):
    if type(value) is not dict or not (empty or value):
        fail(f"{path} must be an object")
    return value


def crate_of(path):
    """The crate of a trait or trait method key, which the exporter prints from its crate root."""
    return path.split("::", 1)[0]


def validate_policy(policy):
    """Refuse a policy whose profiles do not have the reviewed structure, before any compiler output is read."""
    if set(mapping(policy, "policy")) != {"profiles"}:
        fail("policy must hold only its profiles")
    for profile, expected in mapping(policy["profiles"], "profiles", empty=False).items():
        mapping(expected, profile)
        if not PROFILE_FIELDS <= expected.keys() <= PROFILE_FIELDS | OPTIONAL_PROFILE_FIELDS:
            fail(f"{profile} has missing or unknown policy fields")
        crates = mapping(expected["crate_features"], f"{profile} crate features", empty=False)
        for crate, features in crates.items():
            names(features, f"{profile} features of {crate}")
        artifact = expected["artifact"]
        if type(artifact) is not str or artifact not in crates or sorted(names(expected["features"], f"{profile} features")) != sorted(crates[artifact]):
            fail(f"{profile} artifact features differ from its crate features")

        entrypoints = mapping(expected["entrypoints"], f"{profile} entrypoints", empty=False)
        if not set(entrypoints.values()) <= ORIGINS:
            fail(f"{profile} has an invalid entrypoint origin")
        required_types = defaultdict(set)
        authority_types = mapping(expected.get("authority_types", {}), f"{profile} authority types")
        internal = {}
        for authority_type, rule in authority_types.items():
            if type(rule) is not dict or rule.keys() not in ({"allows", "review"}, {"internal", "review"}) \
                    or type(rule["review"]) is not str or not rule["review"] or "<" in authority_type:
                fail(f"{profile} authority type {authority_type} must name its effects and review")
            if "internal" in rule:
                internal[authority_type] = effects(names(rule["internal"], f"{authority_type} internal effects", empty=False), authority_type)
            else:
                effects(names(rule["allows"], f"{authority_type} carried effects", empty=False), authority_type)
                required_types[authority_type].add("permit")
        for symbol, boundary in mapping(expected["boundaries"], f"{profile} boundaries").items():
            if type(boundary) is dict and boundary.keys() == {"effect"}:
                if boundary["effect"] not in EFFECTS:
                    fail(f"{symbol} has an invalid effect kind")
            elif type(boundary) is dict and boundary.keys() == {"effect", "spends"}:
                if boundary["effect"] not in authority_types.get(boundary["spends"], {}).get("allows", ()):
                    fail(f"{symbol} must spend a reviewed authority type that carries its effect")
            elif type(boundary) is dict and boundary.keys() == {"authority", "consumes", "allows"}:
                if boundary["authority"] not in PREMISES.values():
                    fail(f"{symbol} has an unknown authority")
                if type(boundary["consumes"]) is not str or not boundary["consumes"]:
                    fail(f"{symbol} must name the authority type it consumes")
                allowed = effects(names(boundary["allows"], f"{symbol} allowed effects", empty=False), symbol)
                nominal = boundary["consumes"].split("<", 1)[0]
                if boundary["authority"] == "internal":
                    if nominal not in internal or not allowed <= internal[nominal]:
                        fail(f"{symbol} must consume an internal authority reviewed for its effects")
                elif nominal in internal:
                    fail(f"{symbol} cannot consume an internal authority as a permit")
                required_types[nominal].add(boundary["authority"])
            else:
                fail(f"{symbol} must be exactly a terminal effect, an effect spending an authority type, or an authority consumer")

        if internal.keys() - required_types.keys():
            fail(f"{profile} has an internal authority without a consumer")
        constructors = mapping(expected["constructors"], f"{profile} constructors")
        if constructors.keys() != required_types.keys():
            fail(f"{profile} must review constructors for every consumed authority type")
        for authority_type, definitions in constructors.items():
            mapping(definitions, f"{authority_type} constructors", empty=False)
            allowed_origins = {origin for origin, gate in PREMISES.items() if gate in required_types[authority_type]}
            for symbol, origins in definitions.items():
                if not set(names(origins, f"{symbol} origins", empty=False)) <= allowed_origins:
                    fail(f"{symbol} has an invalid origin for constructing {authority_type}")

        for symbol, relay in mapping(expected.get("relays", {}), f"{profile} relays").items():
            if (type(relay) is not dict or relay.keys() != {"from", "review"} or relay["from"] not in RELAY_SOURCES
                    or type(relay["review"]) is not str or not relay["review"] or symbol in entrypoints):
                fail(f"{profile} relay {symbol} must be a non-entrypoint verifier entered from a host and carry its review")
        if set(names(expected.get("external_leaves", []), f"{profile} external leaves")) & entrypoints.keys():
            fail(f"{profile} has an entrypoint declared as an external leaf")
        for crate, reason in mapping(expected.get("external_crates", {}), f"{profile} external crates").items():
            if crate in crates or type(reason) is not str or not reason:
                fail(f"{profile} external crate {crate} must be outside the workspace and carry its review")
        names(expected.get("closed_dispatch", []), f"{profile} closed dispatch")
        for symbol, targets in mapping(expected.get("dispatches", {}), f"{profile} dispatches").items():
            names(targets, f"{symbol} deferred edges", empty=False)
        for symbol, reasons in mapping(expected.get("open", {}), f"{profile} OPEN paths").items():
            names(reasons, f"{symbol} OPEN paths", empty=False)


def chain(last, reached):
    result = []
    while last is not None:
        result.append(last.function)
        last = reached[last]
    return tuple(reversed(result))


def validate(graph, policy):
    validate_policy(policy)
    profile = graph["profile"]
    expected = policy["profiles"][profile]
    features = graph["features"]
    if sorted(features) != sorted(expected["features"]):
        fail(f"{profile} has different enabled features than the policy")
    if graph["artifact"] != expected["artifact"]:
        fail(f"{profile} identifies a different artifact than the policy")

    nodes = graph["functions"]
    roots = expected["entrypoints"]
    if set(graph["entrypoints"]) != set(roots):
        fail(f"{profile} is missing declared entrypoints or has an unclassified entrypoint")
    if not set(roots) <= nodes.keys():
        fail(f"{profile} has an unresolved entrypoint")

    boundaries = expected["boundaries"]
    if not set(boundaries) <= nodes.keys():
        fail(f"{profile} is missing a required authorization or effect boundary")

    for symbol, node in nodes.items():
        for target in node["calls"] + node.get("dispatches", []):
            if target not in nodes:
                fail(f"{symbol} calls missing function {target}")
        if node.get("effect") and boundaries.get(symbol, {}).get("effect") != node["effect"]:
            fail(f"{symbol} has an undeclared compiler-discovered effect")

    for symbol, boundary in boundaries.items():
        if "effect" in boundary and nodes[symbol].get("effect") != boundary["effect"]:
            fail(f"{symbol} is missing the reviewed terminal effect")
        if "spends" in boundary and nodes[symbol].get("spends") != boundary["spends"]:
            fail(f"{symbol} does not take its reviewed authority type by value")
        if "authority" in boundary and nodes[symbol].get("consumes") != boundary["consumes"]:
            fail(f"{symbol} does not consume the reviewed authority type")

    constructors = expected["constructors"]
    for authority_type, definitions in constructors.items():
        if not definitions.keys() <= nodes.keys():
            fail(f"{authority_type} has an absent constructor")
        for symbol in definitions:
            if authority_type not in nodes[symbol]["constructs"]:
                fail(f"{symbol} does not construct its reviewed authority type {authority_type}")

    relays = expected.get("relays", {})
    if not relays.keys() <= nodes.keys():
        fail(f"{profile} has an absent relay verifier")

    return nodes, roots, boundaries, constructors, relays, expected.get("authority_types", {}), expected.get("open", {})


def check(graph, policy):
    """Return hard failures and exact reachable paths still listed OPEN.

    A verifier call is not a gate. Only a callee that consumes the reviewed
    authority can cover effects in its own call subtree. That authority never
    propagates back to its caller or over to a sibling call.

    A reviewed relay verifier entered from its source origin starts the relayed
    origin with no admitted effects: its subtree may construct and consume the
    client authority it verified, and nothing the host admitted carries in.

    An internal authority starts at its reviewed host constructor and admits
    effects only inside its host consumer. A carried authority travels from
    an already admitted mint to an effect that spends it by value.
    """
    nodes, roots, boundaries, constructors, relays, authority_types, known_open = validate(graph, policy)
    # Polling or dropping a local future also reaches its body directly. Only the async fn's
    # own body can share its admission, and only when it owns the same reviewed input.
    async_consumers = {}
    for symbol, boundary in boundaries.items():
        body = nodes[symbol].get("async_body")
        if body is None or "authority" not in boundary:
            continue
        if (type(body) is not dict or body.keys() != {"symbol", "owned"} or body["symbol"] not in nodes[symbol]["calls"]
                or boundary["consumes"] not in names(body["owned"], f"{symbol} async captures")):
            fail(f"{symbol} lacks its reviewed authority in the async body")
        async_consumers[symbol] = body["symbol"]
    reached = {State(symbol, origin, frozenset()): None for symbol, origin in sorted(roots.items())}
    pending = deque(reached)
    problems = {}
    open_paths = {}

    while pending:
        state = pending.popleft()
        symbol = state.function
        node = nodes[symbol]
        boundary = boundaries.get(symbol, {})
        admitted = state.admitted

        def problem(kind, found=None):
            key = (symbol, kind)
            if found is None:
                found = open_paths if kind in known_open.get(symbol, ()) else problems
            if key not in found:
                found[key] = chain(state, reached)

        for authority_type in node["constructs"]:
            if authority_type in constructors and state.origin not in constructors[authority_type].get(symbol, ()):
                problem(f"unreviewed-constructor:{authority_type}", problems)
            carried = authority_types.get(authority_type, {}).get("allows", ())
            if not set(carried) <= admitted:
                problem(f"unadmitted-mint:{authority_type}", problems)
        effect = node.get("effect")
        if effect in PROTECTED_EFFECTS and effect not in admitted and "spends" not in boundary:
            if state.origin == "public":
                problem(f"public-entered-{effect}", problems)
            else:
                problem(f"unmediated-{effect}")
        if effect == "public-release" and state.origin != "public":
            problem(f"{state.origin}-entered-public-release", problems)
        for site in node.get("unresolved", ()):
            problem(f"unresolved:{site}")
        if "authority" in boundary:
            if boundary["authority"] != PREMISES.get(state.origin):
                problem(f"{state.origin}-entered-{boundary['authority']}")
            else:
                admitted = admitted | effects(boundary["allows"], symbol)

        # A separate poller, a relay or a deferred edge gets no admission from this call.
        local_bodies = {async_consumers[callee]: boundaries[callee]["allows"] for callee in node["calls"]
                        if callee in async_consumers and boundaries[callee]["authority"] == PREMISES.get(state.origin)
                        and callee not in relays}
        for targets, authority, bodies in ((node["calls"], admitted, local_bodies), (node.get("dispatches", []), frozenset(), {})):
            for target in sorted(targets):
                if relays.get(target, {}).get("from") == state.origin:
                    next_state = State(target, RELAYED, frozenset())
                elif target in bodies:
                    next_state = State(target, state.origin, authority | effects(bodies[target], target))
                else:
                    next_state = State(target, state.origin, authority)
                if next_state not in reached:
                    reached[next_state] = state
                    pending.append(next_state)

    expired = {(symbol, problem) for symbol, reasons in known_open.items() for problem in reasons} - open_paths.keys()
    if expired:
        fail("remove stale OPEN paths: " + ", ".join(f"{symbol} {problem}" for symbol, problem in sorted(expired)))
    return problems, open_paths


def compiled_graph(directory, profile, policy):
    validate_policy(policy)
    expected = policy["profiles"][profile]
    crates = expected["crate_features"]
    nodes = {}
    seen = set()
    for path in sorted(directory.glob("*.json")):
        crate = json.loads(path.read_text())
        name = crate["crate"]
        if name not in crates:
            fail(f"{profile} has compiler output for an unreviewed workspace crate {name}")
        if name in seen or sorted(crate["features"]) != sorted(crates[name]):
            fail(f"{profile} has an ambiguous or differently configured compilation of {name}")
        seen.add(name)
        if nodes.keys() & crate["functions"].keys():
            fail(f"{profile} has ambiguous compiler definition paths in {name}")
        nodes.update(crate["functions"])
    missing = crates.keys() - seen
    if missing:
        fail(f"{profile} is missing compiler output for " + ", ".join(sorted(missing)))

    roots = set(expected["entrypoints"])
    boundaries = expected["boundaries"]
    external = set(expected.get("external_leaves", ()))
    unknown = set(boundaries) - (nodes.keys() | external)
    if unknown:
        fail(f"{profile} has absent effect or authority boundaries: " + ", ".join(sorted(unknown)))

    for symbol in external & nodes.keys():
        fail(f"{symbol} has MIR and cannot be treated as an external leaf")
    external_crates = expected.get("external_crates", {})
    implementations = defaultdict(set)
    foreign_trait_methods = defaultdict(set)
    for symbol, node in nodes.items():
        if "constructs" not in node:
            fail(f"{symbol} is missing compiler constructor evidence")
        if "implements" not in node:
            fail(f"{symbol} is missing compiler trait evidence")
        if type(node.get("c_abi")) is not bool:
            fail(f"{symbol} is missing compiler C ABI evidence")
        if type(node.get("self_types")) is not list or type(node.get("flows")) is not list:
            fail(f"{symbol} is missing compiler type-flow evidence")
        if type(node.get("crates")) is not dict:
            fail(f"{symbol} is missing compiler crate evidence")
        if "async_body" not in node:
            fail(f"{symbol} is missing compiler async body evidence")
        if node["exported"] or node["c_abi"]:
            roots.add(symbol)
        implemented = node["implements"]
        if implemented:
            implementations[implemented].add(symbol)
            if crate_of(implemented) not in crates:
                for adt in node["self_types"]:
                    foreign_trait_methods[adt].add(symbol)
            trait, _, method = implemented.rpartition("::")
            if trait in REQUEST_TRAITS and (REQUEST_TRAITS[trait] is None or method in REQUEST_TRAITS[trait]):
                roots.add(symbol)
    if extra_roots := roots - expected["entrypoints"].keys():
        fail(f"{profile} has unclassified compiled entrypoints: " + ", ".join(sorted(extra_roots)))
    for symbol in external:
        nodes[symbol] = {"implements": None, "self_types": [], "owned_args": [], "constructs": [], "calls": [],
                         "crates": {}, "flows": [], "unresolved": []}
    closed_dispatch = expected.get("closed_dispatch", [])
    for method in closed_dispatch:
        if method in nodes:
            implementations[method].add(method)
        if not implementations[method]:
            fail(f"{method} has no compiled implementation in this closed dispatch profile")

    for symbol, node in nodes.items():
        boundary = boundaries.get(symbol, {})
        if boundary.get("effect"):
            node["effect"] = boundary["effect"]
        node.pop("consumes", None)
        node.pop("spends", None)
        if boundary.get("consumes") in node["owned_args"]:
            node["consumes"] = boundary["consumes"]
        if boundary.get("spends") in node["owned_args"]:
            node["spends"] = boundary["spends"]
        unknown = {target for target in node["calls"] if target not in nodes}
        node["unresolved"].extend(f"external:{target}" for target in sorted(unknown)
                                  if node["crates"].get(target) not in external_crates)
        called = {target for target in node["calls"] if target in nodes}
        for adt in node["flows"]:
            called |= foreign_trait_methods[adt]
        node["calls"] = sorted(called)
        unresolved = []
        for site in node["unresolved"]:
            dispatched = re.search(r":(?:dispatch|generic):(.*)$", site)
            if dispatched and crate_of(dispatched[1]) not in crates:
                continue
            if dispatched and dispatched[1] in closed_dispatch:
                node["calls"].extend(implementations[dispatched[1]])
                continue
            unsized = re.search(r":unsize:([^:]+):", site)
            if unsized and unsized[1] in crates:
                continue
            unresolved.append(site)
        node["unresolved"] = unresolved
        deferred = expected.get("dispatches", {}).get(symbol, [])
        if not set(deferred) <= set(node["calls"]):
            fail(f"{symbol} has a deferred edge absent from compiler output")
        node["calls"] = [target for target in node["calls"] if target not in deferred]
        node["dispatches"] = deferred

    return {"profile": profile, "artifact": expected["artifact"], "features": crates[expected["artifact"]],
            "entrypoints": sorted(roots), "functions": nodes}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("policy", type=Path)
    parser.add_argument("--mir", nargs=2, action="append", required=True, metavar=("PROFILE", "DIRECTORY"))
    parser.add_argument("--allow-open", action="store_true", help="report known OPEN paths without claiming qualification")
    args = parser.parse_args(argv)

    try:
        policy = json.loads(args.policy.read_text())
        validate_policy(policy)
        profiles = set(policy["profiles"])
        unverified = set(profiles)
        failed = False
        for profile, directory in args.mir:
            if profile not in unverified:
                fail(f"duplicate or unknown profile {profile}")
            graph = compiled_graph(Path(directory), profile, policy)
            unverified.remove(profile)
            failures, open_paths = check(graph, policy)
            for name, items in (("FAIL", failures), ("OPEN", open_paths)):
                for (_, kind), trace in sorted(items.items()):
                    print(f"{profile}: {name} {kind}: {' -> '.join(trace)}")
            failed |= bool(failures or (open_paths and not args.allow_open))
        if unverified:
            fail("missing verified deployment profiles: " + ", ".join(sorted(unverified)))
        return int(failed)
    except (OSError, KeyError, TypeError, ValueError) as error:
        print(f"call graph refused: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
