"""production_features.py: no production build reaches a simulation or test feature.

A production build is an artifact root built with every feature it declares (the release matrix turns on
`rtdb-cli/cloudwatch`). A root in LIBRARY_ROOTS also declares simulation features for the tests of its consumers. Those are
not started here, but a default or any other feature that reaches one is still refused. From each root this walks normal dependencies only (dev and build dependencies never link
into the artifact), expanding the `[features]` tables of workspace packages and recording every feature requested
of any package, workspace or external (Logkeeper's crates are external here: their `sim` is caught as a request).

Refused in that closure:
- a feature named in SIM_FEATURES on any package (`logkeeper-local/sim`, `rtdb-host/sim`, `rtdb-effects/buggify`,
  `tokio/test-util`, ...);
- a package in TEST_PACKAGES;
- for a root in EMBEDDING_FREE, the memory-media features in EMBEDDING_ONLY and the packages in EMBEDDED_ENGINE.

Lightweight libraries must keep execution, transport and wire codecs out of their default normal closures.

A bare `cargo build` at the root unifies the features of everything it selects, so `default-members` has to name each
workspace crate except those of HARNESSES, whose dependencies turn simulation features on.

A weak `dep?/feature` forwards a feature only if this package also activates that dependency.

usage:
  production_features.py [--meta META]
"""
import argparse
import json
from pathlib import Path
import sys
import tomllib
from typing import NamedTuple

sys.path.insert(0, str(Path(__file__).resolve().parent))
from meta_from_manifests import metadata

REPO = Path(__file__).resolve().parents[2]

# Every artifact RTDB ships: the `rtdb` and certificate issuer binaries, the embedding library, and the embedded database
# that other repositories link.
PRODUCTION_ROOTS = ("rtdb-cli", "rtdb-ffi", "rtdb-ffi-ephemeral", "rtdb-ffi-sql", "rtdb-embedded", "rtdb-identity-issuer")
PLANNING = ("rtdb-lang", "rtdb-plan", "rtdb-sql", "rtdb-xtql")
CLIENT_TYPES = ("rtdb-bounds", "rtdb-changes", "rtdb-client-api", "rtdb-read", "rtdb-series", "rtdb-submit", "rtdb-typed-plan")
FORMAT_FREE = (
    "rtdb-fold-contract", "rtdb-unit-contract",
    "rtdb-format-keys", "rtdb-schema-vocab", "rtdb-log", "rtdb-unit-store", "rtdb-cell-records",
    "rtdb-pool-feed", "rtdb-reclaim-ledger", "rtdb-erase-ledger", "rtdb-token-issuer",
    "rtdb-cell-registers", "rtdb-cell-membership", "rtdb-sql-indexes",
    "rtdb-writer-index", "rtdb-writer-retention", "rtdb-identity-records", "rtdb-s3", "rtdb-iam",
)
TLS_OPT_IN = (
    "rtdb-identity-records", "rtdb-s3", "rtdb-iam", "rtdb-cell-registers", "rtdb-cell-membership",
    "rtdb-cell-custody", "rtdb-log", "rtdb-reclaim-ledger", "rtdb-erase-ledger",
)
ARROW_OPT_IN = CLIENT_TYPES + PLANNING + FORMAT_FREE + ("rtdb-operator-client",)
TLS = {"rtdb-identity", "rtdb-net", "rustls", "tokio-rustls", "rustls-webpki"}
CODECS = {"lz4_flex", "zstd", "zstd-sys"}
RELATIONAL_ENGINE = {"rtdb-eval", "rtdb-lang", "rtdb-plan"}
INDEX_SECTION_FREE = (
    "rtdb-history", "rtdb-frame-evidence", "rtdb-log", "rtdb-local-log", "rtdb-dr-recovery",
    "rtdb-pool-feed", "rtdb-served", "rtdb-cell-membership", "rtdb-cell-registers",
    "rtdb-operator-client",
)
INDEX_FREE = (*INDEX_SECTION_FREE, "rtdb-gc", "rtdb-reclaim-ledger")
SCHEMA_FREE = (*INDEX_FREE, "rtdb-catalog", "rtdb-erase-ledger", "rtdb-file-rewrite")
DEFAULT_EXCLUSIONS = {
    **{root: {"keyhome", "parquet", "rtdb-query-scan", "rtdb-writer"}
       for root in ("rtdb-embedded", "rtdb-ffi", "rtdb-ffi-sql")},
    **{root: {"rtdb-format", "zstd", "zstd-sys", "prost", "prost-types"} for root in FORMAT_FREE},
    **{root: CODECS | {"regex", "regex-syntax", "bijection-effects"} for root in PLANNING},
    **{root: {"prost", "prost-derive"} for root in (*CLIENT_TYPES, "rtdb-history")},
    "rtdb-client": {"rtdb-store", "rtdb-blob", "bijection-object-store", "rtdb-identity-records", "rcgen", "hyper", "hyper-util"},
    "rtdb-ipc": CODECS,
    "rtdb-arrow-ipc": CODECS,
    "rtdb-columnar": CODECS,
    "rtdb-scratch": {"tokio", "libc"},
    "rtdb-pgwire": {"rtdb-outbound", "logkeeper-net", "hyper", "hyper-util", "rustls", "tokio-rustls"},
    "rtdb-auth": {"bytes", "rtdb-outbound"},
    "rtdb-operator-client": {"rtdb-adapter-api"},
    "rtdb-cell-custody": {"rtdb-log", "rtdb-cell-registers"},
    "rtdb-effects": {"rtdb-buggify"},
    **{root: RELATIONAL_ENGINE | {
        "rtdb-cell-ingress", "rtdb-engine", "rtdb-host", "rtdb-query-scan", "rtdb-resolve", "rtdb-session", "rtdb-sql",
        "rtdb-sql-indexes", "rtdb-sql-syntax", "rtdb-xtql",
        "rtdb-flight-sql", "rtdb-native-api", "rtdb-pgwire",
    } for root in ("rtdb-deploy", "rtdb-host-config")},
    "rtdb-host": {"rtdb-cell-ingress"},
}
for root in ("rtdb-query", "rtdb-adapter-feeds", "rtdb-adapter-services", "rtdb-tx", "rtdb-writer", "rtdb-embedded", "rtdb-ffi-core", "rtdb-ffi", "rtdb-ffi-sql"):
    DEFAULT_EXCLUSIONS.setdefault(root, set()).update(RELATIONAL_ENGINE | {"regex"})
for root in TLS_OPT_IN:
    DEFAULT_EXCLUSIONS.setdefault(root, set()).update(TLS)
for root in SCHEMA_FREE:
    DEFAULT_EXCLUSIONS.setdefault(root, set()).add("rtdb-schema")
for root in INDEX_FREE:
    DEFAULT_EXCLUSIONS[root].update({"rtdb-index", "rtdb-geometry", "rtdb-text"})
for root in INDEX_SECTION_FREE:
    DEFAULT_EXCLUSIONS[root].add("rtdb-index-section")
DEFAULT_EXCLUSIONS["rtdb-cell-registers"].add("rtdb-recovery-proof")
DEFAULT_EXCLUSIONS["rtdb-format-keys"].add("lz4_flex")
DEFAULT_EXCLUSIONS["rtdb-unit-store"].add("rtdb-dr-recovery")
for root in CLIENT_TYPES:
    DEFAULT_EXCLUSIONS[root].add("rtdb-budget")
for root in ("rtdb-ffi", "rtdb-ffi-sql"):
    DEFAULT_EXCLUSIONS[root].add("rtdb-trust")
LIBRARY_ROOTS = frozenset({"rtdb-embedded"})
SIM_FEATURES = frozenset({
    "sim", "sim-wire", "buggify", "faults", "deterministic", "dst", "dst-fast-crypto", "sancov",
    "test-support", "test-fixtures", "test-util", "testing", "test-key",
})
TEST_PACKAGES = frozenset({"logkeeper-testkit", "rtdb-conformance", "rtdb-sim", "rtdb-testkit"})
# The crates that a bare `cargo build` leaves out: their normal or test dependencies enable simulation features.
HARNESSES = frozenset({"rtdb-acceptance", "rtdb-conformance", "rtdb-sim", "rtdb-testkit"})
# Memory media hold an ephemeral in-process database: the embedding library may carry them, the `rtdb` binary may not.
EMBEDDING_FREE = frozenset({"rtdb-cli"})
EMBEDDING_ONLY = frozenset({("rtdb-host", "memory")})
# The in-process engines, durable and in memory, which only the embedding library ships.
EMBEDDED_ENGINE = frozenset({"rtdb-embedded", "rtdb-engine-memory", "rtdb-local-log"})


def workspace_packages(meta):
    members = set(meta["workspace_members"])
    return {package["name"]: package for package in meta["packages"] if package["id"] in members}


class Closure(NamedTuple):
    requests: set[tuple[str, str]]
    reached: set[str]
    active: set[tuple[str, str]]


def closure(packages, root, *, extra_dependencies=(), root_features=None):
    """Follow normal links from the root and any additional direct dependencies selected for this check."""
    requests, reached, seen = set(), {root}, set()
    if root_features is None:
        root_features = set(packages[root].get("features", {}))
        if root in LIBRARY_ROOTS:
            root_features -= SIM_FEATURES
    pending = [(root, None), (root, "default")] + [(root, feature) for feature in sorted(root_features)]

    active = set()
    weak = {}

    def link(owner, dep, features=()):
        edge = (owner, dep.get("rename") or dep["name"])
        active.add(edge)
        reached.add(dep["name"])
        pending.append((dep["name"], None))
        if dep.get("uses_default_features", True):
            pending.append((dep["name"], "default"))
        pending.extend((dep["name"], feature) for feature in (*dep.get("features", ()), *features, *weak.pop(edge, ())))

    for dep in extra_dependencies:
        link(root, dep)

    while pending:
        name, feature = pending.pop()
        if (name, feature) in seen:
            continue
        seen.add((name, feature))
        if feature is not None:
            requests.add((name, feature))
        package = packages.get(name)
        if package is None:
            continue
        normal = {dep.get("rename") or dep["name"]: dep for dep in package["dependencies"] if dep["kind"] is None}
        if feature is None:
            for dep in normal.values():
                if not dep.get("optional", False):
                    link(name, dep)
            continue
        table = package.get("features", {})
        for item in table.get(feature, ()):
            if item.startswith("dep:"):
                if item[4:] in normal:
                    link(name, normal[item[4:]])
            elif "/" in item:
                alias, enabled = item.split("/", 1)
                if alias.endswith("?"):
                    alias = alias[:-1]
                    if (name, alias) not in active:
                        weak.setdefault((name, alias), set()).add(enabled)
                        continue
                if alias in normal:
                    link(name, normal[alias], (enabled,))
            elif item in table:
                pending.append((name, item))
            elif item in normal:
                link(name, normal[item])
    return Closure(requests, reached, active)


def problems(meta):
    packages = workspace_packages(meta)
    found = []
    for root, excluded in DEFAULT_EXCLUSIONS.items():
        if root not in packages:
            continue
        links = closure(packages, root, root_features=())
        if RELATIONAL_ENGINE <= excluded and ("rtdb-query", "persisted") in links.requests:
            found.append(f"{root} enables rtdb-query/persisted by default")
        for package in sorted(links.reached):
            if package in excluded or (root in ARROW_OPT_IN and (package.startswith("arrow-") or package == "rtdb-columnar")):
                found.append(f"{root} links {package} by default")
        if root in ("rtdb-ffi", "rtdb-ffi-sql", "rtdb-embedded"):
            for codec in ("lz4", "zstd"):
                if ("rtdb-arrow-ipc", codec) in links.requests:
                    found.append(f"{root} enables rtdb-arrow-ipc/{codec} by default")
        if root == "rtdb-host" and (root, "rtdb-crypto") in links.active:
            found.append("rtdb-host directly links rtdb-crypto by default")
    if "rtdb-host-config" in packages:
        servers = closure(packages, "rtdb-host-config", root_features=("servers",))
        if ("rtdb-query", "persisted") in servers.requests:
            found.append("rtdb-host-config/servers enables rtdb-query/persisted")
        for package in sorted(servers.reached & RELATIONAL_ENGINE):
            found.append(f"rtdb-host-config/servers links {package}")
    for package in sorted(packages):
        if packages.get(package, {}).get("features", {}).get("default"):
            found.append(f"{package} has nonempty default features")
    for root in PRODUCTION_ROOTS:
        if root not in packages:
            found.append(f"production root {root} is not a workspace package")
            continue
        links = closure(packages, root)
        for package, feature in sorted(links.requests):
            if feature in SIM_FEATURES:
                found.append(f"{root} reaches simulation or test feature {package}/{feature}")
            elif root in EMBEDDING_FREE and (package, feature) in EMBEDDING_ONLY:
                found.append(f"{root} reaches memory media feature {package}/{feature}")
        for package in sorted(links.reached & TEST_PACKAGES):
            found.append(f"{root} links test package {package}")
        if root in EMBEDDING_FREE:
            for package in sorted(links.reached & EMBEDDED_ENGINE):
                found.append(f"{root} links the embedded engine package {package}")
    return found


def default_member_problems(repo):
    """How the root's `default-members` differ from the workspace crates without HARNESSES."""
    crates = repo / "rust/crates"
    names = {path.parent.relative_to(repo).as_posix(): tomllib.loads(path.read_text())["package"]["name"]
             for path in crates.glob("*/Cargo.toml")}
    expected = {path for path, name in names.items() if name not in HARNESSES}
    listed = set(tomllib.loads((repo / "Cargo.toml").read_text())["workspace"].get("default-members", ()))
    return [f"default-members lacks {path}" for path in sorted(expected - listed)] \
        + [f"default-members names {path}" for path in sorted(listed - expected)]


def check(meta, repo=REPO):
    found = problems(meta) + default_member_problems(repo)
    for problem in found:
        print("production-features:", problem)
    return int(bool(found))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--meta", type=Path)
    args = parser.parse_args()
    sys.exit(check(json.loads(args.meta.read_text()) if args.meta else metadata(REPO)))
