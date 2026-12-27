#!/usr/bin/env python3
"""Assemble and check the release manifest of one RTDB source revision, addressed by its digest (round 28 G5).

The manifest names, for one clean source revision: the node image with its `io.rtdb.capabilities` label, the identity
issuer artifact, the Terraform module revision (`aws/terraform/rtdb-cell`, `aws/terraform/rtdb-pool`), the
default pool class's limits and sizing (`rtdb-pool`'s `pool-classes.json`), the keeper fleet's Logkeeper source and
keeper image, and, apart from those linked and deployed identities, the Logkeeper sources RTDB's proofs rest on: the
Lean package's declared and resolved commits, the Logkeeper evidence store commit read with its signed history against
every retained head, and each foreign contract's upstream record state. Its schema is
`release-manifest.schema.json`. The address is the SHA-256 of the exact JSON file. Assembling it publishes nothing.
"""

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from build import declared_capabilities, selected_logkeeper_revision
from release_support import REPOSITORY, digest, git
from upstream_evidence import CLAIM_STATES, SOUND_HISTORIES, account, binding

SCHEMA = HERE / "release-manifest.schema.json"
CAPABILITIES = HERE / "capabilities.json"
CAPABILITIES_LABEL = "io.rtdb.capabilities"
REVISION_LABEL = "org.opencontainers.image.revision"
LOGKEEPER_LABEL = "io.rtdb.logkeeper-revision"
PLATFORM = "linux/arm64"
RTDB_MODULES = "git::https://github.com/bijectionhq/rtdb.git"
MODULES = {"cell": "aws/terraform/rtdb-cell", "pool": "aws/terraform/rtdb-pool"}
LOGKEEPER_MODULE = "git::https://github.com/bijectionhq/logkeeper.git//deploy/terraform/logkeeper-cluster"
PERSISTED = "tools/crate-graph/logkeeper-persisted.json"
POOL_CLASSES = "pool-classes.json"


def canonical(value):
    """The bytes a manifest's digest covers: keys sorted, no insignificant whitespace, UTF-8."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def manifest_digest(payload: bytes) -> str:
    return "sha256:" + hashlib.sha256(payload).hexdigest()


def conforms(value, schema, root, path="$"):
    """Check `value` against the subset of JSON Schema the manifest schema uses; raise ValueError on the first breach."""
    if "$ref" in schema:
        name = schema["$ref"].removeprefix("#/$defs/")
        return conforms(value, root["$defs"][name], root, path)
    if "const" in schema and value != schema["const"]:
        raise ValueError(f"{path} must be {schema['const']!r}")
    if "enum" in schema and value not in schema["enum"]:
        raise ValueError(f"{path} must be one of {schema['enum']}")
    kind = schema.get("type")
    if kind == "object":
        if not isinstance(value, dict):
            raise ValueError(f"{path} must be an object")
        missing = [key for key in schema.get("required", []) if key not in value]
        if missing:
            raise ValueError(f"{path} lacks {missing}")
        properties, additional = schema.get("properties", {}), schema.get("additionalProperties")
        if not isinstance(additional, dict) and set(value) - set(properties):
            raise ValueError(f"{path} has unknown {sorted(set(value) - set(properties))}")
        for key, item in value.items():
            conforms(item, properties.get(key, additional), root, f"{path}.{key}")
    elif kind == "array":
        if not isinstance(value, list):
            raise ValueError(f"{path} must be an array")
        if schema.get("uniqueItems") and len({json.dumps(item, sort_keys=True) for item in value}) != len(value):
            raise ValueError(f"{path} repeats an item")
        for index, item in enumerate(value):
            conforms(item, schema.get("items", {}), root, f"{path}[{index}]")
    elif kind == "string":
        if not isinstance(value, str):
            raise ValueError(f"{path} must be a string")
    elif kind == "boolean":
        if not isinstance(value, bool):
            raise ValueError(f"{path} must be a boolean")
    elif kind == "integer":
        if not isinstance(value, int) or isinstance(value, bool):
            raise ValueError(f"{path} must be an integer")
        if "minimum" in schema and value < schema["minimum"]:
            raise ValueError(f"{path} must be at least {schema['minimum']}")
    if "pattern" in schema and not re.search(schema["pattern"], value):
        raise ValueError(f"{path} does not match {schema['pattern']}")


def check(manifest, schema=None):
    """Check a manifest against the checked-in schema and its cross-entry rules."""
    schema = schema if schema is not None else json.loads(SCHEMA.read_text())
    conforms(manifest, schema, schema)
    revision = manifest["rtdb"]["revision"]
    if manifest["modules"]["revision"] != revision:
        raise ValueError("the modules come from another source revision than the manifest")
    if (manifest["modules"]["cell"]["path"], manifest["modules"]["pool"]["path"]) != (MODULES["cell"], MODULES["pool"]):
        raise ValueError("the manifest names the wrong module directories")
    if manifest["logkeeper"]["module"]["ref"] != manifest["logkeeper"]["revision"]:
        raise ValueError("the keeper fleet's upstream module is not at the locked Logkeeper revision")
    if manifest["node_image"]["reference"].rsplit("@", 1)[1] != manifest["node_image"]["digest"]:
        raise ValueError("the node image reference and digest differ")
    if manifest["node_image"]["capabilities"]["features"] != sorted(manifest["node_image"]["capabilities"]["features"]):
        raise ValueError("capability features must be sorted")
    if not manifest["issuer"]["file"].startswith(f"rtdb-identity-issuer-{manifest['rtdb']['version']}-"):
        raise ValueError("the issuer artifact is another version's")
    assumed = manifest["proof"]["assumptions"]
    if [entry["contract"] for entry in assumed] != sorted({entry["contract"] for entry in assumed}):
        raise ValueError("proof assumptions must be sorted and name each contract once")
    if any(entry["revision"] != manifest["logkeeper"]["revision"] for entry in assumed):
        raise ValueError("a proof assumption is judged at another Logkeeper revision than the one RTDB links")
    check_evidence(manifest["proof"]["evidence"], assumed)
    for name, entry in manifest["pool_classes"].items():
        if any(entry[service]["min"] > entry[service]["max"] for service in ("node", "worker", "followers")):
            raise ValueError(f"pool class {name} scales below where it starts")


def check_evidence(evidence, assumed):
    """The rules between the evidence store read, its signed history and the assumptions judged from it."""
    history = evidence["history"]["state"]
    sound = history in SOUND_HISTORIES
    retained = evidence["history"]["retained"]
    released = [{"genesis": entry.get("genesis"), "head": entry["head"]} for entry in retained if entry["source"] == "previous-release"]
    if any(("genesis" in entry) == (entry["source"] == "logkeeper-retired") for entry in retained):
        raise ValueError("every retained checkpoint names its genesis, and a retirement boundary names none")
    if any(sum(entry["source"] == source for entry in retained) > 1 for source in ("rtdb", "logkeeper")):
        raise ValueError("RTDB and Logkeeper each retain one evidence checkpoint")
    if ("commit" in evidence) == (history == "unread") or ("statement" in evidence) != sound:
        raise ValueError(f"evidence history {history} contradicts the store commit or head statement it names")
    if history == "first-contact" and retained or history in ("extends", "rewound") and not retained:
        raise ValueError(f"evidence history {history} contradicts its retained heads")
    held = {key: evidence["statement"][key] for key in ("genesis", "head")} if sound else released[-1] if released else None
    if evidence.get("checkpoint") != held:
        raise ValueError("only a sound evidence history moves the retained checkpoint")
    for entry in assumed:
        contract, state, records = entry["contract"], entry["state"], entry["records"]
        outcomes = {record["outcome"] for record in records}
        if not sound and state != ("unknown" if history == "unread" else history):
            raise ValueError(f"{contract}: judged over an evidence history that is {history}")
        if sound and state == "rewound":
            raise ValueError(f"{contract}: rewound contradicts the evidence history {history}")
        if state in CLAIM_STATES and outcomes != {"failed" if state == "failed" else "passed"}:
            raise ValueError(f"{contract}: a claim state rests on counted records that all have its outcome")
        if state == "conflict" and outcomes != {"passed", "failed"}:
            raise ValueError(f"{contract}: a conflict carries the records that disagree")
        if records and state not in (*CLAIM_STATES, "conflict"):
            raise ValueError(f"{contract}: {state} says that no record counts, yet it carries one")
        if ("toolchain" in entry) != bool(records):
            raise ValueError(f"{contract}: the toolchain pin is the one its counted records ran on")
        if any(record["outcome"] == "passed" and not any(one["trusted"] for one in record["admitted"]) for record in records):
            raise ValueError(f"{contract}: a passed record counts only when a trusted statement admitted it")
        if state in ("premised", "current") and (state == "premised") != bool(binding(entry["premises"], entry["functions"])):
            raise ValueError(f"{contract}: a claim is current only when no premise on a relied function is left to RTDB")
        results = {record["result"] for record in records}
        for premise in entry["premises"]:
            if hashlib.sha256(premise["statement"].encode()).hexdigest() != premise["sha256"] or not set(premise["results"]) <= results:
                raise ValueError(f"{contract}: a premise is identified by its exact text and stated by a counted record")


def pool_classes(repository):
    """The `default` pool class's limits and sizing, from `rtdb-pool`'s `pool-classes.json` (its `sources` cite each
    number and stay in the file): what `rtdb-pool` runs for a limit or size that neither its root nor its class states."""
    published = json.loads((repository / MODULES["pool"] / POOL_CLASSES).read_text())
    if published.get("schema_version") != 2:
        raise ValueError("pool-classes.json must be schema_version 2")
    return published["classes"]


def composed_logkeeper_ref(repository):
    """The upstream source of the keeper fleet included in the cell module tree."""
    cell = repository / MODULES["cell"]
    text = (cell / "keepers.tf").read_text()
    sources = re.findall(r'^\s*source\s*=\s*"([^"]+)"', text, re.MULTILINE)
    if sources != ["./keeper-fleet"]:
        raise ValueError("rtdb-cell must compose its issuer-backed keeper fleet")
    upstream = (cell / "keeper-fleet" / "UPSTREAM").read_text().strip()
    match = re.fullmatch(re.escape(LOGKEEPER_MODULE) + r"\?ref=([0-9a-f]{40})", upstream)
    if match is None:
        raise ValueError("the keeper fleet must record its full upstream Logkeeper commit ref")
    return match[1]


def unique_pin_fields(pairs):
    fields = {}
    for key, value in pairs:
        if key in fields:
            raise ValueError(f"duplicate Logkeeper selection field {key!r}")
        fields[key] = value
    return fields


def persisted_logkeeper_ref(repository):
    ledger = json.loads((repository / PERSISTED).read_bytes(), object_pairs_hook=unique_pin_fields)
    return ledger["revision"]


def proof_logkeeper_selection(repository):
    """The Logkeeper source the RTDB proof package declares in `lakefile.lean` and the one its frozen
    `lake-manifest.json` resolved, as two separate facts: `{"declared": rev, "resolved": rev}`.

    It raises only when either file fails to name one exact direct Logkeeper commit.
    """
    proof = repository / "verification/rtdb"
    manifest = json.loads((proof / "lake-manifest.json").read_bytes(), object_pairs_hook=unique_pin_fields)
    requirements = re.findall(
        r'^require\s+logkeeper\s+from\s+git\s+"https://github\.com/bijectionhq/logkeeper"\s*'
        r'@\s*"([0-9a-f]{40})"\s*/\s*"verification/lean"\s*$',
        (proof / "lakefile.lean").read_text(), re.MULTILINE,
    )
    packages = [package for package in manifest["packages"] if package["name"] == "logkeeper"]
    if len(requirements) == 1 and len(packages) == 1:
        package = packages[0]
        revision = package.get("rev")
        if (package.get("type") == "git"
                and package.get("url") == "https://github.com/bijectionhq/logkeeper"
                and package.get("subDir") == "verification/lean"
                and package.get("inherited") is False
                and isinstance(revision, str) and re.fullmatch(r"[0-9a-f]{40}", revision)
                and revision == package.get("inputRev")):
            return {"declared": requirements[0], "resolved": revision}
    raise ValueError("the RTDB proof declaration and manifest must each select one exact direct Logkeeper commit")


def proof_logkeeper_ref(repository):
    """The Logkeeper source that the RTDB proof package imports, when its declaration and manifest agree."""
    selection = proof_logkeeper_selection(repository)
    if selection["declared"] != selection["resolved"]:
        raise ValueError("the RTDB proof declaration and manifest must select the same exact Logkeeper commit")
    return selection["resolved"]


def image_labels(inspection, platform=PLATFORM):
    """The OCI labels of an image config, as `docker buildx imagetools inspect --format '{{json .Image}}'` prints it:
    one config, or a map from platform to config for a multi-platform index."""
    config = inspection
    if platform in inspection:
        config = inspection[platform]
    if config.get("os") is not None and f"{config['os']}/{config['architecture']}" != platform:
        raise ValueError(f"the image is not {platform}")
    labels = config.get("config", config.get("Config", {})).get("Labels")
    if not isinstance(labels, dict):
        raise ValueError("the image config carries no labels")
    return labels


def node_image(reference, inspection, revision, logkeeper, capabilities):
    match = re.fullmatch(r"[^\s@]+@(sha256:[0-9a-f]{64})", reference)
    if match is None:
        raise ValueError("pin the node image by repository@sha256 digest")
    labels = image_labels(inspection)
    if labels.get(REVISION_LABEL) != revision:
        raise ValueError("the node image was built from another source revision")
    if labels.get(LOGKEEPER_LABEL) != logkeeper:
        raise ValueError("the node image links another Logkeeper revision than Cargo.lock")
    try:
        attested = json.loads(labels.get(CAPABILITIES_LABEL))
    except (TypeError, ValueError):
        attested = None
    if attested != capabilities:
        raise ValueError("the node image's capabilities label differs from capabilities.json at its revision")
    return {"reference": reference, "digest": match[1], "platform": PLATFORM, "capabilities": capabilities}


def keeper_image(image_digest, inspection, logkeeper):
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", image_digest):
        raise ValueError("give the keeper image as sha256:<digest>")
    if image_labels(inspection).get(REVISION_LABEL) != logkeeper:
        raise ValueError("the keeper image was built from another Logkeeper revision than Cargo.lock")
    return {"digest": image_digest}


def issuer(path, version):
    path = Path(path)
    if path.name != f"rtdb-identity-issuer-{version}-linux-arm64.zip":
        raise ValueError("the issuer artifact is not this version's")
    sha256 = digest(path)
    recorded = path.with_name(path.name + ".sha256")
    if recorded.is_file() and recorded.read_text().split()[0] != sha256:
        raise ValueError("the issuer artifact differs from its recorded .sha256")
    return {"file": path.name, "sha256": sha256}


def proof(repository, logkeeper, logkeeper_git=None, previous=()):
    """The Logkeeper sources RTDB's proofs rest on, recorded rather than required equal to the linked `logkeeper`:
    the Lean package's declared and resolved commits, the Logkeeper evidence store commit read from `logkeeper_git`
    with its signed history against every retained head (`previous` holds the `evidence` of earlier manifests, newest
    last), and each foreign contract's upstream records judged at `logkeeper` (unknown without a store)."""
    return {"logkeeper": proof_logkeeper_selection(repository), **account(repository, logkeeper, logkeeper_git, previous)}


def assemble(repository, version, node_reference, node_inspection, issuer_path, keeper_digest, keeper_inspection,
             logkeeper_git=None, previous=()):
    if git(repository, "status", "--porcelain", "--untracked-files=all"):
        raise ValueError("a release manifest requires a clean source checkout")
    revision = git(repository, "rev-parse", "HEAD")
    logkeeper = selected_logkeeper_revision(repository)
    if composed_logkeeper_ref(repository) != logkeeper:
        raise ValueError("the keeper fleet is based on another Logkeeper revision than Cargo.lock pins")
    if persisted_logkeeper_ref(repository) != logkeeper:
        raise ValueError("the persisted-name declaration pins another Logkeeper revision than Cargo.lock")
    capabilities = declared_capabilities(repository / "rust/release/capabilities.json")
    manifest = {
        "schema_version": 3,
        "rtdb": {"revision": revision, "version": version},
        "node_image": node_image(node_reference, node_inspection, revision, logkeeper, capabilities),
        "issuer": issuer(issuer_path, version),
        "modules": {"source": RTDB_MODULES, "revision": revision, **{
            name: {"path": path, "tree": git(repository, "rev-parse", f"{revision}:{path}")} for name, path in MODULES.items()
        }},
        "pool_classes": pool_classes(repository),
        "logkeeper": {
            "revision": logkeeper,
            "module": {"source": LOGKEEPER_MODULE, "ref": logkeeper},
            "keeper_image": keeper_image(keeper_digest, keeper_inspection, logkeeper),
        },
        "proof": proof(repository, logkeeper, logkeeper_git, [earlier["proof"]["evidence"] for earlier in previous]),
    }
    return manifest


def read_manifest(path):
    """A published manifest, checked against the address its file name carries before it is decoded."""
    path = Path(path)
    payload = path.read_bytes()
    if path.name != f"rtdb-release-manifest-{manifest_digest(payload).removeprefix('sha256:')}.json":
        raise ValueError(f"{path.name} does not name the digest of its bytes")
    manifest = json.loads(payload)
    if canonical(manifest) != payload:
        raise ValueError(f"{path.name} is not canonical JSON")
    check(manifest)
    return manifest


def write_manifest(output, manifest):
    check(manifest)
    payload = canonical(manifest)
    address = manifest_digest(payload)
    output.mkdir(parents=True, exist_ok=False)
    (output / f"rtdb-release-manifest-{address.removeprefix('sha256:')}.json").write_bytes(payload)
    return address


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True, help="The release version, as in the issuer artifact's name")
    parser.add_argument("--node-image", required=True, help="The pushed node image, repository@sha256:<digest>")
    parser.add_argument("--node-image-config", type=Path, required=True,
                        help="`docker buildx imagetools inspect --format '{{json .Image}}'` of --node-image")
    parser.add_argument("--issuer", type=Path, required=True, help="The rtdb-identity-issuer zip, beside its .sha256")
    parser.add_argument("--keeper-image-digest", required=True, help="The Logkeeper keeper image index digest, sha256:<digest>")
    parser.add_argument("--keeper-image-config", type=Path, required=True,
                        help="`docker buildx imagetools inspect --format '{{json .Image}}'` of the keeper image")
    parser.add_argument("--logkeeper-git", type=Path,
                        help="A Git database holding the Logkeeper commit Cargo.lock pins, the history up to every trust revision (logkeeper-evidence.json and each --previous) and refs/logkeeper/evidence; without it every upstream proof record is unknown")
    parser.add_argument("--previous", type=Path, action="append", default=[],
                        help="An earlier release's rtdb-release-manifest-<hex>.json, whose evidence checkpoint the store's history must hold and whose trust revision this one's must contain; repeat it for every release, newest last")
    parser.add_argument("--output", type=Path, required=True, help="A directory that does not exist yet")
    args = parser.parse_args()
    manifest = assemble(
        REPOSITORY, args.version, args.node_image, json.loads(args.node_image_config.read_text()), args.issuer,
        args.keeper_image_digest, json.loads(args.keeper_image_config.read_text()), args.logkeeper_git,
        [read_manifest(path) for path in args.previous],
    )
    print(write_manifest(args.output, manifest))


if __name__ == "__main__":
    main()
