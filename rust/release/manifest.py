#!/usr/bin/env python3
"""Assemble and check the release manifest of one RTDB source revision, addressed by its digest (round 28 G5).

The manifest names, for one clean source revision: the node image with its `io.rtdb.capabilities` label, the identity
issuer artifact, the Terraform module revision (`aws/terraform/rtdb-cell`, `aws/terraform/rtdb-pool`), the
default pool class's limits and sizing (`rtdb-pool`'s `pool-classes.json`), the Logkeeper contract version that the node
links, and the keeper module and keeper image beside it. RTDB and Logkeeper release on their own: the keepers have to
speak a contract version that this release accepts, and no commit of theirs has to be the one that the node links. The
Lean package and the linked Rust target one contract version, or no manifest is written. `proof` names what RTDB
assumes of that contract and what Logkeeper attests about each revision named here. Its schema is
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
from upstream_evidence import PERSISTED, Contract, assumptions, conformance, unique_fields

SCHEMA = HERE / "release-manifest.schema.json"
CAPABILITIES = HERE / "capabilities.json"
CAPABILITIES_LABEL = "io.rtdb.capabilities"
REVISION_LABEL = "org.opencontainers.image.revision"
LOGKEEPER_LABEL = "io.rtdb.logkeeper-revision"
PLATFORM = "linux/arm64"
RTDB_MODULES = "git::https://github.com/bijectionhq/rtdb.git"
MODULES = {"cell": "aws/terraform/rtdb-cell", "pool": "aws/terraform/rtdb-pool"}
LOGKEEPER_MODULE = "git::https://github.com/bijectionhq/logkeeper.git//deploy/terraform/logkeeper-cluster"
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
    check_logkeeper(manifest["logkeeper"], manifest["proof"])
    if manifest["node_image"]["reference"].rsplit("@", 1)[1] != manifest["node_image"]["digest"]:
        raise ValueError("the node image reference and digest differ")
    if manifest["node_image"]["capabilities"]["features"] != sorted(manifest["node_image"]["capabilities"]["features"]):
        raise ValueError("capability features must be sorted")
    if not manifest["issuer"]["file"].startswith(f"rtdb-identity-issuer-{manifest['rtdb']['version']}-"):
        raise ValueError("the issuer artifact is another version's")
    assumed = manifest["proof"]["assumptions"]
    if [entry["contract"] for entry in assumed] != sorted({entry["contract"] for entry in assumed}):
        raise ValueError("proof assumptions must be sorted and name each contract once")
    for name, entry in manifest["pool_classes"].items():
        if any(entry[service]["min"] > entry[service]["max"] for service in ("node", "worker", "followers")):
            raise ValueError(f"pool class {name} scales below where it starts")


def check_logkeeper(logkeeper, proof):
    """The rules between the linked contract, the keepers beside it, the Lean package and the attestations."""
    linked, accepted = logkeeper["contract"], logkeeper["accepted"]
    if accepted["maximum"] != linked or not max(1, linked - 1) <= accepted["minimum"] <= linked:
        raise ValueError("a release accepts keepers of its own Logkeeper contract and at most of the one before it")
    for what, entry in (("module", logkeeper["module"]), ("image", logkeeper["keeper_image"])):
        if not accepted["minimum"] <= entry["contract"] <= accepted["maximum"]:
            raise ValueError(f"the keeper {what} has a Logkeeper contract that this release does not accept")
    if proof["logkeeper"]["contract"] != linked:
        raise ValueError("the proofs and the linked code target different Logkeeper contracts")
    stated = {
        (logkeeper["revision"], linked),
        (logkeeper["module"]["ref"], logkeeper["module"]["contract"]),
        (logkeeper["keeper_image"]["revision"], logkeeper["keeper_image"]["contract"]),
        (proof["logkeeper"]["declared"], linked),
        (proof["logkeeper"]["resolved"], linked),
    }
    versions = dict(stated)
    if len(versions) != len(stated):
        raise ValueError("one Logkeeper revision has two contract versions")
    attested = proof["conformance"]
    if [entry["revision"] for entry in attested] != sorted(versions):
        raise ValueError("the conformance entries must be sorted and name each Logkeeper revision of the release once")
    for entry in attested:
        if entry["contract"] != versions[entry["revision"]]:
            raise ValueError(f"Logkeeper {entry['revision']} has two contract versions")
        if (entry["state"] == "attested") != ("attester" in entry) or ("attester" in entry) != ("sha256" in entry):
            raise ValueError(f"Logkeeper {entry['revision']}: an attested revision names its attester and document")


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


def persisted_logkeeper_ref(repository):
    ledger = json.loads((repository / PERSISTED).read_bytes(), object_pairs_hook=unique_fields)
    return ledger["revision"]


def proof_logkeeper_selection(repository):
    """The Logkeeper source the RTDB proof package declares in `lakefile.lean` and the one its frozen
    `lake-manifest.json` resolved: `{"declared": rev, "resolved": rev}`.

    It raises only when either file fails to name one exact direct Logkeeper commit.
    """
    proof = repository / "verification/rtdb"
    manifest = json.loads((proof / "lake-manifest.json").read_bytes(), object_pairs_hook=unique_fields)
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


def keeper_image(image_digest, inspection, contract):
    """The keeper image, at the revision its own label states and with a contract that this release accepts."""
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", image_digest):
        raise ValueError("give the keeper image as sha256:<digest>")
    revision = image_labels(inspection).get(REVISION_LABEL)
    if not isinstance(revision, str) or not re.fullmatch(r"[0-9a-f]{40}", revision):
        raise ValueError("the keeper image states no full Logkeeper revision")
    return {"digest": image_digest, "revision": revision, "contract": contract.keeper(revision, "the keeper image")}


def issuer(path, version):
    path = Path(path)
    if path.name != f"rtdb-identity-issuer-{version}-linux-arm64.zip":
        raise ValueError("the issuer artifact is not this version's")
    sha256 = digest(path)
    recorded = path.with_name(path.name + ".sha256")
    if recorded.is_file() and recorded.read_text().split()[0] != sha256:
        raise ValueError("the issuer artifact differs from its recorded .sha256")
    return {"file": path.name, "sha256": sha256}


def proof_target(repository, contract):
    """The Logkeeper source of the Lean package, which has to state the contract that the linked Rust implements."""
    selection = proof_logkeeper_selection(repository)
    contract.same(selection["declared"], "the Lean declaration")
    return {**selection, "contract": contract.same(selection["resolved"], "the resolved Lean package")}


def assemble(repository, version, node_reference, node_inspection, issuer_path, keeper_digest, keeper_inspection,
             attestations=()):
    if git(repository, "status", "--porcelain", "--untracked-files=all"):
        raise ValueError("a release manifest requires a clean source checkout")
    revision = git(repository, "rev-parse", "HEAD")
    logkeeper = selected_logkeeper_revision(repository)
    contract = Contract(repository, logkeeper)
    module = composed_logkeeper_ref(repository)
    keepers = keeper_image(keeper_digest, keeper_inspection, contract)
    proofs = proof_target(repository, contract)
    capabilities = declared_capabilities(repository / "rust/release/capabilities.json")
    manifest = {
        "schema_version": 4,
        "rtdb": {"revision": revision, "version": version},
        "node_image": node_image(node_reference, node_inspection, revision, logkeeper, capabilities),
        "issuer": issuer(issuer_path, version),
        "modules": {"source": RTDB_MODULES, "revision": revision, **{
            name: {"path": path, "tree": git(repository, "rev-parse", f"{revision}:{path}")} for name, path in MODULES.items()
        }},
        "pool_classes": pool_classes(repository),
        "logkeeper": {
            "contract": contract.version,
            "accepted": {"minimum": contract.oldest_keeper, "maximum": contract.version},
            "revision": logkeeper,
            "module": {"source": LOGKEEPER_MODULE, "ref": module, "contract": contract.keeper(module, "the keeper module")},
            "keeper_image": keepers,
        },
        "proof": {
            "logkeeper": proofs,
            "assumptions": assumptions(repository),
            "conformance": conformance(
                contract, {logkeeper, module, keepers["revision"], proofs["declared"], proofs["resolved"]}, attestations),
        },
    }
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
    parser.add_argument("--logkeeper-attestation", type=Path, action="append", default=[],
                        help="A Logkeeper contract attestation, beside its .sig; repeat it for each revision. A revision without one is recorded as unattested")
    parser.add_argument("--output", type=Path, required=True, help="A directory that does not exist yet")
    args = parser.parse_args()
    manifest = assemble(
        REPOSITORY, args.version, args.node_image, json.loads(args.node_image_config.read_text()), args.issuer,
        args.keeper_image_digest, json.loads(args.keeper_image_config.read_text()), args.logkeeper_attestation,
    )
    print(write_manifest(args.output, manifest))


if __name__ == "__main__":
    main()
