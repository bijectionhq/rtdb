import hashlib
import json
import math
import os
import re
import subprocess
from pathlib import Path


MAX_JSON_BYTES = 64 * 1024 * 1024


def read_json(path, maximum=MAX_JSON_BYTES):
    path = Path(path)
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"evidence is not a regular, unredirected file: {path}")
    with path.open("rb") as stream:
        data = stream.read(maximum + 1)
    if len(data) > maximum:
        raise ValueError("evidence exceeds its byte limit")
    return json.loads(data, parse_constant=lambda value: (_ for _ in ()).throw(ValueError("nonfinite JSON number")))


def sha256(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def text(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be nonempty text")
    return value


def integer(value, name, minimum=0):
    if type(value) is not int or value < minimum:
        raise ValueError(f"{name} must be an integer >= {minimum}")
    return value


def number(value, name, minimum=0):
    if type(value) not in (int, float) or not math.isfinite(value) or value < minimum:
        raise ValueError(f"{name} must be a finite number >= {minimum}")
    return value


def digest_value(value, name):
    if not isinstance(value, str) or len(value) != 64 or any(char not in "0123456789abcdef" for char in value):
        raise ValueError(f"{name} must be a SHA256 digest")
    return value


def index(values, key, name):
    if not isinstance(values, list) or not values:
        raise ValueError(f"{name} must be a nonempty array")
    result = {}
    for value in values:
        identity = key(value)
        if identity in result:
            raise ValueError(f"duplicate {name} identity: {identity}")
        result[identity] = value
    return result


def artifact(root, reference):
    relative = Path(text(reference.get("path"), "artifact path"))
    root = Path(root).resolve()
    if relative.is_absolute() or any(part in (".", "..") for part in relative.parts):
        raise ValueError("artifact path must stay beneath its evidence root")
    path = root / relative
    cursor = root
    for part in relative.parts:
        cursor = cursor / part
        if cursor.is_symlink():
            raise ValueError("artifact path traverses a symbolic link")
    if not path.is_file() or sha256(path) != digest_value(reference.get("sha256"), "artifact digest"):
        raise ValueError("artifact is missing or differs from its retained digest")
    if "bytes" in reference and path.stat().st_size != integer(reference["bytes"], "artifact size"):
        raise ValueError("artifact size differs from its receipt")
    return path


def retained(root, path):
    path = Path(path)
    return {"path": str(path.relative_to(root)), "sha256": sha256(path), "bytes": path.stat().st_size}


FOREIGN_CONTRACTS = "contracts/foreign_contracts.json"
CLIENT_CONTRACT = "docs/endgame/CONTRACT.md"


def required_contracts(repository):
    """Read the public IDs selected by RTDB without interpreting any proof bodies."""
    from upstream_evidence import LEAVES, decoded

    leaves = decoded((repository / LEAVES).read_bytes())
    if not isinstance(leaves, dict):
        raise ValueError(f"{LEAVES} must map contract IDs to leaves")
    required = set(leaves)
    for path in sorted((repository / "verification/rtdb/dependencies").glob("*/area.json")):
        area = decoded(path.read_bytes())
        dependencies = area.get("contract_dependencies") if isinstance(area, dict) else None
        if not isinstance(dependencies, dict):
            raise ValueError(f"{path} must map contract dependencies to IDs")
        if FOREIGN_CONTRACTS in dependencies:
            names = dependencies[FOREIGN_CONTRACTS]
            if not isinstance(names, list) or not names or not all(isinstance(name, str) and name for name in names):
                raise ValueError(f"{path} must select public contract IDs")
            required.update(names)
    return required


def check_logkeeper_exports(repository, objects, revision):
    """Read only the linked commit's public contract documents, even in a dirty checkout."""
    from upstream_evidence import decoded

    env = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    env["GIT_NO_LAZY_FETCH"] = "1"

    def read(kind, name):
        try:
            return subprocess.check_output(
                ["git", "--no-replace-objects", "cat-file", kind, name], cwd=objects, env=env,
            )
        except subprocess.CalledProcessError as error:
            raise ValueError(f"missing Logkeeper contract input {name}") from error

    if read("-t", revision) != b"commit\n":
        raise ValueError(f"expected Logkeeper commit {revision}")
    export = decoded(read("blob", f"{revision}:{FOREIGN_CONTRACTS}"))
    if (not isinstance(export, dict) or export.get("schema") != "logkeeper/foreign-contracts/v1"
            or export.get("owner") != "logkeeper" or export.get("language") != "Verus"
            or not isinstance(export.get("contracts"), dict) or not export["contracts"]):
        raise ValueError(f"{FOREIGN_CONTRACTS} must be a Logkeeper v1 Verus contract export")
    for name in sorted(required_contracts(repository)):
        entry = export["contracts"].get(name)
        if not isinstance(entry, dict):
            raise ValueError(f"{FOREIGN_CONTRACTS} lacks contract {name}")
        for field in ("crate", "signature", "ensures"):
            text(entry.get(field), f"{name}.{field}")
    if not re.search(rb"\blogkeeper::LogBackend\b", read("blob", f"{revision}:{CLIENT_CONTRACT}")):
        raise ValueError(f"{CLIENT_CONTRACT} must specify logkeeper::LogBackend")
