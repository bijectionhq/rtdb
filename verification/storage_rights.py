#!/usr/bin/env python3
"""Compares what the code can send to storage, keys and the witness with what the Terraform text grants.

- The acts are in `rust/crates/iam/src/acts.rs`, the table beside them in `storage_rights.rs`. Direct SDK requests come from
  each adapter's `acts.rs`. For the shared client we check the local port calls and the IAM envelope of each operation.
  We cannot see which requests the external implementation makes within that envelope.
- An act without a grant is an error: the call is refused for ever. A grant without an act is an error: it is more right than
  the process needs. `KNOWN` holds the differences that stay, each with its reason. A known difference that is gone is an error.
- The Terraform text is read by `terraform_text.py` for one cell, its partner cell and one member account. Terraform does not run.
- Each act becomes one request, judged as AWS judges it: a denial wins, and across accounts both sides must allow.
- Keeper requests come exclusively from the storage contract pinned in contracts/topology.json.
- The condition keys of a request are those that AWS documents. This script does not ask AWS.
"""

import argparse
from collections import Counter
from fnmatch import fnmatchcase
from functools import cache
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from logkeeper_sources import keeper_sources  # noqa: E402
from terraform_text import Module  # noqa: E402

ACTS = "rust/crates/iam/src/acts.rs"
SENDERS = ("rust/crates/s3/src/acts.rs", "rust/crates/deploy/src/aws_dr/acts.rs")
TABLE = "rust/crates/iam/src/storage_rights.rs"
TOPOLOGY = "contracts/topology.json"
HOME, PARTNER, MEMBER = "111111111111", "222222222222", "333333333333"
SERVING, RECOVERY = "eu-west-1", "eu-central-1"
ORGANIZATION = "o-abcdefghij/r-abcd/ou-abcd-efghijkl/"
DUE_SIGNING = "727464622f6b6579686f6d652f6475652d7369676e696e672f763100"

# An SDK call outside `SENDERS`, with its reason.
OUTSIDE = {
    ("rust/crates/s3/src/registers.rs", "get_object"): "the issuer reads the registers bucket, whose table is iam.rs",
}

# The shared object client sends its own requests, so `SENDERS` do not see them. Each place that makes such a client or asks a bucket's
# versioning through one is here, with the rows of the table that hold what it sends. A new one is an error until it is here.
PROVIDER = "rust/crates/blob/src/provider.rs"
OPEN = "rust/crates/s3/src/open.rs"
# A change of port requires reviewing the corresponding IAM rows. The envelope includes
# multipart cleanup and version/retention rights even where a bucket rejects those operations.
PORT_ACTS = {
    "get": {"GetObject"},
    "get_if_changed": {"GetObject"},
    "range_get": {"GetObject"},
    "put_if": {"CreateObject", "ReplaceObject"},
    "list_prefix": {"ListObjects"},
    "put_if_none_match": {"CreateObject"},
    "put_if_match": {"ReplaceObject"},
    "delete": {"DeleteObjectTagged", "ListObjectVersions", "DeleteObjectVersion", "GetObjectRetention"},
    "multipart_upload": {"CreateMultipartUpload", "UploadPart", "CompleteMultipartUpload", "AbortMultipartUpload", "ListParts"},
}
WRAPPED = {
    (OPEN, "S3Objects::new"): (1, "Data: READ_STORE, WRITE_STORE and ERASE_STORE"),
    (OPEN, ".versioning"): (1, "OPEN_STORE"),
    ("rust/crates/deploy/src/providers/key_home.rs", "S3Objects::new"): (1, "History and the buckets of both key homes"),
    ("rust/crates/deploy/src/providers/key_home/companion.rs", "S3Objects::new"): (1, "the key buckets, for BucketKeyService"),
    ("rust/crates/deploy/src/providers/keepers.rs", "S3Objects::new"): (1, "Logkeeper's registers bucket, covered by its client policies"),
    ("rust/crates/deploy/src/providers/head_look.rs", "S3Objects::new"): (1, "Logkeeper's registers bucket, covered by its client policies"),
    ("rust/crates/deploy/src/providers/key_home.rs", ".versioning"): (1, "OPEN_HOME"),
    ("rust/crates/deploy/src/providers/key_home/companion.rs", ".versioning"): (1, "OPEN_KEYS"),
    ("rust/crates/cell-custody/src/second_key_bucket.rs", ".versioning"): (2, "OPEN_KEYS, for a node's second key bucket"),
}
# Media of tests and simulations, which reach no AWS.
SIMULATED = {
    "rust/crates/keys/src/memory.rs",
    "rust/crates/host/src/memory.rs", "rust/crates/keys/src/compartment.rs",
}

# An act that no role sends, with its reason.
NOWHERE = {"PutObjectRetention": "the data opener refuses buckets with Object Lock"}

# (role, act or right, place or statement): the reason why the difference stays. A right that no act needs has its statement here.
KNOWN = {
    ("Node", "GetObjectRetention", "Data"): "the node asks it only to name the cause of a refused deletion, and the data bucket has no Object Lock",
    ("RecoveryNode", "GetObject", "SourceHistory"):
        "a grant would let a partner read before a loss is declared; storage.md, `What has to be built before recovery opens`",
    ("Follower", "s3:GetObject", "KeyObjectsRead"):
        "a follower opens no recovery bucket; it shares the node's statement, because a second one passes S3's 20 KiB for a key bucket policy",
    ("Follower", "s3:GetObject", "MemberFollowerNodeKeyObjectsRead"): "as `KeyObjectsRead`",
    ("Node", "blind write", "data"):
        "a part of an upload carries no condition and needs the same right; a denial of writes without a condition that exempts the acts "
        "of an upload (`s3:ObjectCreationOperation`) looks possible and is not built",
    ("Worker", "blind write", "data"): "as the node",
}


def senders(root):
    """The text of the files that send the acts."""
    return "\n".join((root / name).read_text() for name in SENDERS)


def rust_sets(root):
    """The acts with their rights, and the rows of the table."""
    text = (root / ACTS).read_text()
    rights = dict(re.findall(r'Self::(\w+) => "([^"]+)"', text))
    variants = re.findall(r"^    (\w+),$", text[text.index("pub enum Act {"):text.index("impl Act")], re.M)
    functions = re.findall(r"^pub fn (\w+)\(", senders(root), re.M)
    table = (root / TABLE).read_text()
    sets = {name: re.findall(r"Act::(\w+)", acts) for name, acts in re.findall(r"^const (\w+): &\[Act\] = &\[([^\]]*)\];$", table, re.M)}
    start = table.index("pub const TABLE")
    body = table[start:table.index("\n];", start)]
    rows = [(role, place, act) for role, place, name in re.findall(r"^    \(Role::(\w+), Place::(\w+), (\w+)\),$", body, re.M) for act in sets[name]]
    if any(role == "Keeper" for role, _, _ in rows):
        raise SystemExit(f"{TABLE}: keeper requests belong in the upstream storage contract")
    if body.count("Role::") != len(re.findall(r"^    \(Role::(\w+), Place::(\w+), (\w+)\),$", body, re.M)):
        raise SystemExit(f"{TABLE}: a row is not on one line")
    keeper_table = table.split("pub const LOGKEEPER_KEEPER", 1)[1].split("\n];", 1)[0]
    declared = [("Keeper", place, act) for place, name in re.findall(r"\(Role::Keeper, Place::(\w+), (\w+)\)", keeper_table) for act in sets[name]]
    return rights, variants, functions, rows, declared


def code_faults(root, rights, variants, functions, rows):
    """Every SDK call is an act, and every act is sent and has its rows."""
    snake = {act: re.sub(r"(?<!^)(?=[A-Z])", "_", act).lower() for act in variants}
    faults = [f"{ACTS}: {act} has no right" for act in variants if act not in rights]
    # Keeper labels and bucket posture use the shared client too. Keep checking
    # every direct sender, including GetObject which also has a port implementation.
    delegated = {"HeadObject", "GetBucketVersioning"}.union(*PORT_ACTS.values()) - {"GetObject"}
    for act in sorted((delegated | NOWHERE.keys()) - snake.keys()):
        faults.append(f"{ACTS}: no act for {act} in the shared client policy")
    for act, name in snake.items():
        if act in delegated or act in NOWHERE:
            if name in functions:
                faults.append(f"{ACTS}: {act} has a direct sender outside its shared client policy")
        elif name not in functions:
            faults.append(f"{ACTS}: {act} has no function {name}")
    faults += [f"{ACTS}: the function {name} of {' or '.join(SENDERS)} has no act" for name in functions if name not in snake.values()]
    calls = {name for name in re.findall(r"client\.(\w+)\(\)", senders(root))}
    # A direct SDK call must not bypass the port just because its adapter disappeared.
    calls.update({"head_object", "list_objects_v2", "list_object_versions", "put_object", "delete_object",
                  "create_multipart_upload", "upload_part", "complete_multipart_upload", "abort_multipart_upload",
                  "list_parts", "get_object_retention", "put_object_retention", "get_bucket_versioning"})
    pattern = re.compile(rf"\.\s*({'|'.join(sorted(calls))})\(\)")
    used, outside, wrapped = set(), set(), Counter()
    port_calls = set()
    for path in sorted((root / "rust/crates").glob("*/src/**/*.rs")):
        name = str(path.relative_to(root))
        if name in SENDERS or "/tests" in name or "contract" in path.name:
            continue
        text = re.split(r"^\s*#\[cfg\(test\)\]\s*\n\s*(?:pub(?:\([^)]*\))? )?mod ", path.read_text(), maxsplit=1, flags=re.M)[0]
        if name == PROVIDER:
            port_calls.update(re.findall(r"\bstore\.(\w+)\(", text))
        if name not in SIMULATED:
            wrapped.update((name, call) for call in re.findall(r"(S3Objects::new|\.versioning)\(", text))
        if "aws_sdk_" not in text and "acts::" not in text:
            continue
        used |= set(re.findall(r"\bacts::(\w+)\(", text))
        for call in pattern.findall(text):
            outside.add((name, call))
            if (name, call) not in OUTSIDE:
                faults.append(f"{name}: `{call}` is sent outside {' and '.join(SENDERS)}")
    faults += [f"{name}: `{call}` is listed in OUTSIDE and is gone" for name, call in OUTSIDE if (name, call) not in outside]
    for method in sorted(port_calls - PORT_ACTS.keys() - {"as_ref", "clone"}):
        faults.append(f"{PROVIDER}: review the storage acts of store.{method}")
    for method in sorted(PORT_ACTS.keys() - port_calls):
        faults.append(f"{PROVIDER}: no call to {method} for {', '.join(sorted(PORT_ACTS[method]))}")
    for name, call in sorted(set(wrapped) | set(WRAPPED)):
        expected = WRAPPED.get((name, call), (0, ""))[0]
        if wrapped[name, call] != expected:
            faults.append(f"{name}: `{call}` stands {wrapped[name, call]} times and WRAPPED says {expected}; compare what it sends with the table")
    named = {act for _, _, act in rows}
    for act, name in snake.items():
        if name in functions and name not in used:
            faults.append(f"{ACTS}: nothing sends {act}")
        if (act in named) == (act in NOWHERE):
            faults.append(f"{TABLE}: {act} has " + ("rows and is listed in NOWHERE" if act in named else "no row"))
    return faults


def upstream(root):
    contract = json.loads((root / TOPOLOGY).read_text())["external_contracts"]["logkeeper"]
    return keeper_sources(root, contract)


def keeper_rows(root, sources):
    path = json.loads((root / TOPOLOGY).read_text())["external_contracts"]["logkeeper"]["iam"]
    manifest = json.loads(sources[path])
    operations = {"Read": "GetObject", "Label": "HeadObject", "Create": "CreateObject", "Replace": "ReplaceObject"}
    places = {"Admission": "KeeperAdmission", "ClockWords": "KeeperClockWords",
              "Clocks": "KeeperClocks", "SegmentKeys": "SegmentKeys"}
    if (manifest.get("schema") != "logkeeper/iam/v1" or manifest.get("owner") != "logkeeper-server"
            or manifest["acts"].keys() != operations.keys() or manifest["places"].keys() != places.keys()):
        raise ValueError(f"{path}: expected logkeeper/iam/v1")
    rows = []
    for name, entry in manifest["places"].items():
        place = places[name]
        if not isinstance(entry["acts"], list) or not entry["acts"]:
            raise ValueError(f"{path}: missing acts for {place}")
        rows.extend(("Keeper", place, operations[act]) for act in entry["acts"])
    return rows


def bucket_arn(bucket):
    return f"arn:aws:s3:::{bucket}"


def computed(account, region, recovery):
    """What AWS or the configuration around the module would tell of a resource."""
    def answer(resource, attribute):
        kind, name = resource.kind, resource.name
        where = recovery if "replica" in name or "provider" in resource.body[0] else region
        if kind == "aws_s3_bucket" and attribute in ("arn", "id"):
            return bucket_arn(resource.get("bucket")) if attribute == "arn" else resource.get("bucket")
        if kind == "aws_iam_role" and attribute in ("arn", "id"):
            path = resource.get("path") if "path" in resource.body[0] else "/"
            return f"arn:aws:iam::{account}:role{path}{resource.get('name')}" if attribute == "arn" else resource.get("name")
        if kind == "aws_iam_policy" and attribute == "arn":
            return f"arn:aws:iam::{account}:policy/{resource.get('name')}"
        if kind == "aws_iam_policy_document" and attribute == "json":
            return resource.module.document(resource)
        if kind in ("aws_kms_key", "aws_kms_replica_key") and attribute == "arn":
            return f"arn:aws:kms:{recovery if kind == 'aws_kms_replica_key' else where}:{account}:key/{name}"
        if kind == "aws_dynamodb_table" and attribute == "arn":
            return f"arn:aws:dynamodb:{region}:{account}:table/{resource.get('name')}"
        known = {
            "aws_caller_identity": {"account_id": account}, "aws_region": {"region": where},
            "aws_partition": {"partition": "aws", "dns_suffix": "amazonaws.com"},
        }
        if attribute in known.get(kind, {}):
            return known[kind][attribute]
        return f"<{kind}.{name}.{attribute}>"
    return answer


class Cell:
    """The policies of one cell: what each role holds, and what each bucket, key and table says."""

    def __init__(self, root, account, region, recovery, variables, sources):
        self.account = account
        self.module = Module(root / "aws/terraform/rtdb-cell", {
            "storage": {"domain": "main", "prefix": None}, "recovery_region": recovery, "witness_region": "eu-north-1",
            "keepers": {"metrics": None}, "allow_domain_rebind": False, "tags": {}, "recovery_partners": [], "recovery_source": None, **variables,
        }, computed(account, region, recovery))
        inputs = self.module.inputs["keepers"]
        storage = {key: self.module.evaluate(inputs[key], {}) for key in ("name", "cluster", "registers_bucket_name", "scope_key_buckets")}
        cluster = json.loads((root / TOPOLOGY).read_text())["external_contracts"]["logkeeper"]["module_path"]
        self.module.modules["keepers"] = Module(root / cluster, {
            **storage, "image_repository_name": "keeper", "ca_issuer_role_arn": None, "ca_issuer_region": region, "metrics_config": None,
            "ca_issuer_function_arn": "arn:aws:lambda:eu-west-1:111111111111:function:keeper-issuer",
        }, computed(account, region, recovery),
            functions={"file": lambda path: sources[Path(path).resolve().relative_to(root.resolve()).as_posix()]},
            sources=[text for path, text in sources.items() if path.endswith(".tf")])
        local = self.module.local
        self.contract = {
            "identity": {"name": variables["name"], "cell": variables["cell"], "region": region, "home_account": account},
            "network": {},
            "storage": {
                "domain": "main", "registers_arn": local("registers_arn"),
                "key_buckets": local("key_buckets"), "recovery_pool": local("recovery_pool"), "grants": {
                    **{role: json.dumps(local("grants")[role]) for role in ("node", "node_keys", "node_log", "worker", "follower", "node_disposal")},
                    "recovery_node": json.dumps(local("recovery_node_statements")),
                },
            },
            "process": {"node_configuration_secret": None, "metrics": None, "deployment": "metrics"},
        }


def role_policies(module):
    """The statements that each role of a module holds, by the role's name."""
    held, managed = {}, {}
    for resource in module.every("aws_iam_policy"):
        managed[resource.get("arn")] = json.loads(resource.get("policy"))["Statement"]
    for resource in module.every("aws_iam_role_policy"):
        held.setdefault(resource.get("role"), []).extend(json.loads(resource.get("policy"))["Statement"])
    for resource in module.every("aws_iam_role_policy_attachment"):
        # The policies of AWS itself grant nothing on a cell's own media.
        held.setdefault(resource.get("role"), []).extend(managed.get(resource.get("policy_arn"), []))
    return held


def listed(value):
    return value if isinstance(value, list) else [value]


def matches(pattern, text):
    return fnmatchcase(text, pattern.replace("[", "[[]"))


def filled(value, context):
    """IAM's policy variables, such as `${aws:PrincipalTag/rtdb_pool}`, of one request."""
    return re.sub(r"\$\{([^}]+)\}", lambda found: str(context.get(found[1], "")), value)


def condition_holds(condition, context):
    """IAM's condition block over one request. An operator that this script does not know is a failure, not a guess."""
    for operator, keys in condition.items():
        each, name = operator.split(":", 1) if ":" in operator else (None, operator)
        loose = name.endswith("IfExists")
        name = name.removesuffix("IfExists")
        for key, wanted in keys.items():
            wanted = [str(value).lower() if isinstance(value, bool) else value for value in listed(wanted)]
            wanted = [filled(value, context) for value in wanted]
            held = context.get(key)
            if name == "Null":
                if (held is None) != (wanted == ["true"]):
                    return False
                continue
            negated = "Not" in name
            like = name in ("StringLike", "StringNotLike", "ArnLike", "ArnNotLike", "ArnEquals", "ArnNotEquals")
            if not like and name not in ("StringEquals", "StringNotEquals", "Bool"):
                raise SystemExit(f"unknown condition operator {operator}")
            one = lambda value: any(matches(want, value) if like else want == value for want in wanted) != negated
            if held is None:
                if each == "ForAllValues" or loose or negated and each is None:
                    continue
                return False
            values = listed(held)
            if not (all(map(one, values)) if each != "ForAnyValue" else any(map(one, values))):
                return False
    return True


def applies(statement, request):
    named = lambda key, value, fold: any(matches(item.lower() if fold else filled(item, request["context"]), value.lower() if fold else value) for item in listed(statement[key]))
    if "Action" in statement and not named("Action", request["action"], True) or "NotAction" in statement and named("NotAction", request["action"], True):
        return False
    if "Resource" in statement and not named("Resource", request["resource"], False) or "NotResource" in statement and named("NotResource", request["resource"], False):
        return False
    return condition_holds(statement.get("Condition", {}), request["context"])


def judge(request, principal, held, resource_policy, owner):
    """Whether AWS allows the request, and the statement that denies it or None."""
    direct = delegated = False
    for statement in resource_policy:
        who = statement["Principal"]
        root = who != "*" and any(name.endswith(f"::{principal['account']}:root") for name in listed(who.get("AWS", [])))
        if who != "*" and not root or not applies(statement, request):
            continue
        if statement["Effect"] == "Deny":
            return False, statement["Sid"]
        direct, delegated = direct or who == "*", delegated or root
    identity = False
    for statement in held:
        if applies(statement, request):
            if statement["Effect"] == "Deny":
                return False, statement.get("Sid", "a statement without a name")
            identity = True
    if principal["account"] != owner:
        return identity and (direct or delegated), None
    # A key obeys its own policy, which admits the roles of the account through the account itself.
    return (direct or identity and delegated) if request["action"].startswith("kms:") else (direct or identity), None


def world(root, sources):
    """The source cell with a member account, its partner cell, their pools, and the principal behind each role."""
    names = {"name": "src", "cell": "cell-a"}
    shared = {
        "recovery_node": {"pool": "recovery"},
        "cell_accounts": {"organization_path": ORGANIZATION, "organization_management_account_id": "444444444444"},
        "member_transit": None,
    }
    source = Cell(root, HOME, SERVING, RECOVERY, {
        **names, **shared, "recovery_partners": [{"cell": "cell-b", "account": PARTNER, "pool": "recovery"}],
    }, sources)
    local, of = source.module.local, source.module.instances
    partner = Cell(root, PARTNER, RECOVERY, SERVING, {
        **shared, "name": "dst", "cell": "cell-b", "cell_accounts": None, "recovery_source": json.dumps({
            "cell": "cell-a", "account": HOME, "domain": "main", "witness_table": local("witness_table"),
            "history_bucket": of("resource", "aws_s3_bucket", "recovery_history").get("bucket"),
            "replica_key_bucket": of("resource", "aws_s3_bucket", "replica_keys").get("bucket"),
            "replica_kms_key_arn": of("resource", "aws_kms_replica_key", "domain").get("arn"),
            "reader_role_arn": f"arn:aws:iam::{HOME}:role/rtdb-loss/cell-a",
            "pool_signers": {"app": {"present": "MCowBQYDK2VwAyEAPUAXw+hDiVqStwqnTRt+vJyYLM8uxJaMwM1V8Sr0Zgw=", "former": []}},
        }),
    }, sources)

    def pool(cell, account, name):
        module = Module(root / "aws/terraform/rtdb-pool", {
            "cell": cell.contract, "pool": name, "tags": {}, "cell_account_node_configuration_secret": None,
            "cell_account_secrets_kms_key_arns": [], "class": "default", "cell_account_network": None, "cell_account_cluster_arn": None,
        }, computed(account, cell.contract["identity"]["region"], RECOVERY), {"yamldecode": lambda _: {"deployment": {"cloud": {"metrics": {"namespace": "rtdb.metrics"}}}}})
        module.memo["units"] = {role: {"role_name": f"rtdb.{cell.contract['identity']['cell']}.{name}.{role}"} for role in ("node", "worker", "follower")}
        return role_policies(module)

    cell = role_policies(source.module)
    held = {
        "home": {**cell, **pool(source, HOME, "app")},
        "member": pool(source, MEMBER, f"m-{MEMBER}-app"),
        "partner": {**role_policies(partner.module), **pool(partner, PARTNER, "recovery")},
    }

    def principal(account, role, tag, group):
        return {
            "account": account, "arn": f"arn:aws:iam::{account}:role/{role}", "held": held[group][role.removeprefix("rtdb-loss/")],
            "context": {
                "aws:PrincipalArn": f"arn:aws:iam::{account}:role/{role}", "aws:PrincipalAccount": account, "aws:SecureTransport": "true",
                "aws:PrincipalOrgID": "o-abcdefghij", "aws:PrincipalOrgPaths": [ORGANIZATION],
                **({"aws:PrincipalTag/rtdb_pool": tag} if tag else {}),
            },
        }

    principals = []
    for role in ("Node", "Worker", "Follower"):
        principals.append((role, "app", principal(HOME, f"rtdb.cell-a.app.{role.lower()}", "app", "home")))
        principals.append((role, f"m-{MEMBER}-app", principal(MEMBER, f"rtdb.cell-a.m-{MEMBER}-app.{role.lower()}", f"m-{MEMBER}-app", "member")))
    principals += [
        ("Control", "app", principal(HOME, "rtdb.cell-a.control", None, "home")),
        ("LossReader", "", principal(HOME, "rtdb-loss/cell-a", None, "home")),
        ("RecoveryNode", "", principal(PARTNER, "rtdb.cell-b.recovery.node", "recovery", "partner")),
        ("RecoveryControl", "", principal(PARTNER, "rtdb.cell-b.control", None, "partner")),
    ]
    held["keepers"] = role_policies(source.module.modules["keepers"])
    principals.append(("Keeper", "app", principal(HOME, "src-keeper", None, "keepers")))
    return source, principals


def places(source, pool):
    """Where each place is: the resource of its bucket, its objects or its key, in every region that the code uses. A key stands
    with the entry of the encryption context that names the storage domain."""
    of = lambda kind, name: source.module.instances("resource", kind, name)
    data, keys, replica, history = (of("aws_s3_bucket", name).get("bucket") for name in ("data", "primary_keys", "replica_keys", "recovery_history"))
    serving = of("aws_s3_bucket", "recovery_serving")[0].get("bucket")
    log_primary, log_replica = (of("aws_s3_bucket", name).get("bucket") for name in ("primary_log_keys", "replica_log_keys"))
    log_registers = of("aws_s3_bucket", "log_registers").get("bucket")
    domain_keys, log_keys = source.module.local("domain_keys"), source.module.local("log_keys")
    tables = source.module.local("witness_tables")
    home = lambda path: [(bucket, f"keys/main/{path}") for bucket in (keys, replica)]
    log_home = lambda path: [(bucket, f"keys/main/{path}") for bucket in (log_primary, log_replica)]
    lost = lambda path: [(replica, f"keys/main/{path}")]
    # Exercise actual witness addresses independently of the generated policy's key patterns.
    encoded = source.contract["identity"]["cell"].encode().hex()
    cell_key = f"cell/{encoded}"
    exposure = f"exposure/{encoded}/{'a' * 32}/{'b' * 32}"
    return {
        "Data": [(data, "data/main/units/one")], "KeyBuckets": home("lineage/"), "LogKeyBuckets": log_home("log/one/seg/"),
        "LineageKeys": home("lineage/" + "a" * 32), "CustodyKeys": home("lineage/" + "a" * 32 + "/custody/one/two"),
        "Keyrings": home("keyrings/one/two"), "SegmentKeys": log_home("log/one/seg/two"), "PoolKeks": log_home(f"kek/{pool}/g1"),
        "LineageKeks": home(f"lineage-kek/cell-a/{pool}"), "TokenKeys": home("b" * 64 + "/00000000000000000001"),
        "RecoveryKeys": home("recovery/" + "c" * 64 + "/00000000000000000001"),
        "DueSigningKeys": home(f"due-signing/v1/cell-a/{pool}/1"), "SessionStateKeys": home(f"session-state/v1/cell-a/{pool}/1"),
        "DomainKey": [(arn, "domain") for arn in domain_keys], "KeyHomeKey": [(arn, "scope") for arn in domain_keys],
        "LogKey": [(log_keys[0], "scope")], "LogKeyReplica": [(log_keys[1], "scope")],
        "History": [(history, "history/one")], "ServingRecovery": [(serving, "history/one")],
        "Witness": [(table, key) for table in tables for key in (cell_key, exposure)],
        "SourceKeyBucket": lost(""), "SourceLineageKeys": lost("lineage/" + "a" * 32),
        "SourceRecoveryKeys": lost("recovery/" + "c" * 64 + "/00000000000000000001"), "SourceDomainKey": [(domain_keys[1], "domain")],
        "SourceKeyHomeKey": [(domain_keys[1], "scope")],
        "SourceHistory": [(history, "family/main/one")], "SourceWitnessCell": [(tables[1], cell_key)],
        "SourceWitnessExposures": [(tables[1], exposure)],
        "KeeperAdmission": [(log_registers, "cluster/cell-a/admission")],
        "KeeperClockWords": [(log_registers, "cluster/cell-a/clock-words/one")],
        "KeeperClocks": [(log_registers, "cluster/cell-a/clocks/one")],
        "LogHeads": [(log_registers, f"{prefix}/main/one") for prefix in ("head", "head-annex")],
    }


OBJECT_ACTS = {
    "GetObject", "HeadObject", "CreateObject", "ReplaceObject", "DeleteObjectTagged", "DeleteObjectVersion", "CreateMultipartUpload", "UploadPart",
    "CompleteMultipartUpload", "AbortMultipartUpload", "ListParts", "GetObjectRetention", "PutObjectRetention",
}

LOG_KEY_DENIALS = {
    "Node": ("KeyHomesNeverDelete", {"s3:DeleteObject", "s3:DeleteObjectVersion"}),
    "Worker": ("WorkersReadNoLogOrCustodyKeys", {"s3:GetObject", "s3:GetObjectVersion"}),
}


def requests(role, act, right, target, principal, regions):
    """The requests that AWS judges for one act: the act itself, and what S3 asks of the bucket's KMS key for the caller."""
    where, name = target
    context = dict(principal["context"])
    if right.startswith("s3:"):
        if act in ("CreateObject", "CompleteMultipartUpload"):
            context["s3:if-none-match"] = "*"
        if act in ("ReplaceObject", "DeleteObjectTagged"):
            context["s3:if-match"] = '"tag"'
        if act in ("ListObjects", "ListObjectVersions"):
            context["s3:prefix"] = name
            if role == "Keeper":
                context["s3:delimiter"] = "/"
        yield {"action": right, "resource": bucket_arn(where) + (f"/{name}" if act in OBJECT_ACTS else ""), "context": context}
        # HEAD asks for no checksum, so S3 opens nothing for it.
        opens = {"s3:PutObject": ("kms:GenerateDataKey", "kms:Decrypt"), "s3:GetObject": () if act == "HeadObject" else ("kms:Decrypt",)}
        region, key = regions.get(where, (None, None))
        # The registers buckets have no KMS key.
        for use in opens.get(right, ()) if key else ():
            yield {"action": use, "resource": key, "context": {
                **principal["context"], "kms:ViaService": f"s3.{region}.amazonaws.com", "kms:EncryptionContext:aws:s3:arn": bucket_arn(where),
            }}
    elif right.startswith("kms:"):
        if right != "kms:DescribeKey":
            context[f"kms:EncryptionContext:{name}"] = "main"
            if role == "Control":
                context["kms:EncryptionContext:keyhome-context"] = DUE_SIGNING + "00"
        yield {"action": right, "resource": where, "context": context}
    else:
        yield {"action": right, "resource": where, "context": {**context, "dynamodb:LeadingKeys": [name]}}


def right_faults(root, rights, rows, sources):
    """Every difference between the table and the grants, as (role, what, where, text)."""
    source, principals = world(root, sources)
    of = lambda kind, name: source.module.instances("resource", kind, name)
    policies, regions = {}, {}
    domain_keys, log_keys = source.module.local("domain_keys"), source.module.local("log_keys")
    for kind, bucket_kind in (("primary", "primary_buckets"), ("replica", "replica_buckets")):
        for name, resource in of("aws_s3_bucket_policy", kind).items():
            bucket = source.module.local(bucket_kind)[name]["bucket"].get("bucket")
            policies[bucket_arn(bucket)] = json.loads(resource.get("policy"))["Statement"]
            keys = log_keys if name == "log_keys" else domain_keys
            regions[bucket] = (SERVING, keys[0]) if kind == "primary" else (RECOVERY, keys[1])
    serving = of("aws_s3_bucket", "recovery_serving")[0].get("bucket")
    policies[bucket_arn(serving)] = json.loads(of("aws_s3_bucket_policy", "recovery_serving")[0].get("policy"))["Statement"]
    regions[serving] = (SERVING, domain_keys[0])
    for name in ("registers", "log_registers"):
        policies[of("aws_s3_bucket", name).get("arn")] = json.loads(of("aws_s3_bucket_policy", name).get("policy"))["Statement"]
    for key, resource in zip([*domain_keys, *log_keys], [of(kind, name) for name in ("domain", "log") for kind in ("aws_kms_key", "aws_kms_replica_key")]):
        policies[key] = json.loads(resource.get("policy"))["Statement"]
    for table, policy in zip(source.module.local("witness_tables"), source.module.local("witness_policy")):
        policies[table] = json.loads(policy)["Statement"]
    registers = {statement["Sid"] for name in ("node", "worker", "follower", "member_node", "member_worker", "member_follower", "control")
                 for statement in source.module.local("registers_policy").get(name, [])}
    registers |= {statement["Sid"] for statement in [
        *pool_registers(root), *(one for name in ("registers", "log_registers") for one in policies[of("aws_s3_bucket", name).get("arn")])]}

    clients = source.module.index(source.module.modules["keepers"], "client_policies")
    control = json.loads(clients[source.module.variable("storage")["domain"]]["control"])
    object_rights = {rights[act] for act in OBJECT_ACTS} | {"s3:GetObjectVersion"}
    faults = {}
    for role, pool, principal in principals:
        where, sent = places(source, pool), []
        for row_role, place, act in rows:
            if row_role != role:
                continue
            if place not in where:
                raise SystemExit(f"unknown storage place for {role}: {place}")
            for target in where[place]:
                for request in requests(role, act, rights[act], target, principal, regions):
                    sent.append(request)
                    owner = next(statements for arn, statements in policies.items() if request["resource"] == arn or request["resource"].startswith(arn + "/"))
                    allowed, denied = judge(request, principal, principal["held"], owner, HOME)
                    if not allowed:
                        why = f"denied by {denied}" if denied else "no grant"
                        faults.setdefault((role, act, place), set()).add(f"{request['action']} on {request['resource']}: {why}")
        blind_writes(role, principal, policies, sent, faults)
        if role in LOG_KEY_DENIALS:
            sid, actions = LOG_KEY_DENIALS[role]
            objects = {bucket_arn(bucket) + "/*" for bucket, _ in where["LogKeyBuckets"]}
            if not any(statement.get("Sid") == sid and statement["Effect"] == "Deny" and not statement.get("Condition")
                       and set(listed(statement.get("Action", []))) == actions and objects <= set(listed(statement.get("Resource", [])))
                       for statement in principal["held"]):
                faults.setdefault((role, "deny", sid), set()).add(f"{pool}: expected every object in both log key buckets")
        if role == "Control":
            for statement in control:
                if principal["held"].count(statement) != 1:
                    faults[role, "register grant", statement["Sid"]] = {"expected exactly one unchanged Logkeeper statement"}
        excess(role, principal, policies, sent, registers, control, object_rights, faults)
    return faults


@cache
def pool_registers(root):
    module = Module(root / "aws/terraform/rtdb-pool", {
        "cell": {"identity": {"cell": "cell-a", "name": "x"}, "storage": {"registers_arn": "arn:aws:s3:::reg", "domain": "main"}},
        "pool": "app",
    }, computed(HOME, SERVING, RECOVERY))
    module.memo["cell"] = "cell-a"
    return [statement for statements in module.local("registers_policy").values() for statement in statements]


def blind_writes(role, principal, policies, sent, faults):
    """A whole object is always written under a condition, so a write without one must be refused. The start and the parts of an
    upload carry none."""
    conditions = ("s3:if-none-match", "s3:if-match")
    writes = {}
    for request in sent:
        if request["action"] == "s3:PutObject" and any(key in request["context"] for key in conditions):
            writes.setdefault(request["resource"], []).append(request)
    for resource, requests_to in writes.items():
        blind = {**requests_to[0], "context": {key: value for key, value in requests_to[0]["context"].items() if key not in conditions}}
        owner = next(statements for arn, statements in policies.items() if resource.startswith(arn + "/"))
        if judge(blind, principal, principal["held"], owner, HOME)[0]:
            bucket, name = resource.removeprefix("arn:aws:s3:::").split("/", 1)
            faults.setdefault((role, "blind write", name.split("/")[0]), set()).add(f"s3:PutObject on {resource}: allowed without a condition")


def excess(role, principal, policies, sent, registers, control, object_rights, faults):
    """The grants of this role that none of its requests uses."""
    held = [(statement, None) for statement in principal["held"]]
    for arn, statements in policies.items():
        held += [(statement, arn) for statement in statements if statement["Principal"] == "*"]
    for statement, own in held:
        if statement["Effect"] != "Allow" or statement.get("Sid") in registers or "Action" not in statement:
            continue
        if role == "Control" and own is None and statement in control:
            continue
        # A statement of a resource's own policy counts for the roles that its condition names.
        about = {name: {key: value for key, value in keys.items() if key.startswith("aws:Principal")} for name, keys in statement.get("Condition", {}).items()}
        if not condition_holds({name: keys for name, keys in about.items() if keys}, principal["context"]):
            continue
        for action in listed(statement["Action"]):
            if action.split(":")[0] not in ("s3", "kms", "dynamodb"):
                continue
            for resource in listed(statement["Resource"]):
                # The partner's rights on its own cell are those of a node or a control process, judged at the source cell.
                if own is None and principal["account"] == PARTNER and not any(resource.startswith(arn) for arn in policies):
                    continue
                # An act on a bucket is not an act on its objects, so the pair grants nothing.
                if action.startswith("s3:") and resource != "*" and (action in object_rights) != ("/" in resource):
                    continue
                one = {**statement, "Action": action, "Resource": own if own and resource == "*" else resource}
                if not any(applies(one, request) for request in sent):
                    faults.setdefault((role, action, statement["Sid"]), set()).add(f"{action} on {one['Resource']}: no act needs it")


def check(root, sources=None):
    if sources is None:
        sources = upstream(root)
    rights, variants, functions, rows, declared = rust_sets(root)
    faults = code_faults(root, rights, variants, functions, rows)
    keeper = keeper_rows(root, sources)
    if sorted(declared) != sorted(keeper):
        faults.append(f"{TABLE}: LOGKEEPER_KEEPER differs from the pinned keeper storage rights")
    rows.extend(keeper)
    found = right_faults(root, rights, rows, sources)
    for (role, what, where), texts in sorted(found.items()):
        if (role, what, where) not in KNOWN:
            faults += [f"{role} {what} {where}: {text}" for text in sorted(texts)]
    faults += [f"KNOWN: {' '.join(difference)} is gone, remove it" for difference in KNOWN if difference not in found]
    return faults


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parent.parent)
    root = parser.parse_args().root
    faults = check(root)
    for fault in faults:
        print(fault)
    if faults:
        raise SystemExit(f"{len(faults)} differences between the storage acts and the grants")
    print(f"The checked storage acts and grants agree, with {len(KNOWN)} known differences.")


if __name__ == "__main__":
    main()
