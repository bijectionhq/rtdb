#!/usr/bin/env python3
"""Plants errors in a copy of the text and asks that `storage_rights.py` names each one."""

import json
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "verification"))
import storage_rights  # noqa: E402

CELL, POOL = "aws/terraform/rtdb-cell", "aws/terraform/rtdb-pool"
CLUSTER = json.loads((ROOT / storage_rights.TOPOLOGY).read_text())["external_contracts"]["logkeeper"]["module_path"]
STORE = storage_rights.OPEN
KEYS = "key-home-policy.generated.json.tftpl"
_KEY = '${jsonencode([for bucket in key_buckets : "${bucket}/keys/${domain}/'
_LOG_OBJECTS = '[for bucket in log_key_buckets : "${bucket}/*"]'
_NARROW_LOG = '[for bucket in log_key_buckets : "${bucket}/subset/*"]'
LINEAGE = '"Sid": "LineageTombstone", "Effect": "Allow", "Action": ["s3:PutObject"], "Resource": ' + _KEY + 'lineage/*"])}, "Condition": '
KEY_HOME_USE = ('"Sid": "KeyHomeKeyUse", "Effect": "Allow", "Action": ["kms:Encrypt", "kms:Decrypt"], "Resource": ${jsonencode(domain_keys)}, '
                '"Condition": {"StringEquals": {')
PARTNER_USE = ('"Sid": "RecoveryPartnersDecryptSourceKeyHome", "Effect": "Allow", "Principal": "*", "Action": ["kms:Decrypt"], '
               '"Resource": ${jsonencode(domain_keys)}, "Condition": {"ArnLike": {"aws:PrincipalArn": ${jsonencode(partner_nodes)}}, "StringEquals": {')
_POSTURE = ('"Sid": "KeyBucketPosture", "Effect": "Allow", "Action": ["s3:GetBucketVersioning", "s3:GetReplicationConfiguration", '
            '"s3:GetBucketObjectLockConfiguration"], "Resource": ${jsonencode(key_buckets)}},\n    {')
WORKER_LIST = '"worker": [\n    {' + _POSTURE + '"Sid": "KeyBucketList", "Effect": "Allow", "Action": '
LINEAGE_KEK = '"Sid": "LineageKekUnwrap", "Effect": "Allow", "Action": ["kms:Decrypt"], "Resource": ${jsonencode('
SESSION = '"Sid": "ReadPoolSessionStateKey", "Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ' + _KEY
# (file, text, replacement, a part of the fault that must follow)
PLANTED = [
    (f"{CELL}/registers.tf", "jsondecode(module.keepers.client_policies[local.domain].control)", "[]",
     "Control register grant"),
    (f"{CELL}/grants.tf", '"s3:GetBucketObjectLockConfiguration", "s3:GetLifecycleConfiguration"]', '"s3:GetBucketObjectLockConfiguration"]',
     "Node GetBucketLifecycleConfiguration Data"),
    (f"{CELL}/grants.tf", 'Action   = ["s3:DeleteObject", "s3:DeleteObjectVersion"]\n        Resource = local.data_objects',
     'Action   = ["s3:DeleteObject"]\n        Resource = local.data_objects', "Node DeleteObjectVersion Data"),
    (f"{CELL}/{KEYS}", LINEAGE + '{"Null": {"s3:if-match": "false"}}', LINEAGE + '{"StringEquals": {"s3:if-none-match": "*"}}', "Node ReplaceObject LineageKeys"),
    (f"{CELL}/{KEYS}", '/${domain}/*"], ' + _LOG_OBJECTS, '/${domain}/*"], ' + _NARROW_LOG, "Node deny KeyHomesNeverDelete"),
    (f"{CELL}/{KEYS}", 'custody/*"], ' + _LOG_OBJECTS, 'custody/*"], ' + _NARROW_LOG, "Worker deny WorkersReadNoLogOrCustodyKeys"),
    (f"{CELL}/{KEYS}", '"Sid": "DomainKeyUse", "Effect": "Allow", "Action": ["kms:Encrypt", "kms:Decrypt"]',
     '"Sid": "DomainKeyUse", "Effect": "Allow", "Action": ["kms:Decrypt"]', "Node Encrypt DomainKey"),
    (f"{CELL}/{KEYS}", KEY_HOME_USE + '"kms:EncryptionContext:scope"', KEY_HOME_USE + '"kms:EncryptionContext:domain"', "Node Encrypt KeyHomeKey"),
    (f"{CELL}/{KEYS}", PARTNER_USE + '"kms:EncryptionContext:scope"', PARTNER_USE + '"kms:EncryptionContext:pool"', "RecoveryNode Decrypt SourceKeyHomeKey"),
    (f"{CELL}/{KEYS}", WORKER_LIST + '["s3:ListBucket"]', WORKER_LIST + '["s3:ListBucket", "s3:GetBucketLocation"]',
     "Worker s3:GetBucketLocation KeyBucketList"),
    (f"{CLUSTER}/clients.tf", 'Action    = ["kms:Encrypt"]', 'Action    = ["kms:Decrypt"]', "Node Encrypt LogKey"),
    (f"{CELL}/{KEYS}", LINEAGE_KEK + "domain_keys", LINEAGE_KEK + "[]", "Worker Decrypt KeyHomeKey"),
    (f"{CELL}/recovery_node.tf", 'Sid       = "MemberNode${statement.Sid}"\n        Effect    = "Allow"',
     'Sid       = "MemberNode${statement.Sid}"\n        Effect    = "Deny"', "Node CreateObject ServingRecovery"),
    (f"{CELL}/recovery_partners.tf", 'NotAction = ["s3:GetObject", "s3:GetBucketVersioning"]', 'NotAction = ["s3:GetObject"]',
     "RecoveryNode GetBucketVersioning SourceKeyBucket"),
    (f"{POOL}/{KEYS}", SESSION + "session-state", SESSION + "sessions", "Node GetObject SessionStateKeys"),
    (storage_rights.TABLE, "    (Role::Node, Place::Data, ERASE_STORE),\n", "", "Node s3:DeleteObjectVersion DisposalAndDestroy"),
    (storage_rights.TABLE, "Place::DueSigningKeys, CREATE),", "Place::DueSigningKeys, REPLACE),", "Control ReplaceObject DueSigningKeys"),
    (storage_rights.SENDERS[0], "pub fn get_bucket_lifecycle_configuration(", "pub fn lifecycle(", "GetBucketLifecycleConfiguration has no function"),
    (STORE, "acts::get_bucket_lifecycle_configuration(", "lifecycle(", "nothing sends GetBucketLifecycleConfiguration"),
    (storage_rights.PROVIDER, "store.range_get(", "store.read_extra(", "review the storage acts of store.read_extra"),
    (storage_rights.PROVIDER, "store.multipart_upload(", "store.upload(", "no call to multipart_upload"),
    (STORE, "probe.versioning()", "probe.posture()", "`.versioning` stands 0 times"),
    (STORE, "S3Objects::new(", "S3Objects::open(", "`S3Objects::new` stands 0 times"),
    (STORE, "use ", "fn planted(client: &aws_sdk_s3::Client) { client.list_parts(); }\nuse ", "`list_parts` is sent outside"),
    (STORE, "use ", "fn planted(client: &aws_sdk_s3::Client) { client.get_object(); }\nuse ", "`get_object` is sent outside"),
    (f"{CELL}/grants.tf", 'Action   = ["s3:GetBucketVersioning", "s3:ListBucket"]', 'Action   = "s3:ListBucket"', "Node GetBucketVersioning History"),
    ("contracts/iam.json", '"Sid": "RequireClockPrecondition",\n      "Effect": "Deny"',
     '"Sid": "RequireClockPrecondition",\n      "Effect": "Allow"', "Keeper s3:PutObject RequireClockPrecondition"),
    ("contracts/iam.json", "/log/*/seg/*", "/log/*/segment/*", "Keeper HeadObject SegmentKeys"),
    (storage_rights.TABLE, "Place::KeeperClocks, REPLACE),", "Place::KeeperClocks, READ),", "LOGKEEPER_KEEPER differs"),
]


def copy(target):
    paths = [ROOT / storage_rights.TOPOLOGY, ROOT / storage_rights.PROVIDER, ROOT / storage_rights.TABLE, ROOT / storage_rights.ACTS, *(ROOT / name for name in storage_rights.SENDERS), *(ROOT / name for name, _ in storage_rights.OUTSIDE)]
    for directory in (CELL, POOL):
        paths += [path for path in (ROOT / directory).iterdir() if path.is_file()]
    paths += [path for path in (ROOT / "rust/crates").glob("*/src/**/*.rs") if "acts::" in path.read_text()]
    paths += [ROOT / name for name, _ in storage_rights.WRAPPED]
    for path in paths:
        place = target / path.relative_to(ROOT)
        place.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, place)


def main():
    missed = []
    with tempfile.TemporaryDirectory(prefix="rtdb-storage-rights-") as directory:
        tree = Path(directory)
        copy(tree)
        sources = storage_rights.upstream(ROOT)
        if faults := storage_rights.check(tree, sources):
            raise SystemExit("the copy has differences already:\n" + "\n".join(faults))
        for name, text, planted, expected in PLANTED:
            path = tree / name
            original = sources[name] if name in sources else path.read_text()
            if text not in original:
                missed.append(f"{name}: the text to change is gone: {text[:80]}")
                continue
            changed = original.replace(text, planted, 1)
            if name in sources:
                sources[name] = changed
            else:
                path.write_text(changed)
            storage_rights.pool_registers.cache_clear()
            if not any(expected in fault for fault in storage_rights.check(tree, sources)):
                missed.append(f"{name}: no fault says `{expected}`")
            if name in sources:
                sources[name] = original
            else:
                path.write_text(original)
    if missed:
        raise SystemExit("\n".join(missed))
    print(f"{len(PLANTED)} planted errors are found.")


if __name__ == "__main__":
    main()
