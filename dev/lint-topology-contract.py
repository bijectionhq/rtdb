"""Hold `contracts/topology.json` to the Terraform of the cell and pool.

The manifest is what a consumer outside this repository may read of RTDB's infrastructure: the modules it may apply,
their outputs, and what each module holds whatever its inputs are. It names no source of an invariant, because
a rule may move with any commit. The sources are named here. An id names the weakness that its invariant keeps out.

This check reads text and builds nothing. It refuses

- an output that the module has and the manifest leaves out, and the other way round,
- an invariant that has no rule here, and a rule that the manifest does not publish,
- an invariant whose sources no longer have the text that its rule expects,
- a bucket, a listener or a setting of a bucket that no rule knows,
- a manifest of another form, or a cell source that differs from the external contract pin.

A rule compares text without comments and without regard to blanks, so a statement that changes in any other way must be
read again and changed here too. What Terraform makes of the text is judged by the module's own tests, over a mocked state.
"""

import argparse
import functools
import json
import subprocess
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "verification"))
from logkeeper_sources import keeper_sources  # noqa: E402

MANIFEST = "contracts/topology.json"
SCHEMA = "topology-contract/v1"
OWNER = "rtdb"
ABOUT = ("Public Terraform module boundary and infrastructure invariants owned by RTDB. "
         "Held to source by dev/lint-topology-contract.py.")
KEYS = ["schema", "owner", "about", "external_contracts", "modules", "invariants"]
MODULE_KEYS = ["id", "module_path", "outputs"]
INVARIANT_KEYS = ["id", "module", "summary", "status"]

CELL = "aws/terraform/rtdb-cell"
POOL = "aws/terraform/rtdb-pool"
MODULES = {"rtdb-cell": CELL, "rtdb-pool": POOL}
POOL_MAIN = f"{POOL}/main.tf"
POOL_IAM = f"{POOL}/iam.tf"
POOL_CLASSES = f"{POOL}/pool-classes.json"
STORAGE = f"{CELL}/storage.tf"
GRANTS = f"{CELL}/grants.tf"
RECOVERY = f"{CELL}/recovery_node.tf"
REGISTERS = f"{CELL}/registers.tf"
REGISTERS_POLICY = f"{CELL}/registers-policy.generated.json.tftpl"
WITNESS = f"{CELL}/witness.tf"
INGRESS = f"{CELL}/ingress.tf"
KEEPERS = f"{CELL}/keepers.tf"
NVME = f"{CELL}/nvme.tf"
LOGKEEPER = "https://github.com/bijectionhq/logkeeper.git"
CLUSTER = "deploy/terraform/logkeeper-cluster"
FLEET = f"{CLUSTER}/main.tf"
FLEET_IDENTITY = f"{CLUSTER}/identity.tf"
FLEET_IAM = "contracts/iam.json"
FLEET_VARIABLES = f"{CLUSTER}/variables.tf"
KEEPER_SCRIPT = f"{CLUSTER}/keeper.sh"

HEREDOC = re.compile(r"<<-?(\w+)[ \t]*\n")
BLANK = re.compile(r"\s+")
RESOURCE = re.compile(r'(?<!\S)resource "(\w+)" "(\w+)" \{')
OUTPUT = re.compile(r'(?<!\S)output "(\w+)" \{')


@functools.cache
def scan(text):
    """HCL without its comments and with one space for each run of blanks, and the same text with every string masked."""
    kept, mask = [], []

    def put(part, code):
        kept.append(part)
        mask.append(part if code else "\0" * len(part))

    # A string that is open is `None`, and an interpolation in one is the number of braces open in it.
    open_, at = [], 0
    while at < len(text):
        if open_ and open_[-1] is None:
            if text.startswith(("$${", "%%{"), at):
                size = 3
            elif text.startswith(("${", "%{"), at):
                size = 2
                open_.append(0)
            elif text[at] == "\\":
                size = 2
            else:
                size = 1
                if text[at] == '"':
                    open_.pop()
            put(text[at:at + size], False)
            at += size
        elif blank := BLANK.match(text, at):
            if kept and kept[-1] != " ":
                put(" ", True)
            at = blank.end()
        elif text[at] == "#" or text.startswith("//", at):
            end = text.find("\n", at)
            at = len(text) if end < 0 else end
        elif text.startswith("/*", at):
            at = text.index("*/", at) + 2
        elif heredoc := HEREDOC.match(text, at):
            last = re.compile(rf"(?m)^[ \t]*{heredoc[1]}[ \t]*$").search(text, heredoc.end())
            end = len(text) if last is None else last.end()
            put(text[at:end], False)
            at = end
        else:
            code = True
            if text[at] == '"':
                open_.append(None)
                code = False
            elif open_ and text[at] == "{":
                open_[-1] += 1
            elif open_ and text[at] == "}":
                if open_[-1]:
                    open_[-1] -= 1
                else:
                    open_.pop()
                    code = False
            put(text[at], code)
            at += 1
    return "".join(kept).strip(), "".join(mask).strip()


def shell(text):
    """A shell script without its comment lines and with one space for each run of blanks."""
    return " ".join(" ".join(line for line in text.splitlines() if not line.lstrip().startswith("#")).split())


def normal(path, text):
    return shell(text) if path.endswith(".sh") else scan(text)[0]


def times(wanted, text):
    """How often `text` has `wanted`, which begins and ends no word in its middle."""
    begin = r"(?<![\w.-])" if re.match(r"\w", wanted) else ""
    end = r"(?!\w)" if re.search(r"\w$", wanted) else ""
    return len(re.findall(begin + re.escape(wanted) + end, text))


class Tree:
    """The sources of the module. `read` gives the text of a path or None, and `files` lists its Terraform files."""

    def __init__(self, read, files):
        self.read, self.files = read, files

    def text(self, path):
        return normal(path, self.read(path) or "")

    def block(self, path, header):
        """The text of the one block that `header` opens, or None."""
        text, code = scan(self.read(path) or "")
        opened = header + " {"
        if times(opened, text) != 1:
            return None
        start = at = re.search(rf"(?<![\w.-]){re.escape(opened)}", text).end() - 1
        depth = 0
        while at < len(code):
            depth += {"{": 1, "}": -1}.get(code[at], 0)
            at += 1
            if not depth:
                return text[start:at]
        return None

    def named(self, kind):
        """The names of the resources of one kind, in every file of the module."""
        return sorted(name for path in self.files for found, name in RESOURCE.findall(self.text(path)) if found == kind)


# Each rule takes the tree and gives what is wrong.
def has(path, *wanted):
    """The file has each text once."""
    def rule(tree):
        text = tree.text(path)
        for part in wanted:
            found = times(normal(path, part), text)
            if found != 1:
                yield f"{path} has {found} times, and not once: {normal(path, part)}"
    return rule


def block(path, header, *wanted):
    """The block that `header` opens has each text once."""
    def rule(tree):
        body = tree.block(path, header)
        if body is None:
            yield f"{path} has no single block {header}"
            return
        for part in wanted:
            found = times(normal(path, part), body)
            if found != 1:
                yield f"{path}: {header} has {found} times, and not once: {normal(path, part)}"
    return rule


def only(kind, *names):
    """The module has the resources of this kind that are named, and no other one."""
    def rule(tree):
        found = tree.named(kind)
        if found != sorted(names):
            yield f"the {kind} of the module are {found}, and not {sorted(names)}"
    return rule


def none(paths, *patterns):
    """No file of `paths`, or of the whole module for None, has a match."""
    def rule(tree):
        for path in tree.files if paths is None else paths:
            for pattern in patterns:
                if found := re.search(pattern, tree.text(path)):
                    yield f"{path} has {found[0]}"
    return rule


BUCKETS = ("data", "log_registers", "primary_keys", "primary_log_keys", "recovery_history", "recovery_serving",
           "registers", "replica_keys", "replica_log_keys")
# One of each for the buckets of the two maps in `storage.tf`, and for each of the other three.
SETTINGS = ("log_registers", "primary", "recovery_serving", "registers", "replica")

# Each bucket is known, and each has the one policy that the rules below read.
EVERY_BUCKET = (
    only("aws_s3_bucket", *BUCKETS),
    only("aws_s3_bucket_policy", *SETTINGS),
    block(STORAGE, "primary_buckets =",
          "data = { bucket = aws_s3_bucket.data",
          "keys = { bucket = aws_s3_bucket.primary_keys",
          "log_keys = { bucket = aws_s3_bucket.primary_log_keys"),
    block(STORAGE, "replica_buckets =",
          "keys = { bucket = aws_s3_bucket.replica_keys",
          "log_keys = { bucket = aws_s3_bucket.replica_log_keys",
          "history = { bucket = aws_s3_bucket.recovery_history"),
    has(STORAGE,
        '{ for role, bucket in local.primary_buckets : "primary_${role}" => merge(bucket, { unversioned = role != "data" }) }',
        '{ for role, bucket in local.replica_buckets : "replica_${role}" => merge(bucket, { unversioned = true }) }'),
    block(STORAGE, 'data "aws_iam_policy_document" "bucket"', "for_each = local.buckets"),
    block(STORAGE, 'resource "aws_s3_bucket_policy" "primary"',
          "for_each = local.primary_buckets",
          "bucket = each.value.bucket.id",
          'Statement = concat( jsondecode(data.aws_iam_policy_document.bucket["primary_${each.key}"].json).Statement,'),
    block(STORAGE, 'resource "aws_s3_bucket_policy" "replica"',
          "for_each = local.replica_buckets",
          "bucket = each.value.bucket.id",
          'Statement = concat( jsondecode(data.aws_iam_policy_document.bucket["replica_${each.key}"].json).Statement,'),
    block(RECOVERY, 'resource "aws_s3_bucket_policy" "recovery_serving"',
          "count = length(aws_s3_bucket.recovery_serving)",
          "bucket = aws_s3_bucket.recovery_serving[0].id"),
    has(RECOVERY, "serving_recovery_arn = var.recovery_node == null ? null : aws_s3_bucket.recovery_serving[0].arn"),
)
# The denials of `key_write_boundary` reach the policy of each key bucket.
KEY_BOUNDARY = EVERY_BUCKET + (
    has(GRANTS,
        "key_bucket_arns = { for name, bucket in { primary = aws_s3_bucket.primary_keys, replica = aws_s3_bucket.replica_keys } :",
        "log_key_bucket_arns = { for name, bucket in { primary = aws_s3_bucket.primary_log_keys, replica = aws_s3_bucket.replica_log_keys } :"),
    has(STORAGE,
        '{ for name, arn in local.key_bucket_arns : "${name}_keys" => { arn = arn, writers = flatten(values(local.key_writer_roles)), log = false } }',
        '{ for name, arn in local.log_key_bucket_arns : "${name}_log_keys" => { arn = arn, writers = local.key_writer_roles.node, log = true } }',
        'key_write_boundary = { for name, home in local.written_key_buckets : name => concat([ { Sid = "DenyKeyObjectRemoval"',
        'flatten([for name, statements in local.key_write_boundary : statements if name == "primary_${each.key}"])',
        'flatten([for name, statements in local.key_write_boundary : statements if name == "replica_${each.key}"])'),
)
HISTORY_BOUNDARY = EVERY_BUCKET + (
    has(STORAGE,
        'history_access_boundary = concat([ { Sid = "DenyRemovingHistoryNames"',
        '[for statement in local.history_access_boundary : statement if each.key == "history"]'),
)
NO_VERSIONS = (
    only("aws_s3_bucket_versioning"),
    only("aws_s3_bucket_object_lock_configuration"),
    none(None, r"\bobject_lock_enabled\b", r"\bversioning \{"),
    has(STORAGE, """
      dynamic "statement" {
        for_each = each.value.unversioned ? [true] : []
        content {
          sid       = "DenyRetainedCopies"
          effect    = "Deny"
          actions   = ["s3:PutBucketVersioning", "s3:PutBucketObjectLockConfiguration"]
          resources = [each.value.bucket.arn]
          principals {
            type        = "*"
            identifiers = ["*"]
          }
        }
      }"""),
)
SERVING_COPIES = has(RECOVERY, """
      {
        Sid       = "DenyServingRecoveryCopies"
        Effect    = "Deny"
        Principal = "*"
        Action = [
          "s3:PutReplicationConfiguration", "s3:PutBucketVersioning", "s3:PutBucketObjectLockConfiguration",
        ]
        Resource = [local.serving_recovery_arn]
      }""")

CELL_RULES = {
    "ingress-ends-tls-at-balancer": (
        only("aws_lb_listener", "ingress"),
        block(INGRESS, 'resource "aws_lb_listener" "ingress"',
              'protocol = "TCP"',
              'default_action { type = "forward" target_group_arn = aws_lb_target_group.ingress.arn }'),
    ),
    "keeper-disk-is-plaintext": (
        only("aws_launch_template", "keeper", "cache"),
        block(FLEET, 'resource "aws_launch_template" "keeper"',
              "block_device_mappings { device_name = data.aws_ami.keeper.root_device_name ebs { encrypted = true } }"),
    ),
    "keeper-groups-share-a-zone": (
        only("aws_autoscaling_group", "keeper", "cache"),
        block(NVME, 'resource "aws_autoscaling_group" "cache"',
              "id = aws_launch_template.cache[0].id"),
        block(KEEPERS, 'module "keepers"', "private_subnet_ids = var.keepers.subnet_ids",
              "ca_issuer_endpoint = var.keepers.enrollment.endpoint",
              "ca_issuer_region = var.keepers.enrollment.region",
              "ca_issuer_function_arn = var.keepers.enrollment.function_arn",
              "ca_issuer_https_ca_pem = var.keepers.enrollment.https_ca_pem",
              "ca_pem = local.trust",
              "retired_ca_pem = var.retired_ca_pem"),
        has(KEEPER_SCRIPT,
            'zone=$(availability_zone_id) id=$(prepare_keeper "$store" "$runtime" "$deployment" /etc/logkeeper/ca.pem /etc/logkeeper/issuer-https-ca.pem "$zone")',
            'verify_keeper "$work/renewed.pem" "$state/private-key.pem" "$ca" "$cluster" "$id" "$zone"',
            'issue_keeper "$deployment" "$endpoint_ca" "$runtime" "$pending/private-key.pem" "$zone" "$pending/certificate.pem"',
            'verify_keeper "$pending/certificate.pem" "$pending/private-key.pem" "$ca" "$cluster" "$id" "$zone"'),
        has(FLEET,
            "zone_subnets = { for id, subnet in data.aws_subnet.keeper : subnet.availability_zone_id => id... }",
            "zones = { for zone, ids in local.zone_subnets : zone => ids[0] }",
            "condition = length(distinct([for subnet in data.aws_subnet.keeper : subnet.availability_zone_id])) == length(var.private_subnet_ids)"),
        has(FLEET_VARIABLES,
            "condition = length(var.private_subnet_ids) >= 3 && length(distinct(var.private_subnet_ids)) == length(var.private_subnet_ids)",
            "condition = var.keepers_per_zone >= 1 && floor(var.keepers_per_zone) == var.keepers_per_zone"),
        block(FLEET, 'resource "aws_autoscaling_group" "keeper"',
              "for_each = local.zones",
              "vpc_zone_identifier = [each.value]",
              "desired_capacity = var.keepers_per_zone",
              'tag { key = "LogkeeperZone" value = each.key propagate_at_launch = true }'),
    ),
    "keeper-hibernates": (
        only("aws_launch_template", "keeper", "cache"),
        block(FLEET, 'resource "aws_launch_template" "keeper"', "hibernation_options { configured = false }"),
    ),
    "keeper-keeps-swap": (
        has(KEEPER_SCRIPT, r"""
keep_memory_off_disk() {
    systemctl mask --now swap.target
    swapoff -a
    [[ $(wc -l < /proc/swaps) -le 1 ]] || fail "The host keeps swap on"
    systemctl mask hibernate.target hybrid-sleep.target suspend-then-hibernate.target kdump.service
    systemctl stop kdump.service || true
    [[ $(cat /sys/kernel/kexec_crash_loaded 2>/dev/null || echo 0) == 0 ]] || fail "The host keeps a crash kernel loaded"
    sysctl -q -w 'kernel.core_pattern=|/bin/false'
}"""),
        block(FLEET, 'resource "aws_launch_template" "keeper"',
              '{ path = "/usr/local/sbin/logkeeper-keeper", permissions = "0755", content = file("${path.module}/keeper.sh") }'),
    ),
    "keeper-lives-twice": (
        only("aws_launch_template", "keeper", "cache"),
        block(FLEET, 'resource "aws_launch_template" "keeper"',
              "disable_api_stop = true", 'instance_initiated_shutdown_behavior = "terminate"'),
    ),
    # Start the memory guard immediately after loading the issuer functions.
    "keeper-memory-guard-not-called": (
        has(KEEPER_SCRIPT, "source /usr/local/lib/logkeeper/issuer.sh keep_memory_off_disk region="),
    ),
    "keeper-metadata-takes-no-token": (
        only("aws_launch_template", "keeper", "cache"),
        block(FLEET, 'resource "aws_launch_template" "keeper"', 'http_tokens = "required"'),
    ),
    # Every right of the role is in the fleet's own policies, where each put is in one of the statements below. The cell gives
    # it none.
    "keeper-writes-key-objects": (
        only("aws_iam_policy"),
        only("aws_iam_role_policy_attachment", "execution", "cache_host"),
        block(NVME, 'resource "aws_iam_role_policy_attachment" "cache_host"',
              "role = aws_iam_role.cache_host[0].name"),
        block(FLEET, 'resource "aws_launch_template" "keeper"',
              "iam_instance_profile { arn = aws_iam_instance_profile.keeper.arn }"),
        block(FLEET_IDENTITY, 'resource "aws_iam_instance_profile" "keeper"', "role = aws_iam_role.keeper.name"),
        none((FLEET_IDENTITY,),
             r'"kms:', r'"iam:', r'"\*:', r'"s3:[^"]*\*', r'"s3:(?!GetObject"|PutObject"|if-)',
             r'Action = "\*"', r'Action = \["\*', r"\bNot(?:Action|Resource|Principal)\b"),
        none((KEEPERS,), r'\bresource "aws_iam_'),
        block(FLEET_IDENTITY, 'resource "aws_iam_role" "keeper"', '"sts:AssumeRole"'),
        block(FLEET_IDENTITY, 'resource "aws_iam_role_policy" "keeper_registers"',
              'policy = jsonencode({ Version = "2012-10-17", Statement = local.iam.registers })'),
        block(FLEET_IDENTITY, 'resource "aws_iam_role_policy" "keeper_keys"',
              'for side in local.iam.places.SegmentKeys.buckets : replace(replace(grant.Resource, "<bucket>", home[side]), "<scope>", scope)'),
        has(FLEET_IAM,
            '"Sid": "ReadAdmission", "Effect": "Allow", "Action": "s3:GetObject", "Resource": "${registers_arn}/cluster/${cluster}/admission"',
            '"Sid": "ReadClockWords", "Effect": "Allow", "Action": "s3:GetObject", "Resource": "${registers_arn}/cluster/${cluster}/clock-words/*"',
            '"Sid": "PublishClocks", "Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"], "Resource": "${registers_arn}/cluster/${cluster}/clocks/*"',
            '"Sid": "RequireClockPrecondition", "Effect": "Deny", "Action": "s3:PutObject", "Resource": "${registers_arn}/cluster/${cluster}/clocks/*", "Condition": {"Null": {"s3:if-match": "true", "s3:if-none-match": "true"}}',
            '"Sid": "KeeperSegmentKeys", "Effect": "Allow", "Action": "s3:GetObject", "Resource": "arn:${partition}:s3:::<bucket>/keys/<scope>/log/*/seg/*"'),
    ),
    "key-deletes-allowed": KEY_BOUNDARY + (
        has(STORAGE, """
      {
        Sid       = "DenyKeyObjectRemoval"
        Effect    = "Deny"
        Principal = "*"
        Action = [
          "s3:DeleteObject*", "s3:PutObject?*", "s3:UpdateObject*", "s3:RestoreObject", "s3:Replicate*",
          "s3:BypassGovernanceRetention",
        ]
        Resource = ["${home.arn}/*"]
      }"""),
    ),
    # The rules that remain end uploads that never completed, in buckets without keys.
    "key-objects-expire": KEY_BOUNDARY + (
        only("aws_s3_bucket_lifecycle_configuration", "data", "log_registers", "registers"),
        block(STORAGE, 'resource "aws_s3_bucket_lifecycle_configuration" "data"', "bucket = aws_s3_bucket.data.id"),
        block(REGISTERS, 'resource "aws_s3_bucket_lifecycle_configuration" "registers"', "bucket = aws_s3_bucket.registers.id"),
        block(REGISTERS, 'resource "aws_s3_bucket_lifecycle_configuration" "log_registers"',
              "bucket = aws_s3_bucket.log_registers.id"),
        none(None, r"\blifecycle_rule \{"),
        has(STORAGE, """
      {
        Sid       = "DenyKeyLifecycleRules"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutLifecycleConfiguration"]
        Resource  = [home.arn]
      }"""),
    ),
    "key-put-is-unconditional": KEY_BOUNDARY + (
        has(STORAGE, """
      {
        Sid       = "DenyUnconditionalKeyPut"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutObject"]
        Resource  = ["${home.arn}/*"]
        Condition = { Null = { "s3:if-match" = "true", "s3:if-none-match" = "true" } }
      }"""),
    ),
    "key-versions-allowed": EVERY_BUCKET + NO_VERSIONS,
    "key-writer-is-anyone": KEY_BOUNDARY + (
        has(STORAGE, """
      {
        Sid       = "DenyKeyPutOutsideWriterRoles"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutObject"]
        Resource  = ["${home.arn}/*"]
        Condition = { ArnNotLike = { "aws:PrincipalArn" = home.writers } }
      }""", """
      key_writer_roles = merge({
        for role in ["node", "worker"] : role => compact([
          "arn:${local.partition}:iam::${local.account}:role/rtdb.${var.cell}.*.${role}",
          var.cell_accounts == null ? null : "arn:${local.partition}:iam::*:role/rtdb.${var.cell}.m-*.${role}",
        ])
        }, {
        control = ["arn:${local.partition}:iam::${local.account}:role/rtdb.${var.cell}.control"]
      })"""),
    ),
    "recovery-deletes-allowed": HISTORY_BOUNDARY + (
        has(STORAGE, """
      {
        Sid       = "DenyRemovingHistoryNames"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource  = ["${aws_s3_bucket.recovery_history.arn}/*"]
      }""", """
      {
        Sid       = "DenyUnconditionalHistoryPut"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutObject"]
        Resource  = ["${aws_s3_bucket.recovery_history.arn}/*"]
        Condition = { Null = { "s3:if-match" = "true", "s3:if-none-match" = "true" } }
      }"""),
        has(RECOVERY, """
      {
        Sid       = "DenyRemovingServingRecoveryNames"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource  = ["${local.serving_recovery_arn}/*"]
      }""", """
      {
        Sid       = "DenyUnconditionalServingRecoveryPut"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutObject"]
        Resource  = ["${local.serving_recovery_arn}/*"]
        Condition = { Null = { "s3:if-match" = "true", "s3:if-none-match" = "true" } }
      }"""),
    ),
    "recovery-versions-allowed": EVERY_BUCKET + NO_VERSIONS + (SERVING_COPIES,),
    "storage-is-public": (
        only("aws_s3_bucket", *BUCKETS),
        only("aws_s3_bucket_public_access_block", *SETTINGS),
        *(block(path, f'resource "aws_s3_bucket_public_access_block" "{name}"', bucket,
                "block_public_acls = true", "block_public_policy = true",
                "ignore_public_acls = true", "restrict_public_buckets = true")
          for path, name, bucket in (
              (STORAGE, "primary", "for_each = local.primary_buckets bucket = each.value.bucket.id"),
              (STORAGE, "replica", "for_each = local.replica_buckets provider = aws.replica bucket = each.value.bucket.id"),
              (RECOVERY, "recovery_serving", "bucket = aws_s3_bucket.recovery_serving[0].id"),
              (REGISTERS, "registers", "bucket = aws_s3_bucket.registers.id"),
              (REGISTERS, "log_registers", "bucket = aws_s3_bucket.log_registers.id"))),
    ),
    "storage-replicates": EVERY_BUCKET + (
        only("aws_s3_bucket_replication_configuration"),
        none(None, r"\breplication_configuration \{"),
        SERVING_COPIES,
        has(STORAGE, """
      statement {
        sid       = "DenyReplication"
        effect    = "Deny"
        actions   = ["s3:PutReplicationConfiguration"]
        resources = [each.value.bucket.arn]
        principals {
          type        = "*"
          identifiers = ["*"]
        }
      }"""),
    ),
    "storage-takes-plain-http": EVERY_BUCKET + (
        has(STORAGE, """
      statement {
        sid       = "DenyInsecureTransport"
        effect    = "Deny"
        actions   = ["s3:*"]
        resources = [each.value.bucket.arn, "${each.value.bucket.arn}/*"]
        principals {
          type        = "*"
          identifiers = ["*"]
        }
        condition {
          test     = "Bool"
          variable = "aws:SecureTransport"
          values   = ["false"]
        }
      }"""),
        has(RECOVERY, """
      {
        Sid       = "DenyInsecureTransport"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:*"]
        Resource  = [local.serving_recovery_arn, "${local.serving_recovery_arn}/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      }"""),
        # Terraform reads both registers policies out of the template.
        has(REGISTERS_POLICY,
            '"bucket": [ {"Sid": "DenyInsecureTransport", "Effect": "Deny", "Principal": "*", "Action": ["s3:*"], '
            '"Resource": ${jsonencode(concat([registers], ["${registers}/*"]))}, "Condition": {"Bool": {"aws:SecureTransport": "false"}}}',
            '"log_bucket": [ {"Sid": "DenyInsecureTransport", "Effect": "Deny", "Principal": "*", "Action": ["s3:*"], '
            '"Resource": ${jsonencode(concat([log_registers], ["${log_registers}/*"]))}, "Condition": {"Bool": {"aws:SecureTransport": "false"}}}'),
        has(REGISTERS,
            'registers_policy_document = "${path.module}/registers-policy.generated.json.tftpl"',
            "registers_policy = jsondecode(templatefile(local.registers_policy_document, local.registers_facts))",
            "{ registers = local.registers_policy.bucket, log_registers = local.registers_policy.log_bucket }",
            "Statement = concat(local.bucket_register_policy.registers, local.member_register_policy.registers)",
            "Statement = concat(local.bucket_register_policy.log_registers, local.member_register_policy.log_registers)"),
        block(REGISTERS, 'resource "aws_s3_bucket_policy" "registers"',
              "bucket = aws_s3_bucket.registers.id", "policy = local.registers_bucket_policy"),
        block(REGISTERS, 'resource "aws_s3_bucket_policy" "log_registers"',
              "bucket = aws_s3_bucket.log_registers.id", "policy = local.log_registers_bucket_policy"),
    ),
    "witness-regions-coincide": (
        only("aws_dynamodb_table", "recovery_witness"),
        block(WITNESS, 'resource "aws_dynamodb_table" "recovery_witness"',
              "replica { region_name = var.recovery_region",
              "global_table_witness { region_name = var.witness_region }",
              "length(toset([local.region, var.recovery_region, var.witness_region])) == 3"),
    ),
    "witness-replica-lags": (
        only("aws_dynamodb_table", "recovery_witness"),
        block(WITNESS, 'resource "aws_dynamodb_table" "recovery_witness"',
              'replica { region_name = var.recovery_region consistency_mode = "STRONG" }'),
    ),
    "witness-table-deletable": (
        only("aws_dynamodb_table", "recovery_witness"),
        block(WITNESS, 'resource "aws_dynamodb_table" "recovery_witness"', "deletion_protection_enabled = true"),
    ),
}


def pool_defaults(tree):
    """The published class supplies all four sets of defaults read by the pool."""
    try:
        defaults = json.loads(tree.read(POOL_CLASSES) or "")["classes"]["default"]
    except (ValueError, KeyError, TypeError):
        yield f"{POOL_CLASSES} has no default class"
        return
    for name in ("limits", "node", "worker", "followers"):
        if not isinstance(defaults, dict) or not isinstance(defaults.get(name), dict) or not defaults[name]:
            yield f"{POOL_CLASSES} has no defaults for {name}"


POOL_RULES = {
    "pool-class-defaults-bypassed": (
        pool_defaults,
        has(POOL_MAIN,
            'published = jsondecode(file("${path.module}/pool-classes.json"))',
            "defaults = local.published.classes.default",
            "limits = { for name, value in local.defaults.limits : name => coalesce(var.limits[name], local.class.limits[name], value) }",
            "node = { for name, value in local.defaults.node : name => (",
            "coalesce(var.node[name], local.class.node[name], value)",
            "worker = { for name, value in local.defaults.worker : name => coalesce(var.worker[name], local.class.worker[name], value) }",
            "followers = local.defaults.followers"),
    ),
    "pool-service-runs-wrong-task": (
        only("aws_ecs_service", "unit"),
        only("aws_ecs_task_definition", "unit"),
        has(POOL_MAIN, """units = {
            node = { size = local.sizing.node, role_name = "rtdb.${local.cell}.${var.pool}.node" }
            worker = { size = local.sizing.worker, role_name = "rtdb.${local.cell}.${var.pool}.worker" }
            follower = { size = local.sizing.followers, role_name = "rtdb.${local.cell}.${var.pool}.follower" }
        }"""),
        block(POOL_MAIN, 'resource "aws_ecs_task_definition" "unit"',
              "for_each = local.units", 'requires_compatibilities = [var.nvme == null ? "FARGATE" : "EC2"]'),
        block(POOL_MAIN, 'resource "aws_ecs_service" "unit"',
              "for_each = local.units", "task_definition = aws_ecs_task_definition.unit[each.key].arn",
              'launch_type = var.nvme == null ? "FARGATE" : null',
              'for_each = var.nvme == null ? [] : [var.nvme.provider_name]',
              'capacity_provider = capacity_provider_strategy.value'),
    ),
    "pool-task-uses-another-role": (
        block(POOL_IAM, 'resource "aws_iam_role" "unit"',
              "for_each = local.units", "name = each.value.role_name", "assume_role_policy = local.task_trust"),
        block(POOL_IAM, 'resource "aws_iam_role" "member_execution"',
              "for_each = local.member ? local.units : {}", "assume_role_policy = local.task_trust"),
        block(POOL_MAIN, 'resource "aws_ecs_task_definition" "unit"',
              "task_role_arn = aws_iam_role.unit[each.key].arn",
              "execution_role_arn = local.member ? aws_iam_role.member_execution[each.key].arn : var.cell.process.execution_roles[each.key]"),
    ),
}

INVARIANTS = {name: (module, rules) for module, entries in (("rtdb-cell", CELL_RULES), ("rtdb-pool", POOL_RULES))
              for name, rules in entries.items()}


def rows_of(rows, keys):
    return isinstance(rows, list) and all(isinstance(row, dict) and list(row) == keys for row in rows)


def form_problems(manifest):
    if (not isinstance(manifest, dict) or list(manifest) != KEYS or manifest["schema"] != SCHEMA
            or not rows_of(manifest["modules"], MODULE_KEYS) or not rows_of(manifest["invariants"], INVARIANT_KEYS)
            or not all(isinstance(value, str) and value for row in manifest["invariants"] for value in row.values())):
        yield f"the manifest is not of the form {SCHEMA}"
        return
    external = manifest["external_contracts"]
    keeper = external.get("logkeeper") if isinstance(external, dict) else None
    if (not isinstance(keeper, dict) or set(external) != {"logkeeper"}
            or set(keeper) != {"repository", "revision", "module_path", "iam"}
            or keeper["repository"] != LOGKEEPER or keeper["module_path"] != CLUSTER
            or keeper["iam"] != "contracts/iam.json"
            or not isinstance(keeper["revision"], str) or not re.fullmatch("[0-9a-f]{40}", keeper["revision"])):
        yield f"the Logkeeper contract is not of the form {SCHEMA}"
        return
    if manifest["owner"] != OWNER or manifest["about"] != ABOUT:
        yield "the manifest does not state its owner and what it is about as this check does"
    if {row["id"]: row["module_path"] for row in manifest["modules"]} != MODULES or len(manifest["modules"]) != len(MODULES):
        yield f"the modules of the manifest are not {MODULES}"
    ids = [row["id"] for row in manifest["invariants"]]
    if ids != sorted(set(ids)):
        yield "the invariants are not sorted by id, or one is there twice"
    for row in manifest["invariants"]:
        if row["module"] not in MODULES:
            yield f"{row['id']}: {row['module']} is no module of the manifest"
        elif row["id"] in INVARIANTS and INVARIANTS[row["id"]][0] != row["module"]:
            yield f"{row['id']}: the rule belongs to another module"
        if row["status"] != "enforced":
            yield f"{row['id']}: its status is {row['status']}, and this check enforces it"
        if re.search(r"/|\.(?:tf|tftpl|hcl|sh|json)\b", row["summary"]):
            yield f"{row['id']}: its summary names a path"


def problems(manifest, read, files):
    """`read` gives the text of a path or None, and `files` lists the Terraform files of the module."""
    found = list(form_problems(manifest))
    if any("of the form" in problem for problem in found):
        return found
    tree = Tree(read, files)
    revision = manifest["external_contracts"]["logkeeper"]["revision"]
    source = f'git::{LOGKEEPER}//{CLUSTER}?ref={revision}'
    if re.findall(r'\bsource = "([^"]+)"', tree.block(KEEPERS, 'module "keepers"') or "") != [source]:
        found.append(f"{KEEPERS} differs from the Logkeeper contract pin")
    for row in manifest["modules"]:
        # The outputs of a module are those of its own directory, and not of the modules in it.
        stated = [name for path in files if path.rpartition("/")[0] == row["module_path"] for name in OUTPUT.findall(tree.text(path))]
        listed = row["outputs"]
        if not isinstance(listed, list) or sorted(map(str, listed)) != sorted(stated):
            found.append(f"{row['id']}: the module has the outputs {sorted(stated)}, and the manifest {listed}")
    published = {row["id"] for row in manifest["invariants"]}
    found += [f"{name} is published, and no rule here holds it" for name in sorted(published - INVARIANTS.keys())]
    found += [f"{name} has a rule here, and the manifest leaves it out" for name in sorted(INVARIANTS.keys() - published)]
    trees = {module: Tree(read, [path for path in files if path.startswith(directory + "/")])
             for module, directory in MODULES.items()}
    trees["rtdb-cell"].files.extend(path for path in files if path.startswith(CLUSTER + "/"))
    for name, (module, rules) in INVARIANTS.items():
        found += [f"{name}: {problem}" for rule in rules for problem in rule(trees[module])]
    return found


# One edit of a source for each weakness, which must draw the refusal of the invariant that it names.
CONTROLS = (
    ("pool-class-defaults-bypassed", POOL_CLASSES, '"default": {', '"other": {'),
    ("pool-class-defaults-bypassed", POOL_MAIN, "followers = local.defaults.followers", "followers = local.class.followers"),
    ("pool-service-runs-wrong-task", POOL_MAIN, "aws_ecs_task_definition.unit[each.key].arn", 'aws_ecs_task_definition.unit["node"].arn'),
    ("pool-task-uses-another-role", POOL_MAIN, "aws_iam_role.unit[each.key].arn", 'aws_iam_role.unit["worker"].arn'),
    ("ingress-ends-tls-at-balancer", INGRESS, '  protocol          = "TCP"\n  default_action', '  protocol          = "TLS"\n  default_action'),
    ("keeper-disk-is-plaintext", FLEET, "      encrypted = true", "      encrypted = false"),
    ("keeper-groups-share-a-zone", FLEET, '    key                 = "LogkeeperZone"\n    value               = each.key',
     '    key                 = "LogkeeperZone"\n    value               = "eu-west-1a"'),
    ("keeper-hibernates", FLEET, "    configured = false", "    configured = true"),
    ("keeper-keeps-swap", KEEPER_SCRIPT, "    swapoff -a\n", "    # swapoff -a\n"),
    ("keeper-lives-twice", FLEET, "disable_api_stop        = true", "disable_api_stop        = false"),
    ("keeper-memory-guard-not-called", KEEPER_SCRIPT, "    keep_memory_off_disk\n", ""),
    ("keeper-metadata-takes-no-token", FLEET, '= "required"', '= "optional"'),
    ("keeper-writes-key-objects", FLEET_IAM,
     '"Sid": "KeeperSegmentKeys",\n      "Effect": "Allow",\n      "Action": "s3:GetObject",',
     '"Sid": "KeeperSegmentKeys",\n      "Effect": "Allow",\n      "Action": ["s3:GetObject", "s3:PutObject"],'),
    ("keeper-writes-key-objects", FLEET_IAM,
     '"Sid": "PublishClocks",\n      "Effect": "Allow",\n      "Action": ["s3:GetObject", "s3:PutObject"],\n      "Resource": "${registers_arn}/cluster/${cluster}/clocks/*"',
     '"Sid": "PublishClocks",\n      "Effect": "Allow",\n      "Action": ["s3:GetObject", "s3:PutObject"],\n      "Resource": "${registers_arn}/*"'),
    ("keeper-writes-key-objects", KEEPERS, "module \"keepers\" {", "resource \"aws_iam_role_policy\" \"keeper\" {\n}\nmodule \"keepers\" {"),
    ("key-deletes-allowed", STORAGE, '"s3:DeleteObject*", ', ""),
    ("key-deletes-allowed", STORAGE, 'local.key_write_boundary : statements if name == "replica_${each.key}"',
     'local.key_write_boundary : statements if name == "primary_${each.key}"'),
    ("key-objects-expire", STORAGE, 'Action    = ["s3:PutLifecycleConfiguration"]', 'Action    = ["s3:GetLifecycleConfiguration"]'),
    ("key-put-is-unconditional", STORAGE, 'Sid       = "DenyUnconditionalKeyPut"\n        Effect    = "Deny"',
     'Sid       = "DenyUnconditionalKeyPut"\n        Effect    = "Allow"'),
    ("key-versions-allowed", STORAGE, 'unversioned = role != "data"', "unversioned = false"),
    ("key-versions-allowed", STORAGE, 'resource "aws_s3_bucket_lifecycle_configuration" "data" {',
     'resource "aws_s3_bucket_versioning" "data" {\n}\nresource "aws_s3_bucket_lifecycle_configuration" "data" {'),
    ("key-writer-is-anyone", STORAGE, 'Condition = { ArnNotLike = { "aws:PrincipalArn" = home.writers } }',
     'Condition = { ArnNotLike = { "aws:PrincipalArn" = ["arn:aws:iam::*:role/*"] } }'),
    ("recovery-deletes-allowed", RECOVERY, 'Action    = ["s3:DeleteObject", "s3:DeleteObjectVersion"]', 'Action    = ["s3:DeleteObject"]'),
    ("recovery-versions-allowed", RECOVERY, '"s3:PutBucketVersioning", ', ""),
    ("storage-is-public", RECOVERY, "block_public_policy     = true", "block_public_policy     = false"),
    ("storage-replicates", STORAGE, 'actions   = ["s3:PutReplicationConfiguration"]', 'actions   = ["s3:GetReplicationConfiguration"]'),
    ("storage-takes-plain-http", STORAGE, '      variable = "aws:SecureTransport"\n      values   = ["false"]',
     '      variable = "aws:SecureTransport"\n      values   = ["true"]'),
    ("storage-takes-plain-http", STORAGE, 'resource "aws_s3_bucket" "data" {',
     'resource "aws_s3_bucket" "scratch" {\n}\nresource "aws_s3_bucket" "data" {'),
    ("witness-regions-coincide", WITNESS, "    region_name = var.witness_region", "    region_name = var.recovery_region"),
    ("witness-replica-lags", WITNESS, 'consistency_mode = "STRONG"', 'consistency_mode = "EVENTUAL"'),
    ("witness-table-deletable", WITNESS, "deletion_protection_enabled = true", "deletion_protection_enabled = false"),
)


def selftest(manifest, read, files):
    text, code = scan('a = "x # ${f({ b = "}" })} $${c}"  # d "\n/* { */ e {\n  g = <<-EOT\n    it\'s {\n  EOT\n}\n')
    assert len(text) == len(code) and text.startswith('a = "x # ${f({ b = "}" })} $${c}" e { g = <<-EOT'), text
    assert text.endswith("EOT }") and code.count("{") == code.count("}") == 2, code
    assert times("Resource = [a]", "NotResource = [a]") == 0 and times("a = true", "a = trues") == 0

    def judge(change=None, **texts):
        changed = json.loads(json.dumps(manifest))
        if change:
            change(changed)
        return problems(changed, lambda path: texts.get(path, read(path)), files)

    # A source that is already wrong is what the check itself refuses.
    before = set(judge())
    for name, path, old, new in CONTROLS:
        source = read(path) or ""
        assert source.count(old) == 1, f"the control of {name}: {path} has its text {source.count(old)} times"
        drawn = set(judge(**{path: source.replace(old, new)})) - before
        assert any(problem.startswith(f"{name}: ") for problem in drawn), (name, drawn)
    assert {name for name, *_ in CONTROLS} == INVARIANTS.keys(), "an invariant has no control"

    def first(**values):
        return lambda changed: changed["invariants"][0].update(values)

    outputs = f"{CELL}/outputs.tf"
    forms = (
        ("of the form", judge(lambda changed: changed.pop("owner"))),
        ("of the form", judge(first(source="storage.tf"))),
        ("of the form", judge(lambda changed: changed["external_contracts"].clear())),
        ("differs from the Logkeeper contract pin", judge(**{KEEPERS: read(KEEPERS).replace("?ref=", "?wrong=")})),
        ("state its owner", judge(lambda changed: changed.update(owner="logkeeper"))),
        ("the modules of the manifest", judge(lambda changed: changed["modules"][0].update(module_path="aws"))),
        ("has the outputs", judge(lambda changed: changed["modules"][0]["outputs"].pop())),
        ("has the outputs", judge(**{outputs: (read(outputs) or "") + '\noutput "bucket" {\n  value = 1\n}\n'})),
        ("not sorted", judge(lambda changed: changed["invariants"].reverse())),
        ("is no module", judge(first(module="unknown"))),
        ("belongs to another module", judge(first(module="rtdb-pool"))),
        ("has the outputs", judge(lambda changed: changed["modules"][1]["outputs"].pop())),
        ("its status is", judge(first(status="planned"))),
        ("names a path", judge(first(summary="As ingress.tf has it."))),
        ("no rule here holds it", judge(first(id="a-new-weakness"))),
        ("the manifest leaves it out", judge(lambda changed: changed["invariants"].pop())),
    )
    for wording, found in forms:
        assert any(wording in problem for problem in set(found) - before), (wording, found)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--selftest", action="store_true")
    options = parser.parse_args()
    root = options.root

    upstream = {}
    @functools.cache
    def read(path):
        if path.startswith(CLUSTER + "/") or path == FLEET_IAM:
            return upstream.get(path)
        return (root / path).read_text(encoding="utf-8") if (root / path).is_file() else None

    text = read(MANIFEST)
    if text is None:
        print(f"topology-contract: {MANIFEST} does not exist", file=sys.stderr)
        return 1
    manifest = json.loads(text)
    files = [path.relative_to(root) for directory in MODULES.values() for path in sorted((root / directory).rglob("*.tf"))]
    files = [path.as_posix() for path in files if not {"tests", ".terraform"} & set(path.parts)]
    if not list(form_problems(manifest)):
        try:
            upstream = keeper_sources(root, manifest["external_contracts"]["logkeeper"])
        except (ValueError, subprocess.CalledProcessError) as error:
            print(f"topology-contract: {error}", file=sys.stderr)
            return 1
        files.extend(path for path in upstream if path.endswith(".tf"))
    if options.selftest:
        selftest(manifest, read, files)
        return 0
    found = [] if text == json.dumps(manifest, indent=2) + "\n" else [f"{MANIFEST} is not written as `json.dumps(manifest, indent=2)`"]
    found += problems(manifest, read, files)
    for problem in dict.fromkeys(found):
        print(f"topology-contract: {problem}", file=sys.stderr)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
