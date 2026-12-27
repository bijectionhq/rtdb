# The storage grants of every pool's node, worker and read follower task roles (OD-SP14, OD-SP10's split by privilege), rendered
# once by the cell and attached by each pool to its own roles (pools.tf, `pool_contract.storage.grants`). Every statement
# here names the cell's storage domain, never a pool, so a pool adds no statement of its own beyond what is
# scoped to its own pool (its due signing keys, its retry receipts, its registers).
#
# Storage (data bucket, the two key homes, their KMS keys and replicas) is storage.tf's: one domain per cell, shared by
# every pool. Register grants live in registers.tf and rtdb-pool. What a node and a follower may do with the log's registers
# and its key home are Logkeeper's own statements (registers.tf, `log_grants`), scoped to the storage domain. The keepers'
# role is the Logkeeper module's. This file grants the domain's `data/` and key home to nodes and workers (IDEAL §9:
# "`data/` and the key home to the domain").
#
# Deletes in the data bucket (SPEC R5, OD-SP14): only the node may remove objects, for disposal and the domain's
# collection, granted in its own `node_disposal` statements. Nodes collect: the first node by `rank` of each pool
# runs `collect` (rust/crates/cell/src/disposal.rs). Workers are denied every delete and never collect.
#
# There are two key homes, each with two buckets and a multi-Region KMS key of its own. The log's (`log_key_buckets`,
# `log_keys`) holds the segment keys and the pools' KEKs that wrap them, and the keepers read it. RTDB's (`key_buckets`,
# `domain_keys`) holds every other key. Neither is named here: Terraform attaches rendered sections, and adds how S3 itself uses
# the KMS keys and what the buckets refuse of every caller (storage.tf).
#
# - `rtdb-iam` renders who reads, creates, replaces and unwraps which key of RTDB's home into
#   `key-home-policy.generated.json.tftpl` (`rtdb iam-policy cell key-home`, `rust/crates/iam/src/key_home.rs`). A pool's
#   own keys are rtdb-pool's (`rtdb iam-policy pool key-home`).
# - Logkeeper says what a node and a follower may do in the log's home, and registers.tf attaches it (`log_grants`).
# - `cargo test -p rtdb-iam` fails when a checked-in template differs from the rendering.
#
# Nothing deletes a key object. A tombstone overwrites the key and keeps its name from being created again. The keepers' role
# is the Logkeeper module's: it asks whether a segment's key is retired, and can unwrap none.

locals {
  data_objects  = "${aws_s3_bucket.data.arn}/${local.data_root}/*"
  # An S3 ARN follows from the bucket's name, which a plan knows before the bucket exists. A plan can then measure the key
  # bucket policies (`key_policy_bytes`).
  key_bucket_arns = {
    for name, bucket in { primary = aws_s3_bucket.primary_keys, replica = aws_s3_bucket.replica_keys } :
    name => "arn:${local.partition}:s3:::${bucket.bucket}"
  }
  key_buckets   = [local.key_bucket_arns.primary, local.key_bucket_arns.replica]
  domain_keys   = [aws_kms_key.domain.arn, aws_kms_replica_key.domain.arn]
  # The log's key home, the same way.
  log_key_bucket_arns = {
    for name, bucket in { primary = aws_s3_bucket.primary_log_keys, replica = aws_s3_bucket.replica_log_keys } :
    name => "arn:${local.partition}:s3:::${bucket.bucket}"
  }
  log_key_buckets = [local.log_key_bucket_arns.primary, local.log_key_bucket_arns.replica]
  log_keys        = [aws_kms_key.log.arn, aws_kms_replica_key.log.arn]

  # The facts of the generated key-home policies. The callers are those that the buckets' and the keys' own policies tell apart
  # (storage.tf, recovery_partners.tf).
  key_home_document = "${path.module}/key-home-policy.generated.json.tftpl"
  key_home_facts = {
    cell            = var.cell
    domain          = local.domain
    pool            = local.pool_tag
    key_buckets     = local.key_buckets
    log_key_buckets = local.log_key_buckets
    domain_keys     = ["*"]
    key_workers     = local.key_writer_roles.worker
    key_control     = local.key_writer_roles.control
    partner_nodes   = local.recovery_partner_designated_nodes
    partners        = local.recovery_partner_roles
  }
  # What the roles hold, over the keys' ARNs.
  key_home_policy = jsondecode(templatefile(local.key_home_document, merge(local.key_home_facts, { domain_keys = local.domain_keys })))
  # What the buckets' and the keys' own policies say. A key's policy calls the key `*`, since it can't name what it helps to
  # create. So these depend on no key, and a plan can measure them.
  key_home_resource_policy = jsondecode(templatefile(local.key_home_document, local.key_home_facts))

  # A function URL call needs `InvokeFunctionUrl` and `InvokeFunction`. A direct invoke carries no IAM authorizer
  # context, so the function refuses it.
  issuance = {
    Sid      = "ObtainNodeCertificate"
    Effect   = "Allow"
    Action   = ["lambda:InvokeFunctionUrl", "lambda:InvokeFunction"]
    Resource = local.issuer_arn
  }

  # Not narrowed by prefix: the bucket holds only this domain's objects, and S3 answers a read of a missing name with 404
  # only to a caller that may list the bucket.
  data_list = {
    Sid      = "DataList"
    Effect   = "Allow"
    Action   = "s3:ListBucket"
    Resource = aws_s3_bucket.data.arn
  }
  # What opening the bucket asks (rust/crates/s3/src/blob_store.rs, `open_probed`), and each answer must come: its
  # versioning, its Object Lock and its lifecycle rules, one of which must end incomplete uploads (storage.tf).
  data_bucket = {
    Sid      = "DataBucketPosture"
    Effect   = "Allow"
    Action   = ["s3:GetBucketVersioning", "s3:GetBucketObjectLockConfiguration", "s3:GetLifecycleConfiguration"]
    Resource = aws_s3_bucket.data.arn
  }
  data_read = {
    Sid      = "DataRead"
    Effect   = "Allow"
    Action   = "s3:GetObject"
    Resource = local.data_objects
  }
  data_write = {
    Sid      = "DataWrite"
    Effect   = "Allow"
    Action   = ["s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
    Resource = local.data_objects
  }
  # storage.tf encrypts the data and key buckets with the domain key, and the log's key buckets with the log's key
  # (SSE-KMS, bucket keys), so object reads and
  # writes also use the key through S3, under S3's own encryption context: `GenerateDataKey` for any object write
  # (data files, catalog pages, key objects), `Decrypt` for any object read. This is S3's use of the
  # key on the caller's behalf, not key generation: `kms:ViaService` confines both to S3.
  bucket_encryption_read = [{
    Sid      = "BucketEncryption"
    Effect   = "Allow"
    Action   = ["kms:Decrypt"]
    Resource = local.domain_keys
    Condition = { StringEquals = { "kms:ViaService" = [
      "s3.${local.region}.${local.aws_suffix}",
      "s3.${data.aws_region.replica.region}.${local.aws_suffix}",
    ] } }
  }]

  bucket_encryption_write = [for statement in local.bucket_encryption_read : merge(statement, {
    Action = ["kms:GenerateDataKey", "kms:Decrypt"]
  })]

  # The same for a role that opens the log's key home.
  log_encryption_read  = [for statement in local.bucket_encryption_read : merge(statement, { Resource = concat(local.domain_keys, local.log_keys) })]
  log_encryption_write = [for statement in local.bucket_encryption_write : merge(statement, { Resource = concat(local.domain_keys, local.log_keys) })]

  grants = {
    # Node: reads and writes its domain's objects. Its use of the key home is in `node_keys`, its deletes are in
    # `node_disposal`, its registers rtdb-pool's. No Logkeeper archive access: draft 4 deletes the archive as a
    # tier (IDEAL §1 "What the laws remove").
    node = concat([
      local.issuance,
      local.data_bucket,
      local.data_list,
      local.data_read,
      local.data_write,
      {
        Sid      = "ReadRecoveryHistoryBucket"
        Effect   = "Allow"
        Action   = ["s3:GetBucketVersioning", "s3:ListBucket"]
        Resource = aws_s3_bucket.recovery_history.arn
      },
      {
        Sid      = "SettleRecoveryHistory"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject"]
        Resource = "${aws_s3_bucket.recovery_history.arn}/*"
      },
      # Writer enrollment, coverage and bucket generations in the recovery witness (witness.tf).
      local.witness_access,
    ], local.key_home_policy.node_open, local.log_encryption_write, local.recovery_serving_grants)
    # The node's use of the key home. It stands apart because a node's statements together are longer than IAM accepts
    # inline for one role: the pool attaches this part as a managed policy (rtdb-pool iam.tf).
    node_keys = local.key_home_policy.node
    # The node's use of the log's registers and key home, a managed policy of its own too.
    node_log = local.log_grants.node

    # Worker: reads and creates its domain's objects; reads the key home, publishes its jobs' keyrings and records
    # erasures in them, and unwraps lineage keys but wraps none. It may NOT delete (OD-SP14) and does not collect or
    # retire keyrings: nodes do (SPEC R5).
    worker = concat([
      local.issuance,
      local.data_bucket,
      local.data_list,
      local.data_read,
      local.data_write,
      {
        Sid      = "WorkersNeverDelete"
        Effect   = "Deny"
        Action   = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource = concat(["${aws_s3_bucket.data.arn}/*"], [for bucket in local.key_buckets : "${bucket}/*"])
      },
    ], local.key_home_policy.worker, local.bucket_encryption_write)

    # Read follower: the node's reads and nothing else. Every write and delete in the data and key buckets is denied,
    # whatever else grants it; it unwraps keys but wraps none.
    follower = concat([
      local.issuance,
      local.data_bucket,
      local.data_list,
      local.data_read,
      {
        Sid      = "FollowersNeverWrite"
        Effect   = "Deny"
        Action   = ["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion", "s3:AbortMultipartUpload"]
        Resource = concat(["${aws_s3_bucket.data.arn}/*"], [for bucket in concat(local.key_buckets, local.log_key_buckets) : "${bucket}/*"])
      },
    ], local.key_home_policy.follower, local.log_grants.follower, local.log_encryption_read)

    # Disposal deletes data objects and retires keys with conditional puts.
    # The key buckets are unversioned, so a settled tombstone leaves no readable key object.
    node_disposal = concat(local.key_home_policy.node_retirement, [
      # An erase lists every version of a name and deletes each (rust/crates/s3/src/blob_store.rs, `erase`).
      {
        Sid      = "DisposalListVersions"
        Effect   = "Allow"
        Action   = "s3:ListBucketVersions"
        Resource = aws_s3_bucket.data.arn
      },
      {
        Sid      = "DisposalAndDestroy"
        Effect   = "Allow"
        Action   = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource = local.data_objects
      },
    ])
  }
}
