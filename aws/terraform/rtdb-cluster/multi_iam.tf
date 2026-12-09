# One task role per Multi service (OD-SP14, OD-SP10's split by privilege): per pool for node and worker, once per
# cell for ingress. The role name is the identity input: the issuance function maps `rtdb.<cell>.<pool>.node` and
# `.worker` to the certificate's `{cell, pool}` (P6). A certificate names no role; ingress obtains none.
#
# Storage (data bucket, key buckets, domain KMS key and replica) is storage.tf's: one domain per cell, shared by
# every pool. The registers (`head/`, `name/`, `member/`, `due/`, `route/`) and their per-role grants are
# multi_registers.tf's; the keepers' role is the Logkeeper module's. This file grants the domain's `data/` and key home to
# nodes and workers (IDEAL §9: "`data/` and the key home to the domain").
#
# Deletes in the data bucket (SPEC R5, OD-SP14): only the node may remove objects, for disposal and the domain's
# collection, granted in its own `multi_node_disposal` policy. Nodes collect: the first node by `rank` of each pool
# runs `collect` (rust/crates/cell/src/agent/disposal.rs). Workers are denied every delete and never collect.
#
# The key home (Logkeeper's `keyhome` crate, pinned in Cargo.toml: home.rs, keyring.rs, lineage.rs, custody.rs,
# aws_kms.rs, object_store_bucket.rs). Key objects live under `keys/<domain>/` in both key buckets (`multi_key_buckets`), each a
# revisioned envelope. Every keyhome write is conditional: `If-None-Match: *` to create a name, `If-Match: <etag>` to
# replace what was read. The primary bucket decides; the secondary follows by revision, create-only where it holds
# nothing and If-Match over a lower revision. Retirement is a tombstone, which overwrites the key material and keeps
# the name from being created again; the only deletes are a lineage key's destruction and a dropped segment's key. A
# tombstone is itself a conditional write, If-Match over the object read, or create-only for a name never written, so
# no grant here allows a blind PutObject. IAM cannot tell a tombstone from any other If-Match write, so an If-Match
# grant on a prefix is also the right to retire every name under it.
#   path under keys/<domain>/                    what                            writers and writes
#   lineage/<lineage>                            a fork family's lineage key     node: create-only (database birth)
#   lineage/<lineage>/custody/<origin>/<group>   custody group key               node: create-only; revoke If-Match
#   keyrings/<lineage>/<keyring>                 a publication's keyring         node, worker: create-only, If-Match
#                                                                                (successors, punctures, names; and
#                                                                                retirement by tombstone, nodes)
#   db/<db>/seg/<segment>                        a Logkeeper segment's data key  node: create-only (the sealer, at
#                                                K_S (IDEAL §0.1), wrapped under  genesis); read (writers, readers);
#                                                its pool's KEK                  delete (the dropper, when S drops)
#   kek/<pool>                                   a pool's key-encryption key     node: create-only (first node of
#                                                                                the pool); read
#   lineage-kek/<cell>/<pool>                    a pool's lineage KEK            node: create-only; workers: read
#   due-signing/v1/<cell>/<pool>/<version>       a pool's due signing key        control: create-only; pool nodes: read
#   <database id>/<generation>                   token keys (BucketKeyService)   node: create-only
# KMS wraps each pool's lineage and segment KEKs under the domain key and the exact KEK's context.
# Each process unwraps a needed pool KEK once and locally wraps and unwraps lineage or segment keys.
# The lineage key continues to seal keyrings and custody groups locally.
# A lineage key is leased for at most `L_KEY` (30 s).
# A GetObject of a name never written must answer 404, which S3 gives only to a caller with s3:ListBucket.
# BucketKeyService (rust/crates/crypt/src/bucket.rs) still keeps each database's token keys, generation 1 under the
# context {domain, database_id, generation}, created if-none-match; opening it reads both key buckets' posture and
# describes both regions' domain keys, so every process that opens domain storage needs those reads.
# Who runs what (rust/crates/storage sealing/keyrings.rs, rust/crates/db domain/lineage_secrets.rs and
# domain/collection.rs, rust/crates/server resources.rs):
#   node      creates lineage keys, publishes keyrings (create, then name their objects by If-Match), punctures and
#             retires them in collection, creates and revokes custody keys, creates token keys. As a Logkeeper
#             writer it creates its pool's lineage and log KEKs and each segment's key, and seals payloads under it;
#             as a reader it fetches segment keys; as the dropper (successor writer, parker or timer) it deletes a
#             dropped segment's key. kms:Encrypt and kms:Decrypt.
#   worker    `application::jobs`: compaction opens its inputs' keyrings and publishes its outputs' own keyring; the
#             erase job records successors and punctures by If-Match. Opening or sealing a keyring unwraps its lineage
#             key under the birth pool's lineage KEK. The writer already created both keys before publication.
#             Workers use kms:Decrypt for the lineage KEK.
#             Workers read no Logkeeper log (no keeper hints or `--log`) and open no custody group: they read only
#             lineage keys (and each lineage's `destroyed` marker), lineage KEKs, keyrings and token keys, and are denied
#             `db/*/seg/*`, `kek/*` and `lineage/*/custody/*`.
#   ingress   no domain storage and no keys.
#   keeper    no keys and no key-home access (the Logkeeper module's role): keepers store ciphertext only.
# Every process opens both buckets and may unwrap in either region, so every grant names both regions' buckets and
# keys (`multi_key_buckets`, `multi_domain_keys`).

locals {
  multi_partition   = data.aws_partition.current.partition
  multi_data        = one(aws_s3_bucket.data[*].arn)
  multi_key_buckets = concat(aws_s3_bucket.primary_keys[*].arn, aws_s3_bucket.replica_keys[*].arn)
  # Mode "multi" creates the storage without the Multi services (`multi = null`); these are empty or null there.
  multi_data_objects     = local.multi_services ? "${local.multi_data}/${local.multi_data_root}/*" : null
  multi_data_prefixes    = local.multi_services ? [local.multi_data_root, "${local.multi_data_root}/*"] : []
  multi_key_homes        = local.multi_services ? [for bucket in local.multi_key_buckets : "${bucket}/keys/${local.multi_domain}"] : []
  multi_due_signing_path = local.multi_services ? "due-signing/v1/${local.multi_config.cell}" : null
  multi_control_due_signing_objects = flatten([for home in local.multi_key_homes : [
    for pool in local.multi_pools : "${home}/${local.multi_due_signing_path}/${pool}/*"
  ]])
  # `keys/<domain>/<path>` in both key buckets, for each key-home path pattern.
  multi_key_paths = { for name, path in {
    keyrings    = "keyrings/*"
    lineage     = "lineage/*"
    custody     = "lineage/*/custody/*"
    segments    = "db/*/seg/*"
    kek         = "kek/*"
    lineage_kek = "lineage-kek/*"
    # A token-key generation, `<database id>/<generation>`: the database id is 64 hex digits, which no key-home
    # directory name matches.
    tokens = "${join("", [for _ in range(64) : "?"])}/*"
  } : name => [for home in local.multi_key_homes : "${home}/${path}"] }
  multi_domain_keys = concat(aws_kms_key.domain[*].arn, aws_kms_replica_key.domain[*].arn)

  # A function URL call needs `InvokeFunctionUrl` and `InvokeFunction`. A direct invoke carries no IAM authorizer
  # context, so the function refuses it.
  multi_issuance = {
    Sid      = "ObtainNodeCertificate"
    Effect   = "Allow"
    Action   = ["lambda:InvokeFunctionUrl", "lambda:InvokeFunction"]
    Resource = local.multi_issuer_arn
  }

  multi_data_list = {
    Sid       = "DataList"
    Effect    = "Allow"
    Action    = ["s3:ListBucket", "s3:ListBucketVersions"]
    Resource  = local.multi_data
    Condition = { StringLike = { "s3:prefix" = local.multi_data_prefixes } }
  }
  multi_data_bucket = {
    Sid      = "DataBucketPosture"
    Effect   = "Allow"
    Action   = ["s3:GetBucketLocation", "s3:GetBucketVersioning", "s3:ListBucketMultipartUploads"]
    Resource = local.multi_data
  }
  multi_data_read = {
    Sid      = "DataRead"
    Effect   = "Allow"
    Action   = ["s3:GetObject", "s3:GetObjectVersion"]
    Resource = local.multi_data_objects
  }
  multi_data_write = {
    Sid      = "DataWrite"
    Effect   = "Allow"
    Action   = ["s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
    Resource = local.multi_data_objects
  }
  # keyhome's two conditional writes: create a name (`If-None-Match: *`), and replace the object read
  # (`If-Match: <etag>`), which is also how a tombstone retires a name.
  multi_key_create_only = { StringEquals = { "s3:if-none-match" = "*" } }
  multi_key_if_match    = { Null = { "s3:if-match" = "false" } }

  # Opening BucketKeyService (`open`, `requalify`), which keeps token keys, reads both key buckets' posture and refuses
  # on drift (P5): every process that opens domain storage needs it. keyhome itself reads no posture: its buckets
  # declare themselves unversioned (`Versioning::Unknown`), and storage.tf forbids retained copies.
  multi_key_posture = {
    Sid      = "KeyBucketPosture"
    Effect   = "Allow"
    Action   = ["s3:GetBucketLocation", "s3:GetBucketVersioning", "s3:GetReplicationConfiguration", "s3:GetBucketObjectLockConfiguration"]
    Resource = local.multi_key_buckets
  }
  # A `GetObject` of a key object never written must answer 404, which S3 gives only to a caller with `s3:ListBucket`;
  # without it the answer is 403, which keyhome and BucketKeyService read as "unavailable", so every create, which reads
  # first and expects nothing there, fails. The key buckets hold only this cell's domain, so the grant is not narrowed
  # by prefix (S3 evaluates this check without an `s3:prefix`).
  multi_key_list = {
    Sid      = "KeyBucketList"
    Effect   = "Allow"
    Action   = "s3:ListBucket"
    Resource = local.multi_key_buckets
  }
  # BucketKeyService's posture check also describes both regions' replicas of the domain key (multi-Region, enabled,
  # symmetric). keyhome's `AwsKms` describes nothing.
  multi_key_describe = {
    Sid      = "DomainKeyDescribe"
    Effect   = "Allow"
    Action   = "kms:DescribeKey"
    Resource = local.multi_domain_keys
  }
  multi_key_context = { StringEquals = { "kms:EncryptionContext:domain" = local.multi_domain } }

  # storage.tf encrypts the data and key buckets with the domain key (SSE-KMS, bucket keys), so object reads and
  # writes also use the key through S3, under S3's own encryption context: `GenerateDataKey` for any object write
  # (data files, catalog pages, key objects), `Decrypt` for any object read. This is S3's use of the
  # key on the caller's behalf, not key generation: `kms:ViaService` confines both to S3.
  multi_data_sse = [{
    Sid      = "BucketEncryption"
    Effect   = "Allow"
    Action   = ["kms:GenerateDataKey", "kms:Decrypt"]
    Resource = local.multi_domain_keys
    Condition = { StringEquals = { "kms:ViaService" = [
      "s3.${data.aws_region.current.region}.amazonaws.com",
      "s3.${data.aws_region.replica.region}.amazonaws.com",
    ] } }
  }]

  multi_role_policy = try({
    # Node: reads and writes its domain's objects, the key home and the domain key. Its deletes are in
    # `multi_node_disposal`, its registers in multi_registers.tf. No Logkeeper archive access: draft 4 deletes the
    # archive as a tier (IDEAL §1 "What the laws remove").
    node = concat([
      local.multi_issuance,
      local.multi_data_bucket,
      local.multi_data_list,
      local.multi_data_read,
      local.multi_data_write,
      local.multi_key_posture,
      local.multi_key_list,
      {
        Sid      = "KeyObjectsRead"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = concat(local.multi_key_paths.lineage, local.multi_key_paths.keyrings, local.multi_key_paths.segments, local.multi_key_paths.kek, local.multi_key_paths.lineage_kek, local.multi_key_paths.tokens)
      },
      # Create a name: a lineage key at database birth, a custody group key, a publication's keyring, a segment's key
      # at genesis, its pool's KEK (the first node of the pool wins), a token-key generation.
      {
        Sid       = "KeyObjectsCreateOnly"
        Effect    = "Allow"
        Action    = "s3:PutObject"
        Resource  = concat(local.multi_key_paths.lineage, local.multi_key_paths.keyrings, local.multi_key_paths.segments, local.multi_key_paths.kek, local.multi_key_paths.lineage_kek, local.multi_key_paths.tokens)
        Condition = local.multi_key_create_only
      },
      # Replace a keyring read: name its objects at publish, puncture an object, record an erase; and retire it by
      # tombstone once collection deleted every object it covers.
      { Sid = "KeyringCompareAndSwap", Effect = "Allow", Action = "s3:PutObject", Resource = local.multi_key_paths.keyrings, Condition = local.multi_key_if_match },
      # Revoke a custody group: its key is overwritten by a tombstone, If-Match over the key read.
      { Sid = "CustodyTombstone", Effect = "Allow", Action = "s3:PutObject", Resource = local.multi_key_paths.custody, Condition = local.multi_key_if_match },
      local.multi_key_describe,
      # Wrap and unwrap the pool KEKs and token-key generations.
      { Sid = "DomainKeyUse", Effect = "Allow", Action = ["kms:Encrypt", "kms:Decrypt"], Resource = local.multi_domain_keys, Condition = local.multi_key_context },
    ], local.multi_data_sse)

    # Worker: reads and creates its domain's objects; reads the key home, publishes its jobs' keyrings and records
    # erasures in them, and unwraps lineage keys but wraps none. Its member hint is multi_registers.tf's. It may NOT
    # delete (OD-SP14) and does not collect or retire keyrings: nodes do (SPEC R5).
    worker = concat([
      local.multi_issuance,
      local.multi_data_bucket,
      local.multi_data_list,
      local.multi_data_read,
      local.multi_data_write,
      {
        Sid      = "WorkersNeverDelete"
        Effect   = "Deny"
        Action   = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource = concat(["${local.multi_data}/*"], [for bucket in local.multi_key_buckets : "${bucket}/*"])
      },
      local.multi_key_posture,
      local.multi_key_list,
      # GetObject: what its jobs read (rtdb-maintenance jobs/domain.rs): the lineage keys of its jobs' inputs and outputs, with
      # each lineage's `destroyed` marker, which keyhome reads beside every lineage key; their keyrings; token keys.
      {
        Sid      = "KeyObjectsRead"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = concat(local.multi_key_paths.lineage, local.multi_key_paths.lineage_kek, local.multi_key_paths.keyrings, local.multi_key_paths.tokens)
      },
      # Workers read no Logkeeper log and open no custody group: no segment key, log KEK or custody key, whatever else
      # grants it (`lineage/*` above spans the custody keys below a lineage).
      {
        Sid      = "WorkersReadNoLogOrCustodyKeys"
        Effect   = "Deny"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = concat(local.multi_key_paths.segments, local.multi_key_paths.kek, local.multi_key_paths.custody)
      },
      # Create a compaction output's keyring; then name its objects, or record an erase's successors and punctures,
      # If-Match over the keyring read.
      { Sid = "KeyringCreateOnly", Effect = "Allow", Action = "s3:PutObject", Resource = local.multi_key_paths.keyrings, Condition = local.multi_key_create_only },
      { Sid = "KeyringCompareAndSwap", Effect = "Allow", Action = "s3:PutObject", Resource = local.multi_key_paths.keyrings, Condition = local.multi_key_if_match },
      local.multi_key_describe,
      # Unwrap the birth pool's lineage KEK for the keyrings the worker opens or writes.
      { Sid = "LineageKekUnwrap", Effect = "Allow", Action = "kms:Decrypt", Resource = local.multi_domain_keys, Condition = local.multi_key_context },
    ], local.multi_data_sse)

    # Ingress: no domain storage, no keys and no certificate. It reads only pool membership (summary, checkpoints, log)
    # (multi_registers.tf) and nothing else.
    ingress = []

  }, {})

  multi_secret_arns = { for role, secrets in local.multi_secrets : role => {
    secrets    = distinct([for value in values(secrets) : join(":", slice(split(":", value), 0, 7)) if split(":", value)[2] == "secretsmanager"])
    parameters = distinct([for value in values(secrets) : value if split(":", value)[2] == "ssm"])
  } }
}

resource "aws_iam_role" "multi" {
  for_each           = local.multi_units
  name               = each.value.role_name
  assume_role_policy = local.task_trust
  tags               = var.tags
}

# Keyed statically by role: `multi_role_policy` holds ARNs unknown until apply (and sits in `try`, which turns any
# unknown into a wholly unknown value), so a filter on its length fails a new cell's first plan. Ingress is the one
# role with no policy.
resource "aws_iam_role_policy" "multi" {
  for_each = { for key, unit in local.multi_units : key => unit if unit.role != "ingress" }
  name     = "rtdb-${each.value.role}"
  role     = aws_iam_role.multi[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(local.multi_role_policy[each.value.role], each.value.role == "node" ? [{
      Sid      = "ReadPoolDueSigningKeys"
      Effect   = "Allow"
      Action   = "s3:GetObject"
      Resource = [for home in local.multi_key_homes : "${home}/${local.multi_due_signing_path}/${each.value.pool}/*"]
    }] : [])
  })
}

resource "aws_iam_role_policy" "multi_control_due_signing" {
  count = local.multi_services ? 1 : 0
  name  = "rtdb-due-signing"
  role  = aws_iam_role.multi_control[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      local.multi_key_posture,
      local.multi_key_list,
      {
        Sid      = "ReadDueSigningKeys"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = local.multi_control_due_signing_objects
      },
      {
        Sid       = "CreateDueSigningKeys"
        Effect    = "Allow"
        Action    = "s3:PutObject"
        Resource  = local.multi_control_due_signing_objects
        Condition = local.multi_key_create_only
      },
      {
        Sid      = "WrapDueSigningKeys"
        Effect   = "Allow"
        Action   = ["kms:Encrypt", "kms:Decrypt"]
        Resource = local.multi_domain_keys
        Condition = merge(local.multi_key_context, {
          # Hex of the wrapping context's purpose prefix, including its terminating zero byte.
          StringLike = { "kms:EncryptionContext:keyhome-context" = "727464622f6b6579686f6d652f6475652d7369676e696e672f763100*" }
        })
      },
    ], local.multi_data_sse)
  })
}

resource "aws_iam_role_policy" "multi_node_retry" {
  for_each = local.multi_node_units
  name     = "rtdb-node-retry"
  role     = aws_iam_role.multi[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReadReservedForkReceipts"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = [for pool in local.multi_pools : "${local.multi_registers_arn}/retry/${pool}/v3/*"]
      },
      {
        Sid       = "ExpirePoolRetryReceipt"
        Effect    = "Allow"
        Action    = "s3:DeleteObject"
        Resource  = ["${local.multi_registers_arn}/retry/${each.value.pool}/v3/*"]
        Condition = { Null = { "s3:if-match" = "false" } }
      },
    ]
  })
}

# The node's removals: disposal of dropped databases and the domain's collection, scoped to the domain's data
# objects. Workers and ingress have no data-bucket delete (R5, OD-SP14). keyhome retires keyrings and custody keys
# by an If-Match tombstone, never a delete. Two key-bucket deletes: disposing the last member of a fork family destroys
# its lineage key `lineage/<lineage>` (plain DeleteObject in both buckets, so the grant cannot replace a live family's
# key); and the dropper of a Logkeeper segment S deletes its key `db/<db>/seg/<S>` before keepers drop its bytes (IDEAL
# §0.1), which erases every copy of S. A KEK is never deleted. The key buckets are never versioned, replicated or locked (storage.tf), so the delete leaves
# no readable copy. Everything below a lineage (`lineage/<lineage>/…`: custody keys and the create-only marker that
# forbids re-creating a destroyed lineage) stays undeletable by an explicit deny.
resource "aws_iam_role_policy" "multi_node_disposal" {
  for_each = local.multi_node_units
  name     = "rtdb-node-disposal"
  role     = aws_iam_role.multi[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "DisposalAndDestroy"
        Effect   = "Allow"
        Action   = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource = local.multi_data_objects
      },
      {
        Sid      = "LineageKeyDestroy"
        Effect   = "Allow"
        Action   = "s3:DeleteObject"
        Resource = local.multi_key_paths.lineage
      },
      {
        Sid      = "SegmentKeyDrop"
        Effect   = "Allow"
        Action   = "s3:DeleteObject"
        Resource = local.multi_key_paths.segments
      },
      {
        Sid      = "LineageChildrenNeverDeleted"
        Effect   = "Deny"
        Action   = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource = [for home in local.multi_key_homes : "${home}/lineage/*/*"]
      },
    ]
  })
}

resource "aws_iam_role" "multi_execution" {
  for_each           = local.multi_roles
  name               = "${var.name}-${each.key}-execution"
  assume_role_policy = local.task_trust
  tags               = var.tags
}

resource "aws_iam_role_policy_attachment" "multi_execution" {
  for_each   = local.multi_roles
  role       = aws_iam_role.multi_execution[each.key].name
  policy_arn = "arn:${local.multi_partition}:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

# Each service's execution role reads only that service's own secrets: only a node reads one, its optional engine
# settings (`node_configuration_secret`).
resource "aws_iam_role_policy" "multi_execution" {
  for_each = { for role, secrets in local.multi_secrets : role => secrets if length(secrets) > 0 }
  name     = "rtdb-${each.key}-secrets"
  role     = aws_iam_role.multi_execution[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      length(local.multi_secret_arns[each.key].secrets) == 0 ? [] : [
        { Effect = "Allow", Action = "secretsmanager:GetSecretValue", Resource = local.multi_secret_arns[each.key].secrets },
      ],
      length(local.multi_secret_arns[each.key].parameters) == 0 ? [] : [
        { Effect = "Allow", Action = "ssm:GetParameters", Resource = local.multi_secret_arns[each.key].parameters },
      ],
      length(local.multi_config.secrets_kms_key_arns) == 0 ? [] : [
        { Effect = "Allow", Action = "kms:Decrypt", Resource = local.multi_config.secrets_kms_key_arns },
      ],
    )
  })
}
