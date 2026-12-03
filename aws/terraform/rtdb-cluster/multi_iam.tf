# One task role per Multi service (OD-SP14, OD-SP10's split by privilege): per pool for node and worker, once per
# cell for ingress and reconcile. The role name is the identity input: the issuance function maps
# `rtdb.<cell>.<pool>.<role>` (node, worker) and `rtdb.<cell>.<role>` (ingress, reconcile: cell-wide, certificate
# pool `*`) to the certificate's `{cell, pool, role}` (P6).
#
# Storage (data bucket, key buckets, domain KMS key and replica) is storage.tf's: one domain per cell, shared by
# every pool. The table is multi_table.tf's unless `var.multi.table` names another.
#
# Table writes are limited by leading key, per pool (C-SIMPLICITY-18, OD-SP8). Key classes and their writers
# (SPEC P4), and the partition key IAM sees (rust/crates/directory/src/dynamo.rs):
#   name#<name>                        lifecycle operations (run on pool nodes; the reconciler only forwards)
#   route#<pool>#<inc>                 the node holding the newest epoch: that pool's nodes
#   member#<pool>                      that node or worker: that pool's nodes and workers (the node id is the sort key)
#   worker#<domain>                    that worker: the domain's workers (the node id is the sort key)
#   due#<domain>#<bucket>#<inc>#<kind> the holder that arms it, or the lifecycle handler: the domain's nodes
# `name#` keys carry no pool, so name writes cannot be narrowed by IAM (SPEC P4 "every key except names"): every node
# of the cell may write every `name#` item, as a lifecycle step for a name in another pool runs on that pool's node
# only after a redirect, but IAM cannot tell. Nodes of one pool cannot write another pool's routes or members.
#
# Deletes in the data bucket (SPEC R5, OD-SP14, OD-SP15): only the node may remove objects, for disposal, the
# destroy-delay re-check (§5.8 step 5, P5), the domain's collection and pruning of old key-ledger revisions, granted
# in its own `multi_node_disposal` policy. Nodes collect: the first node by `rank` of each pool runs `collect`
# (rust/crates/multi/src/agent/collect.rs). Workers are denied every delete and never collect.
#
# Key ledgers (`<data root>/ledger/*`): workers and the reconciler's drill write lease revisions there, create-only
# (`s3:if-none-match = "*"`) and never delete.
#
# Domain keys and key buckets (SPEC P5, rust/crates/crypt/src/bucket.rs and bucket/aws.rs). Every data file and catalog
# page is sealed under the domain's current key generation. A generation's 32-byte master key is stored only as KMS
# ciphertext (direct `kms:Encrypt` under the context {domain, incarnation, generation}), one object per generation
# `keys/<domain>/<incarnation>/<generation>` in each key bucket. A process unwraps a generation once (`GetObject` on
# its region's bucket and `kms:Decrypt` on its region's key replica) and caches the master for its life; sealing and
# opening a unit then wrap and unwrap the unit's data key locally under that master, with no KMS call. Nothing in RTDB
# calls `kms:GenerateDataKey` directly; it appears below only through S3 (SSE-KMS on object writes).
#   operation                      KMS (direct)                      key-bucket S3
#   open the service (qualify)     DescribeKey, both keys            GetBucketLocation, GetBucketVersioning,
#                                                                    GetReplicationConfiguration,
#                                                                    GetBucketObjectLockConfiguration, both buckets
#   create a generation            Encrypt, own region's key         GetObject (own bucket, expects 404: ListBucket),
#                                                                    PutObject if-none-match both, GetObject replica
#   unwrap a generation            Decrypt, own region's key         GetObject, own region's bucket
#   seal or open a unit            none after the unwrap above       none after the unwrap above
#   destroy a generation           none                              PutObject (tombstone overwrite), both buckets
# Who runs what (rust/crates/db domain.rs, multi/rotation.rs, domain/ledger_key.rs; rust/crates/multi main.rs):
#   node      writer residences create generation 1, token and custody generations and the ledger key generation,
#             seal and open units, rotate (create) and destroy generations; collection runs here too.
#   worker    `application::jobs`: opens compaction inputs and seals outputs under existing generations; opens the
#             ledger key as a Reader. It never creates or destroys a generation, so no Encrypt and no key PutObject.
#   reconcile the drill's scratch residence (`DomainStorage::scratch`): opens only.
#   ingress   no domain storage and no keys.
# Each process opens the service with the bucket and key of the region it runs in as `primary`, so every grant names
# both regions' buckets and keys (`multi_key_buckets`, `multi_domain_keys`).

locals {
  multi_partition   = data.aws_partition.current.partition
  multi_data        = one(aws_s3_bucket.data[*].arn)
  multi_key_buckets = concat(aws_s3_bucket.primary_keys[*].arn, aws_s3_bucket.replica_keys[*].arn)
  multi_key_objects = [for bucket in local.multi_key_buckets : "${bucket}/keys/${local.multi_domain}/*"]
  multi_domain_keys = concat(aws_kms_key.domain[*].arn, aws_kms_replica_key.domain[*].arn)
  multi_archive     = try("arn:${local.multi_partition}:s3:::${local.multi_config.logkeeper.archive_bucket}", null)
  multi_table_arns  = local.multi_table_arn == null ? [] : [local.multi_table_arn, "${local.multi_table_arn}/index/*"]

  multi_table_read = {
    Sid      = "TableRead"
    Effect   = "Allow"
    Action   = ["dynamodb:DescribeTable", "dynamodb:GetItem", "dynamodb:BatchGetItem", "dynamodb:Query", "dynamodb:ConditionCheckItem"]
    Resource = local.multi_table_arns
  }
  # Added per service, with that service's own leading keys (`multi_leading_keys`).
  multi_table_write = {
    Sid    = "TableWriteByLeadingKey"
    Effect = "Allow"
    Action = ["dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem"]
  }
  multi_leading_keys = { for key, unit in local.multi_units : key => (
    unit.role == "node" ? ["name#*", "route#${unit.pool}#*", "member#${unit.pool}", "due#${local.multi_domain}#*"] :
    unit.role == "worker" ? ["member#${unit.pool}", "worker#${local.multi_domain}"] : []
  ) }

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
    Condition = { StringLike = { "s3:prefix" = [local.multi_data_root, "${local.multi_data_root}/*"] } }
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
    Resource = "${local.multi_data}/${local.multi_data_root}/*"
  }
  multi_data_write = {
    Sid      = "DataWrite"
    Effect   = "Allow"
    Action   = ["s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
    Resource = "${local.multi_data}/${local.multi_data_root}/*"
  }
  # A lease revision in a key ledger: a new object, never an overwrite.
  multi_ledger_create = {
    Sid       = "LedgerCreateOnly"
    Effect    = "Allow"
    Action    = "s3:PutObject"
    Resource  = "${local.multi_data}/${local.multi_data_root}/ledger/*"
    Condition = { StringEquals = { "s3:if-none-match" = "*" } }
  }

  # Opening the service (`BucketKeyService::open`, `requalify`) reads both key buckets' posture and refuses on drift
  # (P5): every process that opens domain storage needs it.
  multi_key_posture = {
    Sid      = "KeyBucketPosture"
    Effect   = "Allow"
    Action   = ["s3:GetBucketLocation", "s3:GetBucketVersioning", "s3:GetReplicationConfiguration", "s3:GetBucketObjectLockConfiguration"]
    Resource = local.multi_key_buckets
  }
  # A `GetObject` of a generation that was never created must answer 404 (`NoSuchKey`, read as "unknown"), which S3
  # gives only to a caller with `s3:ListBucket`; without it the answer is 403, read as "unavailable", and a holder's
  # `create`, which reads its bucket first and expects nothing there, never succeeds. The key buckets hold only this
  # cell's domain, so the grant is not narrowed by prefix (S3 evaluates this check without an `s3:prefix`).
  multi_key_list = {
    Sid      = "KeyBucketList"
    Effect   = "Allow"
    Action   = "s3:ListBucket"
    Resource = local.multi_key_buckets
  }
  # The posture check also describes both regions' replicas of the domain key (multi-Region, enabled, symmetric).
  multi_key_describe = {
    Sid      = "DomainKeyDescribe"
    Effect   = "Allow"
    Action   = "kms:DescribeKey"
    Resource = local.multi_domain_keys
  }
  multi_key_context = { StringEquals = { "kms:EncryptionContext:domain" = local.multi_domain } }

  # storage.tf encrypts the data and key buckets with the domain key (SSE-KMS, bucket keys), so object reads and
  # writes also use the key through S3, under S3's own encryption context: `GenerateDataKey` for any object write
  # (data files, catalog pages, ledger revisions, key objects), `Decrypt` for any object read. This is S3's use of the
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

  # Logkeeper's archive bucket, read only (logkeeper src/stream/writer/hints.rs, network.rs; deploy/README.md
  # "Archive bucket access"). Every read is a LIST of a prefix under `archive/<log>/` and a GET of what it names:
  # the hint register (`hint/`) and the root (`root/`) that start a walk, the verified-terminal walk and the
  # verified archive cut (`<segment>/`) behind `Durability::Archived`, and the roster snapshot pointers
  # (`snapshot/`) a cold roster fold starts at. Reads are of current objects only, so no GetObjectVersion.
  # Keepers write the bucket, log roots included (`create` sends `Request::Create`; the first segment's keepers
  # write `root/<attempt>` create-only through their own store), so nodes hold no write grant on it. Without
  # these reads `create` still works, walks start from the session cache and anchors, roster folds start at
  # position 1, and `Durability::Archived` appends are refused `Unavailable`.
  multi_archive_read = [
    {
      Sid       = "ArchiveList"
      Effect    = "Allow"
      Action    = "s3:ListBucket"
      Resource  = local.multi_archive
      Condition = { StringLike = { "s3:prefix" = ["archive/*"] } }
    },
    {
      Sid      = "ArchiveRead"
      Effect   = "Allow"
      Action   = "s3:GetObject"
      Resource = "${local.multi_archive}/archive/*"
    },
  ]

  multi_role_policy = try({
    # Node: reads and writes its domain's objects, the domain's key media and KMS key, writes its pool's table
    # items (and names, and its domain's due items), reads the Logkeeper archive (never writes it). Its deletes are in `multi_node_disposal`.
    node = concat([
      local.multi_issuance,
      local.multi_table_read,
      local.multi_data_bucket,
      local.multi_data_list,
      local.multi_data_read,
      local.multi_data_write,
      local.multi_key_posture,
      local.multi_key_list,
      # GetObject: unwrap a generation, and `create`'s read of both buckets. PutObject: `create` binds a generation
      # if-none-match in both buckets; `destroy` overwrites it with a tombstone in both (an overwrite, so no condition).
      { Sid = "KeyObjects", Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject"], Resource = local.multi_key_objects },
      local.multi_key_describe,
      # Encrypt: `create` wraps a new generation's master under the key. Decrypt: unwrapping a generation to seal or
      # open units, ledgers and token keys.
      { Sid = "DomainKeyUse", Effect = "Allow", Action = ["kms:Encrypt", "kms:Decrypt"], Resource = local.multi_domain_keys, Condition = local.multi_key_context },
    ], local.multi_data_sse, local.multi_archive_read)

    # Worker: reads and creates its domain's objects; reads key generations and never creates or destroys one (it
    # seals compaction outputs and opens inputs under generations a holder created); creates key-ledger lease
    # revisions but never overwrites one; writes its
    # member and domain-roster items (`worker#<domain>`, which holders dispatch jobs over). It may NOT delete
    # (OD-SP14) and does not collect: nodes do (SPEC R5).
    worker = concat([
      local.multi_issuance,
      local.multi_table_read,
      local.multi_data_bucket,
      local.multi_data_list,
      local.multi_data_read,
      local.multi_data_write,
      local.multi_ledger_create,
      {
        Sid      = "WorkersNeverDelete"
        Effect   = "Deny"
        Action   = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource = concat(["${local.multi_data}/*"], [for bucket in local.multi_key_buckets : "${bucket}/*"])
      },
      {
        Sid       = "WorkersNeverOverwriteLedgers"
        Effect    = "Deny"
        Action    = "s3:PutObject"
        Resource  = "${local.multi_data}/${local.multi_data_root}/ledger/*"
        Condition = { StringNotEquals = { "s3:if-none-match" = "*" } }
      },
      local.multi_key_posture,
      local.multi_key_list,
      # GetObject: unwrap the generations its job's inputs and outputs are sealed under, and the ledger key's.
      { Sid = "KeyObjectsRead", Effect = "Allow", Action = "s3:GetObject", Resource = local.multi_key_objects },
      local.multi_key_describe,
      # Decrypt: unwrap those generations. Sealing an output under an existing generation needs only its unwrapped
      # master, so no Encrypt and no GenerateDataKey.
      { Sid = "DomainKeyUnwrap", Effect = "Allow", Action = "kms:Decrypt", Resource = local.multi_domain_keys, Condition = local.multi_key_context },
    ], local.multi_data_sse)

    # Ingress: reads names, route hints and members, and nothing else (A1, A2).
    ingress = [
      local.multi_issuance,
      local.multi_table_read,
    ]

    # Reconcile: classes `deadlines` and `drill` (§5.11, §5.13). Reads the table and never writes it: fired items
    # are forwarded to nodes as Fire and Dispose requests (rust/crates/multi/src/reconcile.rs,
    # application.rs `Forward`). On the data bucket it reads, and creates the drill's key-ledger lease revisions
    # (create-only, never delete); key use for the scratch install, which unwraps and never generates or destroys.
    reconcile = concat([
      local.multi_issuance,
      local.multi_table_read,
      local.multi_data_bucket,
      local.multi_data_list,
      local.multi_data_read,
      local.multi_ledger_create,
      local.multi_key_posture,
      local.multi_key_list,
      # GetObject and Decrypt: the drill's scratch install unwraps the generations of what it restores.
      { Sid = "KeyObjectsRead", Effect = "Allow", Action = "s3:GetObject", Resource = local.multi_key_objects },
      local.multi_key_describe,
      { Sid = "DomainKeyUnwrap", Effect = "Allow", Action = "kms:Decrypt", Resource = local.multi_domain_keys, Condition = local.multi_key_context },
      # No archive-bucket access: reconcile opens no keepers handle, and its scratch installs open from the data
      # bucket's root without a log (`DomainStorage::scratch(inc, None)`).
      ], local.multi_data_sse,
    )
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

resource "aws_iam_role_policy" "multi" {
  for_each = local.multi_units
  name     = "rtdb-${each.value.role}"
  role     = aws_iam_role.multi[each.key].id
  policy = jsonencode({ Version = "2012-10-17", Statement = concat(
    local.multi_role_policy[each.value.role],
    length(local.multi_leading_keys[each.key]) == 0 ? [] : [merge(local.multi_table_write, {
      Resource  = local.multi_table_arn
      Condition = { "ForAllValues:StringLike" = { "dynamodb:LeadingKeys" = local.multi_leading_keys[each.key] } }
    })],
  ) })
}

# The node's removals: disposal of ended incarnations, the destroy-delay re-check (§5.8 step 5, P5), the domain's
# collection and key-ledger pruning, scoped to the domain's data objects. Workers, ingress and the reconciler have no
# delete (R5, OD-SP14). No process deletes a key object: `destroy` overwrites it with a tombstone, which must stay so
# that a later `create` of the same generation refuses (`KeyBucket` has no delete).
resource "aws_iam_role_policy" "multi_node_disposal" {
  for_each = local.multi_node_units
  name     = "rtdb-node-disposal"
  role     = aws_iam_role.multi[each.key].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "DisposalAndDestroy"
      Effect   = "Allow"
      Action   = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
      Resource = "${local.multi_data}/${local.multi_data_root}/*"
    }]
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

# Each service's execution role reads only that service's own secrets: the ingress TLS key is never readable by a
# node, and the root password never by ingress.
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
