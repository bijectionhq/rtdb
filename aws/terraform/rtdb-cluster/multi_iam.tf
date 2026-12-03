# One task role per Multi service (OD-SP14, OD-SP10's split by privilege). The role name is the identity input:
# the issuance function maps `rtdb.<cell>.<pool>.<role>` (node, worker) and `rtdb.<cell>.<role>` (ingress,
# reconcile: cell-wide, certificate pool `*`) to the certificate's `{cell, pool, role}` (P6).
#
# Storage (data bucket, key buckets, domain KMS key and replica) is storage.tf's; the table is an input.
#
# Table writes are limited by leading key (C-SIMPLICITY-18, OD-SP8). Key classes and their writers (SPEC P4):
#   name#<name>                       lifecycle operations (run on pool nodes; the reconciler only forwards)
#   route#<pool>#<inc>                the node holding the newest epoch
#   member#<pool>                     that node or worker (partition key; the node id is the sort key)
#   worker#<domain>                   that worker
#   due#<domain>#<bucket>#<inc>#<kind> the holder that arms it, or the lifecycle handler
# `name#` keys carry no pool, so a node's name writes cannot be narrowed by IAM (SPEC P4 "every key except names").
#
# Deletes in the data bucket (SPEC R5, OD-SP14, OD-SP15): only the node may remove objects, for disposal, the
# destroy-delay re-check (§5.8 step 5, P5), the domain's collection and pruning of old key-ledger revisions, granted
# in its own `multi_node_disposal` policy. Nodes collect: the first node by `rank` of each pool runs `collect`
# (rust/crates/multi/src/agent/collect.rs). Workers are denied every delete and never collect.
#
# Key ledgers (`<data root>/ledger/*`): workers and the reconciler's drill write lease revisions there, create-only
# (`s3:if-none-match = "*"`) and never delete.

locals {
  multi_partition   = data.aws_partition.current.partition
  multi_data        = one(aws_s3_bucket.data[*].arn)
  multi_key_buckets = concat(aws_s3_bucket.primary_keys[*].arn, aws_s3_bucket.replica_keys[*].arn)
  multi_key_objects = [for bucket in local.multi_key_buckets : "${bucket}/keys/${local.multi_domain}/*"]
  multi_domain_keys = concat(aws_kms_key.domain[*].arn, aws_kms_replica_key.domain[*].arn)
  multi_archive     = try("arn:${local.multi_partition}:s3:::${local.multi_config.logkeeper.archive_bucket}", null)
  multi_table_arns  = try([local.multi_config.table.arn, "${local.multi_config.table.arn}/index/*"], [])

  multi_table_read = {
    Sid      = "TableRead"
    Effect   = "Allow"
    Action   = ["dynamodb:DescribeTable", "dynamodb:GetItem", "dynamodb:BatchGetItem", "dynamodb:Query", "dynamodb:ConditionCheckItem"]
    Resource = local.multi_table_arns
  }
  multi_table_write = {
    Sid    = "TableWriteByLeadingKey"
    Effect = "Allow"
    Action = ["dynamodb:PutItem", "dynamodb:UpdateItem", "dynamodb:DeleteItem"]
  }
  multi_leading_keys = try({
    node   = ["name#*", "route#${local.multi_config.pool}#*", "member#${local.multi_config.pool}", "due#${local.multi_domain}#*"]
    worker = ["member#${local.multi_config.pool}", "worker#${local.multi_domain}"]
  }, {})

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

  # `BucketKeyService::qualification` reads each key bucket's posture (P5).
  multi_key_posture = {
    Sid      = "KeyBucketPosture"
    Effect   = "Allow"
    Action   = ["s3:GetBucketLocation", "s3:GetBucketVersioning", "s3:GetReplicationConfiguration", "s3:GetBucketObjectLockConfiguration"]
    Resource = local.multi_key_buckets
  }
  multi_key_describe = {
    Sid      = "DomainKeyDescribe"
    Effect   = "Allow"
    Action   = "kms:DescribeKey"
    Resource = local.multi_domain_keys
  }
  multi_key_context = { StringEquals = { "kms:EncryptionContext:domain" = local.multi_domain } }

  # storage.tf encrypts the data and key buckets with the domain key (SSE-KMS, bucket keys), so object reads and
  # writes also use the key through S3, under S3's own encryption context.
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
      Action   = ["s3:GetObject", "s3:GetObjectVersion"]
      Resource = "${local.multi_archive}/archive/*"
    },
  ]

  # Logkeeper's `create` decides a log's first segment by creating `archive/<log>/root/<attempt>` create-only
  # (I2), through the caller's archive store: `LOGKEEPER_ARCHIVE_BUCKET` with the task's own credentials
  # (logkeeper src/stream/writer/network.rs, `Network::from_environment`). Lifecycle genesis runs on nodes, so
  # only the node writes there, and only new objects.
  multi_archive_root_create = {
    Sid       = "ArchiveRootCreateOnly"
    Effect    = "Allow"
    Action    = "s3:PutObject"
    Resource  = "${local.multi_archive}/archive/*/root/*"
    Condition = { StringEquals = { "s3:if-none-match" = "*" } }
  }

  multi_task_policy = try({
    # Node: reads and writes its domain's objects, the domain's key media and KMS key, writes its pool's table
    # items, reads the Logkeeper archive and creates log roots in it. Its deletes are in `multi_node_disposal`.
    node = concat([
      local.multi_issuance,
      local.multi_table_read,
      merge(local.multi_table_write, {
        Resource  = local.multi_config.table.arn
        Condition = { "ForAllValues:StringLike" = { "dynamodb:LeadingKeys" = local.multi_leading_keys.node } }
      }),
      local.multi_data_bucket,
      local.multi_data_list,
      local.multi_data_read,
      local.multi_data_write,
      local.multi_key_posture,
      { Sid = "KeyObjects", Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject"], Resource = local.multi_key_objects },
      local.multi_key_describe,
      { Sid = "DomainKeyUse", Effect = "Allow", Action = ["kms:Encrypt", "kms:Decrypt"], Resource = local.multi_domain_keys, Condition = local.multi_key_context },
    ], local.multi_data_sse, local.multi_archive_read, [local.multi_archive_root_create])

    # Worker: reads and creates its domain's objects; creates key generations but can never overwrite one (a
    # destroy is a tombstone overwrite, P5); creates key-ledger lease revisions but never overwrites one; writes its
    # member and domain-roster items (`worker#<domain>`, which holders dispatch jobs over). It may NOT delete
    # (OD-SP14) and does not collect: nodes do (SPEC R5).
    worker = concat([
      local.multi_issuance,
      local.multi_table_read,
      merge(local.multi_table_write, {
        Resource  = local.multi_config.table.arn
        Condition = { "ForAllValues:StringLike" = { "dynamodb:LeadingKeys" = local.multi_leading_keys.worker } }
      }),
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
      { Sid = "KeyObjectsRead", Effect = "Allow", Action = "s3:GetObject", Resource = local.multi_key_objects },
      {
        Sid       = "KeyObjectsCreateOnly"
        Effect    = "Allow"
        Action    = "s3:PutObject"
        Resource  = local.multi_key_objects
        Condition = { StringEquals = { "s3:if-none-match" = "*" } }
      },
      local.multi_key_describe,
      { Sid = "DomainKeyUse", Effect = "Allow", Action = ["kms:Encrypt", "kms:Decrypt"], Resource = local.multi_domain_keys, Condition = local.multi_key_context },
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
      { Sid = "KeyObjectsRead", Effect = "Allow", Action = "s3:GetObject", Resource = local.multi_key_objects },
      local.multi_key_describe,
      { Sid = "DomainKeyUnwrap", Effect = "Allow", Action = "kms:Decrypt", Resource = local.multi_domain_keys, Condition = local.multi_key_context },
      ], local.multi_data_sse,
      local.multi_archive_read,
    )
  }, {})

  multi_secret_arns = { for role, secrets in local.multi_secrets : role => {
    secrets    = distinct([for value in values(secrets) : join(":", slice(split(":", value), 0, 7)) if split(":", value)[2] == "secretsmanager"])
    parameters = distinct([for value in values(secrets) : value if split(":", value)[2] == "ssm"])
  } }
}

resource "aws_iam_role" "multi" {
  for_each           = local.multi_roles
  name               = local.multi_role_name[each.key]
  assume_role_policy = local.task_trust
  tags               = var.tags
}

resource "aws_iam_role_policy" "multi" {
  for_each = local.multi_roles
  name     = "rtdb-${each.key}"
  role     = aws_iam_role.multi[each.key].id
  policy   = jsonencode({ Version = "2012-10-17", Statement = local.multi_task_policy[each.key] })
}

# The node's removals: disposal of ended incarnations, the destroy-delay re-check (§5.8 step 5, P5), the domain's
# collection and key-ledger pruning, scoped to the domain's objects and key generations. Workers, ingress and the
# reconciler have no delete (R5, OD-SP14).
resource "aws_iam_role_policy" "multi_node_disposal" {
  count = local.multi_services ? 1 : 0
  name  = "rtdb-node-disposal"
  role  = aws_iam_role.multi["node"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "DisposalAndDestroy"
      Effect   = "Allow"
      Action   = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
      Resource = concat(["${local.multi_data}/${local.multi_data_root}/*"], local.multi_key_objects)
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
