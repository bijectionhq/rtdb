# The Cell's recovery shipping and its designated recovery node (dev/architecture/storage.md, "Recovery witness").
# Every node ships the databases whose writer seat it holds, since only that seat's writer tenure signs their
# certificates, so every process's document names `recoveryShipping` and every node role writes the serving region's
# recovery bucket (grants.tf); the recovery region's copies go to the recovery history bucket every node role already
# reaches. Exactly one node, the one node of `recovery_node.pool`, coordinates the passes and owns the recovery
# buckets.
#
# In a Cell commissioned as the partner of a source Cell (`recovery_source`), the same node opens the declared-loss
# source and bears replacements, and Control fences and admits them. Their identity grants here are the partner half
# of the source Cell's resource policies (the source's recovery_partners.tf): GetObject on the source's recovery-region
# key objects, Decrypt under the source domain key's replica here, GetItem on the source witness replica here, for
# Control alone PutItem of exactly the source Cell's witness record, and, for the designated node alone, PutItem of the
# source Cell's restore exposures there and the assume-role of the source's dedicated declared-loss reader. With no source Cell nothing is granted.

variable "recovery_node" {
  description = <<-EOT
    The Cell's designated recovery node: the pool whose one node ships recovery images and owns the recovery buckets,
    its certified bucket class and width, the class window, the shipping and bucket-pass periods, and the literal
    history root every barrier prefix lies under. The pool runs exactly one node. Null ships nothing.
    `max_uncovered_commits` bounds how many commits of one database a region loss can cost: past it user writes are
    refused until a newer image covers more. Null bounds nothing.
  EOT
  type = object({
    pool                   = string
    class                  = string
    width_seconds          = number
    window_seconds         = number
    shipper_period_seconds = number
    bucket_period_seconds  = number
    history_root           = string
    max_uncovered_commits  = optional(number)
  })
  default = null

  validation {
    condition = var.recovery_node == null ? true : (
      can(regex("^[a-z0-9-]{1,63}$", var.recovery_node.pool)) && !contains(["control", "ingress", "keepers"], var.recovery_node.pool) &&
      length(var.recovery_node.class) > 0 && can(regex("^[A-Za-z0-9_~-]+(/[A-Za-z0-9_~-]+)*$", var.recovery_node.history_root)) &&
      var.recovery_node.width_seconds > 0 && var.recovery_node.window_seconds >= var.recovery_node.width_seconds &&
      var.recovery_node.shipper_period_seconds > 0 && var.recovery_node.bucket_period_seconds > 0 &&
      (var.recovery_node.max_uncovered_commits == null ? true : var.recovery_node.max_uncovered_commits > 0 && floor(var.recovery_node.max_uncovered_commits) == var.recovery_node.max_uncovered_commits)
    )
    error_message = "Name a pool, a class, a literal history root without a trailing slash, positive periods, a window at least its width and, if any, a positive whole number of uncovered commits."
  }
}

variable "recovery_source" {
  description = <<-EOT
    The source Cell this Cell is the commissioned partner of, in that Cell's recovery region (this Cell's own region):
    its Cell name, account and storage domain, its recovery witness table and history bucket, its recovery-region key
    bucket and domain-key replica, its declared-loss reader role `role/rtdb-loss/<cell>` (the source's
    recovery_reader.tf, which trusts this Cell's designated node role), and its CA anchors, PEM, the
    live ones in trust_pem and historical ones in retired_ca_pem with the source's cutoffs. Requires `recovery_node`. Null commissions nothing.
  EOT
  type = object({
    cell                = string
    account             = string
    domain              = string
    witness_table       = string
    history_bucket      = string
    replica_key_bucket  = string
    replica_kms_key_arn = string
    reader_role_arn     = string
    trust_pem           = string
    retired_ca_pem = optional(list(object({
      pem           = string
      retired_at_ms = number
    })), [])
  })
  default = null

  validation {
    condition = var.recovery_source == null ? true : (
      can(regex("^[a-z0-9-]{1,63}$", var.recovery_source.cell)) && var.recovery_source.cell != var.cell &&
      can(regex("^[0-9]{12}$", var.recovery_source.account)) &&
      can(regex("^arn:[a-z0-9-]+:kms:[a-z0-9-]+:${var.recovery_source.account}:key/", var.recovery_source.replica_kms_key_arn)) &&
      can(regex("^arn:[a-z0-9-]+:iam::${var.recovery_source.account}:role/rtdb-loss/${var.recovery_source.cell}$", var.recovery_source.reader_role_arn)) &&
      length(var.recovery_source.domain) > 0 && length(var.recovery_source.witness_table) > 0 &&
      length(var.recovery_source.history_bucket) > 0 && length(var.recovery_source.replica_key_bucket) > 0 &&
      length(var.recovery_source.trust_pem) > 0
    )
    error_message = "Name another Cell, its 12-digit account, domain, witness, buckets, domain-key replica in that account, its declared-loss reader role/rtdb-loss/<cell> and trust anchors."
  }

  validation {
    condition = var.recovery_source == null ? true : (
      length(distinct([for ca in var.recovery_source.retired_ca_pem : trimspace(ca.pem)])) == length(var.recovery_source.retired_ca_pem) &&
      alltrue([for ca in var.recovery_source.retired_ca_pem :
        strcontains(ca.pem, "-----BEGIN CERTIFICATE-----") && strcontains(ca.pem, "-----END CERTIFICATE-----") &&
        !strcontains(var.recovery_source.trust_pem, trimspace(ca.pem)) &&
        can(regex("^[0-9]{13}$", tostring(ca.retired_at_ms))) && ca.retired_at_ms < 9223372036854
      ])
    )
    error_message = "Give each historical source CA once, outside live trust, with its Unix millisecond cutoff."
  }
}

locals {
  recovery_pool      = try(var.recovery_node.pool, null)

  serving_recovery_arn     = var.recovery_node == null ? null : aws_s3_bucket.recovery_serving[0].arn
  serving_recovery_actions = ["s3:*Object*", "s3:ListBucket*", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]

  # Every node role's serving-region recovery bucket: conditional writes of new names and reads, nothing else.
  # The node grants carry it (grants.tf).
  recovery_serving_grants = flatten([for bucket in aws_s3_bucket.recovery_serving[*].arn : [
    {
      Sid      = "ServingRecoveryList"
      Effect   = "Allow"
      Action   = ["s3:ListBucket"]
      Resource = bucket
    },
    {
      Sid      = "ServingRecoveryRead"
      Effect   = "Allow"
      Action   = ["s3:GetObject"]
      Resource = "${bucket}/*"
    },
    {
      Sid       = "ServingRecoveryCreateOnly"
      Effect    = "Allow"
      Action    = ["s3:PutObject"]
      Resource  = "${bucket}/*"
      Condition = local.key_create_only
    },
  ]])

  source_witness_replica = var.recovery_source == null ? null : "arn:${local.partition}:dynamodb:${local.region}:${var.recovery_source.account}:table/${var.recovery_source.witness_table}"
  # The source Cell's witness record key (witness.tf `witness_cell_key`), where this Control admits the loss and fences.
  source_witness_cell_hex = var.recovery_source == null ? null : join("", [for c in split("", var.recovery_source.cell) : local.witness_name_hex[c]])
  source_witness_cell_key = var.recovery_source == null ? null : "cell/${local.source_witness_cell_hex}"
  # The source Cell's restore exposures (witness.tf `witness_exposure_keys`), which the designated node registers.
  source_witness_exposure_keys = var.recovery_source == null ? null : "exposure/${local.source_witness_cell_hex}/*"
  source_key_bucket      = var.recovery_source == null ? null : "arn:${local.partition}:s3:::${var.recovery_source.replica_key_bucket}"
  source_key_objects = var.recovery_source == null ? [] : [
    "${local.source_key_bucket}/keys/${var.recovery_source.domain}/lineage/*",
    "${local.source_key_bucket}/keys/${var.recovery_source.domain}/recovery/*",
  ]

  # The partner half of the source's grants, for Control and the designated node: the source witness replica here.
  recovery_source_witness_read = var.recovery_source == null ? [] : [
    {
      Sid      = "ReadSourceWitnessReplica"
      Effect   = "Allow"
      Action   = ["dynamodb:GetItem"]
      Resource = local.source_witness_replica
    },
  ]
  # The designated node alone: the source's restore exposures, its recovery-region key objects, their Decrypt, and the
  # declared-loss reader.
  recovery_source_node_grants = flatten([for src in var.recovery_source == null ? [] : [var.recovery_source] : concat(local.recovery_source_witness_read, [
    # keyhome opens no bucket before it knows that the bucket keeps no versions.
    {
      Sid      = "OpenSourceKeyBucket"
      Effect   = "Allow"
      Action   = ["s3:GetBucketVersioning"]
      Resource = local.source_key_bucket
    },
    {
      Sid       = "RegisterSourceRestoreExposures"
      Effect    = "Allow"
      Action    = ["dynamodb:PutItem"]
      Resource  = local.source_witness_replica
      Condition = { "ForAllValues:StringLike" = { "dynamodb:LeadingKeys" = [local.source_witness_exposure_keys] } }
    },
    {
      Sid      = "ReadSourceRecoveryKeys"
      Effect   = "Allow"
      Action   = ["s3:GetObject"]
      Resource = local.source_key_objects
    },
    {
      Sid       = "DecryptSourceKeyEnvelopes"
      Effect    = "Allow"
      Action    = ["kms:Decrypt"]
      Resource  = src.replica_kms_key_arn
      Condition = { StringEquals = { "kms:EncryptionContext:domain" = src.domain } }
    },
    {
      Sid       = "DecryptSourceKeyHome"
      Effect    = "Allow"
      Action    = ["kms:Decrypt"]
      Resource  = src.replica_kms_key_arn
      Condition = { StringEquals = { "kms:EncryptionContext:scope" = src.domain } }
    },
    {
      Sid      = "DecryptSourceKeyBucket"
      Effect   = "Allow"
      Action   = ["kms:Decrypt"]
      Resource = src.replica_kms_key_arn
      Condition = { StringEquals = {
        "kms:ViaService"                   = "s3.${local.region}.${local.aws_suffix}"
        "kms:EncryptionContext:aws:s3:arn" = local.source_key_bucket
      } }
    },
    {
      Sid      = "AssumeSourceDeclaredLossReader"
      Effect   = "Allow"
      Action   = ["sts:AssumeRole"]
      Resource = src.reader_role_arn
    },
  ])])

  # Statements of a partner Cell's designated pool's node role (rtdb-pool `cell.grants.recovery_node`).
  recovery_node_statements = local.recovery_source_node_grants

  # The node roles that seal into the serving recovery bucket: every home node role and, under the member boundaries,
  # every member node role.
  recovery_serving_roles = compact([local.home_history_role, local.member_history_role])
}

resource "aws_s3_bucket" "recovery_serving" {
  count  = var.recovery_node == null ? 0 : 1
  bucket = "${var.name}-recovery-${local.bucket_suffix}"
  tags   = var.tags

  lifecycle {
    precondition {
      condition     = var.recovery_source == null || var.recovery_node != null
      error_message = "A partner Cell needs its designated recovery node."
    }
  }
}

resource "aws_s3_bucket_public_access_block" "recovery_serving" {
  count                   = length(aws_s3_bucket.recovery_serving)
  bucket                  = aws_s3_bucket.recovery_serving[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "recovery_serving" {
  count  = length(aws_s3_bucket.recovery_serving)
  bucket = aws_s3_bucket.recovery_serving[0].id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "recovery_serving" {
  count  = length(aws_s3_bucket.recovery_serving)
  bucket = aws_s3_bucket.recovery_serving[0].id
  rule {
    bucket_key_enabled = true
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.domain.arn
    }
  }
}

# Only the Cell's node roles reach the bucket, a member's only within the member boundaries; names are written once,
# conditionally, and never removed, and every write is under the domain key.
resource "aws_s3_bucket_policy" "recovery_serving" {
  count  = length(aws_s3_bucket.recovery_serving)
  bucket = aws_s3_bucket.recovery_serving[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      {
        Sid       = "DenyInsecureTransport"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:*"]
        Resource  = [local.serving_recovery_arn, "${local.serving_recovery_arn}/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      },
      # As on every storage bucket, S3 keeps no copy that RTDB did not write: no replica, no version and no lock.
      {
        Sid       = "DenyServingRecoveryCopies"
        Effect    = "Deny"
        Principal = "*"
        Action = [
          "s3:PutReplicationConfiguration", "s3:PutBucketVersioning", "s3:PutBucketObjectLockConfiguration",
        ]
        Resource = [local.serving_recovery_arn]
      },
      {
        Sid       = "DenyServingRecoveryOutsideNodeRoles"
        Effect    = "Deny"
        Principal = "*"
        Action    = local.serving_recovery_actions
        Resource  = [local.serving_recovery_arn, "${local.serving_recovery_arn}/*"]
        Condition = { ArnNotLike = { "aws:PrincipalArn" = local.recovery_serving_roles } }
      },
      {
        Sid       = "DenyRemovingServingRecoveryNames"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource  = ["${local.serving_recovery_arn}/*"]
      },
      {
        Sid       = "DenyUnconditionalServingRecoveryPut"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutObject"]
        Resource  = ["${local.serving_recovery_arn}/*"]
        Condition = { Null = { "s3:if-match" = "true", "s3:if-none-match" = "true" } }
      },
      # As on every storage bucket, a put without encryption headers takes the bucket's KMS default (`storage.tf`).
      {
        Sid       = "DenyServingRecoveryOtherEncryption"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutObject"]
        Resource  = ["${local.serving_recovery_arn}/*"]
        Condition = {
          StringNotEqualsIfExists = { "s3:x-amz-server-side-encryption" = "aws:kms" }
          Null                    = { "s3:x-amz-server-side-encryption" = "false" }
        }
      },
      {
        Sid       = "DenyServingRecoveryOtherKey"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutObject"]
        Resource  = ["${local.serving_recovery_arn}/*"]
        Condition = {
          StringNotEqualsIfExists = { "s3:x-amz-server-side-encryption-aws-kms-key-id" = aws_kms_key.domain.arn }
          Null                    = { "s3:x-amz-server-side-encryption-aws-kms-key-id" = "false" }
        }
      },
      {
        Sid       = "DenyServingRecoveryEncryptionWithoutDomainKey"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutObject"]
        Resource  = ["${local.serving_recovery_arn}/*"]
        Condition = {
          StringEquals = { "s3:x-amz-server-side-encryption" = "aws:kms" }
          Null         = { "s3:x-amz-server-side-encryption-aws-kms-key-id" = "true" }
        }
      },
      {
        Sid       = "DenyServingRecoveryCustomerKeys"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutObject"]
        Resource  = ["${local.serving_recovery_arn}/*"]
        Condition = { Null = { "s3:x-amz-server-side-encryption-customer-algorithm" = "false" } }
      },
      ], [
      # Across accounts the bucket must allow what the role's own policy allows.
      for statement in local.recovery_serving_grants : {
        Sid       = "MemberNode${statement.Sid}"
        Effect    = "Allow"
        Principal = "*"
        Action    = statement.Action
        Resource  = statement.Resource
        Condition = {
          for op in setunion(keys(local.member_conditions.node), keys(try(statement.Condition, {}))) :
          op => merge(try(statement.Condition[op], {}), try(local.member_conditions.node[op], {}))
        }
      } if var.cell_accounts != null
      ], [
      for sid, boundary in local.member_node_boundaries : {
        Sid       = "DenyServingRecoveryMember${sid}"
        Effect    = "Deny"
        Principal = "*"
        Action    = local.serving_recovery_actions
        Resource  = [local.serving_recovery_arn, "${local.serving_recovery_arn}/*"]
        Condition = merge(boundary, { ArnNotLike = { "aws:PrincipalArn" = [local.home_history_role] } })
      } if var.cell_accounts != null
    ])
  })
  depends_on = [aws_s3_bucket_public_access_block.recovery_serving, aws_s3_bucket_server_side_encryption_configuration.recovery_serving]
}

# A partner Cell's Control reads and fences the source through the source witness replica here: it reads any item and
# puts only the source Cell's record, where admit_loss and the writer fence commit (the source's recovery_partners.tf
# grants the same one key).
resource "aws_iam_role_policy" "control_recovery_source" {
  count = var.recovery_source == null ? 0 : 1
  name  = "rtdb-recovery-source"
  role  = aws_iam_role.control.id
  policy = jsonencode({ Version = "2012-10-17", Statement = concat(local.recovery_source_witness_read, [
    {
      Sid       = "FenceSourceWitnessRecord"
      Effect    = "Allow"
      Action    = ["dynamodb:PutItem"]
      Resource  = local.source_witness_replica
      Condition = { "ForAllValues:StringEquals" = { "dynamodb:LeadingKeys" = [local.source_witness_cell_key] } }
    },
  ]) })
}
