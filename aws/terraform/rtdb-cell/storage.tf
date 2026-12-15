# The cell's storage domain (one per cell, shared by every pool): data, the two key buckets, the recovery history
# bucket, and the multi-Region domain key.

data "aws_region" "replica" {
  provider = aws.replica
}

data "aws_caller_identity" "replica" {
  provider = aws.replica
}

locals {
  bucket_suffix = "${local.account}-${local.region}"
  key_admin = {
    Sid       = "AccountAdministers"
    Effect    = "Allow"
    Principal = { AWS = "arn:${local.partition}:iam::${local.account}:root" }
    Action    = "kms:*"
    Resource  = "*"
  }
  # A member can use the key through a pool role and can never administer the key.
  member_key_use = flatten([
    for role, conditions in local.member_conditions : [
      {
        Sid       = "Member${title(role)}KeyDescribe"
        Effect    = "Allow"
        Principal = "*"
        Action    = "kms:DescribeKey"
        Resource  = "*"
        Condition = conditions
      },
      {
        Sid       = "Member${title(role)}DomainEnvelope"
        Effect    = "Allow"
        Principal = "*"
        Action    = role == "node" ? ["kms:Encrypt", "kms:Decrypt"] : ["kms:Decrypt"]
        Resource  = "*"
        Condition = merge(conditions, {
          StringEquals = merge(conditions.StringEquals, { "kms:EncryptionContext:domain" = local.domain })
        })
      },
      {
        Sid       = "Member${title(role)}BucketEncryption"
        Effect    = "Allow"
        Principal = "*"
        Action    = role == "follower" ? ["kms:Decrypt"] : ["kms:GenerateDataKey", "kms:Decrypt"]
        Resource  = "*"
        Condition = merge(conditions, {
          StringEquals = merge(conditions.StringEquals, {
            "kms:ViaService" = [
              "s3.${local.region}.${data.aws_partition.current.dns_suffix}",
              "s3.${data.aws_region.replica.region}.${data.aws_partition.current.dns_suffix}",
            ]
          })
        })
      },
    ]
  ])
  key_policy = jsonencode({ Version = "2012-10-17", Statement = concat([local.key_admin], local.member_key_use) })
}

resource "aws_kms_key" "domain" {
  description             = "${var.name} domainStorage key"
  multi_region            = true
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy                  = local.key_policy
  tags                    = var.tags
}

resource "aws_kms_replica_key" "domain" {
  provider                = aws.replica
  description             = "${var.name} domainStorage key replica"
  primary_key_arn         = aws_kms_key.domain.arn
  deletion_window_in_days = 30
  policy                  = local.replica_key_policy
  lifecycle {
    precondition {
      condition     = data.aws_region.replica.region == var.recovery_region && var.recovery_region != data.aws_region.current.region
      error_message = "Configure the aws.replica provider for recovery_region, a region other than the primary's."
    }
    precondition {
      condition     = data.aws_caller_identity.replica.account_id == local.account
      error_message = "Configure aws.replica in the cell's home account."
    }
  }
  tags = var.tags
}

resource "aws_s3_bucket" "data" {
  bucket = "${var.name}-data-${local.bucket_suffix}"
  tags   = var.tags
}

resource "aws_s3_bucket" "primary_keys" {
  bucket = "${var.name}-keys-${local.bucket_suffix}"
  tags   = var.tags
}

resource "aws_s3_bucket" "replica_keys" {
  provider = aws.replica
  bucket   = "${var.name}-keys-${local.account}-${data.aws_region.replica.region}"
  tags     = var.tags
}

resource "aws_s3_bucket" "recovery_history" {
  provider = aws.replica
  bucket   = "${var.name}-history-${local.account}-${data.aws_region.replica.region}"
  tags     = var.tags
}

locals {
  primary_buckets = { for role in ["data", "keys"] : role => {
    bucket = role == "data" ? aws_s3_bucket.data : aws_s3_bucket.primary_keys
    key    = aws_kms_key.domain.arn
  } }
  replica_buckets = {
    keys = {
      bucket = aws_s3_bucket.replica_keys
      key    = aws_kms_replica_key.domain.arn
    }
    history = {
      bucket = aws_s3_bucket.recovery_history
      key    = aws_kms_replica_key.domain.arn
    }
  }
  buckets = merge(
    { for role, bucket in local.primary_buckets : "primary_${role}" => merge(bucket, { keys = role == "keys", unversioned = role == "keys" }) },
    { for role, bucket in local.replica_buckets : "replica_${role}" => merge(bucket, { keys = role == "keys", unversioned = true }) },
  )

  home_history_role   = "arn:${local.partition}:iam::${local.account}:role/rtdb.${var.cell}.*.node"
  member_history_role = try(local.member_conditions.node.ArnLike["aws:PrincipalArn"], null)
  # A member node role outside the member organization, OU or pool tag matches none of these predicates' negations.
  member_node_boundaries = {
    WrongOrg  = { StringNotEquals = { "aws:PrincipalOrgID" = local.member_org } }
    WrongPool = { StringNotLike = { "aws:PrincipalTag/rtdb_pool" = "m-$${aws:PrincipalAccount}-*" } }
    WrongOu   = { "ForAllValues:StringNotEquals" = { "aws:PrincipalOrgPaths" = try(var.cell_accounts.organization_path, null) } }
  }
  history_io_actions = [
    "s3:*Object*", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts", "s3:ListBucket*", "s3:Replicate*",
  ]
  # Use an explicit deny so that broad IAM permissions in the home account cannot grant access.
  # Member node roles must also meet the account, pool tag and OU predicates.
  # The operation reader has an explicit access boundary of its own.
  history_access_boundary = concat([
    {
      Sid       = "DenyRemovingHistoryNames"
      Effect    = "Deny"
      Principal = "*"
      Action    = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
      Resource  = ["${aws_s3_bucket.recovery_history.arn}/*"]
    },
    {
      Sid       = "DenyUnconditionalHistoryPut"
      Effect    = "Deny"
      Principal = "*"
      Action    = ["s3:PutObject"]
      Resource  = ["${aws_s3_bucket.recovery_history.arn}/*"]
      Condition = { Null = { "s3:if-match" = "true", "s3:if-none-match" = "true" } }
    },
    {
      Sid       = "DenyHistoryOutsideNodeRoles"
      Effect    = "Deny"
      Principal = "*"
      Action    = local.history_io_actions
      Resource  = [aws_s3_bucket.recovery_history.arn, "${aws_s3_bucket.recovery_history.arn}/*"]
      Condition = {
        ArnNotLike = { "aws:PrincipalArn" = concat(compact([local.home_history_role, local.member_history_role]), local.history_reader_roles) }
      }
    },
  ], [
    for sid, boundary in local.member_node_boundaries : {
      Sid       = "DenyHistoryMember${sid}"
      Effect    = "Deny"
      Principal = "*"
      Action    = local.history_io_actions
      Resource  = [aws_s3_bucket.recovery_history.arn, "${aws_s3_bucket.recovery_history.arn}/*"]
      Condition = merge(boundary, {
        ArnNotLike = { "aws:PrincipalArn" = concat([local.home_history_role], local.history_reader_roles) }
      })
    } if var.cell_accounts != null
  ])
  member_due_key_read = {
    Sid      = "ReadPoolDueSigningKeys"
    Effect   = "Allow"
    Action   = ["s3:GetObject"]
    Resource = [for home in local.key_homes : "${home}/due-signing/v1/${var.cell}/${local.pool_tag}/*"]
  }
  member_session_key_read = {
    Sid      = "ReadPoolSessionStateKey"
    Effect   = "Allow"
    Action   = ["s3:GetObject"]
    Resource = [for home in local.key_homes : "${home}/session-state/v1/${var.cell}/${local.pool_tag}/*"]
  }
  member_storage_grants = {
    node = concat(local.grants.node, local.grants.node_disposal, [
      local.member_due_key_read, local.member_session_key_read,
      merge(local.member_session_key_read, {
        Sid       = "StagePoolSessionStateKey"
        Action    = ["s3:PutObject"]
        Condition = local.key_create_only
      }),
    ])
    worker   = local.grants.worker
    follower = concat(local.grants.follower, [local.member_due_key_read, local.member_session_key_read])
  }
  member_storage_policy = {
    for name, bucket in local.buckets : name => flatten([
      for role, statements in local.member_storage_grants : [
        for statement in statements : {
          Sid       = "Member${title(role)}${statement.Sid}"
          Effect    = statement.Effect
          Principal = "*"
          Action    = statement.Action
          Resource = [
            for arn in flatten([statement.Resource]) :
            arn if arn == bucket.bucket.arn || startswith(arn, "${bucket.bucket.arn}/")
          ]
          Condition = {
            for op in setunion(keys(local.member_conditions[role]), keys(try(statement.Condition, {}))) :
            op => merge(try(statement.Condition[op], {}), try(local.member_conditions[role][op], {}))
          }
        } if anytrue([
          for arn in flatten([statement.Resource]) :
          arn == bucket.bucket.arn || startswith(arn, "${bucket.bucket.arn}/")
        ])
      ] if var.cell_accounts != null
    ])
  }
}

data "aws_iam_policy_document" "bucket" {
  for_each = local.buckets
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
  }
  statement {
    sid       = "DenyOtherEncryption"
    effect    = "Deny"
    actions   = ["s3:PutObject"]
    resources = ["${each.value.bucket.arn}/*"]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "StringNotEqualsIfExists"
      variable = "s3:x-amz-server-side-encryption"
      values   = ["aws:kms"]
    }
    dynamic "condition" {
      for_each = each.value.keys ? [] : [true]
      content {
        test     = "Null"
        variable = "s3:x-amz-server-side-encryption"
        values   = ["false"]
      }
    }
  }
  statement {
    sid       = "DenyOtherKmsKeys"
    effect    = "Deny"
    actions   = ["s3:PutObject"]
    resources = ["${each.value.bucket.arn}/*"]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "StringNotEqualsIfExists"
      variable = "s3:x-amz-server-side-encryption-aws-kms-key-id"
      values   = [each.value.key]
    }
    dynamic "condition" {
      for_each = each.value.keys ? [] : [true]
      content {
        test     = "Null"
        variable = "s3:x-amz-server-side-encryption-aws-kms-key-id"
        values   = ["false"]
      }
    }
  }
  # Data multipart requests inherit the bucket's KMS default when no encryption headers are supplied.
  dynamic "statement" {
    for_each = each.value.keys ? [] : [true]
    content {
      sid       = "DenyExplicitEncryptionWithoutDomainKey"
      effect    = "Deny"
      actions   = ["s3:PutObject"]
      resources = ["${each.value.bucket.arn}/*"]
      principals {
        type        = "*"
        identifiers = ["*"]
      }
      condition {
        test     = "StringEquals"
        variable = "s3:x-amz-server-side-encryption"
        values   = ["aws:kms"]
      }
      condition {
        test     = "Null"
        variable = "s3:x-amz-server-side-encryption-aws-kms-key-id"
        values   = ["true"]
      }
    }
  }
  statement {
    sid       = "DenyCustomerKeys"
    effect    = "Deny"
    actions   = ["s3:PutObject"]
    resources = ["${each.value.bucket.arn}/*"]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "Null"
      variable = "s3:x-amz-server-side-encryption-customer-algorithm"
      values   = ["false"]
    }
  }
  # S3 replication is forbidden on every storage bucket (round 28 G4). It requires versioning and does not carry a
  # permanent version delete to the replica, so a purged or punctured copy would stay readable in the other region,
  # where no erase reaches it. RTDB itself writes and destroys every copy that crosses regions.
  statement {
    sid       = "DenyReplication"
    effect    = "Deny"
    actions   = ["s3:PutReplicationConfiguration"]
    resources = [each.value.bucket.arn]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
  }
  # Replaced keys and purged history must leave no retained versions.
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
  }
}

resource "aws_s3_bucket_public_access_block" "primary" {
  for_each                = local.primary_buckets
  bucket                  = each.value.bucket.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "replica" {
  for_each                = local.replica_buckets
  provider                = aws.replica
  bucket                  = each.value.bucket.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "primary" {
  for_each = local.primary_buckets
  bucket   = each.value.bucket.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_ownership_controls" "replica" {
  for_each = local.replica_buckets
  provider = aws.replica
  bucket   = each.value.bucket.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "primary" {
  for_each = local.primary_buckets
  bucket   = each.value.bucket.id
  rule {
    bucket_key_enabled = true
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = each.value.key
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "replica" {
  for_each = local.replica_buckets
  provider = aws.replica
  bucket   = each.value.bucket.id
  rule {
    bucket_key_enabled = true
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = each.value.key
    }
  }
}

resource "aws_s3_bucket_policy" "primary" {
  for_each   = local.primary_buckets
  bucket     = each.value.bucket.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      jsondecode(data.aws_iam_policy_document.bucket["primary_${each.key}"].json).Statement,
      local.member_storage_policy["primary_${each.key}"],
    )
  })
  depends_on = [aws_s3_bucket_public_access_block.primary, aws_s3_bucket_server_side_encryption_configuration.primary]
}

resource "aws_s3_bucket_policy" "replica" {
  for_each   = local.replica_buckets
  provider   = aws.replica
  bucket     = each.value.bucket.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      jsondecode(data.aws_iam_policy_document.bucket["replica_${each.key}"].json).Statement,
      local.member_storage_policy["replica_${each.key}"],
      [for statement in local.history_access_boundary : statement if each.key == "history"],
      [for statement in local.history_reader_policy : statement if each.key == "history"],
      [for statement in local.recovery_partner_key_read : statement if each.key == "keys"],
    )
  })
  depends_on = [aws_s3_bucket_public_access_block.replica, aws_s3_bucket_server_side_encryption_configuration.replica]
}
