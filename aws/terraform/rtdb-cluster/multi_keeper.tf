# The Logkeeper epoch keys' own key home (IDEAL draft 4 §2.1 "At rest", L6): keepers seal records at rest under daily
# epoch keys, and an epoch key is deleted once its epoch is trimmed from every keeper. This file gives them:
#   - the keeper role, `rtdb.<cell>.keeper`, for the Logkeeper module's keeper tasks (output `multi_logkeeper`);
#   - a primary and a secondary key bucket (this region and the `aws.replica` region), never versioned, replicated
#     or locked, so a deleted epoch key leaves no readable copy;
#   - the epoch KMS key (multi-Region, with its replica), which wraps the epoch keys. Its key policy lets only the
#     keeper role encrypt and decrypt, and denies every cryptographic operation to every other principal.
# Paths: `keys/<cell>/logkeeper/*` in both buckets. Separation is both ways: the keeper role has nothing on the RTDB
# domain's data and key buckets or the domain key, and no RTDB role has anything on this pair or this key.
# The bucket objects are already KMS-wrapped, so the buckets use SSE-S3: SSE-KMS under the epoch key would need
# `GenerateDataKey`, which the key policy denies to everyone.

locals {
  multi_keeper_cell_prefix = local.multi_services ? "keys/${local.multi_config.cell}/logkeeper/" : null
  multi_keeper_buckets     = concat(aws_s3_bucket.multi_keeper_primary[*].arn, aws_s3_bucket.multi_keeper_secondary[*].arn)
  multi_epoch_keys         = concat(aws_kms_key.multi_epoch[*].arn, aws_kms_replica_key.multi_epoch[*].arn)
  multi_keeper_role_arn    = one(aws_iam_role.multi_keeper[*].arn)
  multi_kms_crypto = [
    "kms:Encrypt", "kms:Decrypt", "kms:ReEncryptFrom", "kms:ReEncryptTo", "kms:GenerateDataKey",
    "kms:GenerateDataKeyWithoutPlaintext", "kms:GenerateDataKeyPair", "kms:GenerateDataKeyPairWithoutPlaintext",
  ]
  # The account administers the key (no cryptographic use, so IAM policies cannot grant use); the keeper role
  # encrypts and decrypts; everyone else is denied every cryptographic operation.
  multi_epoch_key_policy = !local.multi_services ? null : jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "AccountAdministers"
        Effect    = "Allow"
        Principal = { AWS = "arn:${data.aws_partition.current.partition}:iam::${data.aws_caller_identity.current.account_id}:root" }
        Action = [
          "kms:Create*", "kms:Describe*", "kms:Enable*", "kms:List*", "kms:Put*", "kms:Update*", "kms:Revoke*",
          "kms:Disable*", "kms:Get*", "kms:Delete*", "kms:TagResource", "kms:UntagResource", "kms:ScheduleKeyDeletion",
          "kms:CancelKeyDeletion", "kms:RotateKeyOnDemand", "kms:ReplicateKey",
        ]
        Resource = "*"
      },
      {
        Sid       = "KeeperWrapsEpochKeys"
        Effect    = "Allow"
        Principal = { AWS = local.multi_keeper_role_arn }
        Action    = ["kms:Encrypt", "kms:Decrypt"]
        Resource  = "*"
      },
      {
        Sid       = "DenyEveryoneElse"
        Effect    = "Deny"
        Principal = "*"
        Action    = local.multi_kms_crypto
        Resource  = "*"
        Condition = { ArnNotEquals = { "aws:PrincipalArn" = local.multi_keeper_role_arn } }
      },
    ]
  })
}

resource "aws_iam_role" "multi_keeper" {
  count              = local.multi_services ? 1 : 0
  name               = "rtdb.${local.multi_config.cell}.keeper"
  assume_role_policy = local.task_trust
  tags               = var.tags
}

resource "aws_kms_key" "multi_epoch" {
  count                   = local.multi_services ? 1 : 0
  description             = "${var.name} Logkeeper epoch keys"
  multi_region            = true
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy                  = local.multi_epoch_key_policy
  tags                    = var.tags
}

resource "aws_kms_replica_key" "multi_epoch" {
  count                   = local.multi_services ? 1 : 0
  provider                = aws.replica
  description             = "${var.name} Logkeeper epoch keys replica"
  primary_key_arn         = aws_kms_key.multi_epoch[0].arn
  deletion_window_in_days = 30
  policy                  = local.multi_epoch_key_policy
  tags                    = var.tags
}

resource "aws_s3_bucket" "multi_keeper_primary" {
  count  = local.multi_services ? 1 : 0
  bucket = "${var.name}-lkkeys-${local.bucket_suffix}"
  tags   = var.tags
}

resource "aws_s3_bucket" "multi_keeper_secondary" {
  count    = local.multi_services ? 1 : 0
  provider = aws.replica
  bucket   = "${var.name}-lkkeys-${data.aws_caller_identity.current.account_id}-${data.aws_region.replica.region}"
  tags     = var.tags
}

resource "aws_s3_bucket_versioning" "multi_keeper_primary" {
  count  = local.multi_services ? 1 : 0
  bucket = aws_s3_bucket.multi_keeper_primary[0].id
  versioning_configuration {
    status = "Disabled"
  }
}

resource "aws_s3_bucket_versioning" "multi_keeper_secondary" {
  count    = local.multi_services ? 1 : 0
  provider = aws.replica
  bucket   = aws_s3_bucket.multi_keeper_secondary[0].id
  versioning_configuration {
    status = "Disabled"
  }
}

resource "aws_s3_bucket_public_access_block" "multi_keeper_primary" {
  count                   = local.multi_services ? 1 : 0
  bucket                  = aws_s3_bucket.multi_keeper_primary[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_public_access_block" "multi_keeper_secondary" {
  count                   = local.multi_services ? 1 : 0
  provider                = aws.replica
  bucket                  = aws_s3_bucket.multi_keeper_secondary[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "multi_keeper_primary" {
  count  = local.multi_services ? 1 : 0
  bucket = aws_s3_bucket.multi_keeper_primary[0].id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_ownership_controls" "multi_keeper_secondary" {
  count    = local.multi_services ? 1 : 0
  provider = aws.replica
  bucket   = aws_s3_bucket.multi_keeper_secondary[0].id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "multi_keeper_primary" {
  count  = local.multi_services ? 1 : 0
  bucket = aws_s3_bucket.multi_keeper_primary[0].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "multi_keeper_secondary" {
  count    = local.multi_services ? 1 : 0
  provider = aws.replica
  bucket   = aws_s3_bucket.multi_keeper_secondary[0].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# TLS only, and no retained copies: nobody may turn on versioning, replication or Object Lock (as for the domain's
# key buckets, storage.tf), so a deleted epoch key is gone.
locals {
  multi_keeper_bucket_policy = { for side, bucket in {
    primary   = one(aws_s3_bucket.multi_keeper_primary[*].arn)
    secondary = one(aws_s3_bucket.multi_keeper_secondary[*].arn)
    } : side => jsonencode({
      Version = "2012-10-17"
      Statement = [
        {
          Sid       = "DenyInsecureTransport"
          Effect    = "Deny"
          Principal = "*"
          Action    = "s3:*"
          Resource  = [bucket, "${bucket}/*"]
          Condition = { Bool = { "aws:SecureTransport" = "false" } }
        },
        {
          Sid       = "DenyRetainedCopies"
          Effect    = "Deny"
          Principal = "*"
          Action    = ["s3:PutBucketVersioning", "s3:PutReplicationConfiguration", "s3:PutBucketObjectLockConfiguration"]
          Resource  = bucket
        },
      ]
  }) if local.multi_services }
}

resource "aws_s3_bucket_policy" "multi_keeper_primary" {
  count      = local.multi_services ? 1 : 0
  bucket     = aws_s3_bucket.multi_keeper_primary[0].id
  policy     = local.multi_keeper_bucket_policy["primary"]
  depends_on = [aws_s3_bucket_public_access_block.multi_keeper_primary, aws_s3_bucket_versioning.multi_keeper_primary]
}

resource "aws_s3_bucket_policy" "multi_keeper_secondary" {
  count      = local.multi_services ? 1 : 0
  provider   = aws.replica
  bucket     = aws_s3_bucket.multi_keeper_secondary[0].id
  policy     = local.multi_keeper_bucket_policy["secondary"]
  depends_on = [aws_s3_bucket_public_access_block.multi_keeper_secondary, aws_s3_bucket_versioning.multi_keeper_secondary]
}

# The keeper role: its epoch keys in both buckets, the epoch key in both regions, and its own hints under
# `keeper/<cell>/` in the registers bucket (r4 §5.1, read by the cell's nodes). Nothing else.
resource "aws_iam_role_policy" "multi_keeper" {
  count = local.multi_services ? 1 : 0
  name  = "rtdb-keeper"
  role  = aws_iam_role.multi_keeper[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      # A GET of a missing epoch key answers 404 only to a caller with `s3:ListBucket`. Should S3 evaluate that check
      # without an `s3:prefix` (as storage.tf's key buckets note), the keeper sees 403 for a missing key, and the
      # Logkeeper code must treat it as absent only after a prefixed LIST.
      {
        Sid       = "EpochKeyList"
        Effect    = "Allow"
        Action    = "s3:ListBucket"
        Resource  = local.multi_keeper_buckets
        Condition = { StringLike = { "s3:prefix" = ["${local.multi_keeper_cell_prefix}*"] } }
      },
      {
        Sid      = "EpochKeyObjects"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = [for bucket in local.multi_keeper_buckets : "${bucket}/${local.multi_keeper_cell_prefix}*"]
      },
      {
        Sid      = "EpochKeyWrap"
        Effect   = "Allow"
        Action   = ["kms:Encrypt", "kms:Decrypt"]
        Resource = local.multi_epoch_keys
      },
      {
        Sid       = "KeeperHintsList"
        Effect    = "Allow"
        Action    = "s3:ListBucket"
        Resource  = local.multi_registers_arn
        Condition = { StringLike = { "s3:prefix" = ["${local.multi_keeper_prefix}*"] } }
      },
      {
        Sid      = "KeeperHints"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = "${local.multi_registers_arn}/${local.multi_keeper_prefix}*"
      },
    ]
  })
}
