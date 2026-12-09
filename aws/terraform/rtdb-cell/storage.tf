# The cell's storage domain (one per cell, shared by every pool): the data bucket, the key home's primary and replica
# buckets, and the multi-Region domain key with its replica in the recovery region.

data "aws_region" "replica" {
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
}

resource "aws_kms_key" "domain" {
  description             = "${var.name} domainStorage key"
  multi_region            = true
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy                  = jsonencode({ Version = "2012-10-17", Statement = [local.key_admin] })
  tags                    = var.tags
}

resource "aws_kms_replica_key" "domain" {
  provider                = aws.replica
  description             = "${var.name} domainStorage key replica"
  primary_key_arn         = aws_kms_key.domain.arn
  deletion_window_in_days = 30
  policy                  = jsonencode({ Version = "2012-10-17", Statement = [local.key_admin] })
  lifecycle {
    precondition {
      condition     = data.aws_region.replica.region == var.recovery_region && var.recovery_region != data.aws_region.current.region
      error_message = "Configure the aws.replica provider for recovery_region, a region other than the primary's."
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

locals {
  primary_buckets = { for role in ["data", "keys"] : role => {
    bucket = role == "data" ? aws_s3_bucket.data : aws_s3_bucket.primary_keys
    key    = aws_kms_key.domain.arn
  } }
  replica_buckets = { keys = {
    bucket = aws_s3_bucket.replica_keys
    key    = aws_kms_replica_key.domain.arn
  } }
  buckets = merge(
    { for role, bucket in local.primary_buckets : "primary_${role}" => merge(bucket, { keys = role == "keys" }) },
    { for role, bucket in local.replica_buckets : "replica_${role}" => merge(bucket, { keys = true }) },
  )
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
  # where no erase reaches it. RTDB itself writes and destroys every copy that crosses regions: the key home's replica
  # bucket below, and nothing else.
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
  # BucketKeyService and the key home refuse a key bucket that was ever versioned or locked: a replaced generation or
  # punctured keyring must leave no readable copy.
  dynamic "statement" {
    for_each = each.value.keys ? [true] : []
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
  policy     = data.aws_iam_policy_document.bucket["primary_${each.key}"].json
  depends_on = [aws_s3_bucket_public_access_block.primary, aws_s3_bucket_server_side_encryption_configuration.primary]
}

resource "aws_s3_bucket_policy" "replica" {
  for_each   = local.replica_buckets
  provider   = aws.replica
  bucket     = each.value.bucket.id
  policy     = data.aws_iam_policy_document.bucket["replica_${each.key}"].json
  depends_on = [aws_s3_bucket_public_access_block.replica]
}
