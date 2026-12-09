data "aws_caller_identity" "current" {}

data "aws_region" "replica" {
  provider = aws.replica
}

locals {
  bucket_suffix = "${data.aws_caller_identity.current.account_id}-${data.aws_region.current.region}"
  key_admin = {
    Sid       = "AccountAdministers"
    Effect    = "Allow"
    Principal = { AWS = "arn:${data.aws_partition.current.partition}:iam::${data.aws_caller_identity.current.account_id}:root" }
    Action    = "kms:*"
    Resource  = "*"
  }
}

resource "aws_kms_key" "domain" {
  count                   = local.multi ? 1 : 0
  description             = "${var.name} domainStorage key"
  multi_region            = true
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy                  = jsonencode({ Version = "2012-10-17", Statement = [local.key_admin] })
  lifecycle {
    precondition {
      condition = (
        var.kafka_bootstrap == null && var.kafka_topic == null &&
        var.bucket == null && var.kms_key == null && var.tls == null && length(var.client_security_group_ids) == 0 &&
        var.root_password_secret == null
      )
      error_message = "Multi mode takes no Kafka bootstrap or topic, and none of default mode's bucket, kms_key, tls, client_security_group_ids or root_password_secret: it creates its own storage, reaches clients through its ingress and stores no password."
    }
  }
  tags = var.tags
}

resource "aws_kms_replica_key" "domain" {
  count                   = local.multi ? 1 : 0
  provider                = aws.replica
  description             = "${var.name} domainStorage key replica"
  primary_key_arn         = aws_kms_key.domain[0].arn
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
  count  = local.multi ? 1 : 0
  bucket = "${var.name}-data-${local.bucket_suffix}"
  tags   = var.tags
}

resource "aws_s3_bucket" "primary_keys" {
  count  = local.multi ? 1 : 0
  bucket = "${var.name}-keys-${local.bucket_suffix}"
  tags   = var.tags
}

resource "aws_s3_bucket" "replica_keys" {
  count    = local.multi ? 1 : 0
  provider = aws.replica
  bucket   = "${var.name}-keys-${data.aws_caller_identity.current.account_id}-${data.aws_region.replica.region}"
  tags     = var.tags
}

locals {
  primary_buckets = { for role in (local.multi ? ["data", "keys"] : []) : role => {
    bucket = role == "data" ? aws_s3_bucket.data[0] : aws_s3_bucket.primary_keys[0]
    key    = aws_kms_key.domain[0].arn
  } }
  replica_buckets = { for role in (local.multi ? ["keys"] : []) : role => {
    bucket = aws_s3_bucket.replica_keys[0]
    key    = aws_kms_replica_key.domain[0].arn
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
  # BucketKeyService refuses a key bucket that was ever versioned, replicated or locked: a replaced generation must leave no readable copy.
  dynamic "statement" {
    for_each = each.value.keys ? [true] : []
    content {
      sid       = "DenyRetainedCopies"
      effect    = "Deny"
      actions   = ["s3:PutBucketVersioning", "s3:PutReplicationConfiguration", "s3:PutBucketObjectLockConfiguration"]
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
