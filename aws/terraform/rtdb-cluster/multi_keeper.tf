# The keeper role, `rtdb.<cell>.keeper`, for the Logkeeper module's keeper tasks (output `multi_logkeeper`).
#
# Logkeeper epoch keys (IDEAL draft 4 §2.1 "At rest", L6) live in the domain's key home (rust/crates/keyhome, epoch.rs),
# the same key buckets and domain KMS key as every other key (storage.tf, multi_iam.tf), at
# `keys/<domain>/logkeeper/<pool>/epoch/<day>`, one key per pool and day. Keepers seal records at rest under them and
# forget an epoch, once it is trimmed from every keeper, by overwriting its key with a tombstone; nodes seal journal
# payloads under the same keys and never forget one. keyhome writes conditionally only: a keeper creates the day's key
# If-None-Match in both buckets (the first creator wins), and a tombstone is If-Match over the key read, or create-only
# for a day never written. Nothing is deleted, so the role has no delete. An epoch key is wrapped by `kms:Encrypt` on
# the domain key under the context `{"domain": <domain>, "keyhome-context": <hex>}` (`AwsKms`) and opened by
# `kms:Decrypt`, and the key home's domain is the storage domain, `multi.storage.domain`: keepers open it with that
# name, which is also the cell of their epoch scope.
#
# The keeper role gets `keys/<domain>/logkeeper/` and nothing else in the key home: no lineage key, keyring, custody
# key, token key or digest key, and no posture reads or DescribeKey (keyhome's buckets declare their versioning, and
# `AwsKms` describes nothing). In the registers bucket it writes its own hints under `keeper/<cell>/` and reads, but
# never writes, the operators' keeper retirements under `retire/<cell>/` (multi_registers.tf).

locals {
  multi_keeper_key_root = local.multi_services ? "keys/${local.multi_domain}/logkeeper/" : null
  multi_keeper_epochs   = [for bucket in local.multi_key_buckets : "${bucket}/${local.multi_keeper_key_root}*/epoch/*"]
}

resource "aws_iam_role" "multi_keeper" {
  count              = local.multi_services ? 1 : 0
  name               = "rtdb.${local.multi_config.cell}.keeper"
  assume_role_policy = local.task_trust
  tags               = var.tags
}

resource "aws_iam_role_policy" "multi_keeper" {
  count = local.multi_services ? 1 : 0
  name  = "rtdb-keeper"
  role  = aws_iam_role.multi_keeper[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      # A GET of an epoch key never created must answer 404, not 403: keyhome reads 403 as "unavailable", never as
      # "absent", so without ListBucket no keeper ever creates a day's key. S3 makes that check without an
      # `s3:prefix`, so the prefix condition is `IfExists`: a listing that names a prefix is confined to the keepers'
      # own, and the missing-key check passes.
      {
        Sid       = "EpochKeyList"
        Effect    = "Allow"
        Action    = "s3:ListBucket"
        Resource  = local.multi_key_buckets
        Condition = { StringLikeIfExists = { "s3:prefix" = ["${local.multi_keeper_key_root}*"] } }
      },
      { Sid = "EpochKeyRead", Effect = "Allow", Action = "s3:GetObject", Resource = local.multi_keeper_epochs },
      # Create the day's key, and forget a day never written.
      { Sid = "EpochKeyCreateOnly", Effect = "Allow", Action = "s3:PutObject", Resource = local.multi_keeper_epochs, Condition = local.multi_key_create_only },
      # Forget: a tombstone over the key read, in both buckets.
      { Sid = "EpochKeyTombstone", Effect = "Allow", Action = "s3:PutObject", Resource = local.multi_keeper_epochs, Condition = local.multi_key_if_match },
      {
        Sid       = "EpochKeyWrap"
        Effect    = "Allow"
        Action    = ["kms:Encrypt", "kms:Decrypt"]
        Resource  = local.multi_domain_keys
        Condition = local.multi_key_context
      },
      # Its own hints, which it writes, and the operators' retirements, which it only reads.
      {
        Sid       = "KeeperRegistersList"
        Effect    = "Allow"
        Action    = "s3:ListBucket"
        Resource  = local.multi_registers_arn
        Condition = { StringLike = { "s3:prefix" = ["${local.multi_keeper_prefix}*", "${local.multi_retire_prefix}*"] } }
      },
      {
        Sid      = "KeeperHints"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = "${local.multi_registers_arn}/${local.multi_keeper_prefix}*"
      },
      { Sid = "KeeperRetirementsRead", Effect = "Allow", Action = "s3:GetObject", Resource = "${local.multi_registers_arn}/${local.multi_retire_prefix}*" },
      ],
      # The key buckets encrypt with SSE-KMS under the domain key (storage.tf), so S3 uses the key on the keeper's
      # behalf to write and read an epoch-key object.
      local.multi_data_sse,
    )
  })
}
