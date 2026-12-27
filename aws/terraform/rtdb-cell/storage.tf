# The cell's storage domain (one per cell, shared by every pool): data, the two key buckets, the recovery history
# bucket, and the multi-Region domain key. Logkeeper's segment keys have a key home of their own: two more key buckets
# and a multi-Region key, which no worker and no control process may use.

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
        Sid       = "Member${title(role)}KeyHomeEnvelope"
        Effect    = "Allow"
        Principal = "*"
        Action    = role == "node" ? ["kms:Encrypt", "kms:Decrypt"] : ["kms:Decrypt"]
        Resource  = "*"
        Condition = merge(conditions, {
          StringEquals = merge(conditions.StringEquals, { "kms:EncryptionContext:scope" = local.domain })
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
  # The log's key: a member's node and follower alone use it. Nothing describes it.
  log_key_policy = jsonencode({ Version = "2012-10-17", Statement = concat([local.key_admin], [
    for statement in local.member_key_use : statement if contains(local.log_key_member_sids, statement.Sid)
  ]) })
  log_key_member_sids = flatten([for role in ["Node", "Follower"] : ["Member${role}KeyHomeEnvelope", "Member${role}BucketEncryption"]])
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

resource "aws_kms_key" "log" {
  description             = "${var.name} Logkeeper segment key home"
  multi_region            = true
  enable_key_rotation     = true
  deletion_window_in_days = 30
  policy                  = local.log_key_policy
  tags                    = var.tags
}

resource "aws_kms_replica_key" "log" {
  provider                = aws.replica
  description             = "${var.name} Logkeeper segment key home replica"
  primary_key_arn         = aws_kms_key.log.arn
  deletion_window_in_days = 30
  policy                  = local.log_key_policy
  tags                    = var.tags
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

resource "aws_s3_bucket" "primary_log_keys" {
  bucket = "${var.name}-log-keys-${local.bucket_suffix}"
  tags   = var.tags
}

resource "aws_s3_bucket" "replica_log_keys" {
  provider = aws.replica
  bucket   = "${var.name}-log-keys-${local.account}-${data.aws_region.replica.region}"
  tags     = var.tags
}

resource "aws_s3_bucket" "recovery_history" {
  provider = aws.replica
  bucket   = "${var.name}-history-${local.account}-${data.aws_region.replica.region}"
  tags     = var.tags
}

locals {
  primary_buckets = {
    data = {
      bucket = aws_s3_bucket.data
      key    = aws_kms_key.domain.arn
    }
    keys = {
      bucket = aws_s3_bucket.primary_keys
      key    = aws_kms_key.domain.arn
    }
    log_keys = {
      bucket = aws_s3_bucket.primary_log_keys
      key    = aws_kms_key.log.arn
    }
  }
  replica_buckets = {
    keys = {
      bucket = aws_s3_bucket.replica_keys
      key    = aws_kms_replica_key.domain.arn
    }
    log_keys = {
      bucket = aws_s3_bucket.replica_log_keys
      key    = aws_kms_replica_key.log.arn
    }
    history = {
      bucket = aws_s3_bucket.recovery_history
      key    = aws_kms_replica_key.domain.arn
    }
  }
  buckets = merge(
    { for role, bucket in local.primary_buckets : "primary_${role}" => merge(bucket, { unversioned = role != "data" }) },
    { for role, bucket in local.replica_buckets : "replica_${role}" => merge(bucket, { unversioned = true }) },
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

  # Who may write a key object, by role name. The wildcards name no pool, so a new pool or a new role of a pool changes no
  # policy. A member pattern names no principal tag: a role without that tag must still meet the denials below.
  key_writer_roles = merge({
    for role in ["node", "worker"] : role => compact([
      "arn:${local.partition}:iam::${local.account}:role/rtdb.${var.cell}.*.${role}",
      var.cell_accounts == null ? null : "arn:${local.partition}:iam::*:role/rtdb.${var.cell}.m-*.${role}",
    ])
    }, {
    control = ["arn:${local.partition}:iam::${local.account}:role/rtdb.${var.cell}.control"]
  })
  # Each explicit denial holds over every IAM grant in the account. Of the bucket's own settings they refuse lifecycle rules
  # alone, so the role that applies this module can still remove the policy. The denials allow nothing: a writer keeps the
  # limits of its own grants.
  # Nobody is denied `s3:PutBucketPolicy` or `s3:DeleteBucketPolicy` on a key bucket. Whoever holds one of them can remove
  # these denials and the bucket's denials of versioning, replication and Object Lock, so premise X-9 (spec/rtdb.allium)
  # covers every such principal.
  # Every key bucket of the cell, by its name in `buckets`, with the roles that may write in it. Only nodes write the log's.
  written_key_buckets = merge(
    { for name, arn in local.key_bucket_arns : "${name}_keys" => { arn = arn, writers = flatten(values(local.key_writer_roles)), log = false } },
    { for name, arn in local.log_key_bucket_arns : "${name}_log_keys" => { arn = arn, writers = local.key_writer_roles.node, log = true } },
  )
  key_write_boundary = {
    for name, home in local.written_key_buckets : name => concat([
      {
        # RTDB retires a key by a conditional put and never deletes one. `PutObject?*` is every action that rewrites what an
        # object carries beside its bytes: tags, access list, annotations, retention and legal hold.
        Sid       = "DenyKeyObjectRemoval"
        Effect    = "Deny"
        Principal = "*"
        Action = [
          "s3:DeleteObject*", "s3:PutObject?*", "s3:UpdateObject*", "s3:RestoreObject", "s3:Replicate*",
          "s3:BypassGovernanceRetention",
        ]
        Resource = ["${home.arn}/*"]
      },
      {
        # S3 applies a lifecycle rule without asking this policy, and an expiry rule deletes keys. Whoever needs a rule
        # must remove this policy first.
        Sid       = "DenyKeyLifecycleRules"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutLifecycleConfiguration"]
        Resource  = [home.arn]
      },
      {
        # A create, or a replacement of the version just read.
        Sid       = "DenyUnconditionalKeyPut"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutObject"]
        Resource  = ["${home.arn}/*"]
        Condition = { Null = { "s3:if-match" = "true", "s3:if-none-match" = "true" } }
      },
      {
        Sid       = "DenyKeyPutOutsideWriterRoles"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutObject"]
        Resource  = ["${home.arn}/*"]
        Condition = { ArnNotLike = { "aws:PrincipalArn" = home.writers } }
      },
      ], [
      for statement in [
        {
          # A worker's jobs publish keyrings and record erasures in them.
          Sid         = "DenyWorkerPutOutsideKeyrings"
          Effect      = "Deny"
          Principal   = "*"
          Action      = ["s3:PutObject"]
          NotResource = ["${home.arn}/keys/${local.domain}/keyrings/*"]
          Condition   = { ArnLike = { "aws:PrincipalArn" = local.key_writer_roles.worker } }
        },
        {
          # The control process creates the pools' due signing keys.
          Sid         = "DenyControlPutOutsideDueSigning"
          Effect      = "Deny"
          Principal   = "*"
          Action      = ["s3:PutObject"]
          NotResource = ["${home.arn}/keys/${local.domain}/due-signing/v1/${var.cell}/*"]
          Condition   = { ArnLike = { "aws:PrincipalArn" = local.key_writer_roles.control } }
        },
        {
          Sid       = "DenyControlReplacingKeys"
          Effect    = "Deny"
          Principal = "*"
          Action    = ["s3:PutObject"]
          Resource  = ["${home.arn}/*"]
          Condition = {
            ArnLike = { "aws:PrincipalArn" = local.key_writer_roles.control }
            Null    = { "s3:if-none-match" = "true" }
          }
        },
      ] : statement if !home.log
      ], [
      for sid, boundary in local.member_node_boundaries : {
        Sid       = "DenyKeyPutMember${sid}"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:PutObject"]
        Resource  = ["${home.arn}/*"]
        Condition = merge(boundary, {
          ArnNotLike = { "aws:PrincipalArn" = [
            for writer in home.writers : writer if startswith(writer, "arn:${local.partition}:iam::${local.account}:")
          ] }
        })
      } if var.cell_accounts != null
    ])
  }
  # What a member account's roles may do in a key bucket: the grants of the home roles, with each role's own pool keys.
  # `key_write_boundary` already holds the roles' own denials of writes and deletes.
  member_session_keys    = [for home in local.key_homes : "${home}/session-state/v1/${var.cell}/${local.pool_tag}/*"]
  member_key_posture     = merge(local.key_posture, { Action = flatten([local.key_posture.Action, local.key_list.Action]) })
  member_log_key_posture = merge(local.member_key_posture, { Resource = local.log_key_buckets })
  member_pool_key_read = {
    Sid    = "ReadPoolKeys"
    Effect = "Allow"
    Action = ["s3:GetObject"]
    Resource = concat(
      [for home in local.key_homes : "${home}/due-signing/v1/${var.cell}/${local.pool_tag}/*"], local.member_session_keys,
    )
  }
  member_key_grants = {
    node = concat([local.member_key_posture, local.member_log_key_posture], local.key_object_grants.node, local.key_retirement, [
      local.member_pool_key_read,
      {
        Sid       = "StagePoolSessionStateKey"
        Effect    = "Allow"
        Action    = ["s3:PutObject"]
        Resource  = local.member_session_keys
        Condition = local.key_create_only
      },
    ])
    worker   = concat([local.member_key_posture], local.key_object_grants.worker)
    follower = concat([local.member_key_posture, local.member_log_key_posture], local.key_object_grants.follower, [local.member_pool_key_read])
  }
  # S3 refuses a bucket policy over 20 KiB, and each statement repeats the member conditions. So a role's grants of one
  # action under one condition become one statement, under the first one's name, and roles with the same statement share it.
  member_key_policy = { for name, home in local.written_key_buckets : name => [
    for body, roles in {
      for entry in flatten([
        for role, statements in local.member_key_grants : [
          for rule, same in {
            for statement in statements :
            jsonencode([statement.Effect, sort(flatten([statement.Action])), try(statement.Condition, {})]) => statement...
            if anytrue([for target in flatten([statement.Resource]) : target == home.arn || startswith(target, "${home.arn}/")])
            } : {
            role = role
            body = jsonencode({
              Sid       = same[0].Sid
              Effect    = same[0].Effect
              Action    = flatten([same[0].Action])
              Resource  = sort(distinct([for target in flatten([for statement in same : statement.Resource]) : target if target == home.arn || startswith(target, "${home.arn}/")]))
              Condition = try(same[0].Condition, {})
            })
          }
        ] if var.cell_accounts != null
      ]) : entry.body => entry.role...
      } : {
      Sid       = "Member${join("", [for role in roles : title(role)])}${jsondecode(body).Sid}"
      Effect    = jsondecode(body).Effect
      Principal = "*"
      Action    = jsondecode(body).Action
      Resource  = jsondecode(body).Resource
      # The members' conditions differ only in the role name.
      Condition = merge(
        {
          for op in setunion(keys(local.member_conditions[roles[0]]), keys(jsondecode(body).Condition)) :
          op => merge(try(jsondecode(body).Condition[op], {}), try(local.member_conditions[roles[0]][op], {}))
        },
        { ArnLike = { "aws:PrincipalArn" = [for role in roles : local.member_conditions[role].ArnLike["aws:PrincipalArn"]] } },
      )
    }
  ] }
  # The bytes of each key bucket policy. The part that names the bucket's KMS key is unknown until the key exists, so its room is
  # reserved: those statements vary only with the bucket's name and stay below the reserve for every name.
  key_policy_limit = 20480
  key_policy_bytes = {
    for name, statements in {
      primary_keys     = [local.member_key_policy.primary_keys, local.key_write_boundary.primary_keys]
      replica_keys     = [local.member_key_policy.replica_keys, local.key_write_boundary.replica_keys, local.recovery_partner_key_read]
      primary_log_keys = [local.member_key_policy.primary_log_keys, local.key_write_boundary.primary_log_keys]
      replica_log_keys = [local.member_key_policy.replica_log_keys, local.key_write_boundary.replica_log_keys]
    } : name => 2560 + length(jsonencode(statements))
  }
  key_policy_too_long = <<-EOT
    A key bucket policy would be longer than the 20480 bytes that S3 accepts.
    It grows with name, cell, storage.domain, the length of cell_accounts.organization_path and each recovery partner.
    Shorten a name or commission fewer recovery partners.
  EOT
  member_storage_policy = merge({
    for name, bucket in local.buckets : name => flatten([
      for role, statements in {
        node     = concat(local.grants.node, local.grants.node_keys, local.grants.node_disposal)
        worker   = local.grants.worker
        follower = local.grants.follower
        } : [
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
    ]) if !endswith(name, "_keys")
  }, local.member_key_policy)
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
  # RTDB and Logkeeper put objects without encryption headers, and S3 then applies the bucket's KMS default. A negated
  # `IfExists` test also matches an absent header, so each denial below requires the header to be present.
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
    condition {
      test     = "Null"
      variable = "s3:x-amz-server-side-encryption"
      values   = ["false"]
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
    condition {
      test     = "Null"
      variable = "s3:x-amz-server-side-encryption-aws-kms-key-id"
      values   = ["false"]
    }
  }
  # `aws:kms` without a key id would select the AWS managed key.
  statement {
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

# RTDB refuses to open the data bucket without a rule that ends incomplete uploads. The rule removes only the parts of an
# upload that never completed, never an object.
resource "aws_s3_bucket_lifecycle_configuration" "data" {
  bucket = aws_s3_bucket.data.id
  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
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
      flatten([for name, statements in local.key_write_boundary : statements if name == "primary_${each.key}"]),
    )
  })
  lifecycle {
    precondition {
      condition     = alltrue([for name, bytes in local.key_policy_bytes : bytes <= local.key_policy_limit if name == "primary_${each.key}"])
      error_message = local.key_policy_too_long
    }
  }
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
      flatten([for name, statements in local.key_write_boundary : statements if name == "replica_${each.key}"]),
    )
  })
  lifecycle {
    precondition {
      condition     = alltrue([for name, bytes in local.key_policy_bytes : bytes <= local.key_policy_limit if name == "replica_${each.key}"])
      error_message = local.key_policy_too_long
    }
  }
  depends_on = [aws_s3_bucket_public_access_block.replica, aws_s3_bucket_server_side_encryption_configuration.replica]
}
