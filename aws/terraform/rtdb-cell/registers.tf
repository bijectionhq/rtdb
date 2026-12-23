# The cell's registers bucket and its control role (Pass C §1.9, §3.6; Pass O §3.4).
#
# Every RTDB register family is declared once in Rust via `rtdb_store::register::RegisterFamily`, whose constructor is
# the sole key builder emitting `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` relative to `registers/`.
#
# Terraform writes no statement of its own: `rtdb-deploy` renders the cell root's statements (ingress, control, the
# control role's break-glass statement and the bucket policy) into `registers-policy.generated.json.tftpl`
# (`rtdb iam-policy cell`), and `cargo test -p rtdb-deploy` fails when the checked-in template differs from the
# rendering. The member head grants use the cell's one storage domain.
# A pool's own role statements are the pool root's (rtdb-pool, `rtdb iam-policy pool`).

locals {
  registers_arn             = aws_s3_bucket.registers.arn
  registers_policy_document = "${path.module}/registers-policy.generated.json.tftpl"
  registers_facts = {
    registers    = local.registers_arn
    cell         = var.cell
    domain       = local.domain
    node_roles   = local.node_pattern
    control_role = aws_iam_role.control.arn
    pool         = local.pool_tag
  }
  registers_policy = jsondecode(templatefile(local.registers_policy_document, local.registers_facts))
  # The inline policies of each role. IAM limits their sum, without white space, and `jsonencode` writes none.
  # `pool_contract` refuses a sum above the limit.
  inline_policies = {
    control = concat(
      [aws_iam_role_policy.control_registers.policy, aws_iam_role_policy.control_issuance.policy, aws_iam_role_policy.control_due_signing.policy, aws_iam_role_policy.control_witness.policy],
      aws_iam_role_policy.control_metrics[*].policy, aws_iam_role_policy.control_recovery_source[*].policy,
    )
    ingress              = [aws_iam_role_policy.ingress_registers.policy, aws_iam_role_policy.ingress_issuance.policy]
    issuer               = aws_iam_role_policy.issuer[*].policy
    declared_loss_reader = aws_iam_role_policy.declared_loss_reader[*].policy
    node_execution       = aws_iam_role_policy.node_execution_secrets[*].policy
  }
  inline_policy_bytes = { for role, policies in local.inline_policies : role => sum(concat([0], [for policy in policies : length(policy)])) }
  # BREAK-GLASS: allows control to delete a pool's domain binding only when explicitly enabled.
  control_statements = concat(
    local.registers_policy.control,
    var.allow_domain_rebind ? local.registers_policy.control_break_glass : [],
  )
  member_register_grants = {
    node = concat(local.registers_policy.member_node, [
      {
        Sid      = "ReadReservedForkReceipts"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = ["${local.registers_arn}/retry/*/v3/*"]
      },
      {
        Sid       = "ExpirePoolRetryReceipt"
        Effect    = "Allow"
        Action    = ["s3:DeleteObject"]
        Resource  = ["${local.registers_arn}/retry/${local.pool_tag}/v3/*"]
        Condition = { Null = { "s3:if-match" = "false" } }
      },
    ])
    worker   = local.registers_policy.member_worker
    follower = local.registers_policy.member_follower
  }
  # S3 refuses a bucket policy over 20,480 bytes, and each member statement repeats the member conditions. So roles that
  # hold the same grant on the same resource share it, and grants that differ only in the resource become one statement,
  # under the first one's name. The three head grants keep statements of their own.
  member_pinned_sids = toset(["FollowerKeeperHeadsAndHints", "NodeKeeperHeadCreate", "NodeKeeperHeadSwap"])
  member_register_grant_roles = {
    for key, grants in {
      for grant in flatten([
        for role, statements in local.member_register_grants : [
          for statement in statements : [
            for resource in statement.Resource : {
              role = role
              sid  = statement.Sid
              rule = jsonencode({
                Pinned    = contains(local.member_pinned_sids, statement.Sid) ? statement.Sid : ""
                Effect    = statement.Effect
                Action    = statement.Action
                Condition = try(statement.Condition, {})
              })
              resource = resource
            }
          ]
        ] if var.cell_accounts != null
      ]) : jsonencode([grant.rule, grant.resource]) => grant...
      } : key => {
      sid      = grants[0].sid
      rule     = grants[0].rule
      resource = grants[0].resource
      roles    = jsonencode(sort(distinct([for grant in grants : grant.role])))
    }
  }
  member_register_policy = [
    for key, grants in {
      for grant in values(local.member_register_grant_roles) : jsonencode([grant.rule, grant.roles]) => grant...
      } : {
      Sid       = grants[0].sid
      Effect    = jsondecode(grants[0].rule).Effect
      Principal = "*"
      Action    = jsondecode(grants[0].rule).Action
      Resource  = [for grant in grants : grant.resource]
      # The members' conditions differ only in the role name.
      Condition = merge(
        {
          for op in setunion(keys(local.member_conditions[jsondecode(grants[0].roles)[0]]), keys(jsondecode(grants[0].rule).Condition)) :
          op => merge(try(jsondecode(grants[0].rule).Condition[op], {}), try(local.member_conditions[jsondecode(grants[0].roles)[0]][op], {}))
        },
        { ArnLike = { "aws:PrincipalArn" = [
          for role in jsondecode(grants[0].roles) : local.member_conditions[role].ArnLike["aws:PrincipalArn"]
        ] } },
      )
    }
  ]
  bucket_register_policy = [
    for group_key, group in {
      for statement in local.registers_policy.bucket :
      jsonencode({
        Effect    = statement.Effect
        Principal = statement.Principal
        Action    = statement.Action
        Condition = try(statement.Condition, {})
      }) => statement...
      } : merge(group[0], {
        Resource = distinct(flatten([for s in group : s.Resource]))
    })
  ]
  registers_bucket_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = concat(local.bucket_register_policy, local.member_register_policy)
  })
}

resource "aws_s3_bucket" "registers" {
  bucket = "${var.name}-reg-${local.bucket_suffix}"
  tags   = var.tags
}

resource "aws_s3_bucket_public_access_block" "registers" {
  bucket                  = aws_s3_bucket.registers.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "registers" {
  bucket = aws_s3_bucket.registers.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "registers" {
  bucket = aws_s3_bucket.registers.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "registers" {
  bucket = aws_s3_bucket.registers.id
  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

resource "aws_s3_bucket_policy" "registers" {
  bucket     = aws_s3_bucket.registers.id
  policy     = local.registers_bucket_policy
  depends_on = [aws_s3_bucket_public_access_block.registers]
  lifecycle {
    precondition {
      condition     = length(local.registers_bucket_policy) <= 20480
      error_message = "The registers bucket policy would be longer than the 20480 bytes that S3 accepts. With cell_accounts it grows with name, cell and storage.domain. Shorten one of them."
    }
  }
}

resource "aws_iam_role" "control" {
  name = "rtdb.${var.cell}.control"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
  tags = var.tags
}

resource "aws_iam_role_policy" "control_registers" {
  name   = "rtdb-control-registers"
  role   = aws_iam_role.control.id
  policy = jsonencode({ Version = "2012-10-17", Statement = local.control_statements })
}

# The control role obtains a certificate of the cell's `control` pool from the issuance function.
resource "aws_iam_role_policy" "control_issuance" {
  name   = "rtdb-control-issuance"
  role   = aws_iam_role.control.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [local.issuance] })
}

# The control role creates and reads every pool's due signing keys, `keys/<domain>/due-signing/v1/<cell>/<pool>/...`,
# in both key buckets: one prefix per key bucket, whatever the pool count.
resource "aws_iam_role_policy" "control_due_signing" {
  name = "rtdb-due-signing"
  role = aws_iam_role.control.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      local.key_posture,
      local.key_list,
      {
        Sid      = "ReadDueSigningKeys"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = local.due_signing_objects
      },
      {
        Sid       = "CreateDueSigningKeys"
        Effect    = "Allow"
        Action    = "s3:PutObject"
        Resource  = local.due_signing_objects
        Condition = { StringEquals = { "s3:if-none-match" = "*" } }
      },
      {
        Sid      = "WrapDueSigningKeys"
        Effect   = "Allow"
        Action   = ["kms:Encrypt", "kms:Decrypt"]
        Resource = local.domain_keys
        Condition = {
          StringEquals = { "kms:EncryptionContext:domain" = local.domain }
          # Hex of the wrapping context's purpose prefix, including its terminating zero byte.
          StringLike = { "kms:EncryptionContext:keyhome-context" = "727464622f6b6579686f6d652f6475652d7369676e696e672f763100*" }
        }
      },
    ], local.bucket_encryption_write)
  })
}
