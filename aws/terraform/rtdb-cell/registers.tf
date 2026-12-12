# The cell's registers bucket and its control role (Pass C §1.9, §3.6; Pass O §3.4).
#
# Every RTDB register family is declared once in Rust via `rtdb_store::register::RegisterFamily`, whose constructor is
# the sole key builder emitting `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` relative to `registers/`.
#
# Terraform writes no statement of its own: `rtdb-deploy` renders the cell root's statements (ingress, control, the
# control role's break-glass statement and the bucket policy) into `registers-policy.generated.json.tftpl`
# (`rtdb iam-policy cell`), and `cargo test -p rtdb-deploy` fails when the checked-in template differs from the
# rendering. The member head swap statement is rendered once per storage domain from the PoolDomain map.
# A pool's own role statements are the pool root's (rtdb-pool, `rtdb iam-policy pool`).

locals {
  registers_arn = aws_s3_bucket.registers.arn
  registers_policy_document = "${path.module}/registers-policy.generated.json.tftpl"
  registers_facts = {
    registers    = local.registers_arn
    cell         = var.cell
    domain       = local.domain
    node_roles   = local.node_pattern
    control_role = aws_iam_role.control.arn
    pool         = local.pool_tag
    node_pools   = var.node_pools
  }
  registers_policy = jsondecode(templatefile(local.registers_policy_document, local.registers_facts))
  # BREAK-GLASS: allows control to delete a pool's domain binding only when explicitly enabled.
  control_statements = concat(
    local.registers_policy.control,
    var.allow_domain_rebind ? local.registers_policy.control_break_glass : [],
  )
  member_register_grants = {
    node = concat([
      for statement in local.registers_policy.member_node : statement
      if statement.Sid != "NodeKeeperHeadCreate" || length(var.node_pools) > 0
    ], local.member_head_swaps, [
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
  pools_by_domain = { for pool, domain in var.node_pools : domain => pool... }
  member_head_swaps = flatten([
    for domain, pools in local.pools_by_domain : [
      for statement in jsondecode(templatefile(local.registers_policy_document,
        merge(local.registers_facts, { domain = domain })
      )).member_head_swap : merge(statement, {
        Sid       = "${statement.Sid}${index(keys(local.pools_by_domain), domain)}"
        Condition = merge(statement.Condition, { StringEquals = { "aws:PrincipalTag/rtdb_pool" = pools } })
      })
    ]
  ])
  member_register_policy = flatten([
    for role, statements in local.member_register_grants : [
      for statement in statements : merge(statement, {
        Principal = "*"
        Condition = {
          for op in setunion(keys(local.member_conditions[role]), keys(try(statement.Condition, {}))) :
          op => merge(try(statement.Condition[op], {}), try(local.member_conditions[role][op], {}),
            op == "StringEquals" && statement.Sid == "NodeKeeperHeadCreate" ? {
              "aws:PrincipalTag/rtdb_pool" = sort(keys(var.node_pools))
            } : {}
          )
        }
      })
    ] if var.cell_accounts != null
  ])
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
  policy     = jsonencode({ Version = "2012-10-17", Statement = concat(local.registers_policy.bucket, local.member_register_policy) })
  depends_on = [aws_s3_bucket_public_access_block.registers]
}

resource "aws_iam_role" "control" {
  name = "rtdb.${var.cell}.control"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole" }],
      length(var.control_principals) == 0 ? [] : [
        { Effect = "Allow", Principal = { AWS = var.control_principals }, Action = "sts:AssumeRole" },
      ],
    )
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
    ], local.bucket_encryption)
  })
}
