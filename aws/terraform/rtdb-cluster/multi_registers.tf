# Class-based IAM policy for the cell's registers bucket (Pass C §1.9, §3.6, T45, T46, T47).
#
# Every RTDB register family is declared once in Rust via `rtdb_store::register::RegisterFamily`,
# whose constructor is the sole key builder emitting:
#   rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...
#
# Terraform never enumerates register families: it writes one statement per (role, scope kind, class).
# Process self-owned keys (`self`) are confined by the `aws:PrincipalTag/rtdb_node` tag variable.
# Logkeeper head registers (`head/<pool>/`) and keeper hints (`hint/<cell>/`) remain Logkeeper-owned.

locals {
  multi_pools                    = local.multi_services ? keys(local.multi_config.pools) : []
  multi_registers_arn            = one(aws_s3_bucket.multi_registers[*].arn)
  multi_cell                     = local.multi_services ? local.multi_config.cell : ""
  multi_node_register_principals = [for key in keys(local.multi_node_units) : aws_iam_role.multi[key].arn]

  # Class-scoped prefixes protected against node CAS/delete (nodes create-only on cell-create, read-only on cell-admin).
  multi_node_protected_classes = local.multi_services ? [
    "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-create/*",
    "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-admin/*",
  ] : []

  # One grant specification per (role, scope kind, class): no family names anywhere in Terraform.
  multi_register_statements = { for key, unit in local.multi_units : key => (
    unit.role == "node" ? [
      # (node, pool, self): read pool members; write/delete ONLY this process's own self key.
      {
        Sid       = "NodePoolSelfRead"
        Effect    = "Allow"
        Action    = ["s3:GetObject", "s3:ListBucket"]
        Resource  = [local.multi_registers_arn, "${local.multi_registers_arn}/rtdb/pool/${unit.pool}/self/*"]
      },
      {
        Sid       = "NodePoolSelfWrite"
        Effect    = "Allow"
        Action    = ["s3:PutObject", "s3:DeleteObject"]
        Resource  = "${local.multi_registers_arn}/rtdb/pool/${unit.pool}/self/*/$${aws:PrincipalTag/rtdb_node}"
      },
      # (node, pool, pool-create): read across pools (for Amendment 7 row-deadline adoption), create-only in own pool.
      {
        Sid      = "NodePoolCreateRead"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = [for pool in local.multi_pools : "${local.multi_registers_arn}/rtdb/pool/${pool}/pool-create/*"]
      },
      {
        Sid       = "NodePoolCreateWrite"
        Effect    = "Allow"
        Action    = "s3:PutObject"
        Resource  = "${local.multi_registers_arn}/rtdb/pool/${unit.pool}/pool-create/*"
        Condition = { StringEquals = { "s3:if-none-match" = "*" } }
      },
      # (node, pool, pool-mutable): read across pools, conditional create/CAS and delete in own pool.
      {
        Sid      = "NodePoolMutableRead"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = [for pool in local.multi_pools : "${local.multi_registers_arn}/rtdb/pool/${pool}/pool-mutable/*"]
      },
      {
        Sid       = "NodePoolMutableWrite"
        Effect    = "Allow"
        Action    = ["s3:PutObject", "s3:DeleteObject"]
        Resource  = "${local.multi_registers_arn}/rtdb/pool/${unit.pool}/pool-mutable/*"
      },
      # (node, cell, cell-create): read + create-only (bucket policy denies node CAS and delete).
      {
        Sid      = "NodeCellCreateRead"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-create/*"
      },
      {
        Sid       = "NodeCellCreateWrite"
        Effect    = "Allow"
        Action    = "s3:PutObject"
        Resource  = "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-create/*"
        Condition = { StringEquals = { "s3:if-none-match" = "*" } }
      },
      # (node, cell, cell-mutable): read + conditional write/delete.
      {
        Sid      = "NodeCellMutableAccess"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-mutable/*"
      },
      # (node, cell, cell-admin): read-only (control role owns writes).
      {
        Sid      = "NodeCellAdminRead"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-admin/*"
      },
      # (node, domain, domain-mutable): read + conditional write/delete.
      {
        Sid      = "NodeDomainMutableAccess"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = "${local.multi_registers_arn}/rtdb/domain/${local.multi_domain}/domain-mutable/*"
      },
      # Logkeeper head registers and keeper hints.
      {
        Sid      = "NodeKeeperHeadsAndHints"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject"]
        Resource = concat(
          [for pool in local.multi_pools : "${local.multi_registers_arn}/head/${pool}/*"],
          ["${local.multi_registers_arn}/hint/${local.multi_cell}/*"],
        )
      },
      {
        Sid       = "NodeBucketList"
        Effect    = "Allow"
        Action    = "s3:ListBucket"
        Resource  = local.multi_registers_arn
        Condition = {
          StringLike = {
            "s3:prefix" = [
              "rtdb/pool/${unit.pool}/*",
              "rtdb/cell/${local.multi_cell}/*",
              "rtdb/domain/${local.multi_domain}/*",
              "hint/${local.multi_cell}/*",
            ]
          }
        }
      },
    ] : unit.role == "worker" ? [
      # (worker, pool, self): read pool members; write/delete ONLY this worker's own self key.
      {
        Sid      = "WorkerPoolSelfRead"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:ListBucket"]
        Resource = [local.multi_registers_arn, "${local.multi_registers_arn}/rtdb/pool/${unit.pool}/self/*"]
      },
      {
        Sid      = "WorkerPoolSelfWrite"
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:DeleteObject"]
        Resource = "${local.multi_registers_arn}/rtdb/pool/${unit.pool}/self/*/$${aws:PrincipalTag/rtdb_node}"
      },
    ] : [
      # (ingress, pool/cell): read-only membership and route discovery.
      {
        Sid      = "IngressReadDiscovery"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:ListBucket"]
        Resource = concat(
          [
            local.multi_registers_arn,
            "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-create/*",
            "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-admin/*",
          ],
          [for pool in local.multi_pools : "${local.multi_registers_arn}/rtdb/pool/${pool}/self/*"],
        )
      },
    ]
  ) }

  multi_control_statements = local.multi_services ? concat([
    # (control, pool, self): read all pool members; write/delete own self key.
    {
      Sid      = "ControlPoolSelfRead"
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:ListBucket"]
      Resource = concat([local.multi_registers_arn], [for pool in local.multi_pools : "${local.multi_registers_arn}/rtdb/pool/${pool}/self/*"])
    },
    {
      Sid      = "ControlPoolSelfWrite"
      Effect   = "Allow"
      Action   = ["s3:PutObject", "s3:DeleteObject"]
      Resource = "${local.multi_registers_arn}/rtdb/pool/*/self/*/$${aws:PrincipalTag/rtdb_node}"
    },
    # (control, cell, cell-admin): full conditional admin access (grant roots).
    {
      Sid      = "ControlCellAdminAccess"
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
      Resource = "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-admin/*"
    },
    # (control, cell, cell-create): read, conditional write and disposal cleanup (routes, name bindings, evidence).
    {
      Sid      = "ControlCellCreateAccess"
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
      Resource = "${local.multi_registers_arn}/rtdb/cell/${local.multi_cell}/cell-create/*"
    },
    # (control, pool, pool-mutable): lifecycle admission receipts and pool metadata across pools.
    {
      Sid      = "ControlPoolMutableAccess"
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
      Resource = [for pool in local.multi_pools : "${local.multi_registers_arn}/rtdb/pool/${pool}/pool-mutable/*"]
    },
  ], local.multi_control_rebind) : []

  # BREAK-GLASS: allows control to delete a pool's domain binding only when explicitly enabled.
  multi_control_rebind = local.multi_services && var.allow_domain_rebind ? [{
    Sid      = "BreakGlassDomainRebind"
    Effect   = "Allow"
    Action   = "s3:DeleteObject"
    Resource = [for pool in local.multi_pools : "${local.multi_registers_arn}/rtdb/pool/${pool}/pool-create/rtdb-cell/pool-domain/domain"]
  }] : []
}

resource "aws_s3_bucket" "multi_registers" {
  count  = local.multi_services ? 1 : 0
  bucket = "${var.name}-reg-${local.bucket_suffix}"
  tags   = var.tags
}

resource "aws_s3_bucket_public_access_block" "multi_registers" {
  count                   = local.multi_services ? 1 : 0
  bucket                  = aws_s3_bucket.multi_registers[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "multi_registers" {
  count  = local.multi_services ? 1 : 0
  bucket = aws_s3_bucket.multi_registers[0].id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "multi_registers" {
  count  = local.multi_services ? 1 : 0
  bucket = aws_s3_bucket.multi_registers[0].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_policy" "multi_registers" {
  count  = local.multi_services ? 1 : 0
  bucket = aws_s3_bucket.multi_registers[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "DenyInsecureTransport"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource  = [local.multi_registers_arn, "${local.multi_registers_arn}/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      },
      # Every RTDB register write and head write must carry either If-None-Match or If-Match.
      {
        Sid       = "DenyUnconditionalWrites"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = ["${local.multi_registers_arn}/rtdb/*", "${local.multi_registers_arn}/head/*"]
        Condition = { Null = { "s3:if-none-match" = "true", "s3:if-match" = "true" } }
      },
      {
        Sid       = "DenyNodeCellProtectedCompareAndSet"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = local.multi_node_protected_classes
        Condition = {
          ArnEquals = { "aws:PrincipalArn" = local.multi_node_register_principals }
          Null      = { "s3:if-match" = "false" }
        }
      },
      {
        Sid       = "DenyNodeCellProtectedDelete"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource  = local.multi_node_protected_classes
        Condition = { ArnEquals = { "aws:PrincipalArn" = local.multi_node_register_principals } }
      },
    ]
  })
  depends_on = [aws_s3_bucket_public_access_block.multi_registers]
}

resource "aws_iam_role" "multi_control" {
  count = local.multi_services ? 1 : 0
  name  = "rtdb.${local.multi_config.cell}.control"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole" }],
      length(local.multi_config.control_principals) == 0 ? [] : [
        { Effect = "Allow", Principal = { AWS = local.multi_config.control_principals }, Action = "sts:AssumeRole" },
      ],
    )
  })
  tags = var.tags
}

resource "aws_iam_role_policy" "multi_registers" {
  for_each = local.multi_units
  name     = "rtdb-${each.value.role}-registers"
  role     = aws_iam_role.multi[each.key].id
  policy   = jsonencode({ Version = "2012-10-17", Statement = local.multi_register_statements[each.key] })
}

resource "aws_iam_role_policy" "multi_control" {
  count  = local.multi_services ? 1 : 0
  name   = "rtdb-control-routes"
  role   = aws_iam_role.multi_control[0].id
  policy = jsonencode({ Version = "2012-10-17", Statement = local.multi_control_statements })
}
