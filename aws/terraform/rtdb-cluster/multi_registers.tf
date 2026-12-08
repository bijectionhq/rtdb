# Class-based IAM policy for the cell's registers bucket (Pass C §1.9, §3.6, T45, T46, T47; Pass O §3.4).
#
# Every RTDB register family is declared once in Rust via `rtdb_store::register::RegisterFamily`,
# whose constructor is the sole key builder emitting:
#   rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...
#
# Terraform writes no statement of its own: `rtdb-deploy` renders every role statement and the bucket policy from
# the grant classes into `registers-policy.json.tftpl` (`rtdb iam-policy`), and `cargo test -p rtdb-deploy` fails when
# the checked-in template differs from the rendering. Terraform only supplies the deployment's facts.
# Process self-owned keys (`self`) are confined by the `aws:PrincipalTag/rtdb_node` tag variable.
# Logkeeper head registers (`head/<pool>/`) and keeper hints (`hint/<cell>/`) remain Logkeeper-owned.

locals {
  multi_pools                    = local.multi_services ? keys(local.multi_config.pools) : []
  multi_registers_arn            = one(aws_s3_bucket.multi_registers[*].arn)
  multi_cell                     = local.multi_services ? local.multi_config.cell : ""
  multi_node_register_principals = [for key in keys(local.multi_node_units) : aws_iam_role.multi[key].arn]

  multi_registers_policy = "${path.module}/registers-policy.json.tftpl"
  multi_registers_facts = {
    registers       = local.multi_registers_arn == null ? "" : local.multi_registers_arn
    cell            = local.multi_cell
    domain          = local.multi_domain == null ? "" : local.multi_domain
    pools           = local.multi_pools
    node_principals = local.multi_node_register_principals
  }
  # The cell-wide sections: the control role's statements, its break-glass statement and the bucket policy.
  multi_registers_cell_policy = jsondecode(templatefile(local.multi_registers_policy, merge(local.multi_registers_facts, { pool = "" })))

  # One statement list per process unit, rendered for the unit's own pool.
  multi_register_statements = { for key, unit in local.multi_units : key => jsondecode(templatefile(
    local.multi_registers_policy, merge(local.multi_registers_facts, { pool = unit.pool == null ? "" : unit.pool }),
  ))[unit.role] }

  # BREAK-GLASS: allows control to delete a pool's domain binding only when explicitly enabled.
  multi_control_statements = local.multi_services ? concat(
    local.multi_registers_cell_policy.control,
    var.allow_domain_rebind ? local.multi_registers_cell_policy.control_break_glass : [],
  ) : []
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
  count      = local.multi_services ? 1 : 0
  bucket     = aws_s3_bucket.multi_registers[0].id
  policy     = jsonencode({ Version = "2012-10-17", Statement = local.multi_registers_cell_policy.bucket })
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
