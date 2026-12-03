# The keeper role, `rtdb.<cell>.keeper`, for the Logkeeper module's keeper tasks (output `multi_logkeeper`).
#
# Keepers hold no keys (IDEAL §0.1): the writer seals every record payload under its segment's data key `K_S` before
# `append`, so keepers store ciphertext only and never see plaintext. The keeper role has no access to the key home
# (no key-bucket object, listing or SSE use) and no KMS. Its one grant is its own hints under `keeper/<cell>/` in the
# registers bucket (multi_registers.tf).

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
    Statement = [
      {
        Sid       = "KeeperRegistersList"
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
