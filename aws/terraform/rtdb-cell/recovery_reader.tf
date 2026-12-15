variable "declared_loss_reader" {
  description = "The dedicated reader role and exact object prefix of an admitted regional loss operation. Control supplies this binding from the recovery certificate and retires it when the operation ends."
  type = object({
    role_arn       = string
    covered_prefix = string
    expires_at     = string
  })
  default = null

  validation {
    condition = var.declared_loss_reader == null ? true : (
      can(regex("^arn:[a-z0-9-]+:iam::[0-9]{12}:role/rtdb-loss/[A-Za-z0-9_+=,.@-]+$", var.declared_loss_reader.role_arn)) &&
      can(regex("^([A-Za-z0-9_~-]+/){2,}[A-Za-z0-9_~-]+/$", var.declared_loss_reader.covered_prefix)) &&
      can(formatdate("YYYY", var.declared_loss_reader.expires_at))
    )
    error_message = "Supply a dedicated rtdb-loss role ARN, a literal object prefix ending in a slash, and an RFC3339 expiry."
  }
}

locals {
  history_readers      = var.declared_loss_reader[*]
  history_reader_roles = [for reader in local.history_readers : reader.role_arn]
  history_reader_policy = flatten([
    for reader in local.history_readers : [
      {
        Sid       = "DeclaredLossRead"
        Effect    = "Allow"
        Principal = { AWS = reader.role_arn }
        Action    = ["s3:GetObject"]
        Resource  = ["${aws_s3_bucket.recovery_history.arn}/${reader.covered_prefix}*"]
        Condition = { DateLessThan = { "aws:CurrentTime" = reader.expires_at } }
      },
      {
        Sid       = "DeclaredLossListCover"
        Effect    = "Allow"
        Principal = { AWS = reader.role_arn }
        Action    = ["s3:ListBucket"]
        Resource  = [aws_s3_bucket.recovery_history.arn]
        Condition = {
          StringLike   = { "s3:prefix" = "${reader.covered_prefix}*" }
          DateLessThan = { "aws:CurrentTime" = reader.expires_at }
        }
      },
      {
        Sid       = "DenyDeclaredLossListOutsideCover"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:ListBucket"]
        Resource  = [aws_s3_bucket.recovery_history.arn]
        Condition = {
          ArnEquals     = { "aws:PrincipalArn" = reader.role_arn }
          StringNotLike = { "s3:prefix" = "${reader.covered_prefix}*" }
        }
      },
      {
        Sid         = "DenyDeclaredLossReadOutsideCover"
        Effect      = "Deny"
        Principal   = "*"
        Action      = ["s3:GetObject"]
        NotResource = ["${aws_s3_bucket.recovery_history.arn}/${reader.covered_prefix}*"]
        Condition   = { ArnEquals = { "aws:PrincipalArn" = reader.role_arn } }
      },
      {
        Sid       = "DenyDeclaredLossOtherAccess"
        Effect    = "Deny"
        Principal = "*"
        NotAction = ["s3:GetObject", "s3:ListBucket"]
        Resource  = [aws_s3_bucket.recovery_history.arn, "${aws_s3_bucket.recovery_history.arn}/*"]
        Condition = { ArnEquals = { "aws:PrincipalArn" = reader.role_arn } }
      },
      {
        Sid       = "DenyExpiredDeclaredLossRead"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:GetObject", "s3:ListBucket"]
        Resource  = [aws_s3_bucket.recovery_history.arn, "${aws_s3_bucket.recovery_history.arn}/*"]
        Condition = {
          ArnEquals             = { "aws:PrincipalArn" = reader.role_arn }
          DateGreaterThanEquals = { "aws:CurrentTime" = reader.expires_at }
        }
      },
    ]
  ])

  history_reader_kms = [for reader in local.history_readers : {
    Sid       = "DeclaredLossDecryptThroughHistoryBucket"
    Effect    = "Allow"
    Principal = { AWS = reader.role_arn }
    Action    = ["kms:Decrypt"]
    Resource  = "*"
    Condition = {
      StringEquals = {
        "kms:ViaService"                   = "s3.${data.aws_region.replica.region}.${data.aws_partition.current.dns_suffix}"
        "kms:EncryptionContext:aws:s3:arn" = aws_s3_bucket.recovery_history.arn
      }
      DateLessThan = { "aws:CurrentTime" = reader.expires_at }
    }
  }]
  replica_key_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = concat([local.key_admin], local.member_key_use, local.history_reader_kms, local.recovery_partner_key_use)
  })
}
