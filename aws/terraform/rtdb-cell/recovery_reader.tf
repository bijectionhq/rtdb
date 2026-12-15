# This Cell's dedicated declared-loss reader (dev/architecture/storage.md, "Recovery history storage"): the role
# `role/rtdb-loss/<cell>` a commissioned partner's designated recovery node assumes to read this Cell's history in the
# recovery region after a declared loss of its serving region. Its own grants are every history object, the history
# listing and Decrypt through S3 for that bucket; each session the partner opens (rtdb-deploy `DeclaredLossSource`)
# narrows them with a session policy to one manifest prefix and the admitted reader expiry. Only the commissioned
# partners' designated node roles may assume it, each from its own account, carrying its pool tag and a
# `rtdb-loss-<operation>` session name. With no partner there is no role.
#
# An admitted operation may also pin the bucket to its covered prefix and expiry (`declared_loss_reader`).

variable "declared_loss_reader" {
  description = "The exact object prefix and expiry of an admitted regional loss operation, which the history bucket enforces on the declared-loss reader beside its session policy. Control supplies this binding from the recovery certificate and retires it when the operation ends. Requires recovery_partners."
  type = object({
    covered_prefix = string
    expires_at     = string
  })
  default = null

  validation {
    condition = var.declared_loss_reader == null ? true : (
      length(var.recovery_partners) > 0 &&
      can(regex("^([A-Za-z0-9_~-]+/){2,}[A-Za-z0-9_~-]+/$", var.declared_loss_reader.covered_prefix)) &&
      can(formatdate("YYYY", var.declared_loss_reader.expires_at))
    )
    error_message = "Commission a recovery partner, and supply a literal object prefix ending in a slash and an RFC3339 expiry."
  }
}

resource "aws_iam_role" "declared_loss_reader" {
  count                = length(var.recovery_partners) == 0 ? 0 : 1
  name                 = var.cell
  path                 = "/rtdb-loss/"
  max_session_duration = 3600
  tags                 = var.tags
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [for index, partner in var.recovery_partners : {
      Sid       = "PartnerDesignatedNode${index}"
      Effect    = "Allow"
      Principal = { AWS = "arn:${local.partition}:iam::${partner.account}:root" }
      Action    = ["sts:AssumeRole"]
      Condition = {
        ArnEquals    = { "aws:PrincipalArn" = "arn:${local.partition}:iam::${partner.account}:role/rtdb.${partner.cell}.${partner.pool}.node" }
        StringEquals = { "aws:PrincipalAccount" = partner.account, "aws:PrincipalTag/rtdb_pool" = partner.pool }
        StringLike   = { "sts:RoleSessionName" = "rtdb-loss-*" }
      }
    }]
  })
}

resource "aws_iam_role_policy" "declared_loss_reader" {
  count = length(aws_iam_role.declared_loss_reader)
  name  = "rtdb-declared-loss-reader"
  role  = aws_iam_role.declared_loss_reader[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReadDeclaredLossHistory"
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = "${aws_s3_bucket.recovery_history.arn}/*"
      },
      {
        Sid      = "ListDeclaredLossHistory"
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = aws_s3_bucket.recovery_history.arn
      },
      {
        Sid      = "DecryptDeclaredLossHistory"
        Effect   = "Allow"
        Action   = ["kms:Decrypt"]
        Resource = aws_kms_replica_key.domain.arn
        Condition = { StringEquals = {
          "kms:ViaService"                   = "s3.${data.aws_region.replica.region}.${data.aws_partition.current.dns_suffix}"
          "kms:EncryptionContext:aws:s3:arn" = aws_s3_bucket.recovery_history.arn
        } }
      },
    ]
  })
}

locals {
  # The reader's ARN, as the history bucket's conditions name it; its statements' principals name the role itself.
  history_reader_roles = [for role in aws_iam_role.declared_loss_reader : "arn:${local.partition}:iam::${local.account}:role/rtdb-loss/${var.cell}"]
  history_readers = [
    for reader in var.declared_loss_reader[*] : merge(reader, { role_arn = aws_iam_role.declared_loss_reader[0].arn })
  ]
  # The reader never writes or administers the history bucket, whether or not an operation is admitted.
  history_reader_policy = concat([
    for role in local.history_reader_roles : {
      Sid       = "DenyDeclaredLossOtherAccess"
      Effect    = "Deny"
      Principal = "*"
      NotAction = ["s3:GetObject", "s3:ListBucket"]
      Resource  = [aws_s3_bucket.recovery_history.arn, "${aws_s3_bucket.recovery_history.arn}/*"]
      Condition = { ArnEquals = { "aws:PrincipalArn" = role } }
    }
    ], flatten([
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
          ArnEquals     = { "aws:PrincipalArn" = local.history_reader_roles[0] }
          StringNotLike = { "s3:prefix" = "${reader.covered_prefix}*" }
        }
      },
      {
        Sid         = "DenyDeclaredLossReadOutsideCover"
        Effect      = "Deny"
        Principal   = "*"
        Action      = ["s3:GetObject"]
        NotResource = ["${aws_s3_bucket.recovery_history.arn}/${reader.covered_prefix}*"]
        Condition   = { ArnEquals = { "aws:PrincipalArn" = local.history_reader_roles[0] } }
      },
      {
        Sid       = "DenyExpiredDeclaredLossRead"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:GetObject", "s3:ListBucket"]
        Resource  = [aws_s3_bucket.recovery_history.arn, "${aws_s3_bucket.recovery_history.arn}/*"]
        Condition = {
          ArnEquals             = { "aws:PrincipalArn" = local.history_reader_roles[0] }
          DateGreaterThanEquals = { "aws:CurrentTime" = reader.expires_at }
        }
      },
    ]
  ]))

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
