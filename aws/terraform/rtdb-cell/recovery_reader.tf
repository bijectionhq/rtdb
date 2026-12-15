# This Cell's dedicated declared-loss reader (dev/architecture/storage.md, "Recovery history storage"): the role
# `role/rtdb-loss/<cell>` a commissioned partner's designated recovery node assumes to read this Cell's history in the
# recovery region after a declared loss of its serving region. Its own grants are every history object, the history
# listing and Decrypt through S3 for that bucket; each session the partner opens (rtdb-deploy `DeclaredLossSource`)
# narrows them with a session policy to one manifest prefix and the admitted reader expiry. Only the commissioned
# partners' designated node roles may assume it, each from its own account, carrying its pool tag and a
# `rtdb-loss-<operation>` session name. With no partner there is no role.
#
# Nothing static binds a specific operation: the admitted loss's prefix and reader expiry live only in each session
# policy, which the partner derives from the admission it reads in the witness, so no Terraform input follows an
# operation and the history bucket only denies the reader every operation but reading and listing.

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
        ArnEquals    = { "aws:PrincipalArn" = local.recovery_partner_designated_nodes[index] }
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
  # The reader never writes or administers the history bucket.
  history_reader_policy = [
    for role in local.history_reader_roles : {
      Sid       = "DenyDeclaredLossOtherAccess"
      Effect    = "Deny"
      Principal = "*"
      NotAction = ["s3:GetObject", "s3:ListBucket"]
      Resource  = [aws_s3_bucket.recovery_history.arn, "${aws_s3_bucket.recovery_history.arn}/*"]
      Condition = { ArnEquals = { "aws:PrincipalArn" = role } }
    }
  ]
  replica_key_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = concat([local.key_admin], local.member_key_use, local.recovery_partner_key_use)
  })
}
