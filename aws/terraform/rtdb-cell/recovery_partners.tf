# The commissioned partner Cells that may recover this Cell after the loss of its serving region
# (dev/architecture/storage.md, "Recovery witness"). A partner runs in this Cell's recovery region and reads, with that
# region alone, what the replacement needs from the lost source:
# - the lineage keys and bucket generations in this Cell's recovery-region key bucket (`keys/<domain>/lineage/*` and
#   the recovery buckets' `keys/<domain>/recovery/*`), GetObject only, and that bucket's versioning, which keyhome asks
#   before it opens;
# - the domain key's recovery-region replica, Decrypt only: the key envelopes carrying this Cell's domain in their
#   encryption context, and that key bucket's SSE-KMS objects through S3 in the recovery region;
# - the recovery witness's recovery-region replica, GetItem only, where the writer tenure evidence, fences and
#   publications live; and for the partner's Control alone, PutItem of exactly this Cell's record, where its loss
#   admission and the lost writer's fence commit. `dynamodb:LeadingKeys` names that one partition key, so every other
#   item stays unwritable to the partner, and the record's versioned compare-and-set admits only a put over the version
#   the partner read; and for the partner's designated node alone, PutItem of this Cell's restore exposures
#   (`exposure/<hex of this Cell>/...`), where it registers the replacement each restored database is exposed to.
# Only the partner's designated node reads keys and decrypts. Its Control and its designated node read the witness.
# Each grant names the partner Cell's own roles in its own account, never a wildcard account or
# Cell, so only a commissioned relationship opens anything; with no partner nothing is granted. The partner's own
# roles still need identity grants on these resources in the partner account.

variable "recovery_partners" {
  description = <<-EOT
    The commissioned partner Cells of this Cell: each partner Cell's name, account and designated recovery pool. Its
    designated node role `rtdb.<cell>.<pool>.node` alone may assume this Cell's declared-loss reader
    (recovery_reader.tf). Its Control role
    `rtdb.<cell>.control` and that node role read this Cell's witness replica. The node role alone gains read-only
    access to this Cell's recovery-region key bucket and domain-key replica, its Control alone the
    conditional put of this Cell's witness record, which admits a declared loss and fences the lost writer, and its
    designated node alone the conditional puts of this Cell's restore exposures. Empty grants nothing.
  EOT
  type = list(object({
    cell    = string
    account = string
    pool    = string
  }))
  default = []

  validation {
    condition = alltrue([
      for partner in var.recovery_partners :
      can(regex("^[a-z0-9-]{1,63}$", partner.cell)) && can(regex("^[0-9]{12}$", partner.account)) && partner.cell != var.cell &&
      can(regex("^[a-z0-9-]{1,63}$", partner.pool)) && !contains(["control", "ingress", "keepers"], partner.pool)
    ]) && length(toset([for partner in var.recovery_partners : partner.cell])) == length(var.recovery_partners)
    error_message = "Name each partner by a distinct Cell other than this one, its 12-digit account and its designated recovery data pool."
  }
}

locals {
  recovery_partner_controls = [
    for partner in var.recovery_partners : "arn:${local.partition}:iam::${partner.account}:role/rtdb.${partner.cell}.control"
  ]
  recovery_partner_designated_nodes = [
    for partner in var.recovery_partners : "arn:${local.partition}:iam::${partner.account}:role/rtdb.${partner.cell}.${partner.pool}.node"
  ]
  recovery_partner_roles = flatten([
    for partner in var.recovery_partners : [
      "arn:${local.partition}:iam::${partner.account}:role/rtdb.${partner.cell}.control",
      "arn:${local.partition}:iam::${partner.account}:role/rtdb.${partner.cell}.*.node",
    ]
  ])
  recovery_partner_key_objects = [
    "${local.key_bucket_arns.replica}/keys/${local.domain}/lineage/*",
    "${local.key_bucket_arns.replica}/keys/${local.domain}/recovery/*",
  ]

  # The recovery-region key bucket: lineage keys and bucket generations, read only.
  recovery_partner_key_read = [for statement in [
    {
      Sid       = "RecoveryPartnersReadSourceKeys"
      Effect    = "Allow"
      Principal = "*"
      Action    = ["s3:GetObject", "s3:GetBucketVersioning"]
      Resource  = concat(local.recovery_partner_key_objects, [local.key_bucket_arns.replica])
      Condition = { ArnLike = { "aws:PrincipalArn" = local.recovery_partner_designated_nodes } }
    },
    {
      Sid         = "DenyRecoveryPartnersOutsideSourceKeys"
      Effect      = "Deny"
      Principal   = "*"
      Action      = ["s3:GetObject"]
      NotResource = local.recovery_partner_key_objects
      Condition   = { ArnLike = { "aws:PrincipalArn" = local.recovery_partner_roles } }
    },
    {
      Sid       = "DenyRecoveryPartnersOtherKeyAccess"
      Effect    = "Deny"
      Principal = "*"
      NotAction = ["s3:GetObject", "s3:GetBucketVersioning"]
      Resource  = [local.key_bucket_arns.replica, "${local.key_bucket_arns.replica}/*"]
      Condition = { ArnLike = { "aws:PrincipalArn" = local.recovery_partner_roles } }
    },
  ] : statement if length(var.recovery_partners) > 0]

  # The domain key's recovery-region replica: Decrypt only, of this domain's envelopes and of the key bucket's objects.
  recovery_partner_key_use = [for statement in [
    {
      Sid       = "RecoveryPartnersDecryptSourceEnvelopes"
      Effect    = "Allow"
      Principal = "*"
      Action    = ["kms:Decrypt"]
      Resource  = "*"
      Condition = {
        ArnLike      = { "aws:PrincipalArn" = local.recovery_partner_designated_nodes }
        StringEquals = { "kms:EncryptionContext:domain" = local.domain }
      }
    },
    {
      Sid       = "RecoveryPartnersDecryptSourceKeyHome"
      Effect    = "Allow"
      Principal = "*"
      Action    = ["kms:Decrypt"]
      Resource  = "*"
      Condition = {
        ArnLike      = { "aws:PrincipalArn" = local.recovery_partner_designated_nodes }
        StringEquals = { "kms:EncryptionContext:scope" = local.domain }
      }
    },
    {
      Sid       = "RecoveryPartnersDecryptSourceKeyBucket"
      Effect    = "Allow"
      Principal = "*"
      Action    = ["kms:Decrypt"]
      Resource  = "*"
      Condition = {
        ArnLike      = { "aws:PrincipalArn" = local.recovery_partner_designated_nodes }
        StringEquals = {
          "kms:ViaService"                   = "s3.${data.aws_region.replica.region}.${data.aws_partition.current.dns_suffix}"
          "kms:EncryptionContext:aws:s3:arn" = aws_s3_bucket.replica_keys.arn
        }
      }
    },
    {
      Sid       = "DenyRecoveryPartnersOtherKeyUse"
      Effect    = "Deny"
      Principal = "*"
      NotAction = ["kms:Decrypt"]
      Resource  = "*"
      Condition = { ArnLike = { "aws:PrincipalArn" = local.recovery_partner_roles } }
    },
  ] : statement if length(var.recovery_partners) > 0]

  # The recovery witness's recovery-region replica: a partner Control's conditional puts of this Cell's record alone.
  recovery_partner_fence_write = [for statement in [
    {
      Sid       = "WitnessLossFenceForRecoveryPartnerControls"
      Effect    = "Allow"
      Principal = "*"
      Action    = ["dynamodb:PutItem"]
      Resource  = local.witness_tables[1]
      Condition = {
        ArnLike                     = { "aws:PrincipalArn" = local.recovery_partner_controls }
        "ForAllValues:StringEquals" = { "dynamodb:LeadingKeys" = [local.witness_cell_key] }
      }
    },
    {
      Sid       = "DenyRecoveryPartnerControlsOtherWitnessItems"
      Effect    = "Deny"
      Principal = "*"
      Action    = ["dynamodb:PutItem"]
      Resource  = local.witness_tables[1]
      Condition = {
        ArnLike                       = { "aws:PrincipalArn" = local.recovery_partner_controls }
        "ForAnyValue:StringNotEquals" = { "dynamodb:LeadingKeys" = [local.witness_cell_key] }
      }
    },
  ] : statement if length(var.recovery_partners) > 0]

  # The recovery witness's recovery-region replica: a partner designated node's conditional puts of this Cell's restore
  # exposures alone. Every key it names must lie under this Cell's exposure prefix.
  recovery_partner_exposure_write = [for statement in [
    {
      Sid       = "WitnessExposuresForRecoveryPartnerNodes"
      Effect    = "Allow"
      Principal = "*"
      Action    = ["dynamodb:PutItem"]
      Resource  = local.witness_tables[1]
      Condition = {
        ArnLike                   = { "aws:PrincipalArn" = local.recovery_partner_designated_nodes }
        "ForAllValues:StringLike" = { "dynamodb:LeadingKeys" = [local.witness_exposure_keys] }
      }
    },
    {
      Sid       = "DenyRecoveryPartnerNodesOtherWitnessItems"
      Effect    = "Deny"
      Principal = "*"
      Action    = ["dynamodb:PutItem"]
      Resource  = local.witness_tables[1]
      Condition = {
        ArnLike                     = { "aws:PrincipalArn" = local.recovery_partner_designated_nodes }
        "ForAnyValue:StringNotLike" = { "dynamodb:LeadingKeys" = [local.witness_exposure_keys] }
      }
    },
  ] : statement if length(var.recovery_partners) > 0]

  # The recovery witness's recovery-region replica: strongly consistent reads only.
  recovery_partner_witness_read = [for statement in [
    {
      Sid       = "WitnessReadsForRecoveryPartners"
      Effect    = "Allow"
      Principal = "*"
      Action    = ["dynamodb:GetItem"]
      Resource  = local.witness_tables[1]
      Condition = { ArnLike = { "aws:PrincipalArn" = concat(local.recovery_partner_controls, local.recovery_partner_designated_nodes) } }
    },
  ] : statement if length(var.recovery_partners) > 0]
}
