# The Cell's recovery witness (dev/architecture/storage.md, "Recovery witness"): one DynamoDB global table in
# multi-Region strong consistency (MRSC) with a replica in the serving region, a replica in the recovery region and an
# AWS-managed witness in a third region. A strongly consistent GetItem is a quorum-confirmed fresh read and a
# conditional PutItem is a linearizable compare-and-set; both keep working in the two regions that survive a region
# loss. MRSC supports no TTL, no local secondary index and no transactions, so the table has none and the witness
# writes one item per register. The table holds coordinates, digests and fences, never key material, so it uses the
# AWS owned key every MRSC replica must share. Nodes and Control are the only writers, with GetItem and PutItem only;
# commissioned recovery partners (recovery_partners.tf) read the recovery-region replica with GetItem only; a partner's
# Control alone also puts that replica's one Cell record, where it admits the declared loss and fences the lost writer,
# and a partner's designated node alone puts that replica's restore exposures of this Cell.

variable "witness_region" {
  description = <<-EOT
    The third region of the Cell's recovery witness, distinct from the serving and recovery regions. DynamoDB holds an
    MRSC witness there, which stores the replicated log but serves no reads or writes, so a region loss always leaves a
    quorum of two. All three regions must support MRSC.
  EOT
  type        = string
  validation {
    condition     = can(regex("^[a-z]{2}(-[a-z]+)+-[0-9]+$", var.witness_region))
    error_message = "Name the witness region as an AWS region code, such as eu-central-1."
  }
}

variable "witness_clock_error_bound_ms" {
  description = "The bound on a process clock's error that witness time adds to every local reading after a strongly consistent read."
  type        = number
  default     = 10
  validation {
    condition     = var.witness_clock_error_bound_ms > 0 && floor(var.witness_clock_error_bound_ms) == var.witness_clock_error_bound_ms
    error_message = "The clock error bound is a positive whole number of milliseconds."
  }
}

locals {
  mrsc_regions = toset([
    "us-east-1", "us-east-2", "us-west-2", "ca-central-1", "eu-west-1", "eu-west-2", "eu-west-3", "eu-central-1",
    "eu-north-1", "eu-south-2", "ap-northeast-1", "ap-northeast-2", "ap-northeast-3", "ap-south-1", "ap-southeast-1",
  ])
  witness_table = "${var.name}-recovery-witness"
  # A Cell record's partition key (rtdb-keys `WitnessKey::cell`): `cell/` and the Cell name's bytes in lower-case hex.
  # Cell names are `[a-z0-9-]`, so this table encodes every one.
  witness_name_hex = { "a" = "61", "b" = "62", "c" = "63", "d" = "64", "e" = "65", "f" = "66", "g" = "67", "h" = "68", "i" = "69", "j" = "6a", "k" = "6b", "l" = "6c", "m" = "6d", "n" = "6e", "o" = "6f", "p" = "70", "q" = "71", "r" = "72", "s" = "73", "t" = "74", "u" = "75", "v" = "76", "w" = "77", "x" = "78", "y" = "79", "z" = "7a", "0" = "30", "1" = "31", "2" = "32", "3" = "33", "4" = "34", "5" = "35", "6" = "36", "7" = "37", "8" = "38", "9" = "39", "-" = "2d" }
  witness_cell_hex = join("", [for c in split("", var.cell) : local.witness_name_hex[c]])
  witness_cell_key = "cell/${local.witness_cell_hex}"
  # This Cell's restore exposures (rtdb-keys `WitnessKey::exposure`): `exposure/`, the Cell name's hex, then the loss
  # operation and source database in hex. The trailing `/` keeps one Cell's prefix from matching a longer Cell name.
  witness_exposure_keys = "exposure/${local.witness_cell_hex}/*"
  witness_tables = [
    aws_dynamodb_table.recovery_witness.arn,
    "arn:${local.partition}:dynamodb:${var.recovery_region}:${local.account}:table/${local.witness_table}",
  ]
  witness_home_principals = [local.home_history_role, aws_iam_role.control.arn]
  witness_principals      = concat(local.witness_home_principals, compact([local.member_history_role]))
  # The witness's only data-plane operations: strongly consistent single-item reads and conditional single-item puts.
  witness_access = {
    Sid      = "RecoveryWitnessRegisters"
    Effect   = "Allow"
    Action   = ["dynamodb:GetItem", "dynamodb:PutItem"]
    Resource = local.witness_tables
  }
  # Recovery partners read only the replica in the recovery region, where they run; there their Controls alone also put
  # this Cell's record and their designated nodes alone this Cell's restore exposures (recovery_partners.tf).
  witness_readers = [local.witness_principals, concat(local.witness_principals, local.recovery_partner_roles)]
  witness_writers = [local.witness_principals, concat(local.witness_principals, local.recovery_partner_controls, local.recovery_partner_designated_nodes)]
  witness_policy = [for index, table in local.witness_tables : jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      {
        Sid       = "WitnessRegistersForCellRoles"
        Effect    = "Allow"
        Principal = "*"
        Action    = ["dynamodb:GetItem", "dynamodb:PutItem"]
        Resource  = table
        Condition = { ArnLike = { "aws:PrincipalArn" = local.witness_home_principals } }
      },
      ], [
      # Member node roles must also meet the organization, OU, account and pool-tag predicates.
      for conditions in [try(local.member_conditions.node, null)] : {
        Sid       = "WitnessRegistersForMemberNodes"
        Effect    = "Allow"
        Principal = "*"
        Action    = ["dynamodb:GetItem", "dynamodb:PutItem"]
        Resource  = table
        Condition = conditions
      } if conditions != null
      ],
      [for statement in local.recovery_partner_witness_read : statement if index == 1],
      [for statement in local.recovery_partner_fence_write : statement if index == 1],
      [for statement in local.recovery_partner_exposure_write : statement if index == 1],
      [
      {
        Sid       = "DenyWitnessWritesOutsideCellRoles"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["dynamodb:PutItem"]
        Resource  = table
        Condition = { ArnNotLike = { "aws:PrincipalArn" = local.witness_writers[index] } }
      },
      {
        Sid       = "DenyWitnessReadsOutsideCellRolesAndPartners"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["dynamodb:GetItem"]
        Resource  = table
        Condition = { ArnNotLike = { "aws:PrincipalArn" = local.witness_readers[index] } }
      },
      {
        Sid       = "DenyWitnessOtherDataOperations"
        Effect    = "Deny"
        Principal = "*"
        Action = [
          "dynamodb:BatchGetItem", "dynamodb:BatchWriteItem", "dynamodb:DeleteItem", "dynamodb:UpdateItem",
          "dynamodb:Query", "dynamodb:Scan", "dynamodb:TransactGetItems", "dynamodb:TransactWriteItems",
          "dynamodb:PartiQLDelete", "dynamodb:PartiQLInsert", "dynamodb:PartiQLSelect", "dynamodb:PartiQLUpdate",
          "dynamodb:ImportTable", "dynamodb:RestoreTableToPointInTime", "dynamodb:UpdateTimeToLive",
        ]
        Resource = table
      },
    ])
  })]
}

resource "aws_dynamodb_table" "recovery_witness" {
  name                        = local.witness_table
  billing_mode                = "PAY_PER_REQUEST"
  hash_key                    = "key"
  deletion_protection_enabled = true
  tags                        = var.tags

  attribute {
    name = "key"
    type = "S"
  }

  replica {
    region_name      = var.recovery_region
    consistency_mode = "STRONG"
  }

  global_table_witness {
    region_name = var.witness_region
  }

  lifecycle {
    precondition {
      condition = alltrue([for region in [local.region, var.recovery_region, var.witness_region] : contains(local.mrsc_regions, region)]) && length(toset([local.region, var.recovery_region, var.witness_region])) == 3
      error_message = "The serving, recovery and witness regions must be three distinct regions that support DynamoDB multi-Region strong consistency."
    }
  }
}

resource "aws_dynamodb_resource_policy" "recovery_witness" {
  resource_arn = aws_dynamodb_table.recovery_witness.arn
  policy       = local.witness_policy[0]
}

# Resource policies are not synchronized across replicas, so the recovery-region replica carries its own copy.
resource "aws_dynamodb_resource_policy" "recovery_witness_replica" {
  provider     = aws.replica
  resource_arn = local.witness_tables[1]
  policy       = local.witness_policy[1]
  depends_on   = [aws_dynamodb_table.recovery_witness]
}

resource "aws_iam_role_policy" "control_witness" {
  name   = "rtdb-recovery-witness"
  role   = aws_iam_role.control.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [local.witness_access] })
}
