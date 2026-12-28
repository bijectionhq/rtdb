# The Cell's recovery witness (dev/architecture/storage.md, "Recovery witness"): one DynamoDB global table in
# multi-Region strong consistency (MRSC) with a replica in the serving region, a replica in the recovery region and an
# AWS-managed witness in a third region. A strongly consistent GetItem is a quorum-confirmed fresh read and a
# conditional PutItem is a linearizable compare-and-set; both keep working in the two regions that survive a region
# loss. MRSC supports no TTL, no local secondary index and no transactions, so the table has none and the witness
# writes one item per register. The table holds coordinates, digests and fences, never key material, so it uses the
# AWS owned key every MRSC replica must share. Nodes are the only writers, with GetItem and PutItem only;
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
  witness_tables = [
    aws_dynamodb_table.recovery_witness.arn,
    "arn:${local.partition}:dynamodb:${var.recovery_region}:${local.account}:table/${local.witness_table}",
  ]
  # rtdb iam-policy cell witness renders the grants and the witness key codec together.
  witness_document = "${path.module}/witness-policy.generated.json.tftpl"
  witness_facts = {
    cell              = var.cell
    serving           = local.witness_tables[0]
    replica           = local.witness_tables[1]
    home_role         = local.home_history_role
    local_roles       = compact([local.home_history_role, local.member_history_role])
    member_conditions = try(local.member_conditions.node, null)
    partner_controls  = local.recovery_partner_controls
    partner_nodes     = local.recovery_partner_designated_nodes
  }
  witness_grants = jsondecode(templatefile(local.witness_document, local.witness_facts))
  witness_access = one(local.witness_grants.node)
  witness_policy = [for index, statements in [local.witness_grants.serving, local.witness_grants.replica] : jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      statements,
      [for member in [local.witness_grants.members[index]] : member if member.Condition != null],
      [for statement in local.recovery_partner_witness : statement if index == 1],
    )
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
