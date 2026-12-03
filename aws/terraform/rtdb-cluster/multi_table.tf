# The cell's P4 table (SPEC P4): one DynamoDB table in one region, on-demand, with the layout
# rust/crates/directory/src/dynamo.rs reads and writes:
#   pk (S), sk (S)       the item key. `member#<pool>#<node>` and `worker#<domain>#<node>` are stored at
#                        pk = `member#<pool>` / `worker#<domain>`, sk = `<node>`; every other key is pk = the whole key,
#                        sk = "-". IAM leading-key conditions (multi_iam.tf) match pk.
#   due (GSI)            sparse: partition `due_shard` (S, `<domain>#<bucket>`), sort `due_at` (N), all attributes.
#   ttl                  member and worker items carry `ttl` in epoch seconds; expiry is cleanup only.
# `record` and `version` (and `epoch` on routes) are non-key attributes.
#
# Created unless `var.multi.table` names an existing table. Point-in-time recovery is on; deletion protection is on
# unless `var.multi.table_deletion_protection` is false (for preview cells).

resource "aws_dynamodb_table" "multi" {
  count                       = local.multi_services && try(local.multi_config.table == null, false) ? 1 : 0
  name                        = "${var.name}-cell"
  billing_mode                = "PAY_PER_REQUEST"
  hash_key                    = "pk"
  range_key                   = "sk"
  deletion_protection_enabled = local.multi_config.table_deletion_protection

  attribute {
    name = "pk"
    type = "S"
  }
  attribute {
    name = "sk"
    type = "S"
  }
  attribute {
    name = "due_shard"
    type = "S"
  }
  attribute {
    name = "due_at"
    type = "N"
  }

  global_secondary_index {
    name            = "due"
    projection_type = "ALL"
    key_schema {
      attribute_name = "due_shard"
      key_type       = "HASH"
    }
    key_schema {
      attribute_name = "due_at"
      key_type       = "RANGE"
    }
  }

  ttl {
    attribute_name = "ttl"
    enabled        = true
  }

  point_in_time_recovery {
    enabled = true
  }

  tags = var.tags
}

locals {
  multi_table_name = !local.multi_services ? null : (
    local.multi_config.table == null ? aws_dynamodb_table.multi[0].name : local.multi_config.table.name
  )
  multi_table_arn = !local.multi_services ? null : (
    local.multi_config.table == null ? aws_dynamodb_table.multi[0].arn : local.multi_config.table.arn
  )
}
