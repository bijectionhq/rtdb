# One member account of an RTDB cell, internal to rtdb-cell: the account's network, its ECS cluster and its pools, all
# under the account's own provider. The cell instantiates it once per provider slot (rtdb-cell pools.tf).

terraform {
  required_version = ">= 1.9.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.0, < 7.0"
    }
  }
}

# The cell has typed and checked these values, and rtdb-pool and its member-network type them again.
variable "cell" {
  description = "The cell's pool contract."
  type        = any
}

variable "account" {
  description = "The member account's id, which the provider must use."
  type        = string
}

variable "network" {
  description = "The member VPC, as the cell's `member_accounts` states it."
  type        = any
}

variable "node_configuration_secret" {
  type    = string
  default = null
}

variable "secrets_kms_key_arns" {
  type    = set(string)
  default = []
}

variable "image" {
  description = "The image of each pool that names none."
  type        = string
}

variable "pool_classes" {
  type = any
}

variable "pools" {
  description = "The account's pools by their short name."
  type        = any
}

variable "tags" {
  type    = map(string)
  default = {}
}

data "aws_caller_identity" "member" {}

module "network" {
  source = "../../../rtdb-pool/modules/member-network"

  cell    = var.cell
  network = var.network
  tags    = var.tags
}

resource "aws_ecs_cluster" "member" {
  name = var.cell.name
  tags = var.tags

  lifecycle {
    precondition {
      condition     = data.aws_caller_identity.member.account_id == var.account
      error_message = "The provider of this slot must use the member account that member_accounts names for it."
    }
  }
}

module "pool" {
  source   = "../../../rtdb-pool"
  for_each = var.pools

  cell                                   = var.cell
  cell_account_cluster_arn               = aws_ecs_cluster.member.arn
  cell_account_network                   = module.network.network
  cell_account_node_configuration_secret = var.node_configuration_secret
  cell_account_secrets_kms_key_arns      = var.secrets_kms_key_arns

  pool                           = "m-${var.account}-${each.key}"
  image                          = coalesce(each.value.image, var.image)
  pool_classes                   = var.pool_classes
  class                          = each.value.class
  limits                         = each.value.limits
  node                           = each.value.node
  worker                         = each.value.worker
  pgwire                         = each.value.pgwire
  node_disk_cache_max_size_bytes = each.value.node_disk_cache_max_size_bytes
  tags                           = var.tags
}
