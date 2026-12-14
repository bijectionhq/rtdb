variable "cell" {
  description = "The cell this pool belongs to: the `pool_contract` output of the cell's `rtdb-cell` root, passed unchanged."
  type = object({
    name                      = string
    cell                      = string
    region                    = string
    home_account              = string
    cell_account_pools_enabled = bool
    home_zones                = map(string)
    vpc_id                    = string
    cluster_arn               = string
    cluster_name              = string
    subnet_ids                = list(string)
    security_groups           = object({ node = string, worker = string, follower = string })
    execution_roles           = object({ node = string, worker = string, follower = string })
    member_transit            = optional(object({ gateways = map(object({ gateway_id = string })) }))
    registers_arn             = string
    node_roles                = string
    domain                    = string
    node_pools                = map(string)
    key_homes                 = list(string)
    deployment                = string
    trust                     = string
    launcher                  = string
    domain_storage            = string
    node_configuration_secret = optional(string)
    grants                    = object({ node = string, worker = string, follower = string, node_disposal = string })
    client_hostname           = string
  })
  validation {
    condition = alltrue([for pool, domain in var.cell.node_pools :
      can(regex("^[a-z0-9-]{1,63}$", pool)) && !contains(["control", "ingress", "keepers"], pool) &&
      can(regex("^[a-z0-9-]{1,63}$", domain))
    ])
    error_message = "The cell's node_pools must contain valid data-pool and storage-domain names."
  }
}

variable "cell_account_cluster_arn" {
  description = "The Control-provisioned ECS cluster in the member account and cell region. Omit for a home-account pool."
  type        = string
  default     = null
}

variable "cell_account_network" {
  description = "The retained member network, passed from rtdb-pool/modules/member-network alongside the member ECS cluster."
  type = object({
    account                       = string
    region                        = string
    gateway                       = string
    vpc_id                        = string
    transit_gateway_attachment_id = string
    private_subnet_ids            = map(string)
    security_groups               = object({ node = string, worker = string, follower = string })
  })
  default = null

  validation {
    condition     = (var.cell_account_network == null) == (var.cell_account_cluster_arn == null)
    error_message = "Supply the member network and member ECS cluster together."
  }
  validation {
    condition = var.cell_account_network == null ? true : try(
      var.cell.cell_account_pools_enabled && contains(keys(var.cell.member_transit.gateways), var.cell_account_network.gateway) &&
      can(regex("^[0-9]{12}$", var.cell_account_network.account)) &&
      var.cell_account_network.account != var.cell.home_account &&
      var.cell_account_network.region == var.cell.region &&
      var.cell_account_network.vpc_id != var.cell.vpc_id &&
      can(regex("^vpc-[0-9a-f]+$", var.cell_account_network.vpc_id)) &&
      can(regex("^tgw-attach-[0-9a-f]+$", var.cell_account_network.transit_gateway_attachment_id)) &&
      length(distinct(values(var.cell_account_network.private_subnet_ids))) >= 2 &&
      length(distinct(values(var.cell_account_network.private_subnet_ids))) == length(var.cell_account_network.private_subnet_ids) &&
      alltrue([for zone, subnet in var.cell_account_network.private_subnet_ids :
        contains(keys(var.cell.home_zones), zone) && can(regex("^subnet-[0-9a-f]+$", subnet))
      ]) &&
      length(distinct(values(var.cell_account_network.security_groups))) == 3 &&
      alltrue([for id in values(var.cell_account_network.security_groups) :
        can(regex("^sg-[0-9a-f]+$", id)) && !contains(values(var.cell.security_groups), id)
      ]), false
    )
    error_message = "Use a member VPC in the cell region and gateway, distinct role groups, and private subnets keyed by at least two physical home AZ IDs."
  }
}

variable "cell_account_node_configuration_secret" {
  description = "The member account's node engine secret, required there when home uses a node engine secret."
  type        = string
  default     = null
}

variable "cell_account_secrets_kms_key_arns" {
  description = "The member account's KMS keys needed by ECS to read the pool's node engine secret."
  type        = set(string)
  default     = []
}

variable "pool" {
  description = <<-EOT
    The pool's name. Its task roles are `rtdb.<cell>.<pool>.node`, `.worker` and `.follower`, which the issuance
    function maps to the certificate's `{cell, pool}`; its nodes present `<pool>.<client hostname>` to clients. No pool
    may be named `control`, `ingress`, or `keepers`.
  EOT
  type        = string
  validation {
    condition     = can(regex("^[a-z0-9-]{1,63}$", var.pool)) && !contains(["control", "ingress", "keepers"], var.pool)
    error_message = "Name the pool with lowercase letters, digits or hyphens. The names control, ingress, and keepers are reserved."
  }
  validation {
    condition     = length("rtdb.${var.cell.cell}.${var.pool}.follower") <= 64
    error_message = "Shorten the pool name so that rtdb.<cell>.<pool>.follower fits an IAM role name (64 characters)."
  }
  validation {
    condition     = lookup(var.cell.node_pools, var.pool, null) == var.cell.domain
    error_message = "Provision PoolDomain for this pool in the cell's storage domain and refresh the cell's node_pools."
  }
}

variable "image" {
  description = "Immutable Linux ARM64 `rtdb` image reference, built with the `cloudwatch` feature, that the pool's nodes, workers and followers run. The release manifest names it."
  type        = string
  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.image))
    error_message = "Pin the RTDB image by its SHA-256 digest."
  }
}

variable "class" {
  description = <<-EOT
    The pool's class, a key of `pool-classes.json`: `cell` or `installation`. Its entry, which the release manifest
    publishes as `pool_classes`, gives every limit and sizing this root is not given, so the first pool of a class
    is sized from RTDB's published defaults; its read followers' floor, ceiling, target and task size are its alone.
  EOT
  type        = string
  validation {
    condition     = contains(keys(jsondecode(file("${path.module}/pool-classes.json")).classes), var.class)
    error_message = "Name a pool class of pool-classes.json."
  }
}

variable "limits" {
  description = <<-EOT
    The pool's limits: a node's `quotaBytes`, `maxRecordBytes` and `maxHoldings` (`max_open_per_node`, the most
    databases a node holds awake). Each one not given is the class's.
  EOT
  type = object({
    quota_bytes       = optional(number)
    max_record_bytes  = optional(number)
    max_open_per_node = optional(number)
  })
  default  = {}
  nullable = false
  validation {
    condition     = alltrue([for limit in values(var.limits) : limit == null || (limit >= 1 && floor(limit) == limit)])
    error_message = "Give whole positive pool limits."
  }
}

variable "pgwire" {
  description = <<-EOT
    Whether the pool's nodes serve pgwire beside Flight SQL: `served`, or `off` for a pool its clients reach only by
    typed gRPC. Off, a node runs no pgwire server, binds no pgwire listener and refuses ALPN `postgresql`.
  EOT
  type        = string
  default     = "served"
  validation {
    condition     = contains(["served", "off"], var.pgwire)
    error_message = "Give pgwire as served or off."
  }
}

variable "node_disk_cache_max_size_bytes" {
  description = "The node disk cache budget in bytes. Use the same diskCache.maxSizeBytes in an engine configuration secret."
  type        = number
  default     = 8589934592
  nullable    = false

  validation {
    condition = (
      var.node_disk_cache_max_size_bytes > 0 &&
      floor(var.node_disk_cache_max_size_bytes) == var.node_disk_cache_max_size_bytes &&
      var.node_disk_cache_max_size_bytes <= 95 * 1024 * 1024 * 1024
    )
    error_message = "Use a whole positive node disk cache budget of at most 95 GiB so the task has room for scratch I/O and its image."
  }
}

variable "node" {
  description = "The node service's CPU target tracking range and task size; each one not given is the class's."
  type = object({
    min    = optional(number)
    max    = optional(number)
    cpu    = optional(number)
    memory = optional(number)
  })
  default  = {}
  nullable = false
}

variable "worker" {
  description = "The worker service's CPU target tracking range and task size; each one not given is the class's."
  type = object({
    min    = optional(number)
    max    = optional(number)
    cpu    = optional(number)
    memory = optional(number)
  })
  default  = {}
  nullable = false
}

variable "tags" {
  type    = map(string)
  default = {}
}
