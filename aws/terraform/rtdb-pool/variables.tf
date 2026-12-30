variable "cell" {
  description = "The cell this pool belongs to: the contracts of `local.pool_contract` of `rtdb-cell`, passed unchanged."
  type = object({
    identity = object({
      name         = string
      cell         = string
      region       = string
      home_account = string
    })
    network = object({
      cell_account_pools_enabled = bool
      home_zones                 = map(string)
      vpc_id                     = string
      subnet_ids                 = list(string)
      keeper_client_group        = string
      security_groups            = object({ node = string, worker = string, follower = string })
      member_transit             = optional(object({ gateways = map(object({ gateway_id = string })) }))
      client_hostname            = string
    })
    storage = object({
      domain            = string
      registers_arn     = string
      key_buckets       = list(string)
      recovery_pool     = optional(string)
      grants            = object({ node = string, node_keys = string, node_log = string, worker = string, follower = string, node_disposal = string, recovery_node = optional(string, "[]") })
      domain_storage    = string
    })
    process = object({
      cluster_arn               = string
      cluster_name              = string
      execution_roles           = object({ node = string, worker = string, follower = string })
      launcher                  = string
      deployment                = string
      trust                     = string
      configured_access         = string
      node_configuration_secret = optional(string)
      metrics = optional(object({
        region           = string
        remote_write_url = string
        workspace_arn    = string
      }))
    })
  })
}

variable "cell_account_cluster_arn" {
  description = "The ECS cluster that the cell created in the member account and region. Omit for a home-account pool."
  type        = string
  default     = null
}

variable "cell_account_network" {
  description = "The `network` output of rtdb-pool/modules/member-network, passed alongside the member ECS cluster."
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
      var.cell.network.cell_account_pools_enabled && contains(keys(var.cell.network.member_transit.gateways), var.cell_account_network.gateway) &&
      can(regex("^[0-9]{12}$", var.cell_account_network.account)) &&
      var.cell_account_network.account != var.cell.identity.home_account &&
      var.cell_account_network.region == var.cell.identity.region &&
      var.cell_account_network.vpc_id != var.cell.network.vpc_id &&
      can(regex("^vpc-[0-9a-f]+$", var.cell_account_network.vpc_id)) &&
      can(regex("^tgw-attach-[0-9a-f]+$", var.cell_account_network.transit_gateway_attachment_id)) &&
      length(distinct(values(var.cell_account_network.private_subnet_ids))) >= 2 &&
      length(distinct(values(var.cell_account_network.private_subnet_ids))) == length(var.cell_account_network.private_subnet_ids) &&
      alltrue([for zone, subnet in var.cell_account_network.private_subnet_ids :
        contains(keys(var.cell.network.home_zones), zone) && can(regex("^subnet-[0-9a-f]+$", subnet))
      ]) &&
      length(distinct(values(var.cell_account_network.security_groups))) == 3 &&
      alltrue([for id in values(var.cell_account_network.security_groups) :
        can(regex("^sg-[0-9a-f]+$", id)) && !contains(values(var.cell.network.security_groups), id)
      ]), false
    )
    error_message = "Use a member VPC in the cell region and gateway, distinct role groups, and private subnets keyed by at least two physical home AZ IDs."
  }
}

variable "cell_account_node_configuration_secret" {
  description = "The member account's node engine secret, required there when home uses a node engine secret. It states no `diskCache`, `domainStorage`, `authn` or `modules`: the launcher appends each from the pool and cell contracts."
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
    condition     = length("rtdb.${var.cell.identity.cell}.${var.pool}.follower") <= 64
    error_message = "Shorten the pool name so that rtdb.<cell>.<pool>.follower fits an IAM role name (64 characters)."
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

variable "pool_classes" {
  description = <<-EOT
    The deployment's pool classes by name. RTDB gives no meaning to a class's name: it places a database only on a pool of
    the class its Create names. An entry states the limits and node and worker sizing its pools share; each field not
    given is the `default` class's of `pool-classes.json`, which the release manifest publishes as `pool_classes`.
    Pass the same map to every pool of a deployment. An entry states no follower sizing, which is RTDB's alone.
  EOT
  type = map(object({
    limits = optional(object({
      quota_bytes       = optional(number)
      max_record_bytes  = optional(number)
      max_open_per_node = optional(number)
    }), {})
    node = optional(object({
      min                       = optional(number)
      max                       = optional(number)
      cpu                       = optional(number)
      memory                    = optional(number)
      disk_cache_max_size_bytes = optional(number)
    }), {})
    worker = optional(object({
      min    = optional(number)
      max    = optional(number)
      cpu    = optional(number)
      memory = optional(number)
    }), {})
  }))
  default  = { default = {} }
  nullable = false
  validation {
    condition     = alltrue([for name in keys(var.pool_classes) : can(regex("^[a-z][a-z0-9-]{0,63}$", name))])
    error_message = "Name each pool class with 1 to 64 lowercase letters, digits or hyphens, starting with a letter."
  }
  validation {
    condition     = alltrue([for class in values(var.pool_classes) : class != null])
    error_message = "Give each pool class an object; an empty one takes every default."
  }
  validation {
    condition = alltrue(flatten([for class in values(var.pool_classes) : [
      for group in try([class.limits, class.node, class.worker], []) : [
        for value in values(group) : value == null ? true : value >= 1 && floor(value) == value
      ]
    ]]))
    error_message = "Give whole positive limits and sizes in each pool class."
  }
}

variable "class" {
  description = <<-EOT
    The pool's class, a key of `pool_classes`. A pool keeps its class for life. The class gives every limit and node and
    worker size this pool does not state.
  EOT
  type        = string
  nullable    = false
  validation {
    condition     = contains(keys(var.pool_classes), var.class)
    error_message = "Name a pool class of pool_classes."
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
    typed gRPC. Off, a node runs no pgwire service and its client front refuses ALPN `postgresql`.
  EOT
  type        = string
  default     = "served"
  validation {
    condition     = contains(["served", "off"], var.pgwire)
    error_message = "Give pgwire as served or off."
  }
}

variable "node" {
  description = "The node service's CPU target tracking range and task size, and the budget of a node's disk cache in bytes; each one not given is the class's."
  type = object({
    min                       = optional(number)
    max                       = optional(number)
    cpu                       = optional(number)
    memory                    = optional(number)
    disk_cache_max_size_bytes = optional(number)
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

variable "nvme" {
  description = "The home cell's dedicated instance-store capacity provider and per-host cache cap."
  type = object({
    provider_name = string
    host_memory   = number
    host_cpu      = number
    maximum_bytes = number
  })
  default = null
}
