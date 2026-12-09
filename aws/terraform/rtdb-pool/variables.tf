variable "cell" {
  description = "The cell this pool belongs to: the `pool_contract` output of the cell's `rtdb-cell` root, passed unchanged."
  type = object({
    name                      = string
    cell                      = string
    region                    = string
    vpc_id                    = string
    cluster_arn               = string
    cluster_name              = string
    subnet_ids                = list(string)
    security_groups           = object({ node = string, worker = string, follower = string })
    execution_roles           = object({ node = string, worker = string, follower = string })
    registers_arn             = string
    node_roles                = string
    domain                    = string
    key_homes                 = list(string)
    deployment                = string
    trust                     = string
    launcher                  = string
    domain_storage            = string
    node_configuration_secret = optional(string)
    grants                    = object({ node = string, worker = string, follower = string, node_disposal = string })
    client_hostname           = string
  })
}

variable "pool" {
  description = <<-EOT
    The pool's name. Its task roles are `rtdb.<cell>.<pool>.node` and `rtdb.<cell>.<pool>.worker`, which the issuance
    function maps to the certificate's `{cell, pool}`; its nodes present `<pool>.<client hostname>` to clients. No pool
    may be named `control`, the control plane's reserved pool, or `keepers`, Logkeeper's.
  EOT
  type        = string
  validation {
    condition     = can(regex("^[a-z0-9-]{1,63}$", var.pool)) && !contains(["control", "keepers"], var.pool)
    error_message = "Name the pool with lowercase letters, digits or hyphens; control and keepers are reserved."
  }
  validation {
    condition     = length("rtdb.${var.cell.cell}.${var.pool}.follower") <= 64
    error_message = "Shorten the pool name so that rtdb.<cell>.<pool>.follower fits an IAM role name (64 characters)."
  }
}

variable "image" {
  description = "Immutable Linux ARM64 `rtdb` image reference, built with the `aws` feature, that the pool's nodes and workers run. The release manifest names it."
  type        = string
  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.image))
    error_message = "Pin the RTDB image by its SHA-256 digest."
  }
}

variable "limits" {
  description = "The pool's limits: a node's `quotaBytes` and `maxRecordBytes`."
  type = object({
    quota_bytes      = number
    max_record_bytes = number
  })
  validation {
    condition     = alltrue([for limit in values(var.limits) : limit >= 1 && floor(limit) == limit])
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

variable "node" {
  description = "The node service's CPU target tracking range and task size."
  type = object({
    min    = optional(number, 3)
    max    = optional(number, 12)
    cpu    = optional(number, 2048)
    memory = optional(number, 4096)
  })
  default  = {}
  nullable = false
  validation {
    condition     = var.node.min >= 1 && var.node.max >= var.node.min && floor(var.node.min) == var.node.min && floor(var.node.max) == var.node.max
    error_message = "Run at least one node, with max >= min."
  }
}

variable "worker" {
  description = "The worker service's CPU target tracking range and task size."
  type = object({
    min    = optional(number, 2)
    max    = optional(number, 8)
    cpu    = optional(number, 2048)
    memory = optional(number, 4096)
  })
  default  = {}
  nullable = false
  validation {
    condition     = var.worker.min >= 1 && var.worker.max >= var.worker.min && floor(var.worker.min) == var.worker.min && floor(var.worker.max) == var.worker.max
    error_message = "Run at least one worker, with max >= min."
  }
}

variable "follower" {
  description = <<-EOT
    The pool's read followers: how many run, at a fixed count, and their task size. None by default, and leave it so:
    a follower answers a head read at its own head, which may be stale, until fd-linear bounds it (README).
  EOT
  type = object({
    count  = optional(number, 0)
    cpu    = optional(number, 1024)
    memory = optional(number, 4096)
  })
  default  = {}
  nullable = false
  validation {
    condition     = var.follower.count >= 0 && floor(var.follower.count) == var.follower.count
    error_message = "Give a whole, non-negative follower count."
  }
}

variable "tags" {
  type    = map(string)
  default = {}
}
