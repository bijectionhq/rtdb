variable "multi" {
  description = <<-EOT
    Multi-mode deployment of one cell (IDEAL draft 4): one module instance is one cell. A node and a worker service
    per pool, and one ingress service for the cell, each with its own task role. Null deploys none of them. Requires
    `mode = "multi"` and the `rtdb-multi` image, built with the `aws` feature.

    - `cell`: the cell's name. Ingress serves the whole cell; its task role is `rtdb.<cell>.ingress`. The cell's
      `control` and `keeper` roles are `rtdb.<cell>.control` and `rtdb.<cell>.keeper`.
    - `pools`: the cell's pools, keyed by pool name, with the node and worker sizing of each. A pool's task roles are
      `rtdb.<cell>.<pool>.node` and `rtdb.<cell>.<pool>.worker`. The issuance function maps either to the
      certificate's `{cell, pool}`, and `rtdb.<cell>.control` to the reserved pool `control`. No pool may be named
      `control`, or `keepers`, the pool Logkeeper reserves for its keepers; a certificate names no role (P6, OD-SP13).
    - `log_id`, `limits`: the application log id (hex), a node's `--log`, and the cell limits, a node's
      `--quota-bytes` and `--max-record-bytes`, which bound funded and timed Store writes.
    - `identity`: optional. An existing issuance function's URL and ARN and the cell's AWS Private CA, whose
      certificate and chain become every process's `--trust`. When null (the default), multi_identity.tf creates the
      cell's CA (`ca`) and issuance function (`issuer`), and every process defaults to them.
    - `ca`: the module's own CA when `identity` is null. `type` ROOT (default, for preview cells) is self-signed;
      SUBORDINATE is signed by `parent_arn`, the regional root, with `parent_signing_algorithm`.
    - `issuer`: the issuance function's package when `identity` is null: a zip whose root holds `bootstrap`, the
      `rtdb-identity-issuer` binary built for Linux arm64.
    - `logkeeper`: the Logkeeper module's keeper list: each keeper's `id` (UUID), `zone` and `address`
      (`host:port`), in at least three distinct zones. Nodes do not read it: they choose keepers from the hints the
      keepers publish under `keeper/<cell>/`. `q_ms` is the writer silence `q`, a node's `--q-cell-ms`; it
      must equal every keeper's `[segments].quiet_ms` (output `multi_logkeeper.q_ms`). `segment_expiry_secs` must
      equal every keeper's `[segments].segment_expiry_secs` and be at least 60 · q, or the keepers refuse to start.
      `anchor_parameter_arns` holds the SSM parameter ARNs of the Logkeeper anchors, keyed by Logkeeper JournalId in hex
      (the cell's and the region anchor's). Nodes also join `journal_client_security_group_id`.
    - `control_principals`: optional IAM principal ARNs, besides ECS tasks, that may assume the cell's `control`
      role, the only writer of `route/<cell>/` (multi_registers.tf).
    - `storage`: the cell's storage domain, shared by every pool, an optional object prefix and the `domainStorage`
      timings. The data bucket, key buckets and domain KMS keys are this module's storage.tf resources.
    - `node_configuration_secret`: optional complete node YAML; keep its `domainStorage` section equal to the one
      this module renders.
    - `ingress`: the public NLB's subnets and client CIDRs. Ingress is a layer-4 splice and holds no TLS key.
    - `client_tls`: the certificate and key every node presents to clients, as Secrets Manager selectors holding
      PEM: a SAN per database name, or a wildcard `*.<cell hostname>` for the cell.
  EOT
  type = object({
    cell = string
    pools = map(object({
      node = optional(object({
        min    = optional(number, 3)
        max    = optional(number, 12)
        cpu    = optional(number, 2048)
        memory = optional(number, 4096)
      }), {})
      worker = optional(object({
        min    = optional(number, 2)
        max    = optional(number, 8)
        cpu    = optional(number, 2048)
        memory = optional(number, 4096)
      }), {})
    }))
    log_id = string
    limits = object({
      quota_bytes      = number
      max_record_bytes = number
    })
    identity = optional(object({
      url          = string
      function_arn = string
      ca_arn       = string
      ca_trust_pem = optional(string)
    }))
    ca = optional(object({
      type                     = optional(string, "ROOT")
      parent_arn               = optional(string)
      parent_signing_algorithm = optional(string, "SHA256WITHECDSA")
      validity_years           = optional(number, 10)
    }), {})
    issuer = optional(object({
      filename = string
    }))
    logkeeper = object({
      keepers = list(object({
        id      = string
        zone    = string
        address = string
      }))
      # Logkeeper's `Q_CELL_MS`, the keepers' default.
      q_ms = optional(number, 10000)
      # The keepers' `[segments].segment_expiry_secs`, Logkeeper's default of six hours.
      segment_expiry_secs   = optional(number, 21600)
      anchor_parameter_arns = map(string)
    })
    control_principals = optional(list(string), [])
    storage = object({
      domain              = string
      prefix              = optional(string)
      collection_interval = optional(string, "PT10M")
      job_interval        = optional(string, "PT30S")
    })
    ingress = object({
      subnet_ids   = list(string)
      internal     = optional(bool, false)
      client_cidrs = list(string)
      flight       = optional(bool, true)
      dns = optional(object({
        zone_id  = string
        hostname = string
      }))
    })
    client_tls = object({
      certificate_secret = string
      private_key_secret = string
    })
    node_configuration_secret = optional(string)
    secrets_kms_key_arns      = optional(list(string), [])
    ingress_tasks = optional(object({
      min    = optional(number, 2)
      max    = optional(number, 8)
      cpu    = optional(number, 512)
      memory = optional(number, 1024)
    }), {})
  })
  default = null

  validation {
    condition     = var.multi == null || var.mode == "multi"
    error_message = "The Multi services require mode = \"multi\"."
  }

  validation {
    condition = var.multi == null || try(
      can(regex("^[a-z0-9-]{1,63}$", var.multi.cell)) &&
      length(var.multi.pools) > 0 &&
      alltrue([for pool in keys(var.multi.pools) :
        can(regex("^[a-z0-9-]{1,63}$", pool)) && pool != "control" && pool != "keepers" && length("rtdb.${var.multi.cell}.${pool}.worker") <= 64
      ]),
      false
    )
    error_message = "Name the cell and at least one pool with lowercase letters, digits or hyphens, short enough that rtdb.<cell>.<pool>.worker fits an IAM role name (64 characters). No pool may be named control, the control plane's reserved pool, or keepers, Logkeeper's reserved pool."
  }

  validation {
    condition = var.multi == null || try(
      can(regex("^[0-9a-f]{1,32}$", var.multi.log_id)) &&
      alltrue([for limit in values(var.multi.limits) : limit >= 1 && floor(limit) == limit]),
      false
    )
    error_message = "Give the log ID in hex and whole positive cell limits."
  }

  validation {
    condition = var.multi == null || try(var.multi.identity == null || (
      can(regex("^https://[^'\\s]+$", var.multi.identity.url)) &&
      can(regex("^arn:[a-z0-9-]+:lambda:[a-z0-9-]+:[0-9]{12}:function:[A-Za-z0-9_-]+$", var.multi.identity.function_arn)) &&
      can(regex("^arn:[a-z0-9-]+:acm-pca:[a-z0-9-]+:[0-9]{12}:certificate-authority/[0-9a-f-]+$", var.multi.identity.ca_arn))
      ), false
    )
    error_message = "When supplying identity, give the issuance function URL and ARN and the cell's private CA ARN."
  }

  validation {
    condition = var.multi == null || try(var.multi.identity != null || (
      contains(["ROOT", "SUBORDINATE"], var.multi.ca.type) &&
      (var.multi.ca.type == "ROOT") == (var.multi.ca.parent_arn == null) &&
      var.multi.ca.validity_years >= 1 && floor(var.multi.ca.validity_years) == var.multi.ca.validity_years &&
      var.multi.issuer != null && endswith(var.multi.issuer.filename, ".zip")
      ), false
    )
    error_message = "Without identity, set ca.type to ROOT (no parent_arn) or SUBORDINATE (with parent_arn), whole validity_years, and issuer.filename to the issuance function's zip."
  }

  validation {
    condition = var.multi == null || try(
      length(var.multi.logkeeper.anchor_parameter_arns) > 0 &&
      alltrue([for principal in var.multi.control_principals : can(regex("^arn:[a-z0-9-]+:(iam|sts)::[0-9]{12}:.+$", principal))]) &&
      alltrue([for anchor, arn in var.multi.logkeeper.anchor_parameter_arns :
        can(regex("^[0-9a-f]{1,32}$", anchor)) && can(regex("^arn:[a-z0-9-]+:ssm:[a-z0-9-]+:[0-9]{12}:parameter/.+$", arn))
      ]),
      false
    )
    error_message = "Supply the anchor parameter ARNs keyed by Logkeeper JournalId in hex, and IAM ARNs in control_principals."
  }

  validation {
    condition = var.multi == null || try(
      length(distinct([for keeper in var.multi.logkeeper.keepers : keeper.id])) == length(var.multi.logkeeper.keepers) &&
      alltrue([for keeper in var.multi.logkeeper.keepers :
        can(regex("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", keeper.id)) &&
        can(regex("^[^/@,\\s]+$", keeper.zone)) &&
        can(regex("^[^/@,\\s]+:[0-9]{1,5}$", keeper.address))
      ]) &&
      length(distinct([for keeper in var.multi.logkeeper.keepers : keeper.zone])) >= 3,
      false
    )
    error_message = "Give logkeeper.keepers distinct lowercase UUIDs, each with a zone and a host:port address, in at least three distinct zones."
  }

  validation {
    condition     = var.multi == null || try(var.multi.logkeeper.q_ms >= 1 && floor(var.multi.logkeeper.q_ms) == var.multi.logkeeper.q_ms, false)
    error_message = "Give logkeeper.q_ms as whole positive milliseconds, equal to the keepers' [segments].quiet_ms."
  }

  validation {
    condition = var.multi == null || try(
      floor(var.multi.logkeeper.segment_expiry_secs) == var.multi.logkeeper.segment_expiry_secs &&
      var.multi.logkeeper.segment_expiry_secs * 1000 >= 60 * var.multi.logkeeper.q_ms,
      false
    )
    error_message = "Give logkeeper.segment_expiry_secs as whole seconds of at least 60 · q_ms, equal to the keepers' [segments].segment_expiry_secs."
  }

  validation {
    condition = var.multi == null || try(
      can(regex("^[a-z0-9-]{1,63}$", var.multi.storage.domain)) &&
      (var.multi.storage.prefix == null || can(regex("^[^\\s]+$", var.multi.storage.prefix))),
      false
    )
    error_message = "Name the storage domain with lowercase letters, digits or hyphens, and give a non-empty prefix if any."
  }

  validation {
    condition = var.multi == null || try(
      length(distinct(var.multi.ingress.subnet_ids)) >= 2 && length(var.multi.ingress.client_cidrs) > 0,
      false
    )
    error_message = "Supply ingress subnets in at least two availability zones and at least one client CIDR."
  }

  validation {
    condition = var.multi == null || try(
      alltrue([for tier in concat(flatten([for pool in values(var.multi.pools) : [pool.node, pool.worker]]), [var.multi.ingress_tasks]) :
        tier.min >= 1 && tier.max >= tier.min && floor(tier.min) == tier.min && floor(tier.max) == tier.max
      ]),
      false
    )
    error_message = "Run at least one task of every scaled tier, with max >= min."
  }
}

variable "allow_domain_rebind" {
  description = "Break-glass: let the cell's control role delete a pool's storage-domain binding, `domain/<pool>/domain`, in the registers bucket, so that a pool bound to the wrong domain can be rebound by its next node. Keep false except during that repair."
  type        = bool
  default     = false
  nullable    = false
}

variable "issuer_log_retention_days" {
  description = "Retention, in days, of the issuance function's log group (multi_identity.tf), when this module creates the function."
  type        = number
  default     = 30
  validation {
    condition     = contains([1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288, 3653], var.issuer_log_retention_days)
    error_message = "Use a CloudWatch Logs retention value: 1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288 or 3653 days."
  }
}
