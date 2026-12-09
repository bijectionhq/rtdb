variable "multi" {
  description = <<-EOT
    Multi-mode deployment of one cell (IDEAL draft 4): one module instance is one cell. A node and a worker service
    per pool, and one ingress service for the cell, each with its own task role. Null deploys none of them. Requires
    `mode = "multi"` and the `rtdb` image, built with the `aws` feature.

    - `cell`: the cell's name. Ingress serves the whole cell; its task role is `rtdb.<cell>.ingress`. The cell's
      `control` role is `rtdb.<cell>.control`.
    - `pools`: the cell's pools, keyed by pool name, with the node and worker sizing of each. A pool's task roles are
      `rtdb.<cell>.<pool>.node` and `rtdb.<cell>.<pool>.worker`. The issuance function maps either to the
      certificate's `{cell, pool}`, and `rtdb.<cell>.control` to the reserved pool `control`. No pool may be named
      `control`, or `keepers`, the pool Logkeeper reserves for its keepers; a certificate names no role (P6, OD-SP13).
    - `limits`: the cell limits, a node's `--quota-bytes` and `--max-record-bytes`.
    - `identity`: optional. An existing issuance function's URL and ARN and the cell's AWS Private CA, whose
      certificate and chain become every process's `--trust`. When null (the default), multi_identity.tf creates the
      cell's CA (`ca`) and issuance function (`issuer`), and every process defaults to them.
    - `ca`: the module's own CA when `identity` is null. `type` ROOT (default, for preview cells) is self-signed;
      SUBORDINATE is signed by `parent_arn`, the regional root, with `parent_signing_algorithm`.
    - `issuer`: the issuance function's package when `identity` is null: a zip whose root holds `bootstrap`, the
      `rtdb-identity-issuer` binary built for Linux arm64. RTDB publishes it with each release as
      `rtdb-identity-issuer-<version>-linux-arm64.zip` (rust/release/README.adoc); pass the downloaded file's path.
    - `logkeeper`: where the cell's keepers run. `zones` are the availability zones the Logkeeper module places
      keepers in, at least three distinct (the deployment's `keepers.zones`). Keepers mint their identity at first
      boot and advertise it under `hint/<cell>/`; nodes choose keepers from those hints, so no keeper roster is an
      input. The keepers' role is the Logkeeper module's (`logkeeper-cluster` creates it and grants it its hints);
      this module neither creates nor takes it. `q_ms` is the writer silence `q`, the deployment's
      `keepers.quietMs`; it must equal every keeper's `[segments].quiet_ms` (output `multi_logkeeper.q_ms`).
      `segment_expiry_secs` must equal every keeper's `[segments].segment_expiry_secs` and be at least 60 · q, or
      the keepers refuse to start. Nodes also join `log_client_security_group_id`.
    - `control_principals`: optional IAM principal ARNs, besides ECS tasks, that may assume the cell's `control`
      role, the only writer of `route/<cell>/` (multi_registers.tf).
    - `storage`: the cell's storage domain, shared by every pool, an optional object prefix and the `domainStorage`
      timings. The data bucket, key buckets and domain KMS keys are this module's storage.tf resources.
    - `node_configuration_secret`: optional node engine settings (the `engine` mapping of a node's configuration
      document); keep its `domainStorage` section equal to the one this module renders. It names no medium.
    - `ingress`: the public NLB's subnets and client CIDRs, and `dns`, the cell's client hostname and the Route53
      zone that holds it. Clients name pool `p` as `p.<hostname>` (a wildcard record points every such name at the
      NLB); ingress is a layer-4 splice that routes on that first label and holds no TLS key. Each node presents its
      own identity to clients: the issuance function names `<pool>.<hostname>` in every data pool certificate, and
      the node renews it while running, so no client certificate, key or password is stored. Clients trust the cell
      CA (output `multi_identity.ca_certificate`, or the regional root of a SUBORDINATE CA) and carry their authority
      as a capability chain from one of the pool's registered roots.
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
      zones = list(string)
      # Logkeeper's `Q_CELL_MS`, the keepers' default.
      q_ms = optional(number, 10000)
      # The keepers' `[segments].segment_expiry_secs`, Logkeeper's default of six hours.
      segment_expiry_secs = optional(number, 21600)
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
      dns = object({
        zone_id  = string
        hostname = string
      })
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
      alltrue([for limit in values(var.multi.limits) : limit >= 1 && floor(limit) == limit]),
      false
    )
    error_message = "Give whole positive cell limits."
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
      alltrue([for principal in var.multi.control_principals : can(regex("^arn:[a-z0-9-]+:(iam|sts)::[0-9]{12}:.+$", principal))]),
      false
    )
    error_message = "Give IAM ARNs in control_principals."
  }

  validation {
    condition = var.multi == null || try(
      length(distinct(var.multi.logkeeper.zones)) == length(var.multi.logkeeper.zones) &&
      length(var.multi.logkeeper.zones) >= 3 &&
      alltrue([for zone in var.multi.logkeeper.zones : can(regex("^[a-z0-9-]{1,63}$", zone))]),
      false
    )
    error_message = "Give logkeeper.zones as at least three distinct availability zone names (lowercase letters, digits or hyphens)."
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
      length(distinct(var.multi.ingress.subnet_ids)) >= 2 && length(var.multi.ingress.client_cidrs) > 0 &&
      length(var.multi.ingress.dns.hostname) <= 189 &&
      can(regex("^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\\.)+[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$", var.multi.ingress.dns.hostname)),
      false
    )
    error_message = "Supply ingress subnets in at least two availability zones, at least one client CIDR, and the cell's client hostname as two or more lowercase DNS labels with room for a pool label."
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
