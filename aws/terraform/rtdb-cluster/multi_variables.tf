variable "multi" {
  description = <<-EOT
    Multi-mode deployment of one cell (SPEC revision 3, §6.1): one module instance is one cell. A node and a worker
    service per pool, and one ingress and one reconcile service for the cell, each with its own task role. Null
    deploys none of them. Requires `mode = "multi"` and the `rtdb-multi` image, built with the `aws` and `dynamodb`
    features.

    - `cell`: the cell's name. Ingress and reconcile serve the whole cell; their task roles are `rtdb.<cell>.<role>`.
    - `pools`: the cell's pools, keyed by pool name, with the node and worker sizing of each. A pool's task roles are
      `rtdb.<cell>.<pool>.node` and `rtdb.<cell>.<pool>.worker`. The issuance function maps a role name to the
      certificate's `{cell, pool, role}`, with the reserved pool `*` for a cell-wide role (P6, OD-SP13).
    - `journal_id`, `limits`: the cell's Logkeeper journal (hex) and cell limits.
    - `identity`: optional. An existing issuance function's URL and ARN and the cell's AWS Private CA, whose
      certificate and chain become every process's `--trust`. When null (the default), multi_identity.tf creates the
      cell's CA (`ca`) and issuance function (`issuer`), and every process defaults to them.
    - `ca`: the module's own CA when `identity` is null. `type` ROOT (default, for preview cells) is self-signed;
      SUBORDINATE is signed by `parent_arn`, the regional root, with `parent_signing_algorithm`.
    - `issuer`: the issuance function's package when `identity` is null: a zip whose root holds `bootstrap`, the
      `rtdb-identity-issuer` binary built for Linux arm64.
    - `logkeeper`: how nodes reach keepers (`discovery_domain` or a static `keepers` list, exactly one), the SSM
      parameter ARNs of the journal anchors keyed by journal ID in hex (the cell journal and the region anchor
      journal), and the region's archive bucket name. Nodes also join `journal_client_security_group_id`.
    - `table`: optional. An existing P4 table (name and ARN). When null (the default), multi_table.tf creates it;
      `table_deletion_protection` (default true) guards that table.
    - `storage`: the cell's storage domain, shared by every pool, an optional object prefix and the `domainStorage`
      timings. The data bucket, key buckets and domain KMS keys are this module's storage.tf resources.
    - `node_configuration_secret`: optional complete node YAML; keep its `domainStorage` section equal to the one
      this module renders.
    - `ingress`: the public NLB's subnets and client CIDRs, and the cell's public TLS certificate and key as
      Secrets Manager selectors holding PEM (store ACM-exported files there).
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
    journal_id = string
    limits = object({
      q_cell_ms        = number
      quota_bytes      = number
      max_record_bytes = number
      max_batch_bytes  = number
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
      discovery_domain      = optional(string)
      keepers               = optional(string)
      anchor_parameter_arns = map(string)
      archive_bucket        = string
    })
    table = optional(object({
      name = string
      arn  = string
    }))
    table_deletion_protection = optional(bool, true)
    storage = object({
      domain                   = string
      prefix                   = optional(string)
      collection_interval      = optional(string, "PT10M")
      collection_grace         = optional(string, "PT1H")
      retired_generation_grace = optional(string)
      job_interval             = optional(string, "PT30S")
    })
    ingress = object({
      subnet_ids             = list(string)
      internal               = optional(bool, false)
      client_cidrs           = list(string)
      tls_certificate_secret = string
      tls_private_key_secret = string
      flight                 = optional(bool, true)
      dns = optional(object({
        zone_id  = string
        hostname = string
      }))
    })
    node_configuration_secret = optional(string)
    secrets_kms_key_arns      = optional(list(string), [])
    drill_names               = optional(list(string), [])
    reconcile_domains         = optional(list(string), [])
    ingress_tasks = optional(object({
      min    = optional(number, 2)
      max    = optional(number, 8)
      cpu    = optional(number, 512)
      memory = optional(number, 1024)
    }), {})
    reconcile = optional(object({
      count  = optional(number, 2)
      cpu    = optional(number, 1024)
      memory = optional(number, 2048)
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
        can(regex("^[a-z0-9-]{1,63}$", pool)) && length("rtdb.${var.multi.cell}.${pool}.worker") <= 64
      ]),
      false
    )
    error_message = "Name the cell and at least one pool with lowercase letters, digits or hyphens, short enough that rtdb.<cell>.<pool>.worker fits an IAM role name (64 characters)."
  }

  validation {
    condition = var.multi == null || try(
      can(regex("^[0-9a-f]{1,32}$", var.multi.journal_id)) &&
      alltrue([for limit in values(var.multi.limits) : limit >= 1 && floor(limit) == limit]),
      false
    )
    error_message = "Give the journal ID in hex and whole positive cell limits."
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
      (var.multi.logkeeper.discovery_domain == null) != (var.multi.logkeeper.keepers == null) &&
      length(var.multi.logkeeper.anchor_parameter_arns) > 0 &&
      alltrue([for journal, arn in var.multi.logkeeper.anchor_parameter_arns :
        can(regex("^[0-9a-f]{1,32}$", journal)) && can(regex("^arn:[a-z0-9-]+:ssm:[a-z0-9-]+:[0-9]{12}:parameter/.+$", arn))
      ]),
      false
    )
    error_message = "Supply exactly one of logkeeper.discovery_domain and logkeeper.keepers, and the anchor parameter ARNs keyed by journal ID in hex."
  }

  validation {
    condition = var.multi == null || try(
      can(regex("^[a-z0-9-]{1,63}$", var.multi.storage.domain)) &&
      (var.multi.storage.prefix == null || can(regex("^[^\\s]+$", var.multi.storage.prefix))) &&
      (var.multi.table == null || can(regex("^arn:[a-z0-9-]+:dynamodb:[a-z0-9-]+:[0-9]{12}:table/${var.multi.table.name}$", var.multi.table.arn))),
      false
    )
    error_message = "Name the storage domain with lowercase letters, digits or hyphens, give a non-empty prefix if any, and, when supplying a table, its name and matching ARN."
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
      var.multi.reconcile.count >= 2 && floor(var.multi.reconcile.count) == var.multi.reconcile.count &&
      alltrue([for tier in concat(flatten([for pool in values(var.multi.pools) : [pool.node, pool.worker]]), [var.multi.ingress_tasks]) :
        tier.min >= 1 && tier.max >= tier.min && floor(tier.min) == tier.min && floor(tier.max) == tier.max
      ]),
      false
    )
    error_message = "Run at least two reconcilers (SPEC §6.1) and at least one task of every scaled tier, with max >= min."
  }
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
