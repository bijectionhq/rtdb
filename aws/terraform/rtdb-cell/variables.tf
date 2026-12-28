variable "name" {
  description = "Resource prefix of the cell, unique within this AWS account and region."
  type        = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,25}$", var.name))
    error_message = "Use 1–26 lowercase letters, digits or hyphens, starting with a letter."
  }
}

variable "cell" {
  description = <<-EOT
    The cell's name. Its ingress task role is `rtdb.<cell>.ingress` and its control role `rtdb.<cell>.control`; every
    pool of the cell names its task roles `rtdb.<cell>.<pool>.node` and `.worker`, which the issuance function maps
    to the certificate's `{cell, pool}`.
  EOT
  type        = string
  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{0,62}$", var.cell))
    error_message = "Name the cell with 1–63 lowercase letters, digits or hyphens, starting with a letter or digit."
  }
}

variable "region" {
  description = "The cell's serving region. The module refuses an `aws` provider of any other region."
  type        = string
  validation {
    condition     = can(regex("^[a-z]{2}(-[a-z]+)+-[0-9]+$", var.region))
    error_message = "Name the serving region as an AWS region code, such as eu-north-1."
  }
}

variable "image" {
  description = "Immutable Linux ARM64 `rtdb` image reference, built with the `aws` feature, that the control service, the ingress and every pool that names no image of its own run. The release manifest names it."
  type        = string
  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.image))
    error_message = "Pin the RTDB image by its SHA-256 digest."
  }
}

variable "vpc_id" {
  type = string
}

variable "private_subnet_ids" {
  description = "Routed private subnets for the home control tasks, in at least two availability zones."
  type        = list(string)
  validation {
    condition     = length(distinct(var.private_subnet_ids)) >= 2
    error_message = "Supply private subnets in at least two availability zones."
  }
}

variable "recovery_region" {
  description = <<-EOT
    The storage domain's recovery region, home to the recovery history bucket, replica key bucket and domain key replica. Control
    chooses it when it creates the cell, from the cell's residency terms, and it never changes for the cell's life
    (dev/architecture/storage.md, "Recovery region"). Configure the `aws.replica` provider for this region; the module
    refuses a provider in any other region, and a recovery region equal to the primary's.
  EOT
  type        = string
  validation {
    condition     = can(regex("^[a-z]{2}(-[a-z]+)+-[0-9]+$", var.recovery_region))
    error_message = "Name the recovery region as an AWS region code, such as eu-west-1."
  }
}

variable "identity" {
  description = <<-EOT
    Optional. An existing issuance function's URL and ARN, in this account, and the cell's AWS Private CA, whose
    certificate and chain become every process's trust anchors. `ca_trust_pem` replaces those anchors: from a CA
    rotation on it holds only the CAs whose certificates may connect. Retired anchors belong in retired_ca_pem. When null (the default), identity.tf creates the cell's
    CA (`ca`) and issuance function (`issuer`). A supplied CA must have an EC key that signs with SHA256WITHECDSA.
    A supplied issuer must authenticate the cell's keeper instance role, confirm the signed AZ ID against EC2 placement,
    and issue Logkeeper's node, cluster, keeper role and zone URI SANs over the CSR's key.
  EOT
  type = object({
    url          = string
    function_arn = string
    ca_arn       = string
    ca_trust_pem = optional(string)
  })
  default = null
  validation {
    condition = var.identity == null || try(
      can(regex("^https://[^'\\s]+$", var.identity.url)) &&
      can(regex("^arn:[a-z0-9-]+:lambda:[a-z0-9-]+:[0-9]{12}:function:[A-Za-z0-9_-]+$", var.identity.function_arn)) &&
      can(regex("^arn:[a-z0-9-]+:acm-pca:[a-z0-9-]+:[0-9]{12}:certificate-authority/[0-9a-f-]+$", var.identity.ca_arn)),
      false
    )
    error_message = "When supplying identity, give the issuance function URL and ARN and the cell's private CA ARN."
  }
}

variable "retired_ca_pem" {
  description = "Historical anchors and inclusive UTC retirement cutoffs in Unix milliseconds. These anchors never admit live connections."
  type = list(object({
    pem           = string
    retired_at_ms = number
  }))
  default  = []
  nullable = false

  validation {
    condition = length(distinct([for ca in var.retired_ca_pem : trimspace(ca.pem)])) == length(var.retired_ca_pem) && alltrue([
      for ca in var.retired_ca_pem :
      strcontains(ca.pem, "-----BEGIN CERTIFICATE-----") && strcontains(ca.pem, "-----END CERTIFICATE-----") &&
      can(regex("^[0-9]{13}$", tostring(ca.retired_at_ms))) && ca.retired_at_ms < 9223372036854
    ])
    error_message = "Give each former CA once with its PEM certificate and a 13-digit Unix millisecond cutoff."
  }
}

variable "ca" {
  description = "The module's own CA when `identity` is null. `type` ROOT (default, for preview cells) is self-signed; SUBORDINATE is signed by `parent_arn`, the regional root, with `parent_signing_algorithm`."
  type = object({
    type                     = optional(string, "ROOT")
    parent_arn               = optional(string)
    parent_signing_algorithm = optional(string, "SHA256WITHECDSA")
    validity_years           = optional(number, 10)
  })
  default  = {}
  nullable = false
}

variable "issuer" {
  description = <<-EOT
    The issuance function's package when `identity` is null: a zip whose root holds `bootstrap`, the
    `rtdb-identity-issuer` binary built for Linux arm64. The release manifest names it as the issuer artifact,
    `rtdb-identity-issuer-<version>-linux-arm64.zip` (rust/release/README.adoc); pass the downloaded file's path.
  EOT
  type = object({
    filename = string
  })
  default = null
  validation {
    condition = var.identity != null || try(
      contains(["ROOT", "SUBORDINATE"], var.ca.type) &&
      (var.ca.type == "ROOT") == (var.ca.parent_arn == null) &&
      var.ca.validity_years >= 1 && floor(var.ca.validity_years) == var.ca.validity_years &&
      endswith(var.issuer.filename, ".zip"),
      false
    )
    error_message = "Without identity, set ca.type to ROOT (no parent_arn) or SUBORDINATE (with parent_arn), whole validity_years, and issuer.filename to the issuance function's zip."
  }
}

variable "issuer_https_ca_pem" {
  description = "The pinned PEM trust anchor bundle for the HTTPS issuance function URL. This is separate from the cell's node-certificate CA."
  type        = string
  nullable    = false
  validation {
    condition     = can(regex("-----BEGIN CERTIFICATE-----", var.issuer_https_ca_pem))
    error_message = "Supply the PEM trust anchors for the HTTPS issuance function URL."
  }
}

variable "aws_https_ca_pem" {
  description = "Pinned PEM trust anchors for AWS API hosts used by RTDB and by the ACM PCA issuance function."
  type        = string
  nullable    = false
  validation {
    condition     = can(regex("-----BEGIN CERTIFICATE-----", var.aws_https_ca_pem))
    error_message = "Supply the PEM trust anchors for RTDB's AWS API connections."
  }
}

variable "issuer_log_retention_days" {
  description = "Retention, in days, of the issuance function's log group, when this module creates the function."
  type        = number
  default     = 30
  validation {
    condition     = contains([1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288, 3653], var.issuer_log_retention_days)
    error_message = "Use a CloudWatch Logs retention value: 1, 3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827, 2192, 2557, 2922, 3288 or 3653 days."
  }
}

variable "keepers" {
  description = <<-EOT
    The cell's Logkeeper fleet (keepers.tf).
    The release manifest names the fleet module's upstream source and the keeper image.
    - `subnet_ids`: private IPv6-enabled subnets in `serving_network.vpc_id`, one per availability zone and at least three.
      Each regional AZ ID gets a keeper group and appears in the deployment's `keepers.zones`.
      Each keeper obtains its identity from the RTDB issuer, which checks its AZ ID against EC2 placement.
    - `per_zone`, `instance_type`, `ami_id`: the keeper groups' size and hosts (Logkeeper's README). The capacity tier
      gives the first two where they are null.
    - `image_repository_name`, `image_digest`: the account's private ECR repository holding the Logkeeper keeper image
      and that image's digest, which must be the one the release manifest names.
    - `metrics`: the Prometheus workspace that receives the metrics of the keepers, the control replicas and every pool's processes, and
      the image of the keeper hosts' agent (README, "Keeper metrics"). Null, the default, sends none, and then no
      alert can fire.
    - `retained_alarm_topic_arn`: the SNS topic, in the cell's region, that hears when a keeper's instance is retained
      or a new keeper does not serve (README, "Keepers"). Null, the default, tells nobody.
    - `leave_max_segments`: maximum live segments at departure. Zero requires an empty keeper.
      Null sets no limit. Any nonempty departure requires operator approval (README, "Keepers").
    - `q_ms`: the writer silence `q`, the deployment's `keepers.quietMs`. A node with a longer one than its keepers
      can start no segment.
    - `max_q_ms`: the longest `q` that the keepers admit, their `quiet_ms`. Null, the default, is `q_ms`. To raise `q_ms`,
      raise this first and refresh the keepers of all zones (README, "Changing the writer silence").
    - `segment_expiry_secs`: every keeper's segment expiry, at least 60 · `max_q_ms`.
    - `operator_key`: the Ed25519 public key, in 64 lowercase hex digits, of the operator who says that a store of a
      keeper was destroyed (`rtdb destroyed-keeper-store`), the deployment's `keepers.operatorKey`. Null, the default,
      names none: then no operator's word counts, and what a lost keeper stored stays owed (README, "Keepers").
  EOT
  type = object({
    subnet_ids            = list(string)
    per_zone              = optional(number)
    instance_type         = optional(string)
    ami_id                = string
    packages_prebaked     = optional(bool, false)
    image_repository_name = string
    image_digest          = string
    q_ms                  = optional(number, 10000)
    max_q_ms              = optional(number)
    segment_expiry_secs   = optional(number, 21600)
    operator_key          = optional(string)
    metrics = optional(object({
      workspace_arn         = string
      image_repository_name = string
      image_digest          = string
    }))
    retained_alarm_topic_arn = optional(string)
    leave_max_segments       = optional(number)
  })
  validation {
    condition     = length(distinct(var.keepers.subnet_ids)) == length(var.keepers.subnet_ids) && length(var.keepers.subnet_ids) >= 3
    error_message = "Give keepers.subnet_ids as at least three distinct subnets, one per availability zone."
  }
  validation {
    condition     = var.keepers.q_ms >= 1 && floor(var.keepers.q_ms) == var.keepers.q_ms
    error_message = "Give keepers.q_ms as whole positive milliseconds."
  }
  validation {
    condition     = var.keepers.max_q_ms == null ? true : floor(var.keepers.max_q_ms) == var.keepers.max_q_ms && var.keepers.max_q_ms >= var.keepers.q_ms
    error_message = "Give keepers.max_q_ms as whole milliseconds of at least q_ms."
  }
  # The keeper fleet module of Logkeeper refuses a longer window. A process admits up to 59699
  # (`rtdb_cell::decide::QuietWindow::admit`), because a declared loss waits the window out once.
  validation {
    condition     = coalesce(var.keepers.max_q_ms, var.keepers.q_ms) <= 29849
    error_message = "Give keepers.q_ms and max_q_ms as at most 29849, the longest window that the keeper fleet module admits."
  }
  validation {
    condition     = floor(var.keepers.segment_expiry_secs) == var.keepers.segment_expiry_secs && var.keepers.segment_expiry_secs * 1000 >= 60 * coalesce(var.keepers.max_q_ms, var.keepers.q_ms)
    error_message = "Give keepers.segment_expiry_secs as whole seconds of at least 60 · the longer of q_ms and max_q_ms."
  }
  # `rtdb_deploy::deployment::Keepers::resolved_operator_key` reads the same form.
  validation {
    condition     = var.keepers.operator_key == null ? true : can(regex("^[0-9a-f]{64}$", var.keepers.operator_key))
    error_message = "Give keepers.operator_key as an Ed25519 public key in 64 lowercase hex digits."
  }
}

variable "assignment_root" {
  description = <<-EOT
    The cell's KMS assignment key, by ARN: an asymmetric `SIGN_VERIFY` key (ECC_NIST_P256 or ECC_NIST_EDWARDS25519)
    whose public half the module reads and passes to the control process, which registers it as the cell's first grant
    root, `assignment`, under its own control-pool tenure at the cell's genesis (round 28 items 6 and 8). Genesis
    happens once: after the cell has published its root set, the root rotates in-band under its current key, and
    changing this input registers nothing. Null for a cell whose deployer holds no assignment key.
  EOT
  type = object({
    kms_key_arn = string
  })
  default = null
  validation {
    condition     = var.assignment_root == null || can(regex("^arn:[a-z0-9-]+:kms:[a-z0-9-]+:[0-9]{12}:key/.+$", var.assignment_root.kms_key_arn))
    error_message = "Give assignment_root.kms_key_arn as a KMS key ARN."
  }
}

variable "genesis_pools" {
  description = <<-EOT
    The initial data pool of each commissioned pool class, by the class's name. `pool` is a key of `pools` with that
    class, added once the pool is bound to the storage domain. `namespace` names the class's genesis databases,
    `genesis.<namespace>.<role>`, and keys their UUIDs in the Terraform state, so it never changes in the cell's life.
  EOT
  type = map(object({
    pool      = string
    namespace = string
  }))
  default  = {}
  nullable = false
  validation {
    condition     = alltrue([for class in keys(var.genesis_pools) : can(regex("^[a-z][a-z0-9-]{0,63}$", class))])
    error_message = "Name each pool class with 1 to 64 lowercase letters, digits or hyphens, starting with a letter."
  }
  validation {
    condition = alltrue([for genesis in values(var.genesis_pools) : try(
      can(regex("^[a-z0-9-]{1,38}$", genesis.pool)) && !contains(["control", "ingress", "keepers"], genesis.pool), false
    )])
    error_message = "Genesis pools must map pool classes to valid data pool names."
  }
  validation {
    condition     = alltrue([for genesis in values(var.genesis_pools) : try(can(regex("^[a-z][a-z0-9-]{0,62}$", genesis.namespace)), false)])
    error_message = "Give each genesis pool class a namespace of 1 to 63 lowercase letters, digits or hyphens, starting with a letter."
  }
  validation {
    condition = alltrue([for field in ["pool", "namespace"] :
      length(distinct([for genesis in values(var.genesis_pools) : try(genesis[field], null)])) == length(var.genesis_pools)
    ])
    error_message = "Each genesis pool class must name a different initial pool and a different namespace."
  }
  validation {
    condition     = alltrue([for class, genesis in var.genesis_pools : try(var.pools[genesis.pool].class == class, true)])
    error_message = "The initial pool of a genesis pool class must run that class in pools."
  }
}

variable "configured_access" {
  description = <<-EOT
    Optional: the cell's configured access policy in the exact shape of the node engine `authn` section, as YAML text such
    as `!UserList {users: {...}, grants: {...}}`. The control process records its digest as the cell's configured policy
    revision, and every pool's nodes take the same value as their engine `authn` from the cell, so Control and
    nodes cannot differ. Secrets do not enter the digest. Null is the empty `!UserList {users: {}, rules: [], grants: {}}`,
    which configures no account.
  EOT
  type        = string
  default     = null
}

variable "genesis_databases" {
  description = "One genesis data database per configured role and pool class. The control process creates it in that class's initial pool and grants attachment access to its creator."
  type = list(object({
    role                    = string
    pool_class              = string
    statement               = string
    creator = optional(object({
      subject     = string
      incarnation = string
    }), { subject = "rtdb", incarnation = "00000000-0000-0000-0000-000000000000" })
    stale_work_bound_micros = optional(number)
    tenant_grants = optional(list(object({
      kind        = string
      realm       = optional(string)
      subject     = optional(string)
      incarnation = optional(string)
      issuer      = optional(string)
      cell        = optional(string)
      key_digest  = optional(string)
    })))
    explicit_ceilings = optional(list(object({
      cell       = string
      key_digest = string
      rights     = list(string)
    })))
  }))
  default  = []
  nullable = false
  validation {
    condition = alltrue([for database in var.genesis_databases : database.explicit_ceilings == null ? true :
      length(database.explicit_ceilings) > 0 &&
      length(distinct([for ceiling in database.explicit_ceilings : "${ceiling.cell}/${ceiling.key_digest}"])) == length(database.explicit_ceilings) &&
      alltrue([for ceiling in database.explicit_ceilings :
        can(regex("^[a-z0-9-]{1,63}$", ceiling.cell)) && can(regex("^[0-9a-f]{64}$", ceiling.key_digest)) &&
        length(ceiling.rights) > 0 && length(distinct(ceiling.rights)) == length(ceiling.rights) &&
        alltrue([for right in ceiling.rights : contains(["erase", "export"], right)]) &&
        contains([for selector in coalesce(database.tenant_grants, []) : "${selector.kind}/${coalesce(selector.cell, "")}/${coalesce(selector.key_digest, "")}"],
        "capability_key/${ceiling.cell}/${ceiling.key_digest}")
    ])])
    error_message = "Each explicit_ceilings entry names a distinct capability_key of the database's tenant_grants and one or more of erase and export; no aggregate is accepted."
  }
  validation {
    condition = alltrue([for database in var.genesis_databases : database.stale_work_bound_micros == null ? true : (
      database.stale_work_bound_micros == floor(database.stale_work_bound_micros) &&
      database.stale_work_bound_micros >= 0 &&
      database.stale_work_bound_micros <= 18446744073709551615
    )])
    error_message = "A declared stale_work_bound_micros must be an unsigned 64-bit integer."
  }
  validation {
    condition = alltrue([for database in var.genesis_databases : database.tenant_grants == null ? true :
      length(database.tenant_grants) > 0 && alltrue([for selector in database.tenant_grants :
        selector.kind == "local" ? (
          try(can(regex("^[a-z0-9-]{1,63}$", selector.realm)) && trimspace(selector.subject) != "", false) &&
          can(regex("^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$", selector.incarnation)) &&
          selector.issuer == null && selector.cell == null && selector.key_digest == null
          ) : selector.kind == "oidc" ? (
          try(can(regex("^https?://", selector.issuer)) && trimspace(selector.subject) != "", false) &&
          selector.realm == null && selector.incarnation == null && selector.cell == null && selector.key_digest == null
          ) : selector.kind == "capability_key" ? (
          can(regex("^[a-z0-9-]{1,63}$", selector.cell)) && can(regex("^[0-9a-f]{64}$", selector.key_digest)) &&
          selector.realm == null && selector.subject == null && selector.incarnation == null && selector.issuer == null
        ) : false
    ])])
    error_message = "A present tenant_grants list requires one or more exact local, oidc, or capability_key identities; a local identity names its account's incarnation."
  }
  validation {
    condition = alltrue([for database in var.genesis_databases : try(
      can(regex("^[a-z][a-z0-9_-]{0,62}$", database.role)), false
    )])
    error_message = "Each genesis database needs a role of 1 to 63 lowercase letters, digits, underscores or hyphens starting with a letter."
  }
  validation {
    condition = alltrue([for database in var.genesis_databases : try(
      can(regex("^[0-9a-f]{64}$", database.statement)) && !can(regex("^0+$", database.statement)),
      false
    )])
    error_message = "Each genesis database needs a birth statement of 64 lowercase hexadecimal digits, not all zero."
  }
  validation {
    condition     = length(toset([for database in var.genesis_databases : jsonencode([database.role, database.pool_class])])) == length(var.genesis_databases)
    error_message = "Each genesis database role and pool class pair must be distinct."
  }
  validation {
    condition = alltrue([for database in var.genesis_databases : try(
      trimspace(database.creator.subject) != "" &&
      can(regex("^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$", database.creator.incarnation)),
      false
    )])
    error_message = "Each genesis database needs one creating local account, named by its subject and incarnation."
  }
  validation {
    condition = alltrue([for database in var.genesis_databases :
      try(contains(keys(var.genesis_pools), database.pool_class), false)
    ])
    error_message = "Define the initial pool for each genesis database's pool class in genesis_pools."
  }
}

variable "control_tasks" {
  description = <<-EOT
    The control service: how many control replicas run (`count`) and their task size, each the capacity tier's where it
    is null, and the security groups whose members may reach its operator listener (`operator_security_group_ids`).
  EOT
  type = object({
    count                       = optional(number)
    cpu                         = optional(number)
    memory                      = optional(number)
    operator_security_group_ids = optional(set(string), [])
  })
  default  = {}
  nullable = false
  validation {
    condition     = var.control_tasks.count == null ? true : var.control_tasks.count >= 1 && floor(var.control_tasks.count) == var.control_tasks.count
    error_message = "Run at least one control replica."
  }
}

variable "operator_principals" {
  description = "Named operators mapped to the IAM principals allowed to assume their issuance roles."
  type        = map(set(string))
  default     = {}
  nullable    = false
  validation {
    condition = alltrue([for name, principals in var.operator_principals :
      can(regex("^[a-z0-9_-]+$", name)) && !contains(["node", "worker", "follower"], name) &&
      length("rtdb.${var.cell}.operator.${name}") <= 64 && length(principals) > 0 &&
      alltrue([for principal in principals : can(regex("^arn:[a-z0-9-]+:(iam|sts)::[0-9]{12}:.+$", principal))])
    ])
    error_message = "Supply valid named operators with nonempty IAM principal sets and role names of at most 64 characters."
  }
}

variable "storage" {
  description = "The cell's storage domain, shared by every pool: its name, an optional object prefix and the `domainStorage` timings every pool's nodes and workers use. `legal_erasure_bound` is a legal-regime choice with no default: how long after an erase every version of its units may remain in the database's files. `erase_rewrite_bound`, `erase_window`, `erase_inflight` and `erase_rewrite_throughput` are legal-regime choices that must fit inside it."
  type = object({
    domain              = string
    prefix              = optional(string)
    collection_interval = optional(string, "PT10M")
    job_interval        = optional(string, "PT30S")
    # The physical-erasure regime. Legal-regime choices, rendered as `domainStorage.<camelCase>`; ISO-8601 durations.
    # `legal_erasure_bound` has no default: the operator states it, so a cell never inherits a bound silently.
    legal_erasure_bound      = string                     # how long after an erase's admission every version of its units may remain in data and derived files (e.g. P30D)
    erase_rewrite_bound      = optional(string, "P28D")   # how long a rewrite may take; the removal job starts by the legal deadline less this
    erase_window             = optional(string, "P1D")    # the deadline window the removal job runs once per
    erase_inflight           = optional(string, "PT1H")   # T_INFLIGHT: how long past an erase's admission work opened before it is still served
    erase_rewrite_throughput = optional(number, 67108864) # bytes per second the removal job rewrites at, as its projection assumes
    erase_ledger_bytes       = optional(number)           # node memory that one database's erases may fill, at most half of a node's execution memory; the engine's default where unset
    # The cold tier: runs whose newest version is older than the warm window go to the Parquet archive. Off where unset.
    cold_tier = optional(object({
      warm_window_days = optional(number, 14)
    }))
  })
  validation {
    condition     = can(regex("^[a-z0-9-]{1,63}$", var.storage.domain)) && (var.storage.prefix == null || can(regex("^[^\\s]+$", var.storage.prefix)))
    error_message = "Name the storage domain with lowercase letters, digits or hyphens, and give a non-empty prefix if any."
  }
  validation {
    condition     = alltrue([for value in [var.storage.legal_erasure_bound, var.storage.erase_rewrite_bound, var.storage.erase_window, var.storage.erase_inflight] : can(regex("^P(\\d+D)?(T(\\d+H)?(\\d+M)?(\\d+S)?)?$", value)) && value != "P" && !endswith(value, "T")]) && var.storage.erase_rewrite_throughput > 0 && floor(var.storage.erase_rewrite_throughput) == var.storage.erase_rewrite_throughput
    error_message = "Give legal_erasure_bound, erase_rewrite_bound, erase_window and erase_inflight as ISO-8601 durations of days, hours, minutes and seconds, and a positive whole erase_rewrite_throughput. The engine refuses a set that does not fit inside legal_erasure_bound."
  }
  validation {
    condition = var.storage.cold_tier == null ? true : (
      var.storage.cold_tier.warm_window_days >= 0 && floor(var.storage.cold_tier.warm_window_days) == var.storage.cold_tier.warm_window_days
    )
    error_message = "Give cold_tier.warm_window_days as whole days, zero or more."
  }
}

variable "serving_network" {
  description = <<-EOT
    The serving VPC, its dual-stack NLB subnets and its IPv6-enabled ingress and Cell-owned pool task subnets.
    For bootstrap, use private subnets in the home VPC. A member-enabled Cell uses subnets shared
    to the Cell account by a trusted member VPC and supplies its accepted Transit Gateway attachment.
  EOT
  type = object({
    vpc_id               = string
    subnet_ids           = list(string)
    nlb_subnet_ids       = list(string)
    member_attachment_id = optional(string)
  })
  nullable = false
  validation {
    condition = (
      can(regex("^vpc-[0-9a-f]+$", var.serving_network.vpc_id)) &&
      length(distinct(var.serving_network.subnet_ids)) >= 2 &&
      length(distinct(var.serving_network.nlb_subnet_ids)) >= 2 &&
      (var.member_transit == null ? (
        var.serving_network.vpc_id == var.vpc_id && var.serving_network.member_attachment_id == null
        ) : (
        var.serving_network.vpc_id != var.vpc_id && can(regex("^tgw-attach-[0-9a-f]+$", var.serving_network.member_attachment_id))
      ))
    )
    error_message = "Use home subnets for bootstrap, or a member serving VPC with its accepted attachment when member transit is configured."
  }
}

variable "ingress" {
  description = <<-EOT
    The cell ingress serves pgwire and HTTP/2 on TCP 5432.
    Supply the PEM anchors for workload pool certificates
    (client_ca_pem defaults to the cell CA), and the private DNS zone and Store suffix.
    Clients name pool p as p.<hostname> through a wildcard record in their VPC.
    A null dns.zone_id publishes no direct name: every client then uses an endpoint in its own VPC.
    endpoint_service creates the Store PrivateLink service. Only exact IAM roles can request endpoints.
    endpoint_principals names them all here. When null, each modules/store-endpoint adds its own role.
  EOT
  type = object({
    client_ca_pem       = optional(string)
    endpoint_service    = optional(bool, false)
    endpoint_principals = optional(set(string))
    dns = object({
      zone_id  = optional(string)
      hostname = string
    })
  })
  validation {
    condition = var.ingress.endpoint_principals == null ? true : (
      length(var.ingress.endpoint_principals) > 0 && alltrue([for principal in var.ingress.endpoint_principals :
        can(regex("^arn:${local.partition}:iam::[0-9]{12}:role/([a-zA-Z0-9+=,.@_-]+/)*[a-zA-Z0-9+=,.@_-]{1,64}$", principal))
      ])
    )
    error_message = "Name each PrivateLink endpoint provisioning role by its exact IAM role ARN in the cell partition."
  }
  validation {
    condition     = var.ingress.endpoint_service || (var.ingress.endpoint_principals == null && var.ingress.dns.zone_id != null)
    error_message = "Without an endpoint service, supply the direct DNS zone and no endpoint principals."
  }
  validation {
    condition = (
      length(var.ingress.dns.hostname) <= 189 &&
      can(regex("^([a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?\\.)+[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$", var.ingress.dns.hostname))
    )
    error_message = "Supply the cell's client hostname as two or more lowercase DNS labels with room for a pool label."
  }
}

variable "ingress_tasks" {
  description = "The ingress service's CPU target tracking range and task size, each the capacity tier's where it is null."
  type = object({
    min    = optional(number)
    max    = optional(number)
    cpu    = optional(number)
    memory = optional(number)
  })
  default  = {}
  nullable = false
  validation {
    condition     = alltrue([for size in values(var.ingress_tasks) : size == null ? true : size >= 1 && floor(size) == size])
    error_message = "Give whole positive ingress task counts and sizes."
  }
}

variable "node_configuration_secret" {
  description = "Optional node engine settings for every pool (the `engine` mapping of a node's configuration document), as a Secrets Manager selector or SSM parameter ARN that the cell's node execution role reads. Keep its `domainStorage` section equal to the one the cell renders; it names no medium. It states no `authn`: nodes take `configured_access`, and a node whose secret also states `authn` refuses to start."
  type        = string
  default     = null
}

variable "secrets_kms_key_arns" {
  description = "KMS keys the node execution role may decrypt `node_configuration_secret` with."
  type        = list(string)
  default     = []
  nullable    = false
}

variable "allow_domain_rebind" {
  description = "Break-glass: let the cell's control role delete any pool's storage-domain binding in the registers bucket, so that a pool bound to the wrong domain can be rebound by its next node. Keep false except during that repair."
  type        = bool
  default     = false
  nullable    = false
}

variable "tags" {
  type    = map(string)
  default = {}
}
