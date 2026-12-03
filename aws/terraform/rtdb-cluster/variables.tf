variable "name" {
  description = "Cluster name, unique within this AWS account and region."
  type        = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,25}$", var.name))
    error_message = "Use 1–26 lowercase letters, digits or hyphens, starting with a letter."
  }
}

variable "image" {
  description = "Immutable Linux ARM64 image reference: the `rtdb` runtime image in default mode, the `rtdb-multi` image in Multi mode."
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
  description = "Routed private subnets for the nodes and their internal Flight endpoint."
  type        = list(string)
  validation {
    condition     = length(distinct(var.private_subnet_ids)) >= 2
    error_message = "Supply private subnets in at least two availability zones."
  }
}

variable "client_security_group_ids" {
  description = "Map from stable client names to security group IDs allowed to connect to Flight."
  type        = map(string)
  validation {
    condition     = length(var.client_security_group_ids) > 0
    error_message = "Supply at least one Flight client security group."
  }
}

variable "mode" {
  description = "Default runs the Kafka driver. Multi runs `rtdb-multi node` cell processes."
  type        = string
  default     = "default"
  validation {
    condition     = contains(["default", "multi"], var.mode)
    error_message = "RTDB mode must be default or multi."
  }
}

variable "node_count" {
  type    = number
  default = 1
  validation {
    condition     = var.node_count >= 1 && floor(var.node_count) == var.node_count
    error_message = "Supply a positive whole number of RTDB nodes."
  }
}

variable "bucket" {
  description = "Name of an existing, dedicated RTDB object bucket in this region. This module manages its default encryption configuration."
  type        = string
}

variable "kms_key" {
  description = "ARN of the KMS key for RTDB storage encryption."
  type        = string
}

variable "tls" {
  description = "Internal Flight hostname, private DNS zone and matching ACM certificate."
  type = object({
    hostname        = string
    zone_id         = string
    certificate_arn = string
  })
  nullable = false
}

variable "root_password_secret" {
  description = "ECS Secrets Manager selector for the RTDB root password. Use a bare secret ARN or pin a version."
  type        = string
}

variable "multi_configuration_secret" {
  description = "Optional ECS Secrets Manager selector whose value is the complete Multi node YAML, including its domainStorage section."
  type        = string
  default     = null
  validation {
    condition = var.multi_configuration_secret == null || can(regex(
      "^arn:[a-z0-9-]+:secretsmanager:[a-z0-9-]+:[0-9]{12}:secret:[A-Za-z0-9/_+=.@-]+-[A-Za-z0-9]{6}(:[^:\\r\\n]*:([^:\\r\\n]*:|:[^:\\r\\n]*))?$",
      var.multi_configuration_secret
    ))
    error_message = "Supply an ECS Secrets Manager selector for the Multi configuration."
  }
}

variable "native_dependent_custody" {
  description = "Optional Multi-only private EFS profile mount and ingress for the native dependent custody transport."
  type = object({
    file_system_arn  = string
    access_point_arn = string
    ingress = optional(object({
      port                      = number
      source_security_group_ids = set(string)
    }))
  })
  default = null

  validation {
    condition = var.native_dependent_custody == null || try(
      can(regex("^arn:[a-z0-9-]+:elasticfilesystem:[a-z0-9-]+:[0-9]{12}:file-system/fs-[0-9a-f]+$", var.native_dependent_custody.file_system_arn)) &&
      can(regex("^arn:[a-z0-9-]+:elasticfilesystem:[a-z0-9-]+:[0-9]{12}:access-point/fsap-[0-9a-f]+$", var.native_dependent_custody.access_point_arn)) &&
      slice(split(":", var.native_dependent_custody.file_system_arn), 0, 5) == slice(split(":", var.native_dependent_custody.access_point_arn), 0, 5) &&
      (var.native_dependent_custody.ingress == null || try(
        var.native_dependent_custody.ingress.port == floor(var.native_dependent_custody.ingress.port) &&
        var.native_dependent_custody.ingress.port >= 1024 &&
        var.native_dependent_custody.ingress.port <= 65535 &&
        !contains([3000, 3001], var.native_dependent_custody.ingress.port) &&
        length(var.native_dependent_custody.ingress.source_security_group_ids) > 0 &&
        alltrue([for group in var.native_dependent_custody.ingress.source_security_group_ids :
          can(regex("^sg-([a-f0-9]{8}|[a-f0-9]{17})$", group))
        ]), false
      )), false
    )
    error_message = "Native dependent custody needs a private EFS file system and access point, and any ingress needs a dedicated TCP port and source security groups."
  }
}

variable "original_private_replay_approvals" {
  description = "Optional read-only EFS projection from the independent Original replay approval publisher."
  type = object({
    file_system_arn                = string
    access_point_arn               = string
    mount_target_security_group_id = string
  })
  default = null

  validation {
    condition = var.original_private_replay_approvals == null || try(
      can(regex("^arn:[a-z0-9-]+:elasticfilesystem:[a-z0-9-]+:[0-9]{12}:file-system/fs-[0-9a-f]+$", var.original_private_replay_approvals.file_system_arn)) &&
      can(regex("^arn:[a-z0-9-]+:elasticfilesystem:[a-z0-9-]+:[0-9]{12}:access-point/fsap-[0-9a-f]+$", var.original_private_replay_approvals.access_point_arn)) &&
      slice(split(":", var.original_private_replay_approvals.file_system_arn), 0, 5) == slice(split(":", var.original_private_replay_approvals.access_point_arn), 0, 5) &&
      can(regex("^sg-([a-f0-9]{8}|[a-f0-9]{17})$", var.original_private_replay_approvals.mount_target_security_group_id)),
      false
    )
    error_message = "Original replay approvals need a dedicated private EFS access point and mount target security group."
  }
}

variable "kafka_bootstrap" {
  description = "Comma-separated bootstrap endpoints for default mode."
  type        = string
  default     = null
}

variable "kafka_topic" {
  description = "Default-mode source topic. Provision this topic and its -replica topic before starting the cluster."
  type        = string
  default     = null
}

variable "multi_cell" {
  description = "Multi-only: the cell directory, journal, node identity and cell limits each `rtdb-multi node` joins with. Supply identity_url, or a certificate and private-key secret for a single node."
  type = object({
    table              = string
    journal_id         = string
    trust_secret       = string
    identity_url       = optional(string)
    certificate_secret = optional(string)
    private_key_secret = optional(string)
    limits = object({
      q_cell_ms        = number
      quota_bytes      = number
      max_record_bytes = number
      max_batch_bytes  = number
    })
  })
  default = null

  validation {
    condition = var.multi_cell == null || try(
      can(regex("^dynamodb:[A-Za-z0-9_.-]{3,255}$", var.multi_cell.table)) &&
      can(regex("^[0-9a-f]{1,32}$", var.multi_cell.journal_id)) &&
      (var.multi_cell.identity_url == null ?
        var.multi_cell.certificate_secret != null && var.multi_cell.private_key_secret != null :
        can(regex("^https://[^'\\s]+$", var.multi_cell.identity_url)) && var.multi_cell.certificate_secret == null && var.multi_cell.private_key_secret == null
      ) &&
      alltrue([for limit in values(var.multi_cell.limits) : limit >= 1 && floor(limit) == limit]),
      false
    )
    error_message = "Name a dynamodb:NAME directory table and a hex journal ID, supply either identity_url or both certificate_secret and private_key_secret, and give whole positive cell limits."
  }
}

variable "domain_storage" {
  description = "Multi-only `domainStorage` settings: the storage domain and optional object prefix in `bucket`, and the domain's key service. The default node configuration reads them from the task environment."
  type = object({
    domain = string
    prefix = optional(string)
    key_service = object({
      primary_bucket = string
      replica_bucket = string
      kms_key_arn    = string
      replica_kms_key_arn = string
    })
  })
  default = null

  validation {
    condition     = var.domain_storage == null || try(can(regex("^[a-z0-9-]{1,63}$", var.domain_storage.domain)), false)
    error_message = "Name the storage domain with 1 to 63 lowercase letters, digits or hyphens."
  }
}

variable "journal_client_security_group_id" {
  description = "Existing security group attached to RTDB nodes and admitted by the Logkeeper module."
  type        = string
  default     = null
}

variable "tags" {
  type    = map(string)
  default = {}
}
