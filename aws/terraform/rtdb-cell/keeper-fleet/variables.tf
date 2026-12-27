variable "name" {
  description = "Name of this set of keepers, unique in the AWS account and region. One module instance deploys one cluster's keepers."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,30}$", var.name))
    error_message = "Use a lowercase name of 1–31 characters."
  }
}

variable "cluster" {
  description = <<-EOT
    The cluster these keepers serve, which is the RTDB cell: their certificates'
    `urn:logkeeper:cluster:<cluster>` and their hints under `hint/<cluster>/` in the registers bucket.
  EOT
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9-]{0,62}$", var.cluster))
    error_message = "Use 1–63 lowercase letters, digits or hyphens."
  }
}

variable "vpc_id" {
  description = "VPC for the keepers."
  type        = string
}

variable "private_subnet_ids" {
  description = "Private subnets, one per availability zone, at least three distinct zones (a segment's members are one keeper in each of three zones). Each gets its own Auto Scaling group."
  type        = list(string)

  validation {
    condition     = length(var.private_subnet_ids) >= 3 && length(distinct(var.private_subnet_ids)) == length(var.private_subnet_ids)
    error_message = "Supply at least three different private subnets."
  }
}

variable "keepers_per_zone" {
  description = <<-EOT
    Keepers in each zone's group. The group replaces a failed instance with a
    new keeper (a new identity on a fresh disk); nothing else changes the
    count. Every keeper is protected from scale-in: to shrink, an operator
    terminates a chosen keeper (README).
  EOT
  type        = number
  default     = 2

  validation {
    condition     = var.keepers_per_zone >= 1 && floor(var.keepers_per_zone) == var.keepers_per_zone
    error_message = "Use a whole number of at least 1."
  }
}

variable "client_security_group_ids" {
  description = "Security groups permitted to connect to TCP 5448: the nodes of the cluster's owner groups."
  type        = map(string)

  validation {
    condition     = length(var.client_security_group_ids) > 0
    error_message = "Supply at least one client security group."
  }
}

variable "trusted_prefix_list_ids" {
  description = "IPv6 managed prefix lists (gateway aggregates, Home) permitted to connect to TCP 5448. Member networking is IPv6 only (R128): an IPv4 prefix list is refused."
  type        = set(string)
  default     = []
  nullable    = false

  validation {
    condition     = alltrue([for id in var.trusted_prefix_list_ids : can(regex("^pl-[0-9a-f]+$", id))])
    error_message = "Each trusted prefix list is a managed prefix list ID (pl-...)."
  }
}

variable "peer_ipv6_cidrs" {
  description = "Peer IPv6 CIDR blocks permitted to connect to TCP 5448. Member networking is IPv6 only (R128): IPv4 and IPv4-mapped blocks are refused."
  type        = set(string)
  default     = []
  nullable    = false

  validation {
    condition = alltrue([for cidr in var.peer_ipv6_cidrs :
      can(cidrhost(cidr, 0)) && strcontains(cidr, ":") && !startswith(lower(cidr), "::ffff:")
    ])
    error_message = "Each peer CIDR must be an IPv6 CIDR block (not IPv4 or IPv4-mapped)."
  }
}

variable "instance_type" {
  description = "Qualified arm64 or x86_64 Nitro EC2 type with exactly one local NVMe SSD."
  type        = string
  default     = "i8g.large"
}

variable "ami_id" {
  description = "Qualified Amazon Linux 2023 AMI with cloud-init, matching the instance type architecture."
  type        = string
}

variable "image_repository_name" {
  description = "Logkeeper's private ECR repository in the AWS provider's account and region."
  type        = string
}

variable "image_digest" {
  description = "Immutable Logkeeper multi-platform image index digest embedded in the keeper launch template."
  type        = string

  validation {
    condition     = can(regex("^sha256:[0-9a-f]{64}$", var.image_digest))
    error_message = "Supply an immutable SHA-256 image digest."
  }
}

variable "metrics" {
  description = <<-EOT
    Where the keepers' metrics go: an Amazon Managed Service for Prometheus workspace, and the Prometheus v3 image, in
    the account's private ECR registry, that each host runs as an agent. The agent scrapes the keeper on loopback and
    sends over HTTPS, so no port opens. It listens on loopback at `agent_port`. Null sends nothing, and then no keeper
    alert can fire.
  EOT
  type = object({
    workspace_arn         = string
    image_repository_name = string
    image_digest          = string
    agent_port            = number
  })
  default = null

  validation {
    condition     = var.metrics == null || can(regex("^arn:[a-z0-9-]+:aps:[a-z0-9-]+:[0-9]{12}:workspace/ws-[a-z0-9-]+$", var.metrics.workspace_arn))
    error_message = "Give metrics.workspace_arn as the ARN of an Amazon Managed Service for Prometheus workspace."
  }
  validation {
    condition     = var.metrics == null || can(regex("^sha256:[0-9a-f]{64}$", var.metrics.image_digest))
    error_message = "Supply an immutable SHA-256 digest for metrics.image_digest."
  }
}

variable "retained_alarm_topic_arn" {
  description = "The SNS topic, in this region, that hears when a keeper's instance is retained, when a new keeper does not serve, and when each is over. Null tells nobody; an instance refresh still stops by these alarms."
  type        = string
  default     = null

  validation {
    condition     = var.retained_alarm_topic_arn == null || can(regex("^arn:[a-z0-9-]+:sns:[a-z0-9-]+:[0-9]{12}:[A-Za-z0-9_.-]+$", var.retained_alarm_topic_arn))
    error_message = "Give retained_alarm_topic_arn as an SNS topic ARN."
  }
}

variable "leave_max_segments" {
  description = "The most segments that may go on with two copies when a keeper leaves (`logkeeper leave --max-segments`). Null sets no limit; 0 waits until the keeper holds none."
  type        = number
  default     = null

  validation {
    condition     = var.leave_max_segments == null || try(var.leave_max_segments >= 0 && floor(var.leave_max_segments) == var.leave_max_segments, false)
    error_message = "Give leave_max_segments as a whole number of at least 0, or null."
  }
}

variable "issuer" {
  description = "The RTDB issuer function URL and ARN, its HTTPS trust anchors, and the cell's certificate trust anchors."
  type = object({
    url          = string
    function_arn = string
    https_ca_pem = string
    cell_ca_pem  = string
  })
}

variable "timings" {
  description = <<-EOT
    Keeper time limits and live segment capacity.
    - `quiet_ms`: the cluster's longest writer silence `q` that a keeper admits (the
      RTDB cell's `keepers.max_q_ms`, or its `q_ms`). A keeper refuses new segments of a node
      with a longer one, so raise it on the keepers of all zones before the
      nodes. Lower it in any order. At most 29849.
    - `segment_expiry_secs`: an empty segment with no append for this long
      becomes a tombstone. At least 60 × q; default 6 h. RTDB publishes this value as
      `keepers.segment_expiry_secs`.
    - `hint_ttl_secs`: how long a keeper hint stays live; republished every
      third of it.
    - `capacity`: most live segments a keeper holds (`Full` beyond).
  EOT
  type = object({
    quiet_ms            = number
    segment_expiry_secs = optional(number, 21600)
    hint_ttl_secs       = optional(number, 30)
    capacity            = optional(number, 1048576)
  })

  validation {
    condition = (
      var.timings.quiet_ms > 0 &&
      var.timings.segment_expiry_secs * 1000 >= 60 * var.timings.quiet_ms &&
      var.timings.hint_ttl_secs >= 3 && var.timings.hint_ttl_secs <= 120 &&
      var.timings.capacity > 0
    )
    error_message = "Use quiet_ms > 0, segment_expiry_secs ≥ 60 × quiet_ms / 1000, hint_ttl_secs from 3 to 120 and capacity > 0. A restarted keeper can wait hint_ttl_secs before it answers, and its unit must start within 240 s."
  }

  # The bound of the cell's `keepers.q_ms`. A node refuses the same value when it reads its deployment.
  validation {
    condition     = floor(var.timings.quiet_ms) == var.timings.quiet_ms && var.timings.quiet_ms <= 29849
    error_message = "Give timings.quiet_ms as whole milliseconds, at most 29849: a declared loss waits it out twice within its 120 s call."
  }
}

# ---------------------------------------------------------------------------
# The RTDB cell makes this bucket for Logkeeper alone. It holds no register of RTDB.
variable "registers_bucket_name" {
  description = "The log_registers.bucket_name output of RTDB's rtdb-cell module: the heads and the hints."
  type        = string
  nullable    = false
}

# The RTDB cell makes these buckets for the segment keys and their KEKs alone. Before a keeper drops a segment, it
# asks both whether they hold the permanent retirement marker of the segment's key.
variable "key_buckets" {
  description = "The two buckets of the log's key home for each scope whose segments these keepers hold, by the scope's name, which is an RTDB storage domain. A keeper reads the metadata of a segment key object only, so it needs no KMS permission."
  type = map(object({
    primary          = string
    secondary        = string
    secondary_region = string
  }))
  nullable = false

  validation {
    condition = (
      length(var.key_buckets) > 0 &&
      alltrue([for scope, home in var.key_buckets :
        home.primary != home.secondary && can(regex("^[a-z0-9-]{1,63}$", scope))
      ])
    )
    error_message = "Name at least one scope, each a storage domain of one to 63 lowercase letters, digits or hyphens, and two different key buckets for each."
  }
}

variable "quotas" {
  description = "How a keeper's connections, wire memory, segments, record memory and disk are divided, in percent. keeper_percent is the keepers' own lane of the connections and of the wire memory. scope_percent is the most that one scope has of the rest, over all its owner groups: a cell has one storage domain, so that is all of it. group_percent is the most that one owner group, a pool, has inside its scope, and null leaves it to the scope."
  type = object({
    keeper_percent = optional(number, 10)
    scope_percent  = optional(number, 100)
    group_percent  = optional(number, 75)
  })
  default  = {}
  nullable = false

  validation {
    condition = (
      alltrue([for percent in [var.quotas.keeper_percent, var.quotas.scope_percent, coalesce(var.quotas.group_percent, 1)] :
        floor(percent) == percent && percent >= 1
      ]) &&
      var.quotas.keeper_percent <= 50 && var.quotas.scope_percent <= 100 &&
      coalesce(var.quotas.group_percent, 1) <= var.quotas.scope_percent
    )
    error_message = "Use whole percents: keeper_percent of 1 to 50, scope_percent of 1 to 100, and group_percent of 1 to scope_percent."
  }
}

variable "packages_prebaked" {
  description = "Whether the AMI already includes the keeper host dependencies."
  type        = bool
  default     = false
}

variable "retired_ca" {
  description = "Historical anchors sent to keepers only for retained evidence."
  type = list(object({
    pem           = string
    retired_at_ms = number
  }))
  default  = []
  nullable = false
}
