# The cell's pools. The cell runs each one itself, in its home account or in a member account: a caller names a pool and
# its class, and never applies rtdb-pool or reads what it takes. An entry adds or resizes its own pool and changes
# nothing of the cell's policies or of another pool.
#
# A pool leaves in one way. RTDB retires it (`rtdb.operator.v1.Operator/RetirePool`) and answers with a `PoolRetired`
# receipt, and the caller moves the pool from `pools` to `retired_pools` with the receipt's position. The two
# `terraform_data` resources at the end keep every name for the life of the cell, as the closed journal of the pool does,
# so a plan fails where an entry goes without a receipt or a retired name comes back.

variable "pools" {
  description = <<-EOT
    The pools in the cell's home account, by name (README, "Pools"). `class` is a key of `pool_classes` and stays for the
    pool's life. `limits`, `node` and `worker` replace the class's values for this pool alone, `image` the cell's `image`.
    Bind a pool to the storage domain with `rtdb bind-pool-domain` before its entry is applied.
  EOT
  type = map(object({
    class = string
    image = optional(string)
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
    pgwire = optional(string, "served")
  }))
  default  = {}
  nullable = false
  validation {
    condition     = alltrue([for name in keys(var.pools) : can(regex("^[a-z0-9-]{1,63}$", name)) && !can(regex("^m-[0-9]{12}-", name)) && !contains(["control", "ingress", "keepers"], name)])
    error_message = "Name each home pool with lowercase letters, digits or hyphens. The names control, ingress and keepers and the form m-<account>- are reserved."
  }
}

variable "pool_classes" {
  description = <<-EOT
    The deployment's pool classes by name (README, "Pool classes"). RTDB gives no meaning to a class's name: it places a
    database only on a pool of the class its Create names. Each field not given is the `default` class's of
    `rtdb-pool/pool-classes.json`, which the release manifest publishes as `pool_classes`. No entry states the followers.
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
}

variable "member_accounts" {
  description = <<-EOT
    The member accounts that run pools of this cell, by provider slot: `member_1` to `member_4`, each under the provider
    alias of that name (README, "Cell accounts"). Terraform fixes a module's providers when it is written, so the slots
    are counted here. An account keeps its slot for life. `network` is the member VPC: its key in `member_transit.gateways`,
    its accepted attachment, its private subnets by physical AZ ID and its private route tables. The cell creates the
    account's security groups, routes and ECS cluster there. `pools` is as the cell's own `pools`; the cell names a pool
    `x` of it `m-<account>-x`. `node_configuration_secret` is needed where the cell states one.
  EOT
  type = map(object({
    account = string
    network = object({
      gateway                       = string
      vpc_id                        = string
      transit_gateway_attachment_id = string
      private_subnet_ids            = map(string)
      private_route_table_ids       = map(string)
    })
    node_configuration_secret = optional(string)
    secrets_kms_key_arns      = optional(set(string), [])
    pools = optional(map(object({
      class = string
      image = optional(string)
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
      pgwire = optional(string, "served")
    })), {})
  }))
  default  = {}
  nullable = false
  validation {
    condition     = alltrue([for slot in keys(var.member_accounts) : contains(["member_1", "member_2", "member_3", "member_4"], slot)])
    error_message = "Name each member account's provider slot: member_1, member_2, member_3 or member_4."
  }
  validation {
    condition = (
      alltrue([for member in values(var.member_accounts) : can(regex("^[0-9]{12}$", member.account))]) &&
      length(distinct([for member in values(var.member_accounts) : member.account])) == length(var.member_accounts)
    )
    error_message = "Give each member account once, by its twelve-digit id."
  }
  validation {
    condition     = length(var.member_accounts) == 0 || (var.cell_accounts != null && var.member_transit != null)
    error_message = "Configure cell_accounts and member_transit before a member account joins."
  }
}

variable "retired_pools" {
  description = <<-EOT
    The receipt of each retired pool by the pool's full name: the `position` of the `PoolRetired` that
    `rtdb.operator.v1.Operator/RetirePool` answered. The cell destroys the infrastructure of a pool only when its entry
    moves here from `pools`, and the entry stays for the life of the cell. The module cannot read RTDB's journal, so it
    takes the caller's word for the receipt.
  EOT
  type        = map(object({ position = number }))
  default     = {}
  nullable    = false
  validation {
    condition     = alltrue([for receipt in values(var.retired_pools) : try(receipt.position >= 0 && floor(receipt.position) == receipt.position, false)])
    error_message = "Give each retired pool the whole position of its PoolRetired receipt."
  }
  validation {
    condition = length(setintersection(keys(var.retired_pools), concat(keys(var.pools), flatten([
      for member in values(var.member_accounts) : [for name in keys(member.pools) : "m-${member.account}-${name}"]
    ])))) == 0
    error_message = "A retired pool runs no more: remove its entry from pools when it gets its receipt."
  }
}

locals {
  # The full names of the pools that run.
  serving_pools = toset(concat(keys(var.pools), flatten([
    for member in values(var.member_accounts) : [for name in keys(member.pools) : "m-${member.account}-${name}"]
  ])))

  # Everything a pool or a member network takes from the cell, as four contracts, and nothing outside this module reads
  # it. The limits and sizes of a pool are none of them: the pool takes those from its class.
  #   identity  which cell it is, and in which account and region.
  #   network   where a pool's processes run, and whom they reach.
  #   storage   the domain and its media. `key_buckets` is the two buckets of RTDB's key home, where a pool has its due
  #             signing keys and its session-state key, `recovery_pool` the pool of the designated recovery node or null,
  #             `grants` the storage statements of every pool's roles, and `domain_storage` the engine's settings.
  #   process   what each process starts with. `configured_access` is the one access policy that Control records and
  #             every node takes as its engine `authn`.
  pool_contract = {
    identity = {
      name         = var.name
      cell         = var.cell
      region       = local.region
      home_account = local.account
    }
    network = {
      cell_account_pools_enabled = var.cell_accounts != null
      home_zones                 = zipmap(data.aws_availability_zones.current.zone_ids, data.aws_availability_zones.current.names)
      vpc_id                     = var.vpc_id
      subnet_ids                 = var.serving_network.subnet_ids
      keeper_client_group        = var.keepers.client_security_group_id
      security_groups            = { for role in ["node", "worker", "follower"] : role => aws_security_group.role[role].id }
      trusted_prefix_lists       = var.trusted_prefix_lists
      member_transit = var.member_transit == null ? null : {
        gateways = {
          for key, gateway in local.member_gateways : key => {
            gateway_id = gateway.gateway_id
            peer_cidrs = gateway.peer_cidrs
          }
        }
        peer_cidrs = local.member_peer_cidrs
        ports      = { peer = local.peer_port, client = local.client_port }
      }
      client_hostname = var.ingress.dns.hostname
    }
    storage = {
      domain            = local.domain
      registers_arn     = local.registers_arn
      key_buckets       = local.key_buckets
      recovery_pool     = local.recovery_pool
      grants = {
        node          = jsonencode(local.grants.node)
        node_keys     = jsonencode(local.grants.node_keys)
        node_log      = jsonencode(local.grants.node_log)
        worker        = jsonencode(local.grants.worker)
        follower      = jsonencode(local.grants.follower)
        node_disposal = jsonencode(local.grants.node_disposal)
        recovery_node = jsonencode(local.recovery_node_statements)
      }
      domain_storage = local.domain_storage
    }
    process = {
      cluster_arn               = aws_ecs_cluster.cell.arn
      cluster_name              = aws_ecs_cluster.cell.name
      execution_roles           = { for role in ["node", "worker", "follower"] : role => aws_iam_role.execution[role].arn }
      launcher                  = local.launcher
      deployment                = local.deployment
      trust                     = local.trust
      configured_access         = local.configured_access
      node_configuration_secret = var.node_configuration_secret
      metrics = var.keepers.metrics == null ? null : {
        region           = local.region
        remote_write_url = local.metrics_remote_write_url
        workspace_arn    = var.keepers.metrics.workspace_arn
      }
    }
    # It orders the pools behind what they need (below): whoever reads the contract waits for it.
    prerequisites = terraform_data.pool_prerequisites.id
  }
}

# A pool starts after the policies, network rules and bucket settings that its processes check or use. A module-wide
# `depends_on` would also defer the pools' data sources to the apply, and then no plan could count their resources.
resource "terraform_data" "pool_prerequisites" {
  lifecycle {
    precondition {
      condition     = alltrue([for bytes in values(local.inline_policy_bytes) : bytes <= 10240])
      error_message = "The inline policies of a role are longer than the 10240 characters that IAM accepts: ${jsonencode(local.inline_policy_bytes)}. Shorten name, cell or storage.domain, or the lists of node secrets."
    }
  }
  depends_on = [
    aws_prometheus_resource_policy.members,
    aws_ram_principal_association.member_ou,
    aws_ram_resource_association.member_transit,
    aws_ram_resource_association.trusted_prefix_list,
    aws_ec2_transit_gateway_route.peer,
    aws_vpc_security_group_egress_rule.role_ipv6,
    aws_vpc_security_group_egress_rule.role_aws_https,
    aws_lambda_permission.member_url,
    aws_lambda_permission.member_invoke,
    aws_s3_bucket_policy.registers,
    aws_s3_bucket_policy.log_registers,
    aws_s3_bucket_lifecycle_configuration.data,
    aws_s3_bucket_policy.primary,
    aws_s3_bucket_policy.replica,
    aws_iam_role_policy_attachment.execution,
    aws_iam_role_policy.node_execution_secrets,
    aws_vpc_security_group_ingress_rule.peer,
    aws_vpc_security_group_ingress_rule.client,
    aws_vpc_security_group_ingress_rule.follower,
    aws_vpc_security_group_ingress_rule.worker_peer,
    aws_s3_bucket_lifecycle_configuration.registers,
    aws_s3_bucket_lifecycle_configuration.log_registers,
    aws_s3_bucket_server_side_encryption_configuration.registers,
    aws_s3_bucket_server_side_encryption_configuration.log_registers,
    aws_s3_bucket_server_side_encryption_configuration.primary,
    aws_s3_bucket_server_side_encryption_configuration.replica,
    aws_s3_bucket_server_side_encryption_configuration.recovery_serving,
    aws_s3_bucket_policy.recovery_serving,
    aws_dynamodb_resource_policy.recovery_witness,
    aws_dynamodb_resource_policy.recovery_witness_replica,
    module.keepers,
  ]
}

module "pool" {
  source   = "../rtdb-pool"
  for_each = var.pools

  nvme = local.cache_hosts == 0 ? null : (contains(var.nvme_cache.pools, each.key) ? {
    provider_name = one(aws_ecs_cluster_capacity_providers.cache[0].capacity_providers)
    host_memory   = data.aws_ec2_instance_type.cache[0].memory_size
    host_cpu      = data.aws_ec2_instance_type.cache[0].default_vcpus * 1024
    maximum_bytes = var.nvme_cache.maximum_bytes
  } : null)

  cell         = local.pool_contract
  pool         = each.key
  image        = coalesce(each.value.image, var.image)
  pool_classes = var.pool_classes
  class        = each.value.class
  limits       = each.value.limits
  node         = each.value.node
  worker       = each.value.worker
  pgwire       = each.value.pgwire
  tags         = var.tags
}

module "member_1" {
  source    = "./modules/member-account"
  for_each  = { for slot, member in var.member_accounts : slot => member if slot == "member_1" }
  providers = { aws = aws.member_1 }

  cell                      = local.pool_contract
  account                   = each.value.account
  network                   = each.value.network
  node_configuration_secret = each.value.node_configuration_secret
  secrets_kms_key_arns      = each.value.secrets_kms_key_arns
  image                     = var.image
  pool_classes              = var.pool_classes
  pools                     = each.value.pools
  tags                      = var.tags
}

module "member_2" {
  source    = "./modules/member-account"
  for_each  = { for slot, member in var.member_accounts : slot => member if slot == "member_2" }
  providers = { aws = aws.member_2 }

  cell                      = local.pool_contract
  account                   = each.value.account
  network                   = each.value.network
  node_configuration_secret = each.value.node_configuration_secret
  secrets_kms_key_arns      = each.value.secrets_kms_key_arns
  image                     = var.image
  pool_classes              = var.pool_classes
  pools                     = each.value.pools
  tags                      = var.tags
}

module "member_3" {
  source    = "./modules/member-account"
  for_each  = { for slot, member in var.member_accounts : slot => member if slot == "member_3" }
  providers = { aws = aws.member_3 }

  cell                      = local.pool_contract
  account                   = each.value.account
  network                   = each.value.network
  node_configuration_secret = each.value.node_configuration_secret
  secrets_kms_key_arns      = each.value.secrets_kms_key_arns
  image                     = var.image
  pool_classes              = var.pool_classes
  pools                     = each.value.pools
  tags                      = var.tags
}

module "member_4" {
  source    = "./modules/member-account"
  for_each  = { for slot, member in var.member_accounts : slot => member if slot == "member_4" }
  providers = { aws = aws.member_4 }

  cell                      = local.pool_contract
  account                   = each.value.account
  network                   = each.value.network
  node_configuration_secret = each.value.node_configuration_secret
  secrets_kms_key_arns      = each.value.secrets_kms_key_arns
  image                     = var.image
  pool_classes              = var.pool_classes
  pools                     = each.value.pools
  tags                      = var.tags
}

# Every pool that ever ran. Its entry goes only with the whole cell (README, "Retire a pool").
resource "terraform_data" "commissioned_pool" {
  for_each = setunion(local.serving_pools, keys(var.retired_pools))
  input    = each.key
  lifecycle {
    prevent_destroy = true
  }
}

# Every receipt. A retirement is permanent and its position never changes, so a changed one is refused as well.
resource "terraform_data" "retired_pool" {
  for_each         = var.retired_pools
  input            = each.key
  triggers_replace = each.value.position
  lifecycle {
    prevent_destroy = true
  }
}
