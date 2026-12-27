output "pool_contract" {
  description = <<-EOT
    Everything a pool root of this cell takes (rtdb-pool `cell`): Control passes it
    unchanged to every `rtdb-pool` root it applies over this cell. `name`, `cell`, `region` and `vpc_id` place the
    home control resources; `cluster_arn`, `cluster_name`, serving `subnet_ids`, `security_groups` and
    `execution_roles` are for Cell-owned pools; `member_transit` identifies the gateway set and the routes a member network joins; `registers_arn` the
    registers bucket its roles' statements name, and `log_registers_arn` Logkeeper's; `node_roles` the pattern every pool's node role matches; `domain` the
    storage domain; `key_homes` RTDB's key home in each of its two buckets (a pool's due signing keys live under
    `due-signing/v1/<cell>/<pool>/`); `deployment`, `trust` and `launcher` the configuration every process runs on; `recovery_pool` the pool of the
    designated recovery node, null when the Cell ships nothing;
    `domain_storage` the engine's `domainStorage` timings; `configured_access` the cell's one access policy, which
    every pool's nodes take as their engine `authn` and Control records; `node_configuration_secret` the optional node
    engine settings other than `authn`; `grants` the storage statements of every pool's node, worker and follower roles (and the node's key home, which is a managed policy of its own, its disposal, and a partner Cell's designated recovery node's `recovery_node`);
    `client_hostname` the name under which clients reach pool `p` as `p.<client_hostname>`; `metrics` the workspace of
    `keepers.metrics`, for the agent beside each pool process, null when it is unset.
  EOT
  value = {
    name                       = var.name
    cell                       = var.cell
    region                     = local.region
    home_account               = local.account
    cell_account_pools_enabled = var.cell_accounts != null
    home_zones                 = zipmap(data.aws_availability_zones.current.zone_ids, data.aws_availability_zones.current.names)
    vpc_id                     = var.vpc_id
    cluster_arn                = aws_ecs_cluster.cell.arn
    cluster_name               = aws_ecs_cluster.cell.name
    subnet_ids                 = var.serving_network.subnet_ids
    security_groups            = { for role in ["node", "worker", "follower"] : role => aws_security_group.role[role].id }
    execution_roles            = { for role in ["node", "worker", "follower"] : role => aws_iam_role.execution[role].arn }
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
    registers_arn             = local.registers_arn
    log_registers_arn         = local.log_registers_arn
    node_roles                = local.node_pattern
    domain                    = local.domain
    key_homes                 = local.key_homes
    deployment                = local.deployment
    recovery_pool             = local.recovery_pool
    trust                     = local.trust
    launcher                  = local.launcher
    domain_storage            = local.domain_storage
    configured_access         = local.configured_access
    node_configuration_secret = var.node_configuration_secret
    grants = {
      node          = jsonencode(local.grants.node)
      node_keys     = jsonencode(local.grants.node_keys)
      worker        = jsonencode(local.grants.worker)
      follower      = jsonencode(local.grants.follower)
      node_disposal = jsonencode(local.grants.node_disposal)
      recovery_node = jsonencode(local.recovery_node_statements)
    }
    client_hostname = var.ingress.dns.hostname
    metrics = var.keepers.metrics == null ? null : {
      region           = module.keepers.metrics.region
      remote_write_url = module.keepers.metrics.remote_write_url
      workspace_arn    = var.keepers.metrics.workspace_arn
    }
  }
  precondition {
    condition     = alltrue([for bytes in values(local.inline_policy_bytes) : bytes <= 10240])
    error_message = "The inline policies of a role are longer than the 10240 characters that IAM accepts: ${jsonencode(local.inline_policy_bytes)}. Shorten name, cell or storage.domain, or the lists of node secrets."
  }
  depends_on = [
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
  ]
}

output "genesis_databases" {
  description = "Map from <role>/<pool_class> to { database_id, pool, name } for the databases the control process commissions. The pool is the initial route."
  value       = tomap(local.genesis_databases)
}

output "ingress_endpoint" {
  description = "Direct Store endpoint in the serving VPC. Attach only store_client_security_group_id to authorized clients."
  value = {
    host                           = var.ingress.dns.hostname
    port                           = local.edge_port
    nlb_security_group_id          = aws_security_group.nlb.id
    store_client_security_group_id = aws_security_group.store_client.id
    vpc_id                         = var.serving_network.vpc_id
  }
  depends_on = [aws_vpc_security_group_ingress_rule.nlb, aws_vpc_security_group_egress_rule.store_client]
}

output "store_endpoint_service" {
  description = "Pass to modules/store-endpoint in each approved client VPC. Null unless ingress.endpoint_service is set."
  value = one([for service in aws_vpc_endpoint_service.store : {
    id   = service.id
    name = service.service_name
    host = var.ingress.dns.hostname
    port = local.edge_port
  }])
}

output "identity" {
  description = <<-EOT
    The cell's identity. `url` and `function_arn` are the issuance function every process uses; `ca_arn` is the cell's
    AWS Private CA, `ca_certificate` its PEM certificate and chain (every process's trust anchors, and what clients and
    keepers trust), and `signing_algorithm` the algorithm its certificates are signed with. The CA is in short-lived
    mode: what it issues lives at most 7 days; nodes and workers hold 24-hour certificates and renew every 8 hours.
  EOT
  value = {
    url               = local.identity_url
    function_arn      = local.issuer_arn
    ca_arn            = local.ca_arn
    ca_certificate    = local.trust
    signing_algorithm = local.signing_algorithm
  }
}

output "registers" {
  description = "The cell's registers bucket and the `control` role, the only writer of the cell's routes."
  value = {
    bucket_name      = aws_s3_bucket.registers.bucket
    bucket_arn       = aws_s3_bucket.registers.arn
    control_role_arn = aws_iam_role.control.arn
  }
}

output "log_registers" {
  description = "Logkeeper's registers bucket: the heads, the keepers' hints and the pool directories. It holds no register of RTDB."
  value = {
    bucket_name = aws_s3_bucket.log_registers.bucket
    bucket_arn  = aws_s3_bucket.log_registers.arn
  }
}

output "role_patterns" {
  description = <<-EOT
    The ARN patterns of the cell's pool task roles, for `ArnLike` on `aws:PrincipalArn` in a policy outside this module.
    `node` matches every pool's node role. `members` has one pattern each for the node, worker and follower roles of the
    member accounts' pools, and is empty without `cell_accounts`. A member pattern holds the IAM variable
    `aws:PrincipalAccount`, so a member account matches only its own pools. Its administrator can still name a role so:
    the policy must also test the organization path and refuse the home account.
  EOT
  value = {
    node    = local.node_pattern
    members = local.member_role_patterns
  }
}

output "member_metrics_policy" {
  description = <<-EOT
    The resource policy that the workspace of `keepers.metrics` needs, as JSON for the `policy_document` of an
    `aws_prometheus_resource_policy`: it lets the node, worker and follower roles of the member accounts' pools write
    samples, each only as a pool of its own account. Null without `cell_accounts` or `keepers.metrics`. A caller that
    creates the workspace in the same apply decides a `count` from its own inputs, because the ARN is unknown until then.
  EOT
  value       = local.member_metrics_policy
}

output "alert_rules" {
  description = "The Prometheus alert rules of this RTDB revision, for the workspace that takes `keepers.metrics`: `rtdb` for its processes and `logkeeper` for the keepers. Each is the YAML text that the `data` of an `aws_prometheus_rule_group_namespace` takes."
  value = {
    rtdb      = file("${path.module}/../../../monitoring/rtdb-alerts.yml")
    logkeeper = file("${path.module}/../../../monitoring/logkeeper-alerts.yml")
  }
}

output "keepers" {
  description = "The composed Logkeeper module's serving VPC, zones, security group, role and timings. `refreshes` is the input of `aws autoscaling start-instance-refresh --cli-input-json` for each zone (README, \"Keepers\")."
  value = {
    vpc_id              = var.serving_network.vpc_id
    zones               = local.keeper_zones
    refreshes           = module.keepers.keeper_refreshes
    security_group_id   = module.keepers.keeper_security_group_id
    role_arn            = module.keepers.keeper_role_arn
    q_ms                = var.keepers.q_ms
    segment_expiry_secs = var.keepers.segment_expiry_secs
  }
}

output "storage" {
  description = "The storage domain's data, key and recovery history buckets and its multi-Region KMS key pair, and the two buckets and the key pair of the log's key home."
  value = {
    domain                       = local.domain
    data_bucket_name             = aws_s3_bucket.data.bucket
    data_bucket_arn              = aws_s3_bucket.data.arn
    primary_key_bucket_name      = aws_s3_bucket.primary_keys.bucket
    primary_key_bucket_arn       = aws_s3_bucket.primary_keys.arn
    replica_key_bucket_name      = aws_s3_bucket.replica_keys.bucket
    replica_key_bucket_arn       = aws_s3_bucket.replica_keys.arn
    recovery_history_bucket_name = aws_s3_bucket.recovery_history.bucket
    recovery_history_bucket_arn  = aws_s3_bucket.recovery_history.arn
    kms_key_arn                  = aws_kms_key.domain.arn
    replica_kms_key_arn          = aws_kms_replica_key.domain.arn
    log_primary_key_bucket_name  = aws_s3_bucket.primary_log_keys.bucket
    log_primary_key_bucket_arn   = aws_s3_bucket.primary_log_keys.arn
    log_replica_key_bucket_name  = aws_s3_bucket.replica_log_keys.bucket
    log_replica_key_bucket_arn   = aws_s3_bucket.replica_log_keys.arn
    log_kms_key_arn              = aws_kms_key.log.arn
    log_replica_kms_key_arn      = aws_kms_replica_key.log.arn
  }
}

output "security_groups" {
  description = "The Cell-owned security group for each process role in its serving or control VPC."
  value       = { for role, group in aws_security_group.role : role => group.id }
}

output "ingress_task_role_arn" {
  value = aws_iam_role.ingress.arn
}

output "declared_loss_reader_role_arn" {
  description = "This Cell's declared-loss reader role, which a commissioned partner names as its recovery_source.reader_role_arn; null with no partner."
  value       = one(aws_iam_role.declared_loss_reader[*].arn)
}

output "operator" {
  description = "Operator port on each Control replica and the home-account issuance roles."
  value = {
    port  = local.operator_port
    roles = { for name, role in aws_iam_role.operator : name => role.arn }
  }
}
