output "cell_endpoint" {
  description = "Direct Store endpoint in the serving VPC. A client reaches pool `p` as `p.<host>` on `port`. Attach only store_client_security_group_id to authorized clients there."
  value = {
    host                           = var.ingress.dns.hostname
    port                           = local.edge_port
    vpc_id                         = var.serving_network.vpc_id
    store_client_security_group_id = aws_security_group.store_client.id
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

output "ca_bundle" {
  description = "The PEM trust anchors of the cell: what a client and an operator verify the cell's certificates with."
  value       = local.trust
}

output "genesis_databases" {
  description = "Map from <role>/<pool_class> to { database_id, pool, name } for the databases the control process commissions. The pool is the initial route."
  value       = tomap(local.genesis_databases)
}

output "pool_retirement_status" {
  description = "Every pool of the cell by its full name: `state` is `serving` or `retired`, and `position` that of its retirement receipt, null while it serves. A pool that drains is `serving` here; RTDB's operator service tells a drain."
  value = merge(
    { for name in local.serving_pools : name => { state = "serving", position = tonumber(null) } },
    { for name, receipt in var.retired_pools : name => { state = "retired", position = receipt.position } },
  )
}

output "alert_rules" {
  description = "The Prometheus alert rules of this RTDB revision, for the workspace that takes `keepers.metrics`: `rtdb` for its processes and `logkeeper` for the keepers. Each is the YAML text that the `data` of an `aws_prometheus_rule_group_namespace` takes."
  value = {
    rtdb      = file("${path.module}/../../../monitoring/rtdb-alerts.yml")
    logkeeper = file("${path.module}/../../../monitoring/logkeeper-alerts.yml")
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

output "recovery_partner_source" {
  description = "What a commissioned partner Cell takes unchanged as its `recovery_source`. Null without `recovery_partners`."
  value = length(var.recovery_partners) == 0 ? null : {
    cell                = var.cell
    account             = local.account
    domain              = local.domain
    witness_table       = aws_dynamodb_table.recovery_witness.name
    history_bucket      = aws_s3_bucket.recovery_history.bucket
    replica_key_bucket  = aws_s3_bucket.replica_keys.bucket
    replica_kms_key_arn = aws_kms_replica_key.domain.arn
    reader_role_arn     = one(aws_iam_role.declared_loss_reader[*].arn)
    trust_pem           = local.trust
    retired_ca_pem      = var.retired_ca_pem
  }
}

output "operator" {
  description = <<-EOT
    What an operator of the cell needs for RTDB's own commands, and nothing that a client or a deployer reads. `port` is
    the operator port on each Control replica, `roles` the home-account issuance roles and `identity_url` the issuer.
    `deployment` is the `--config` document of `rtdb bind-pool-domain` and `rtdb move-domain-media`, and
    `keeper_refreshes` the input of `aws autoscaling start-instance-refresh --cli-input-json` for each zone (README,
    "Keepers").
  EOT
  value = {
    port             = local.operator_port
    roles            = { for name, role in aws_iam_role.operator : name => role.arn }
    identity_url     = local.identity_url
    deployment       = local.deployment
    keeper_refreshes = module.keepers.keeper_refreshes
  }
}
