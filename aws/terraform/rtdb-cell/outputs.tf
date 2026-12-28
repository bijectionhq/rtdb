# What a caller may know of a cell. Everything else, such as a bucket, a table, a key, a role or an Auto Scaling group, is
# the module's own, and a caller that needs one lacks a feature of the module.

output "ingress_endpoint" {
  description = <<-EOT
    Where a client reaches the cell. Pool `p` is `p.<host>` on `port`. In the serving VPC, attach
    `store_client_security_group_id` to authorized clients only. `private_link` is the `service` of
    modules/store-endpoint in each other approved client VPC, and null unless ingress.endpoint_service is set. `databases`
    maps <role>/<pool_class> to { database_id, pool, name } for the databases the control process commissions; the pool is
    the initial route.
  EOT
  value = {
    host                           = var.ingress.dns.hostname
    port                           = local.edge_port
    store_client_security_group_id = aws_security_group.store_client.id
    private_link = one([for service in aws_vpc_endpoint_service.store : {
      id   = service.id
      name = service.service_name
      host = var.ingress.dns.hostname
      port = local.edge_port
    }])
    databases = tomap(local.genesis_databases)
  }
  depends_on = [aws_vpc_security_group_ingress_rule.nlb, aws_vpc_security_group_egress_rule.store_client]
}

output "ca_bundle" {
  description = "The PEM trust anchors of the cell: what a client and an operator verify the cell's certificates with."
  value       = local.trust
}

output "operator_endpoint" {
  description = "Where RTDB's operator commands connect: `port` on each Control replica, and `identity_url`, the issuer of an operator's certificate. A named operator assumes the role `rtdb.<cell>.operator.<name>` first."
  value = {
    port         = local.operator_port
    identity_url = local.identity_url
  }
}

output "alert_rules" {
  description = "The Prometheus alert rules of this cell, for the workspace of `keepers.metrics`: `rtdb` for its processes, with a RtdbPoolSilent for each that has to report, and `logkeeper` for Logkeeper's unmodified upstream rules. Each is the YAML text that the `data` of an `aws_prometheus_rule_group_namespace` takes. Load it as it is."
  value = {
    rtdb      = local.rtdb_alerts
    logkeeper = var.alert_definitions.keepers
  }
  precondition {
    condition     = sha256(var.alert_definitions.keepers) == module.keepers.alert_rules.sha256
    error_message = "Supply the unmodified alert rules from the Logkeeper revision pinned in keepers.tf."
  }
  # A rule that misses a process comes after the process.
  depends_on = [aws_ecs_service.control, module.pool, module.member_1, module.member_2, module.member_3, module.member_4]
}

output "health_outputs" {
  description = <<-EOT
    What the cell runs. `pools` has every pool by its full name: `state` is `serving` or `retired`, and `position` that of
    its retirement receipt, null while it serves. A pool that drains is `serving` here; RTDB's operator service tells a
    drain. `keeper_zones` are the Availability Zone IDs that each have to have a live keeper.
    `keeper_endpoints` maps each keeper UUID to its zone and IPv6 addresses at the last refresh.
  EOT
  value = {
    pools = merge(
      { for name in local.serving_pools : name => { state = "serving", position = tonumber(null) } },
      { for name, receipt in var.retired_pools : name => { state = "retired", position = receipt.position } },
    )
    keeper_zones     = local.keeper_zones
    keeper_endpoints = module.keepers.keeper_endpoints
  }
}

output "recovery_partner_endpoint" {
  description = "What a commissioned partner Cell takes unchanged as its `recovery_source`: a text that only RTDB's module reads. Null without `recovery_partners`. A Cell that ships nothing has no pool signers to give, and its partner refuses the text."
  value = length(var.recovery_partners) == 0 ? null : jsonencode({
    cell                = var.cell
    account             = local.account
    domain              = local.domain
    witness_table       = aws_dynamodb_table.recovery_witness.name
    history_bucket      = aws_s3_bucket.recovery_history.bucket
    replica_key_bucket  = aws_s3_bucket.replica_keys.bucket
    replica_kms_key_arn = aws_kms_replica_key.domain.arn
    reader_role_arn     = one(aws_iam_role.declared_loss_reader[*].arn)
    pool_signers        = try(var.recovery_node.pool_signers, {})
  })
}
