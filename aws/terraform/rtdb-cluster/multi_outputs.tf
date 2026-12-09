output "multi_ingress_endpoint" {
  description = "Multi mode: the public ingress address, its pgwire port and, when enabled, its Flight port."
  value = !local.multi_services ? null : {
    host   = try(local.multi_config.ingress.dns.hostname, null) != null ? local.multi_config.ingress.dns.hostname : aws_lb.multi_ingress[0].dns_name
    pgwire = local.multi_pgwire_port
    flight = local.multi_flight ? 443 : null
  }
}

output "multi_task_roles" {
  description = "Multi mode: the task role ARN of each service. A supplied issuance function's resource policy must allow each to call its URL (the module's own function already does); the domain KMS key policy must allow node and worker."
  value       = { for role, task_role in aws_iam_role.multi : role => task_role.arn }
}

output "multi_security_groups" {
  description = "Multi mode: the security group of each service. Admit `node` as a Logkeeper client in the keeper module."
  value       = { for role, group in aws_security_group.multi : role => group.id }
}

output "multi_services" {
  description = "Multi mode: the ECS service name of each process."
  value       = { for role, service in aws_ecs_service.multi : role => service.name }
}

output "multi_identity" {
  description = <<-EOT
    Multi mode: the cell's identity. `url` and `function_arn` are the issuance function every process uses; `ca_arn`
    is the cell's AWS Private CA, `ca_certificate` its PEM certificate and chain (every process's trust anchors, and
    what clients and keepers trust), and `signing_algorithm` the algorithm its certificates are signed with. The CA is
    in short-lived mode: what it issues lives at most 7 days, so a keeper's certificate validity must be 7 days or
    less and keepers renew while running; nodes and workers hold 24-hour certificates and renew every 8 hours.
  EOT
  value = !local.multi_services ? null : {
    url               = local.multi_identity_url
    function_arn      = local.multi_issuer_arn
    ca_arn            = local.multi_own_identity ? aws_acmpca_certificate_authority.multi_cell[0].arn : local.multi_config.identity.ca_arn
    ca_certificate    = local.multi_trust
    signing_algorithm = local.multi_signing_algorithm
  }
}

output "multi_registers" {
  description = "Multi mode: the cell's registers bucket (`head/`, `name/`, `member/`, `due/` per pool, `route/<cell>/`, `hint/<cell>/`) and the `control` role, the only writer of `route/<cell>/`."
  value = !local.multi_services ? null : {
    bucket_name      = aws_s3_bucket.multi_registers[0].bucket
    bucket_arn       = aws_s3_bucket.multi_registers[0].arn
    control_role_arn = aws_iam_role.multi_control[0].arn
  }
}

output "multi_logkeeper" {
  description = "Multi mode, for the Logkeeper module: the registers bucket and the keepers' hints prefix, under which keepers advertise themselves; `zones`, the zones nodes read keeper hints in, where keepers must run; `q_ms`, the deployment's `keepers.quietMs`, which every keeper's `[segments].quiet_ms` must equal; and `segment_expiry_secs`, every keeper's `[segments].segment_expiry_secs`. The keepers' role is the Logkeeper module's own; it holds no keys and has no key-home access (IDEAL §0.1)."
  value = !local.multi_services ? null : {
    registers_bucket_name = aws_s3_bucket.multi_registers[0].bucket
    keeper_hints_prefix   = "hint/${local.multi_config.cell}/"
    zones                 = local.multi_config.logkeeper.zones
    q_ms                  = local.multi_config.logkeeper.q_ms
    segment_expiry_secs   = local.multi_config.logkeeper.segment_expiry_secs
  }
}
