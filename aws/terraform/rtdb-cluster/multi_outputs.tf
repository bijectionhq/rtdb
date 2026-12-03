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
  description = "Multi mode: the issuance function URL and ARN every process uses, and the cell CA's ARN when the module created it."
  value = !local.multi_services ? null : {
    url          = local.multi_identity_url
    function_arn = local.multi_issuer_arn
    ca_arn       = local.multi_own_identity ? aws_acmpca_certificate_authority.multi_cell[0].arn : local.multi_config.identity.ca_arn
  }
}

output "multi_registers" {
  description = "Multi mode: the cell's registers bucket (`head/`, `name/`, `member/`, `due/` per pool, `route/<cell>/`, `keeper/<cell>/`, `retire/<cell>/`) and the `control` role, the only writer of `route/<cell>/`."
  value = !local.multi_services ? null : {
    bucket_name      = aws_s3_bucket.multi_registers[0].bucket
    bucket_arn       = aws_s3_bucket.multi_registers[0].arn
    control_role_arn = aws_iam_role.multi_control[0].arn
  }
}

output "multi_logkeeper" {
  description = "Multi mode, for the Logkeeper module: the keeper task role; the key home the epoch keys live in, which is the storage domain's (its domain, its primary and secondary key buckets, the keepers' `keys/<domain>/logkeeper/` prefix, and the domain KMS key and its replica, which wrap them); the registers prefixes for keeper hints and for the operators' keeper retirements, which keepers only read; `q_ms`, the nodes' `--q-cell-ms`, which every keeper's `[segments].quiet_ms` must equal; and `segment_expiry_secs`, every keeper's `[segments].segment_expiry_secs`."
  value = !local.multi_services ? null : {
    keeper_role_arn       = aws_iam_role.multi_keeper[0].arn
    key_home_domain       = local.multi_domain
    primary_bucket_name   = aws_s3_bucket.primary_keys[0].bucket
    secondary_bucket_name = aws_s3_bucket.replica_keys[0].bucket
    key_prefix            = local.multi_keeper_key_root
    kms_key_arn           = aws_kms_key.domain[0].arn
    kms_replica_arn       = aws_kms_replica_key.domain[0].arn
    registers_bucket_name = aws_s3_bucket.multi_registers[0].bucket
    keeper_hints_prefix   = local.multi_keeper_prefix
    retire_prefix         = local.multi_retire_prefix
    q_ms                  = local.multi_config.logkeeper.q_ms
    segment_expiry_secs   = local.multi_config.logkeeper.segment_expiry_secs
  }
}
