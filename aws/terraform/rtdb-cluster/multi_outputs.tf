output "multi_ingress_endpoint" {
  description = "Multi mode: the public ingress address, its pgwire port and, when enabled, its Flight port."
  value = !local.multi_services ? null : {
    host   = try(local.multi_config.ingress.dns.hostname, null) != null ? local.multi_config.ingress.dns.hostname : aws_lb.multi_ingress[0].dns_name
    pgwire = local.multi_pgwire_port
    flight = local.multi_flight ? 443 : null
  }
}

output "multi_task_roles" {
  description = "Multi mode: the task role ARN of each service. A supplied issuance function's resource policy must allow each to call its URL (the module's own function already does); the domain KMS key policy must allow node, worker and reconcile."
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
