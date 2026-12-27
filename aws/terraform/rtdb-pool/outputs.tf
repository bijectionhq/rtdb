output "pool" {
  description = "The pool's name, its client endpoint `<pool>.<client hostname>`, its task roles and its ECS services."
  value = {
    name       = var.pool
    account    = local.account
    endpoint   = "${var.pool}.${var.cell.network.client_hostname}"
    task_roles = { for role, task_role in aws_iam_role.unit : role => task_role.arn }
    services   = { for role, service in aws_ecs_service.unit : role => service.name }
  }

  precondition {
    condition     = alltrue([for bytes in values(local.inline_policy_bytes) : bytes <= 10240])
    error_message = "The inline policies of a role are longer than the 10240 characters that IAM accepts: ${jsonencode(local.inline_policy_bytes)}. Shorten the cell's name, cell, storage.domain or storage.prefix, the pool's name, or the lists of secrets."
  }
}
