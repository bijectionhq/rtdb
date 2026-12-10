output "pool" {
  description = "The pool's name, its client endpoint `<pool>.<client hostname>`, its task roles and its ECS services."
  value = {
    name       = var.pool
    account    = local.account
    endpoint   = "${var.pool}.${var.cell.client_hostname}"
    task_roles = { for role, task_role in aws_iam_role.unit : role => task_role.arn }
    services   = { for role, service in aws_ecs_service.unit : role => service.name }
  }
}
