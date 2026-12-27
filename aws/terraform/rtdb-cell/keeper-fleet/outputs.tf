output "cluster" {
  description = "The cluster these keepers serve, which is the RTDB cell."
  value       = var.cluster
}

output "keeper_role_arn" {
  description = "The keepers' instance role."
  value       = aws_iam_role.keeper.arn
}

output "keeper_security_group_id" {
  description = "The keepers' security group (TCP 5448 from clients)."
  value       = aws_security_group.keeper.id
}

output "keeper_groups" {
  description = "Each regional Availability Zone ID's Auto Scaling group."
  value       = { for zone, group in aws_autoscaling_group.keeper : zone => group.name }
}

output "keeper_refreshes" {
  description = "The input of `aws autoscaling start-instance-refresh --cli-input-json` for each regional Availability Zone ID. Start one zone at a time. The refresh stops by itself when a keeper of any zone is not back."
  value = { for zone, group in aws_autoscaling_group.keeper : zone => jsonencode({
    AutoScalingGroupName = group.name
    Preferences = {
      ScaleInProtectedInstances = "Refresh"
      SkipMatching              = false
      # No `AutoRollback`: a rollback starts more replacements, which wait for the
      # same thing, and Auto Scaling has none for a group on `$Default`.
      AlarmSpecification = { Alarms = [aws_cloudwatch_composite_alarm.refresh.alarm_name] }
    }
  }) }
  # The hook is what makes a replacement wait until it serves.
  depends_on = [aws_autoscaling_lifecycle_hook.serves]
}

output "keeper_image" {
  description = "The digest-pinned image embedded in the keeper launch template."
  value       = local.keeper_image
}

output "registers" {
  description = "Logkeeper's registers bucket of the cluster and the keepers' prefix in it. Nodes read keeper hint buckets under `keeper_prefix` (`hint/<cluster>/`) to choose segment members."
  value = {
    bucket_name   = var.registers_bucket_name
    bucket_arn    = local.registers_arn
    keeper_prefix = local.keeper_prefix
  }
}

output "timings" {
  description = "The keepers' timings. A node with a longer `quiet_ms` (`q`) can start no segment. RTDB publishes them in its `keepers` output."
  value       = var.timings
}

output "ca_certificate" {
  description = "PEM trust bundle of the cell CA."
  value       = var.issuer.cell_ca_pem
}

output "metrics" {
  description = "The keeper hosts' agent image, the workspace's region and its remote write URL, or null without `metrics`."
  value       = local.metrics
}
