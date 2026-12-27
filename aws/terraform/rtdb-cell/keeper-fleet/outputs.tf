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
  description = "The keepers' timings. A node with a longer `quiet_ms` (`q`) can start no segment."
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
