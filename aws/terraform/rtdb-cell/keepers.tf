# Logkeeper owns placement and keeper membership. The cell supplies private subnets,
# the client security groups, the log's registers and the key homes for its scopes.
# Keepers have no access to RTDB's registers or KMS keys.
# The cell's ingress precondition checks these same keeper subnets for private IPv6 in the serving VPC.
#
# The fleet and its image (`keepers.image_digest`) have a Logkeeper revision of their own. The release manifest names
# both with their contract version (rust/release/release-manifest.schema.json), and its producer refuses one that the
# linked client does not accept.

module "keepers" {
  source = "./keeper-fleet"

  name                  = var.name
  cluster               = var.cell
  vpc_id                = var.serving_network.vpc_id
  private_subnet_ids    = var.keepers.subnet_ids
  keepers_per_zone      = local.keeper_hosts.per_zone
  instance_type         = local.keeper_hosts.instance_type
  ami_id                = var.keepers.ami_id
  image_repository_name = var.keepers.image_repository_name
  image_digest          = var.keepers.image_digest
  client_security_group_ids = {
    node     = aws_security_group.role["node"].id
    follower = aws_security_group.role["follower"].id
  }
  trusted_prefix_list_ids = toset([var.trusted_prefix_lists.ipv6])
  registers_bucket_name   = aws_s3_bucket.log_registers.bucket
  retired_ca              = var.retired_ca_pem
  packages_prebaked       = var.keepers.packages_prebaked
  metrics                 = var.keepers.metrics == null ? null : merge(var.keepers.metrics, { agent_port = local.metrics_agent_port })

  retained_alarm_topic_arn = var.keepers.retained_alarm_topic_arn
  leave_max_segments       = var.keepers.leave_max_segments

  key_buckets = {
    (local.domain) = {
      primary          = aws_s3_bucket.primary_log_keys.bucket
      secondary        = aws_s3_bucket.replica_log_keys.bucket
      secondary_region = data.aws_region.replica.region
    }
  }
  issuer = {
    url          = local.identity_url
    function_arn = local.issuer_arn
    https_ca_pem = var.issuer_https_ca_pem
    cell_ca_pem  = local.trust
  }
  timings = {
    quiet_ms            = coalesce(var.keepers.max_q_ms, var.keepers.q_ms)
    segment_expiry_secs = var.keepers.segment_expiry_secs
  }
  depends_on = [data.aws_ec2_managed_prefix_list.trusted]
}

locals {
  # The deployment names the regional AZ IDs of the keeper groups.
  keeper_zones = sort(keys(module.keepers.keeper_groups))
}
