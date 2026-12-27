# The cell's keeper fleet places one keeper
# group per availability zone, mints each keeper's identity from the cell CA at first boot and advertises it under
# `hint/<cell>/` in Logkeeper's registers bucket. There is no roster: nodes choose a segment's members from those hints,
# one keeper per zone. Logkeeper owns the keepers' role and grants it its hints. Keepers hold no keys: they
# only ask both buckets of the log's key home whether a segment's key is retired before they drop the segment.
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
  pool_bindings           = local.keeper_pool_bindings
  packages_prebaked       = var.keepers.packages_prebaked
  metrics                 = var.keepers.metrics == null ? null : merge(var.keepers.metrics, { agent_port = local.metrics_agent_port })

  retained_alarm_topic_arn = var.keepers.retained_alarm_topic_arn
  leave_max_segments       = var.keepers.leave_max_segments

  key_buckets = {
    primary          = aws_s3_bucket.primary_log_keys.bucket
    secondary        = aws_s3_bucket.replica_log_keys.bucket
    secondary_region = data.aws_region.replica.region
    scopes           = [local.domain]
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
  # The zones the keepers run in, one group each: where nodes read keeper hints (the deployment's `keepers.zones`).
  keeper_zones = sort(keys(module.keepers.keeper_groups))
  # What the hosts read in RTDB's own registers bucket: the register that binds a pool to its storage domain. `rtdb-deploy`
  # renders the statements, and the pattern of the read is the register's name with a wildcard for the pool.
  keeper_binding_pattern = split("*", trimprefix(
    one([for statement in local.registers_policy.keeper : one(statement.Resource) if statement.Sid == "ReadKeeperPoolBindings"]), "${local.registers_arn}/",
  ))
  keeper_pool_bindings = {
    bucket = aws_s3_bucket.registers.bucket
    prefix = local.keeper_binding_pattern[0]
    suffix = local.keeper_binding_pattern[1]
    policy = jsonencode({ Version = "2012-10-17", Statement = local.registers_policy.keeper })
  }
}
