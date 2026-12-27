# The cell's keeper fleet places one keeper
# group per availability zone, mints each keeper's identity from the cell CA at first boot and advertises it under
# `hint/<cell>/` in Logkeeper's registers bucket. There is no roster: nodes choose a segment's members from those hints,
# one keeper per zone. Logkeeper owns the keepers' role and grants it its hints. Keepers hold no keys: they
# only ask both buckets of the log's key home whether a segment's key is retired before they drop the segment.
# The cell's ingress precondition checks these same keeper subnets for private IPv6 in the serving VPC.
#
# The module's revision is the Logkeeper revision RTDB's Cargo.lock pins; the release manifest names both, with the
# keeper image digest (`keepers.image_digest`) that this revision of RTDB was released with
# (rust/release/release-manifest.schema.json). The manifest producer refuses a `ref` that differs from Cargo.lock.

module "keepers" {
  source = "./keeper-fleet"

  name                  = var.name
  cell                  = var.cell
  vpc_id                = var.serving_network.vpc_id
  private_subnet_ids    = var.keepers.subnet_ids
  keepers_per_zone      = var.keepers.per_zone
  instance_type         = var.keepers.instance_type
  ami_id                = var.keepers.ami_id
  image_repository_name = var.keepers.image_repository_name
  image_digest          = var.keepers.image_digest
  client_security_group_ids = {
    node     = aws_security_group.role["node"].id
    follower = aws_security_group.role["follower"].id
  }
  trusted_prefix_list_ids = toset([var.trusted_prefix_lists.ipv6])
  registers_bucket_name   = aws_s3_bucket.log_registers.bucket
  storage_domain          = local.domain
  retired_ca              = var.retired_ca_pem
  pool_bindings           = local.keeper_pool_bindings
  packages_prebaked       = var.keepers.packages_prebaked
  metrics                 = var.keepers.metrics

  retained_alarm_topic_arn = var.keepers.retained_alarm_topic_arn
  leave_max_segments       = var.keepers.leave_max_segments

  key_buckets = {
    primary          = aws_s3_bucket.primary_log_keys.bucket
    secondary        = aws_s3_bucket.replica_log_keys.bucket
    secondary_region = data.aws_region.replica.region
  }
  issuer = {
    url          = local.identity_url
    function_arn = local.issuer_arn
    https_ca_pem = var.issuer_https_ca_pem
    cell_ca_pem  = local.trust
  }
  timings = {
    quiet_ms            = var.keepers.q_ms
    segment_expiry_secs = var.keepers.segment_expiry_secs
  }
  depends_on = [data.aws_ec2_managed_prefix_list.trusted]
}

locals {
  # The zones the keepers run in, one group each: where nodes read keeper hints (the deployment's `keepers.zones`).
  keeper_zones = sort(keys(module.keepers.keeper_groups))
  # The register that binds a pool to its storage domain, `<prefix><pool><suffix>` in RTDB's registers bucket
  # (`ControlFamily::PoolDomain`). `keeper.sh` lists the pools and reads each binding before it starts a keeper.
  keeper_pool_bindings = {
    bucket = aws_s3_bucket.registers.bucket
    prefix = "registers/rtdb/pool/"
    suffix = "/pool-create/rtdb-cell/pool-domain/domain"
  }
  # The fleet's role has no path, so its name follows the only slash of its ARN.
  keeper_role = split("/", module.keepers.keeper_role_arn)[1]
}

# RTDB's own registers bucket, which Logkeeper's module does not know. These reads are the keepers' only right in it. A host whose first boot is ahead of this policy asks again.
resource "aws_iam_role_policy" "keeper_pool_bindings" {
  name = "rtdb-pool-bindings"
  role = local.keeper_role
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "FindKeeperPoolBindings"
        Effect   = "Allow"
        Action   = "s3:ListBucket"
        Resource = local.registers_arn
        Condition = {
          StringEquals = { "s3:delimiter" = "/" }
          StringLike = { "s3:prefix" = [
            local.keeper_pool_bindings.prefix,
            "${local.keeper_pool_bindings.prefix}*${local.keeper_pool_bindings.suffix}",
          ] }
        }
      },
      {
        Sid      = "ReadKeeperPoolBindings"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "${local.registers_arn}/${local.keeper_pool_bindings.prefix}*${local.keeper_pool_bindings.suffix}"
      },
    ]
  })
}
