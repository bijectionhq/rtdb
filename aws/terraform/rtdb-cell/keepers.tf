# The cell's keeper fleet places one keeper
# group per availability zone, mints each keeper's identity from the cell CA at first boot and advertises it under
# `hint/<cell>/` in the cell's registers bucket. There is no roster: nodes choose a segment's members from those hints,
# one keeper per zone. Logkeeper owns the keepers' role and grants it its hints; keepers hold no keys.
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
  registers_bucket_name   = aws_s3_bucket.registers.bucket
  advance_directory       = local.keeper_advance_directory
  packages_prebaked       = var.keepers.packages_prebaked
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
  keeper_advance_directory = length(var.node_pools) == 0 ? null : {
    pools    = toset([for name, domain in var.node_pools : { domain = domain, name = name }])
  }

  # The zones the keepers run in, one group each: where nodes read keeper hints (the deployment's `keepers.zones`).
  keeper_zones = sort(keys(module.keepers.keeper_groups))
}
