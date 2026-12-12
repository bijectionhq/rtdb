# The cell's keepers (round 28 item 10): RTDB composes Logkeeper's `logkeeper-cluster` module, which places one keeper
# group per availability zone, mints each keeper's identity from the cell CA at first boot and advertises it under
# `hint/<cell>/` in the cell's registers bucket. There is no roster: nodes choose a segment's members from those hints,
# one keeper per zone. Logkeeper owns the keepers' role and grants it its hints; keepers hold no keys.
# The cell's ingress precondition checks these same keeper subnets for private IPv4 and IPv6 in the serving VPC.
#
# The module's revision is the Logkeeper revision RTDB's Cargo.lock pins; the release manifest names both, with the
# keeper image digest (`keepers.image_digest`) that this revision of RTDB was released with
# (rust/release/release-manifest.schema.json). Re-pin this `ref` in the same commit as Cargo.lock.

module "keepers" {
  source = "git::https://github.com/bijectionhq/logkeeper.git//deploy/terraform/logkeeper-cluster?ref=d20ae09941b5584b1c49e725aa7b1c9a613e500f"

  name                      = var.name
  cell                      = var.cell
  vpc_id                    = var.serving_network.vpc_id
  private_subnet_ids        = var.keepers.subnet_ids
  keepers_per_zone          = var.keepers.per_zone
  instance_type             = var.keepers.instance_type
  ami_id                    = var.keepers.ami_id
  image_repository_name     = var.keepers.image_repository_name
  image_digest              = var.keepers.image_digest
  client_security_group_ids = [aws_security_group.role["node"].id, aws_security_group.role["follower"].id]
  registers_bucket_name     = aws_s3_bucket.registers.bucket
  advance_directory         = local.keeper_advance_directory
  pki = {
    ca_arn            = local.ca_arn
    signing_algorithm = local.signing_algorithm
    ca_certificate    = local.trust
  }
  timings = {
    quiet_ms            = var.keepers.q_ms
    segment_expiry_secs = var.keepers.segment_expiry_secs
  }
}

locals {
  keeper_advance_directory = length(var.node_pools) == 0 ? null : {
    pools    = toset(keys(var.node_pools))
    drift_ms = var.keepers.advance_directory_drift_ms
  }

  # The pinned logkeeper-cluster module owns this listener on its keeper security group.
  keeper_client_port = 5448
  # The zones the keepers run in, one group each: where nodes read keeper hints (the deployment's `keepers.zones`).
  keeper_zones = sort(keys(module.keepers.keeper_groups))
}

resource "aws_vpc_security_group_ingress_rule" "keeper_trusted" {
  for_each          = local.trusted_prefix_lists
  security_group_id = module.keepers.keeper_security_group_id
  prefix_list_id    = data.aws_ec2_managed_prefix_list.trusted[each.key].id
  ip_protocol       = "tcp"
  from_port         = local.keeper_client_port
  to_port           = local.keeper_client_port
}
