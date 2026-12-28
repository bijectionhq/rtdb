# The serving VPC supplies private IPv6 subnets and the cell's trusted member ranges.
# Logkeeper owns keeper enrollment, placement and host permissions.
module "keepers" {
  source = "git::https://github.com/bijectionhq/logkeeper.git//deploy/terraform/logkeeper-cluster?ref=1e02ba4444fdb8ab8c6f71ca7d86179deb7518f5"

  name                  = var.name
  cluster               = var.cell
  vpc_id                = var.serving_network.vpc_id
  private_subnet_ids    = var.keepers.subnet_ids
  keepers_per_zone      = local.keeper_hosts.per_zone
  instance_type         = local.keeper_hosts.instance_type
  ami_id                = var.keepers.ami_id
  image_repository_name = var.keepers.image_repository_name
  image_digest          = var.keepers.image_digest
  # The cluster uses these IDs as for_each keys. They must be known at plan time.
  client_security_group_ids = toset([var.keepers.client_security_group_id])
  trusted_prefix_list_ids   = toset([var.trusted_prefix_lists.ipv6])

  pki = {
    ca_arn            = local.ca_arn
    signing_algorithm = local.signing_algorithm
    ca_certificate    = local.trust
  }
  retired_ca = var.retired_ca_pem

  # Only the client policies use the KMS keys. Keepers read retirement metadata.
  registers_bucket_name = aws_s3_bucket.log_registers.bucket
  key_buckets = {
    (local.domain) = {
      primary          = aws_s3_bucket.primary_log_keys.bucket
      secondary        = aws_s3_bucket.replica_log_keys.bucket
      secondary_region = data.aws_region.replica.region
      kms_key_arn      = aws_kms_key.log.arn
      kms_replica_arn  = aws_kms_replica_key.log.arn
    }
  }
  timings = {
    quiet_ms            = coalesce(var.keepers.max_q_ms, var.keepers.q_ms)
    segment_expiry_secs = var.keepers.segment_expiry_secs
  }
}
