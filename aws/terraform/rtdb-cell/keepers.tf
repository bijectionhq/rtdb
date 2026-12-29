# The serving VPC supplies private IPv6 subnets and the cell's trusted member ranges.
# Logkeeper owns keeper enrollment, placement and host permissions.
module "keepers" {
  source = "git::https://github.com/bijectionhq/logkeeper.git//deploy/terraform/logkeeper-cluster?ref=3afe75ef98c557e2c37b1bdcd5c3b5909e58d45b"

  name                  = var.name
  cluster               = var.cell
  vpc_id                = var.serving_network.vpc_id
  private_subnet_ids    = var.keepers.subnet_ids
  keepers_per_zone      = local.keeper_hosts.per_zone
  instance_type         = local.keeper_hosts.instance_type
  ami_id                = var.keepers.ami_id
  image_repository_name = var.keepers.image_repository_name
  image_digest          = var.keepers.image_digest
  client_security_group_ids = { cell = var.keepers.client_security_group_id }
  trusted_prefix_list_ids   = toset([var.trusted_prefix_lists.ipv6])

  ca_issuer_endpoint     = var.keepers.enrollment.endpoint
  ca_issuer_region       = var.keepers.enrollment.region
  ca_issuer_function_arn = var.keepers.enrollment.function_arn
  ca_issuer_https_ca_pem = var.keepers.enrollment.https_ca_pem
  ca_pem                 = local.trust
  retired_ca_pem         = var.retired_ca_pem

  # Only the client policies use the KMS keys. Keepers read retirement metadata.
  registers_bucket_name = aws_s3_bucket.log_registers.bucket
  scope_key_buckets = {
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
