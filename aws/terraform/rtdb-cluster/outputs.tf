output "flight_endpoint" {
  description = "Default mode: the TLS Arrow Flight endpoint for RTDB clients. Null in multi mode (output `multi_ingress_endpoint`)."
  value       = local.multi ? null : "grpc+tls://${var.tls.hostname}:443"
}

output "node_security_group_id" {
  description = "Default mode: the nodes' security group, to allow as a Kafka client. Null in multi mode (output `multi_security_groups`)."
  value       = one(aws_security_group.node[*].id)
}

output "data_bucket_name" {
  description = "Multi mode: the domainStorage data bucket."
  value       = one(aws_s3_bucket.data[*].bucket)
}

output "data_bucket_arn" {
  value = one(aws_s3_bucket.data[*].arn)
}

output "primary_key_bucket_name" {
  description = "Multi mode: the key service's primary bucket, in the primary region."
  value       = one(aws_s3_bucket.primary_keys[*].bucket)
}

output "primary_key_bucket_arn" {
  value = one(aws_s3_bucket.primary_keys[*].arn)
}

output "replica_key_bucket_name" {
  description = "Multi mode: the key service's replica bucket, in the replica region."
  value       = one(aws_s3_bucket.replica_keys[*].bucket)
}

output "replica_key_bucket_arn" {
  value = one(aws_s3_bucket.replica_keys[*].arn)
}

output "kms_key_arn" {
  description = "Multi mode: the multi-Region domain key in the primary region."
  value       = one(aws_kms_key.domain[*].arn)
}

output "replica_kms_key_arn" {
  description = "Multi mode: the domain key's replica in the replica region."
  value       = one(aws_kms_replica_key.domain[*].arn)
}
