mock_provider "aws" {
  mock_data "aws_region" {
    defaults = { region = "eu-north-1" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
  }
  # Mock ARNs are random strings; resources that validate an ARN argument need well-formed ones.
  mock_resource "aws_lb" {
    defaults = { arn = "arn:aws:elasticloadbalancing:eu-north-1:123456789012:loadbalancer/net/rtdb-test/1111111111111111" }
  }
  mock_resource "aws_lb_target_group" {
    defaults = { arn = "arn:aws:elasticloadbalancing:eu-north-1:123456789012:targetgroup/rtdb-test/1111111111111111" }
  }
  mock_resource "aws_kms_key" {
    defaults = { arn = "arn:aws:kms:eu-north-1:123456789012:key/mrk-11111111111111111111111111111111" }
  }
  # A mock policy document's `json` is a random string, which a bucket policy refuses.
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{}" }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
}

mock_provider "aws" {
  alias = "replica"
  # A mock policy document's `json` is a random string, which a bucket policy refuses.
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{}" }
  }
  mock_data "aws_region" {
    defaults = { region = "eu-west-1" }
  }
}

variables {
  name                      = "rtdb-test"
  image                     = "123456789012.dkr.ecr.eu-north-1.amazonaws.com/rtdb@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  vpc_id                    = "vpc-11111111"
  private_subnet_ids        = ["subnet-11111111", "subnet-22222222"]
  client_security_group_ids = { client = "sg-11111111" }
  bucket                    = "rtdb-test-objects"
  kms_key                   = "arn:aws:kms:eu-north-1:123456789012:key/11111111-1111-1111-1111-111111111111"
  tls = {
    hostname        = "rtdb-test.example.internal"
    zone_id         = "Z1111111111111"
    certificate_arn = "arn:aws:acm:eu-north-1:123456789012:certificate/11111111-1111-1111-1111-111111111111"
  }
  root_password_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:root-secret-Qwerty"
}

run "default_uses_kafka_and_only_the_root_secret" {
  command = plan
  variables {
    kafka_bootstrap = "kafka.internal:9092"
    kafka_topic     = "rtdb"
    node_count      = 3
  }
  assert {
    condition = (
      aws_ecs_service.node[0].desired_count == 3 &&
      jsondecode(aws_ecs_task_definition.node[0].container_definitions)[0].command == ["node", "--file", "/etc/rtdb/cluster-default.yaml"] &&
      !contains(keys(jsondecode(aws_ecs_task_definition.node[0].container_definitions)[0]), "entryPoint") &&
      length(jsondecode(aws_ecs_task_definition.node[0].container_definitions)[0].secrets) == 1
    )
    error_message = "The default cluster should run the Kafka node from the common runtime image."
  }
  assert {
    condition = (
      length(aws_s3_bucket.data) == 0 && length(aws_s3_bucket.primary_keys) == 0 && length(aws_s3_bucket.replica_keys) == 0 &&
      length(aws_kms_key.domain) == 0 && length(aws_kms_replica_key.domain) == 0
    )
    error_message = "Default mode provisions no domainStorage storage."
  }
}

run "default_requires_kafka" {
  command         = plan
  expect_failures = [aws_ecs_task_definition.node]
}

run "multi_rejects_kafka" {
  command = plan
  variables {
    mode            = "multi"
    kafka_bootstrap = "kafka.internal:9092"
    kafka_topic     = "rtdb"
  }
  expect_failures = [aws_kms_key.domain]
}

run "multi_rejects_a_replica_in_the_primary_region" {
  command = plan
  providers = {
    aws         = aws
    aws.replica = aws
  }
  variables {
    mode = "multi"
  }
  expect_failures = [aws_kms_replica_key.domain]
}

run "multi_provisions_domain_storage_and_no_node_task" {
  command = apply
  variables {
    mode = "multi"
  }
  assert {
    condition     = length(aws_ecs_task_definition.node) == 0 && length(aws_ecs_service.node) == 0
    error_message = "Multi services come from the control-plane files, not an ECS task in this module."
  }
  assert {
    condition = (
      aws_kms_key.domain[0].multi_region &&
      aws_kms_replica_key.domain[0].primary_key_arn == aws_kms_key.domain[0].arn &&
      output.data_bucket_name == "rtdb-test-data-123456789012-eu-north-1" &&
      output.primary_key_bucket_name == "rtdb-test-keys-123456789012-eu-north-1" &&
      output.replica_key_bucket_name == "rtdb-test-keys-123456789012-eu-west-1" &&
      output.data_bucket_arn == aws_s3_bucket.data[0].arn &&
      output.primary_key_bucket_arn == aws_s3_bucket.primary_keys[0].arn &&
      output.replica_key_bucket_arn == aws_s3_bucket.replica_keys[0].arn &&
      output.kms_key_arn == aws_kms_key.domain[0].arn &&
      output.replica_kms_key_arn == aws_kms_replica_key.domain[0].arn
    )
    error_message = "Multi mode provisions the data bucket, both key buckets and the multi-Region key with its replica."
  }
  assert {
    condition = (
      one(one(aws_s3_bucket_server_side_encryption_configuration.primary["data"].rule).apply_server_side_encryption_by_default).kms_master_key_id == aws_kms_key.domain[0].arn &&
      one(one(aws_s3_bucket_server_side_encryption_configuration.primary["keys"].rule).apply_server_side_encryption_by_default).kms_master_key_id == aws_kms_key.domain[0].arn &&
      one(one(aws_s3_bucket_server_side_encryption_configuration.replica["keys"].rule).apply_server_side_encryption_by_default).kms_master_key_id == aws_kms_replica_key.domain[0].arn &&
      alltrue([for block in values(merge(aws_s3_bucket_public_access_block.primary, aws_s3_bucket_public_access_block.replica)) :
        block.block_public_acls && block.block_public_policy && block.ignore_public_acls && block.restrict_public_buckets
      ]) &&
      keys(aws_s3_bucket_policy.primary) == ["data", "keys"] && keys(aws_s3_bucket_policy.replica) == ["keys"] &&
      length(data.aws_iam_policy_document.bucket["primary_data"].statement) == 4 &&
      contains([for statement in data.aws_iam_policy_document.bucket["primary_keys"].statement : statement.sid], "DenyRetainedCopies") &&
      contains([for statement in data.aws_iam_policy_document.bucket["replica_keys"].statement : statement.sid], "DenyRetainedCopies")
    )
    error_message = "Each bucket must be KMS-encrypted under its region's domain key, closed to the public and policed, and the key buckets must forbid retained copies."
  }
}
