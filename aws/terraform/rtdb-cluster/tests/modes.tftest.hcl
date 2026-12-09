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

run "default_requires_its_bucket_and_flight_endpoint" {
  command = plan
  variables {
    kafka_bootstrap           = "kafka.internal:9092"
    kafka_topic               = "rtdb"
    tls                       = null
    client_security_group_ids = {}
  }
  expect_failures = [aws_ecs_task_definition.node]
}

run "default_takes_no_recovery_region" {
  command = plan
  variables {
    kafka_bootstrap = "kafka.internal:9092"
    kafka_topic     = "rtdb"
    recovery_region = "eu-west-1"
  }
  expect_failures = [var.recovery_region]
}

run "multi_rejects_kafka" {
  command = plan
  variables {
    mode                      = "multi"
    recovery_region           = "eu-west-1"
    bucket                    = null
    kms_key                   = null
    tls                       = null
    client_security_group_ids = {}
    root_password_secret      = null
    kafka_bootstrap           = "kafka.internal:9092"
    kafka_topic               = "rtdb"
  }
  expect_failures = [aws_kms_key.domain]
}

run "multi_rejects_default_mode_inputs" {
  command = plan
  variables {
    mode            = "multi"
    recovery_region = "eu-west-1"
  }
  expect_failures = [aws_kms_key.domain]
}

run "multi_requires_a_recovery_region" {
  command = plan
  variables {
    mode                      = "multi"
    bucket                    = null
    kms_key                   = null
    tls                       = null
    client_security_group_ids = {}
    root_password_secret      = null
  }
  expect_failures = [var.recovery_region]
}

run "multi_rejects_a_replica_in_the_primary_region" {
  command = plan
  providers = {
    aws         = aws
    aws.replica = aws
  }
  variables {
    mode                      = "multi"
    recovery_region           = "eu-north-1"
    bucket                    = null
    kms_key                   = null
    tls                       = null
    client_security_group_ids = {}
    root_password_secret      = null
  }
  expect_failures = [aws_kms_replica_key.domain]
}

run "multi_rejects_a_replica_outside_the_recovery_region" {
  command = plan
  variables {
    mode                      = "multi"
    recovery_region           = "us-east-1"
    bucket                    = null
    kms_key                   = null
    tls                       = null
    client_security_group_ids = {}
    root_password_secret      = null
  }
  expect_failures = [aws_kms_replica_key.domain]
}

run "multi_provisions_domain_storage_and_no_node_task" {
  command = apply
  variables {
    mode                      = "multi"
    recovery_region           = "eu-west-1"
    bucket                    = null
    kms_key                   = null
    tls                       = null
    client_security_group_ids = {}
    root_password_secret      = null
  }
  assert {
    condition     = length(aws_ecs_task_definition.node) == 0 && length(aws_ecs_service.node) == 0
    error_message = "Multi services come from the control-plane files, not an ECS task in this module."
  }
  assert {
    condition = (
      length(aws_lb.flight) == 0 && length(aws_lb_listener.flight) == 0 && length(aws_route53_record.flight) == 0 &&
      length(aws_lb_target_group.flight) == 0 && length(aws_security_group.node) == 0 && length(aws_security_group.flight) == 0 &&
      length(aws_iam_role.node) == 0 && length(aws_iam_role.execution) == 0 &&
      length(aws_s3_bucket_server_side_encryption_configuration.objects) == 0 &&
      output.flight_endpoint == null && output.node_security_group_id == null
    )
    error_message = "Multi mode creates none of default mode's Flight endpoint, roles or bucket encryption."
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

run "multi_cell_places_keepers_by_zone_and_publishes_its_ca" {
  command = apply
  variables {
    mode                      = "multi"
    recovery_region           = "eu-west-1"
    bucket                    = null
    kms_key                   = null
    tls                       = null
    client_security_group_ids = {}
    root_password_secret      = null
    multi = {
      cell   = "cell-a"
      pools  = { app = {} }
      limits = { quota_bytes = 1073741824, max_record_bytes = 1048576 }
      identity = {
        url          = "https://issuer.lambda-url.eu-north-1.on.aws/"
        function_arn = "arn:aws:lambda:eu-north-1:123456789012:function:cell-a-issuer"
        ca_arn       = "arn:aws:acm-pca:eu-north-1:123456789012:certificate-authority/11111111-1111-1111-1111-111111111111"
        ca_trust_pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
      }
      logkeeper = { zones = ["eun1-az1", "eun1-az2", "eun1-az3"] }
      storage   = { domain = "main" }
      ingress = {
        subnet_ids   = ["subnet-11111111", "subnet-22222222"]
        client_cidrs = ["10.0.0.0/16"]
        dns          = { zone_id = "Z1111111111111", hostname = "cell-a.example.com" }
      }
    }
  }
  assert {
    condition = strcontains(
      one([for variable in jsondecode(aws_ecs_task_definition.multi["app-node"].container_definitions)[0].environment : variable.value if variable.name == "RTDB_DEPLOYMENT"]),
      "zones: [eun1-az1, eun1-az2, eun1-az3]",
    )
    error_message = "Nodes read keeper hints in the zones the cell names."
  }
  assert {
    condition = (
      output.multi_identity.ca_certificate == "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----" &&
      output.multi_identity.signing_algorithm == "SHA256WITHECDSA" &&
      output.multi_identity.ca_arn == "arn:aws:acm-pca:eu-north-1:123456789012:certificate-authority/11111111-1111-1111-1111-111111111111"
    )
    error_message = "The module publishes the cell CA's ARN, PEM and signing algorithm."
  }
  assert {
    condition = (
      !contains(keys(output.multi_logkeeper), "keeper_role_arn") &&
      output.multi_logkeeper.keeper_hints_prefix == "hint/cell-a/" &&
      output.multi_logkeeper.zones == ["eun1-az1", "eun1-az2", "eun1-az3"]
    )
    error_message = "The keepers' role is the Logkeeper module's; the module hands Logkeeper the hints prefix and zones."
  }
  assert {
    condition     = length(aws_lb.flight) == 0 && length(aws_iam_role.node) == 0
    error_message = "A multi cell creates no default-mode Flight endpoint or node role."
  }
  assert {
    condition = (
      length(jsondecode(aws_ecs_task_definition.multi["app-node"].container_definitions)[0].secrets) == 0 &&
      !strcontains(aws_ecs_task_definition.multi["app-node"].container_definitions, "RTDB_ROOT_PASSWORD") &&
      !strcontains(aws_ecs_task_definition.multi["app-node"].container_definitions, "clientTls") &&
      strcontains(aws_ecs_task_definition.multi["app-node"].container_definitions, "authn: !UserList")
    )
    error_message = "A node stores no client certificate, key or password: it presents its own identity and admits capability chains."
  }
  assert {
    condition = (
      aws_route53_record.multi_ingress[0].name == "*.cell-a.example.com" &&
      output.multi_ingress_endpoint.host == "cell-a.example.com"
    )
    error_message = "Every pool's client name, <pool>.<hostname>, resolves to the edge."
  }
}

run "multi_refuses_a_root_password" {
  command = plan
  variables {
    mode                      = "multi"
    recovery_region           = "eu-west-1"
    bucket                    = null
    kms_key                   = null
    tls                       = null
    client_security_group_ids = {}
  }
  expect_failures = [aws_kms_key.domain]
}

run "the_module_issuer_names_each_pools_client_hostname" {
  command = plan
  variables {
    mode                      = "multi"
    recovery_region           = "eu-west-1"
    bucket                    = null
    kms_key                   = null
    tls                       = null
    client_security_group_ids = {}
    root_password_secret      = null
    multi = {
      cell      = "cell-a"
      pools     = { app = {} }
      limits    = { quota_bytes = 1073741824, max_record_bytes = 1048576 }
      issuer    = { filename = "tests/issuer.zip" }
      logkeeper = { zones = ["eun1-az1", "eun1-az2", "eun1-az3"] }
      storage   = { domain = "main" }
      ingress = {
        subnet_ids   = ["subnet-11111111", "subnet-22222222"]
        client_cidrs = ["10.0.0.0/16"]
        dns          = { zone_id = "Z1111111111111", hostname = "cell-a.example.com" }
      }
    }
  }
  assert {
    condition     = one(aws_lambda_function.multi_issuer[0].environment).variables.RTDB_ISSUER_CLIENT_DOMAIN == "cell-a.example.com"
    error_message = "The cell's issuance function names <pool>.<hostname> in every data pool certificate."
  }
}

run "multi_refuses_fewer_than_three_keeper_zones" {
  command = plan
  variables {
    mode                      = "multi"
    recovery_region           = "eu-west-1"
    bucket                    = null
    kms_key                   = null
    tls                       = null
    client_security_group_ids = {}
    root_password_secret      = null
    multi = {
      cell      = "cell-a"
      pools     = { app = {} }
      limits    = { quota_bytes = 1073741824, max_record_bytes = 1048576 }
      issuer    = { filename = "issuer.zip" }
      logkeeper = { zones = ["eun1-az1", "eun1-az2", "eun1-az2"] }
      storage   = { domain = "main" }
      ingress = {
        subnet_ids   = ["subnet-11111111", "subnet-22222222"]
        client_cidrs = ["10.0.0.0/16"]
        dns          = { zone_id = "Z1111111111111", hostname = "cell-a.example.com" }
      }
    }
  }
  expect_failures = [var.multi]
}
