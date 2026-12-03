mock_provider "aws" {
  mock_data "aws_region" {
    defaults = { region = "eu-north-1" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws" }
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
      aws_ecs_service.node.desired_count == 3 &&
      jsondecode(aws_ecs_task_definition.node.container_definitions)[0].command == ["node", "--file", "/etc/rtdb/cluster-default.yaml"] &&
      !contains(keys(jsondecode(aws_ecs_task_definition.node.container_definitions)[0]), "entryPoint") &&
      length(jsondecode(aws_ecs_task_definition.node.container_definitions)[0].secrets) == 1
    )
    error_message = "The default cluster should run the Kafka node from the common runtime image."
  }
}

run "multi_launches_a_cell_node_over_its_storage_domain" {
  command = plan
  variables {
    mode                             = "multi"
    image                            = "123456789012.dkr.ecr.eu-north-1.amazonaws.com/rtdb-multi@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    multi_cell = {
      table        = "dynamodb:rtdb-test-cell"
      journal_id   = "0123456789abcdef0123456789abcdef"
      trust_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:cell-trust-Abcdef"
      limits = {
        q_cell_ms        = 2000
        quota_bytes      = 1073741824
        max_record_bytes = 1048576
        max_batch_bytes  = 4194304
      }
      identity_url = "https://identity.example.lambda-url.eu-north-1.on.aws/"
    }
    domain_storage = {
      domain = "pool-a"
      prefix = "cells/eu-1"
      key_service = {
        primary_bucket = "rtdb-keys-eu-north-1"
        replica_bucket = "rtdb-keys-eu-west-1"
        kms_key_arn    = "arn:aws:kms:eu-north-1:123456789012:key/mrk-0123456789abcdef0123456789abcdef"
        replica_kms_key_arn = "arn:aws:kms:eu-west-1:123456789012:key/mrk-0123456789abcdef0123456789abcdef"
      }
    }
    journal_client_security_group_id = "sg-22222222"
  }
  assert {
    condition = (
      jsondecode(aws_ecs_task_definition.node.container_definitions)[0].entryPoint == ["/bin/sh", "-ec"] &&
      slice(jsondecode(aws_ecs_task_definition.node.container_definitions)[0].command, 1, 8) == [
        "rtdb-multi", "node", "--trust", "trust.pem", "--identity-url", var.multi_cell.identity_url, "--table"
      ] &&
      contains(jsondecode(aws_ecs_task_definition.node.container_definitions)[0].command, "pool-a") &&
      contains(jsondecode(aws_ecs_task_definition.node.container_definitions)[0].command, "0.0.0.0:3001") &&
      local.secrets.RTDB_TRUST == var.multi_cell.trust_secret &&
      length(local.secrets) == 2 &&
      strcontains(local.environment.RTDB_CONFIGURATION, "domainStorage:") &&
      strcontains(local.environment.RTDB_CONFIGURATION, "prefix: !Env RTDB_STORAGE_PREFIX") &&
      local.environment.RTDB_BUCKET == var.bucket &&
      local.environment.RTDB_STORAGE_DOMAIN == "pool-a" &&
      local.environment.RTDB_STORAGE_PREFIX == "cells/eu-1" &&
      local.environment.RTDB_KEY_PRIMARY_BUCKET == "rtdb-keys-eu-north-1" &&
      local.environment.RTDB_KEY_REPLICA_BUCKET == "rtdb-keys-eu-west-1" &&
      local.environment.RTDB_KEY_KMS_KEY_ARN == var.domain_storage.key_service.kms_key_arn &&
      local.environment.RTDB_KEY_REPLICA_KMS_KEY_ARN == var.domain_storage.key_service.replica_kms_key_arn &&
      length(aws_iam_role_policy.cell) == 1 &&
      length(aws_ecs_task_definition.node.volume) == 0 &&
      !contains(keys(jsondecode(aws_ecs_task_definition.node.container_definitions)[0]), "mountPoints") &&
      !contains(keys(local.environment), "RTDB_KAFKA_BOOTSTRAP")
    )
    error_message = "The Multi cluster must launch rtdb-multi node with its cell and the domainStorage settings."
  }
}

run "multi_static_identity_serves_one_node" {
  command = plan
  variables {
    mode = "multi"
    multi_cell = {
      table        = "dynamodb:rtdb-test-cell"
      journal_id   = "0123456789abcdef0123456789abcdef"
      trust_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:cell-trust-Abcdef"
      limits = {
        q_cell_ms        = 2000
        quota_bytes      = 1073741824
        max_record_bytes = 1048576
        max_batch_bytes  = 4194304
      }
      certificate_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:node-certificate-Abcdef"
      private_key_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:node-key-Abcdef"
    }
    domain_storage = {
      domain = "pool-a"
      prefix = "cells/eu-1"
      key_service = {
        primary_bucket = "rtdb-keys-eu-north-1"
        replica_bucket = "rtdb-keys-eu-west-1"
        kms_key_arn    = "arn:aws:kms:eu-north-1:123456789012:key/mrk-0123456789abcdef0123456789abcdef"
        replica_kms_key_arn = "arn:aws:kms:eu-west-1:123456789012:key/mrk-0123456789abcdef0123456789abcdef"
      }
    }
    journal_client_security_group_id = "sg-22222222"
  }
  assert {
    condition = (
      slice(jsondecode(aws_ecs_task_definition.node.container_definitions)[0].command, 1, 9) == [
        "rtdb-multi", "node", "--trust", "trust.pem", "--certificate", "certificate.pem", "--private-key", "private-key.der"
      ] &&
      local.secrets.RTDB_CERTIFICATE == var.multi_cell.certificate_secret &&
      local.secrets.RTDB_PRIVATE_KEY == var.multi_cell.private_key_secret
    )
    error_message = "A static identity must reach the node as its certificate and private-key files."
  }
}

run "multi_static_identity_rejects_several_nodes" {
  command = plan
  variables {
    mode       = "multi"
    node_count = 2
    multi_cell = {
      table        = "dynamodb:rtdb-test-cell"
      journal_id   = "0123456789abcdef0123456789abcdef"
      trust_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:cell-trust-Abcdef"
      limits = {
        q_cell_ms        = 2000
        quota_bytes      = 1073741824
        max_record_bytes = 1048576
        max_batch_bytes  = 4194304
      }
      certificate_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:node-certificate-Abcdef"
      private_key_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:node-key-Abcdef"
    }
    domain_storage = {
      domain = "pool-a"
      prefix = "cells/eu-1"
      key_service = {
        primary_bucket = "rtdb-keys-eu-north-1"
        replica_bucket = "rtdb-keys-eu-west-1"
        kms_key_arn    = "arn:aws:kms:eu-north-1:123456789012:key/mrk-0123456789abcdef0123456789abcdef"
        replica_kms_key_arn = "arn:aws:kms:eu-west-1:123456789012:key/mrk-0123456789abcdef0123456789abcdef"
      }
    }
    journal_client_security_group_id = "sg-22222222"
  }
  expect_failures = [aws_ecs_task_definition.node]
}

run "default_rejects_a_multi_cell" {
  command = plan
  variables {
    kafka_bootstrap = "kafka.internal:9092"
    kafka_topic     = "rtdb"
    multi_cell = {
      table        = "dynamodb:rtdb-test-cell"
      journal_id   = "0123456789abcdef0123456789abcdef"
      trust_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:cell-trust-Abcdef"
      limits = {
        q_cell_ms        = 2000
        quota_bytes      = 1073741824
        max_record_bytes = 1048576
        max_batch_bytes  = 4194304
      }
      identity_url = "https://identity.example.lambda-url.eu-north-1.on.aws/"
    }
  }
  expect_failures = [aws_ecs_task_definition.node]
}

run "multi_can_use_an_operator_owned_configuration" {
  command = plan
  variables {
    mode                             = "multi"
    multi_cell = {
      table        = "dynamodb:rtdb-test-cell"
      journal_id   = "0123456789abcdef0123456789abcdef"
      trust_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:cell-trust-Abcdef"
      limits = {
        q_cell_ms        = 2000
        quota_bytes      = 1073741824
        max_record_bytes = 1048576
        max_batch_bytes  = 4194304
      }
      identity_url = "https://identity.example.lambda-url.eu-north-1.on.aws/"
    }
    domain_storage = {
      domain = "pool-a"
      prefix = "cells/eu-1"
      key_service = {
        primary_bucket = "rtdb-keys-eu-north-1"
        replica_bucket = "rtdb-keys-eu-west-1"
        kms_key_arn    = "arn:aws:kms:eu-north-1:123456789012:key/mrk-0123456789abcdef0123456789abcdef"
        replica_kms_key_arn = "arn:aws:kms:eu-west-1:123456789012:key/mrk-0123456789abcdef0123456789abcdef"
      }
    }
    journal_client_security_group_id = "sg-22222222"
    multi_configuration_secret       = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:node-config-Abcdef"
  }
  assert {
    condition = (
      local.secrets.RTDB_CONFIGURATION == var.multi_configuration_secret &&
      contains(local.secret_arns, var.multi_configuration_secret) &&
      !contains([for variable in jsondecode(aws_ecs_task_definition.node.container_definitions)[0].environment : variable.name], "RTDB_CONFIGURATION") &&
      local.environment.RTDB_STORAGE_DOMAIN == "pool-a"
    )
    error_message = "The Multi node must load the operator-owned YAML through its ECS secret reference."
  }
}

run "default_rejects_a_multi_configuration_secret" {
  command = plan
  variables {
    kafka_bootstrap            = "kafka.internal:9092"
    kafka_topic                = "rtdb"
    multi_configuration_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:node-config-Abcdef"
  }
  expect_failures = [aws_ecs_task_definition.node]
}

run "multi_requires_a_storage_domain" {
  command = plan
  variables {
    mode                             = "multi"
    multi_cell = {
      table        = "dynamodb:rtdb-test-cell"
      journal_id   = "0123456789abcdef0123456789abcdef"
      trust_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:cell-trust-Abcdef"
      limits = {
        q_cell_ms        = 2000
        quota_bytes      = 1073741824
        max_record_bytes = 1048576
        max_batch_bytes  = 4194304
      }
      identity_url = "https://identity.example.lambda-url.eu-north-1.on.aws/"
    }
    journal_client_security_group_id = "sg-22222222"
  }
  expect_failures = [aws_ecs_task_definition.node]
}

run "multi_rejects_a_cell_with_two_identities" {
  command = plan
  variables {
    mode = "multi"
    multi_cell = {
      table        = "dynamodb:rtdb-test-cell"
      journal_id   = "0123456789abcdef0123456789abcdef"
      trust_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:cell-trust-Abcdef"
      limits = {
        q_cell_ms        = 2000
        quota_bytes      = 1073741824
        max_record_bytes = 1048576
        max_batch_bytes  = 4194304
      }
      identity_url       = "https://identity.example.lambda-url.eu-north-1.on.aws/"
      certificate_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:node-certificate-Abcdef"
      private_key_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:node-key-Abcdef"
    }
    domain_storage = {
      domain = "pool-a"
      prefix = "cells/eu-1"
      key_service = {
        primary_bucket = "rtdb-keys-eu-north-1"
        replica_bucket = "rtdb-keys-eu-west-1"
        kms_key_arn    = "arn:aws:kms:eu-north-1:123456789012:key/mrk-0123456789abcdef0123456789abcdef"
        replica_kms_key_arn = "arn:aws:kms:eu-west-1:123456789012:key/mrk-0123456789abcdef0123456789abcdef"
      }
    }
    journal_client_security_group_id = "sg-22222222"
  }
  expect_failures = [var.multi_cell]
}
