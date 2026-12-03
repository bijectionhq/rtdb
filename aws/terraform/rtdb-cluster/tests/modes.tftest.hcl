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
      aws_ecs_service.node[0].desired_count == 3 &&
      jsondecode(aws_ecs_task_definition.node[0].container_definitions)[0].command == ["node", "--file", "/etc/rtdb/cluster-default.yaml"] &&
      !contains(keys(jsondecode(aws_ecs_task_definition.node[0].container_definitions)[0]), "entryPoint") &&
      length(jsondecode(aws_ecs_task_definition.node[0].container_definitions)[0].secrets) == 1
    )
    error_message = "The default cluster should run the Kafka node from the common runtime image."
  }
}

run "default_requires_kafka" {
  command         = plan
  expect_failures = [aws_ecs_task_definition.node]
}

run "multi_runs_no_node_task" {
  command = plan
  variables {
    mode = "multi"
  }
  assert {
    condition     = length(aws_ecs_task_definition.node) == 0 && length(aws_ecs_service.node) == 0
    error_message = "Multi services come from the control-plane files, not an ECS task in this module."
  }
}
