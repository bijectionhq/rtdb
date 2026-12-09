data "aws_region" "current" {}

locals {
  flight_port = 3000
  peer_port   = 3001
  multi       = var.mode == "multi"
  secrets     = { RTDB_ROOT_PASSWORD = var.root_password_secret }

  environment = {
    AWS_REGION              = data.aws_region.current.region
    RTDB_BUCKET             = var.bucket
    RTDB_KMS_KEY            = var.kms_key
    RTDB_MEMORY_LIMIT_BYTES = "3221225472"
    RTDB_KAFKA_BOOTSTRAP    = var.kafka_bootstrap
    RTDB_KAFKA_TOPIC        = var.kafka_topic
  }
}

resource "aws_ecs_cluster" "cluster" {
  name = var.name
  tags = var.tags
}

resource "aws_service_discovery_private_dns_namespace" "cluster" {
  name = "${var.name}.rtdb.internal"
  vpc  = var.vpc_id
  tags = var.tags
}

resource "aws_service_discovery_service" "node" {
  name = "node"
  dns_config {
    namespace_id   = aws_service_discovery_private_dns_namespace.cluster.id
    routing_policy = "MULTIVALUE"
    dns_records {
      type = "A"
      ttl  = 5
    }
  }
  health_check_custom_config {}
  tags = var.tags
}

resource "aws_cloudwatch_log_group" "node" {
  name              = "/ecs/${var.name}"
  retention_in_days = 30
  tags              = var.tags
}

resource "aws_ecs_task_definition" "node" {
  count                    = local.multi ? 0 : 1
  family                   = var.name
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 2048
  memory                   = 4096
  task_role_arn            = aws_iam_role.node[0].arn
  execution_role_arn       = aws_iam_role.execution[0].arn
  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }
  container_definitions = jsonencode([{
    name            = "rtdb"
    image           = var.image
    essential       = true
    user            = "20000:20000"
    command         = ["node", "--file", "/etc/rtdb/cluster-default.yaml"]
    environment     = [for name, value in local.environment : { name = name, value = value } if value != null]
    secrets         = [for name, value in local.secrets : { name = name, valueFrom = value }]
    stopTimeout     = 90
    portMappings    = [{ containerPort = local.flight_port, protocol = "tcp" }]
    linuxParameters = { capabilities = { drop = ["ALL"] } }
    logConfiguration = { logDriver = "awslogs", options = {
      awslogs-group         = aws_cloudwatch_log_group.node.name
      awslogs-region        = data.aws_region.current.region
      awslogs-stream-prefix = "node"
    } }
  }])
  lifecycle {
    precondition {
      condition = (
        try(length(trimspace(var.kafka_bootstrap)) > 0, false) && try(length(trimspace(var.kafka_topic)) > 0, false) &&
        var.log_client_security_group_id == null &&
        var.bucket != null && var.kms_key != null && var.tls != null && length(var.client_security_group_ids) > 0 &&
        var.root_password_secret != null
      )
      error_message = "Default mode requires Kafka bootstrap and topic, the object bucket, its KMS key, the Flight TLS settings, at least one Flight client security group and the root password secret, and takes no Logkeeper client security group."
    }
  }
  tags = var.tags
}

resource "aws_ecs_service" "node" {
  count                              = local.multi ? 0 : 1
  name                               = "node"
  cluster                            = aws_ecs_cluster.cluster.arn
  task_definition                    = aws_ecs_task_definition.node[0].arn
  desired_count                      = var.node_count
  launch_type                        = "FARGATE"
  platform_version                   = "1.4.0"
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.node[0].id]
    assign_public_ip = false
  }
  load_balancer {
    target_group_arn = aws_lb_target_group.flight[0].arn
    container_name   = "rtdb"
    container_port   = local.flight_port
  }
  service_registries {
    registry_arn = aws_service_discovery_service.node.arn
  }
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
  depends_on = [
    aws_lb_listener.flight,
    aws_vpc_security_group_ingress_rule.node,
    aws_vpc_security_group_egress_rule.node,
    aws_iam_role_policy.objects,
    aws_iam_role_policy.secrets,
    aws_iam_role_policy_attachment.execution,
    aws_s3_bucket_server_side_encryption_configuration.objects,
  ]
  tags = var.tags
}
