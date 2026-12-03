data "aws_region" "current" {}

locals {
  flight_port                = 3000
  peer_port                  = 3001
  multi                      = var.mode == "multi"
  custom_multi_configuration = local.multi && var.multi_configuration_secret != null
  native_dependent_custody   = local.multi ? var.native_dependent_custody : null
  native_dependent_ingress   = try(local.native_dependent_custody.ingress, null)
  native_dependent_directory = "/run/rtdb/native-dependent-custody"
  replay_approvals           = local.multi ? var.original_private_replay_approvals : null
  replay_approvals_directory = "/run/rtdb/original-private-replay"
  peer_discovery_host        = "node.${aws_service_discovery_private_dns_namespace.cluster.name}"
  node_ports = concat(
    [{ containerPort = local.flight_port, protocol = "tcp" }],
    local.multi ? [{ containerPort = local.peer_port, protocol = "tcp" }] : [],
    local.native_dependent_ingress == null ? [] : [{ containerPort = local.native_dependent_ingress.port, protocol = "tcp" }]
  )
  multi_cell             = local.multi ? var.multi_cell : null
  domain_storage         = local.multi ? var.domain_storage : null
  static_multi_identity  = try(local.multi_cell.identity_url == null, false)
  memory_limit_bytes     = "3221225472"
  multi_cache_directory  = "/var/lib/rtdb/cache"
  multi_default_settings = <<-YAML
    diskCache:
      path: ${local.multi_cache_directory}
      maxSizeBytes: 8589934592
    flightSql:
      host: 0.0.0.0
      port: ${local.flight_port}
    authn: !SingleRootUser
      password: !Env RTDB_ROOT_PASSWORD
    domainStorage:
      bucket: !Env RTDB_BUCKET
      %{if try(local.domain_storage.prefix, null) != null}prefix: !Env RTDB_STORAGE_PREFIX
      %{endif}domain: !Env RTDB_STORAGE_DOMAIN
      keyService:
        primaryBucket: !Env RTDB_KEY_PRIMARY_BUCKET
        replicaBucket: !Env RTDB_KEY_REPLICA_BUCKET
        kmsKeyArn: !Env RTDB_KEY_KMS_KEY_ARN
        replicaKmsKeyArn: !Env RTDB_KEY_REPLICA_KMS_KEY_ARN
  YAML
  secrets = merge(
    { RTDB_ROOT_PASSWORD = var.root_password_secret },
    local.custom_multi_configuration ? { RTDB_CONFIGURATION = var.multi_configuration_secret } : {},
    local.multi_cell == null ? {} : { RTDB_TRUST = local.multi_cell.trust_secret },
    local.static_multi_identity ? {
      RTDB_CERTIFICATE = local.multi_cell.certificate_secret
      RTDB_PRIVATE_KEY = local.multi_cell.private_key_secret
    } : {}
  )
  # Run as `sh -ec SCRIPT rtdb-multi ARGUMENTS...`, so `"$@"` below is ARGUMENTS.
  multi_launcher = <<-SH
    umask 077
    cd "$(mktemp -d /tmp/rtdb-node.XXXXXXXX)"
    printf '%s' "$RTDB_CONFIGURATION" > config.yaml
    printf '%s' "$RTDB_TRUST" > trust.pem
    if [ -n "$RTDB_CERTIFICATE" ]; then
      printf '%s' "$RTDB_CERTIFICATE" > certificate.pem
      printf '%s' "$RTDB_PRIVATE_KEY" | base64 --decode > private-key.der
    fi
    address=$(curl --fail --silent --max-time 5 "$ECS_CONTAINER_METADATA_URI_V4" | jq -er '[.Networks[] | select(.NetworkMode == "awsvpc") | .IPv4Addresses[]] | if length == 1 then .[0] else error("Expected one task IPv4 address") end')
    unset RTDB_CONFIGURATION RTDB_TRUST RTDB_CERTIFICATE RTDB_PRIVATE_KEY
    exec /usr/local/bin/rtdb-multi "$@" --advertise-host "$address"
  SH
  multi_node_arguments = local.multi_cell == null || local.domain_storage == null ? [] : concat(
    ["node", "--trust", "trust.pem"],
    local.static_multi_identity ? ["--certificate", "certificate.pem", "--private-key", "private-key.der"] : ["--identity-url", local.multi_cell.identity_url],
    [
      "--table", local.multi_cell.table,
      "--domain", local.domain_storage.domain,
      "--journal", local.multi_cell.journal_id,
      "--config", "config.yaml",
      "--cache", local.multi_cache_directory,
      "--peer", "0.0.0.0:${local.peer_port}",
      "--q-cell-ms", tostring(local.multi_cell.limits.q_cell_ms),
      "--quota-bytes", tostring(local.multi_cell.limits.quota_bytes),
      "--max-record-bytes", tostring(local.multi_cell.limits.max_record_bytes),
      "--max-batch-bytes", tostring(local.multi_cell.limits.max_batch_bytes),
      "--memory-limit", local.memory_limit_bytes,
    ]
  )
  command = local.multi ? concat([local.multi_launcher, "rtdb-multi"], local.multi_node_arguments) : ["node", "--file", "/etc/rtdb/cluster-default.yaml"]

  environment = merge({
    AWS_REGION              = data.aws_region.current.region
    RTDB_BUCKET             = var.bucket
    RTDB_KMS_KEY            = var.kms_key
    RTDB_MEMORY_LIMIT_BYTES = local.memory_limit_bytes
    }, local.multi ? {
    RTDB_CONFIGURATION      = local.custom_multi_configuration ? null : local.multi_default_settings
    RTDB_STORAGE_PREFIX     = try(local.domain_storage.prefix, null)
    RTDB_STORAGE_DOMAIN     = try(local.domain_storage.domain, null)
    RTDB_KEY_PRIMARY_BUCKET = try(local.domain_storage.key_service.primary_bucket, null)
    RTDB_KEY_REPLICA_BUCKET = try(local.domain_storage.key_service.replica_bucket, null)
    RTDB_KEY_KMS_KEY_ARN    = try(local.domain_storage.key_service.kms_key_arn, null)
    RTDB_KEY_REPLICA_KMS_KEY_ARN = try(local.domain_storage.key_service.replica_kms_key_arn, null)
    } : {
    RTDB_KAFKA_BOOTSTRAP = var.kafka_bootstrap
    RTDB_KAFKA_TOPIC     = var.kafka_topic
    }, local.native_dependent_custody == null ? {} : {
    RTDB_NATIVE_DEPENDENT_CUSTODY_FILE = "${local.native_dependent_directory}/installation.json"
    RTDB_NATIVE_DEPENDENT_CUSTODY_PORT = tostring(local.native_dependent_ingress == null ? 0 : local.native_dependent_ingress.port)
  })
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
  family                   = var.name
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = 2048
  memory                   = 4096
  task_role_arn            = aws_iam_role.node.arn
  execution_role_arn       = aws_iam_role.execution.arn
  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }
  dynamic "volume" {
    for_each = local.multi ? [true] : []
    content {
      name = "keys"
      efs_volume_configuration {
        file_system_id     = aws_efs_file_system.keys[0].id
        transit_encryption = "ENABLED"
        authorization_config {
          access_point_id = aws_efs_access_point.keys[0].id
          iam             = "ENABLED"
        }
      }
    }
  }
  dynamic "volume" {
    for_each = local.native_dependent_custody == null ? [] : [local.native_dependent_custody]
    content {
      name = "native-dependent-custody"
      efs_volume_configuration {
        file_system_id     = split("/", volume.value.file_system_arn)[1]
        transit_encryption = "ENABLED"
        authorization_config {
          access_point_id = split("/", volume.value.access_point_arn)[1]
          iam             = "ENABLED"
        }
      }
    }
  }
  dynamic "volume" {
    for_each = local.replay_approvals == null ? [] : [local.replay_approvals]
    content {
      name = "original-private-replay"
      efs_volume_configuration {
        file_system_id     = split("/", volume.value.file_system_arn)[1]
        transit_encryption = "ENABLED"
        authorization_config {
          access_point_id = split("/", volume.value.access_point_arn)[1]
          iam             = "ENABLED"
        }
      }
    }
  }
  container_definitions = jsonencode([merge(local.multi ? { entryPoint = ["/bin/sh", "-ec"] } : {}, {
    name        = "rtdb"
    image       = var.image
    essential   = true
    user        = "20000:20000"
    command     = local.command
    environment = [for name, value in local.environment : { name = name, value = value } if value != null]
    secrets     = [for name, value in local.secrets : { name = name, valueFrom = value }]
    mountPoints = concat(
      local.multi ? [{ sourceVolume = "keys", containerPath = "/var/lib/rtdb/keys", readOnly = false }] : [],
      local.native_dependent_custody == null ? [] : [{ sourceVolume = "native-dependent-custody", containerPath = local.native_dependent_directory, readOnly = true }],
      local.replay_approvals == null ? [] : [{ sourceVolume = "original-private-replay", containerPath = local.replay_approvals_directory, readOnly = true }],
    )
    stopTimeout     = 90
    portMappings    = local.node_ports
    linuxParameters = { capabilities = { drop = ["ALL"] } }
    logConfiguration = { logDriver = "awslogs", options = {
      awslogs-group         = aws_cloudwatch_log_group.node.name
      awslogs-region        = data.aws_region.current.region
      awslogs-stream-prefix = "node"
    } }
  })])
  lifecycle {
    precondition {
      condition = local.multi ? (
        var.multi_cell != null && var.domain_storage != null && var.journal_client_security_group_id != null &&
        var.kafka_bootstrap == null && var.kafka_topic == null
        ) : (
        try(length(trimspace(var.kafka_bootstrap)) > 0, false) && try(length(trimspace(var.kafka_topic)) > 0, false) &&
        var.multi_cell == null && var.domain_storage == null && var.journal_client_security_group_id == null
      )
      error_message = "Default mode requires Kafka bootstrap and topic. Multi mode requires the cell, its storage domain and a journal client security group."
    }
    precondition {
      condition     = !local.static_multi_identity || var.node_count == 1
      error_message = "A static Multi node certificate identifies one node: issue identities through identity_url to run more."
    }
    precondition {
      condition     = local.multi || var.multi_configuration_secret == null
      error_message = "A Multi configuration secret requires Multi mode."
    }
    precondition {
      condition     = local.multi || var.native_dependent_custody == null
      error_message = "Native dependent custody requires Multi mode."
    }
    precondition {
      condition = var.original_private_replay_approvals == null || try(
        local.custom_multi_configuration && (
          local.native_dependent_custody == null ||
          local.replay_approvals.access_point_arn != local.native_dependent_custody.access_point_arn
        ), false
      )
      error_message = "Original replay approvals require a custom Multi configuration and a separate approval access point."
    }
  }
  tags = var.tags
}

resource "aws_iam_role_policy" "cell" {
  count = local.multi_cell == null || local.domain_storage == null ? 0 : 1
  role  = aws_iam_role.node.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "dynamodb:DescribeTable", "dynamodb:GetItem", "dynamodb:BatchGetItem", "dynamodb:PutItem", "dynamodb:UpdateItem",
          "dynamodb:DeleteItem", "dynamodb:Query", "dynamodb:Scan", "dynamodb:ConditionCheckItem", "dynamodb:TransactGetItems",
          "dynamodb:TransactWriteItems",
        ]
        Resource = "arn:${data.aws_partition.current.partition}:dynamodb:${data.aws_region.current.region}:*:table/${trimprefix(local.multi_cell.table, "dynamodb:")}"
      },
      {
        Effect = "Allow"
        Action = ["s3:GetBucketLocation", "s3:ListBucket"]
        Resource = [for bucket in [local.domain_storage.key_service.primary_bucket, local.domain_storage.key_service.replica_bucket] :
        "arn:${data.aws_partition.current.partition}:s3:::${bucket}"]
      },
      {
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
        Resource = [for bucket in [local.domain_storage.key_service.primary_bucket, local.domain_storage.key_service.replica_bucket] :
        "arn:${data.aws_partition.current.partition}:s3:::${bucket}/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Encrypt", "kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
        Resource = [local.domain_storage.key_service.kms_key_arn, local.domain_storage.key_service.replica_kms_key_arn]
      },
    ]
  })
}

resource "aws_ecs_service" "node" {
  name                               = "node"
  cluster                            = aws_ecs_cluster.cluster.arn
  task_definition                    = aws_ecs_task_definition.node.arn
  desired_count                      = var.node_count
  launch_type                        = "FARGATE"
  platform_version                   = "1.4.0"
  deployment_minimum_healthy_percent = local.multi ? (var.node_count == 1 ? 0 : 50) : 100
  deployment_maximum_percent         = local.multi ? 100 : 200
  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = concat([aws_security_group.node.id], var.journal_client_security_group_id == null ? [] : [var.journal_client_security_group_id])
    assign_public_ip = false
  }
  load_balancer {
    target_group_arn = aws_lb_target_group.flight.arn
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
    aws_vpc_security_group_ingress_rule.write_peers,
    aws_vpc_security_group_ingress_rule.native_dependent_custody,
    aws_iam_role_policy.native_dependent_custody,
    aws_vpc_security_group_ingress_rule.original_private_replay_approvals,
    aws_iam_role_policy.original_private_replay_approvals,
    aws_vpc_security_group_egress_rule.node,
    aws_iam_role_policy.objects,
    aws_iam_role_policy.cell,
    aws_iam_role_policy.secrets,
    aws_iam_role_policy_attachment.execution,
    aws_s3_bucket_server_side_encryption_configuration.objects,
    aws_efs_mount_target.keys,
    aws_iam_role_policy.keys,
    aws_efs_file_system_policy.keys,
    aws_vpc_security_group_ingress_rule.keys,
  ]
  tags = var.tags
}
