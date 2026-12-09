# One pool of an RTDB cell (round 28 G2): one module instance is one pool, its own root, applied by Control
# (`Root::StorePool`) over the cell's `rtdb-cell` root, whose `pool_contract` output is this root's `cell` input. Adding
# or retiring a pool applies or destroys only its own root; nothing of the cell root changes or lists the pool.
#
# Two ECS services from the one `rtdb` image, each with its own task role (OD-SP14, OD-SP16, R8):
#   <pool>-node    a node (`rtdb run`): writers; terminates client TLS on its client port (6432) with its own renewed
#                  identity, named `<pool>.<client hostname>`, then serves pgwire and Flight from loopback; peer listener
#                  for its pool's nodes and the control role; runs its pool's timers by rank; drains on SIGTERM
#                  (OD-SP12).
#   <pool>-worker  a worker (`rtdb run`): compaction jobs from nodes. Nodes, not workers, collect the domain (R5,
#                  OD-SP14).
#   <pool>-follower  read followers (`rtdb run`, sc-follower-2): each answers the bounded reads its pool's nodes relay
#                  to it and writes nothing. Its task role, `rtdb.<cell>.<pool>.follower`, is what makes the issuance
#                  function certify it as a follower (Pass M: the certificate, never the process's configuration, names
#                  the role). Their count follows their own bounded read load (Bijection R13), between the class's
#                  floor and ceiling; no input sets it. Scaled in, a follower drains on SIGTERM.
# All join the cell's role security groups and use the cell's role execution roles; every process runs the cell's
# launcher over the cell's deployment document and its own `process` section.

locals {
  # The pool's class entry (pool-classes.json, published in the release manifest as `pool_classes`); what the root is
  # given overrides its limits and node and worker sizing field by field. Its followers' floor, ceiling, target and
  # task size are the class's alone: RTDB sizes followers from their read load, and no root input sets them (R13).
  class  = jsondecode(file("${path.module}/pool-classes.json")).classes[var.class]
  limits = { for name, value in local.class.limits : name => coalesce(var.limits[name], value) }
  sizing = {
    node      = { for name, value in local.class.node : name => coalesce(var.node[name], value) }
    worker    = { for name, value in local.class.worker : name => coalesce(var.worker[name], value) }
    followers = local.class.followers
  }

  # Where a follower publishes its bounded read load (`process.follower`'s engine `modules`), and what its service's
  # target tracking reads: the counter `rtdb.follower.bounded_reads` of its cell and pool, which the CloudWatch exporter
  # names with its `.count` suffix, one point per follower per minute.
  metrics_namespace = "rtdb.metrics"
  follower_reads    = "rtdb.follower.bounded_reads.count"

  cell        = var.cell.cell
  peer_port   = 3001
  client_port = 6432
  jobs_port   = 3002
  cache_port  = 3003
  cache       = "/var/lib/rtdb/cache"

  # Services, keyed by process role. Each has its own task role, `rtdb.<cell>.<pool>.<process>`, which the issuance
  # function maps to a certificate naming `{node, cell, pool}` (identity issuance.rs).
  units = {
    node     = { size = local.sizing.node, role_name = "rtdb.${local.cell}.${var.pool}.node" }
    worker   = { size = local.sizing.worker, role_name = "rtdb.${local.cell}.${var.pool}.worker" }
    follower = { size = local.sizing.followers, role_name = "rtdb.${local.cell}.${var.pool}.follower" }
  }
  memory_limit = { for role, unit in local.units : role => tostring(floor(unit.size.memory * 0.75) * 1048576) }

  # A node serving pgwire runs its pgwire server on loopback, which its client front hands `postgresql` connections to;
  # a node with pgwire off names no `server` section and binds no pgwire listener (`process.node.pgwire`).
  pgwire_server = var.pgwire == "served" ? "server:\n  host: 127.0.0.1\n  port: 0\n" : ""

  # The node binds both client listeners to loopback; the host enforces it as well. No account authenticates on them:
  # a client's authority is a capability chain from a registered root, admitted against the key its TLS connection
  # proved (Pass M §3.1). There is no root user and no stored password.
  node_settings = <<-YAML
    diskCache:
      path: ${local.cache}
      maxSizeBytes: 8589934592
    ${local.pgwire_server}flightSql:
      host: 127.0.0.1
      port: 0
    authn: !UserList
      users: {}
      rules: []
  YAML

  # Each unit's `process` section. No node id is passed: a node's `me` is its transport's SPKI digest, taken from the
  # certificate the issuance function returns, so a separate id could only disagree with it. Both bound their
  # execution memory to their own task size.
  process = {
    node   = <<-YAML
      process:
        node:
          peer: 0.0.0.0:${local.peer_port}
          advertiseHost: '@ADVERTISE_HOST@'
          zone: '@ZONE@'
          clientPort: ${local.client_port}
          cache: ${local.cache}
          peerCachePort: ${local.cache_port}
          quotaBytes: ${local.limits.quota_bytes}
          maxRecordBytes: ${local.limits.max_record_bytes}
          maxHoldings: ${local.limits.max_open_per_node}
          maxNodes: ${local.units.node.size.max}
          pgwire: ${var.pgwire}
          memoryLimitBytes: ${local.memory_limit.node}
    YAML
    worker = <<-YAML
      process:
        worker:
          listen: 0.0.0.0:${local.jobs_port}
          advertiseHost: '@ADVERTISE_HOST@'
          zone: '@ZONE@'
          cache: ${local.cache}
          peerCachePort: ${local.cache_port}
          memoryLimitBytes: ${local.memory_limit.worker}
    YAML
    follower = <<-YAML
      process:
        follower:
          peer: 0.0.0.0:${local.peer_port}
          advertiseHost: '@ADVERTISE_HOST@'
          zone: '@ZONE@'
          cache: ${local.cache}
          memoryLimitBytes: ${local.memory_limit.follower}
    YAML
  }

  environment = {
    node = {
      RTDB_ADVERTISE = "1"
      RTDB_ENGINE    = var.cell.node_configuration_secret == null ? "${local.node_settings}${var.cell.domain_storage}" : null
    }
    worker = {
      RTDB_ADVERTISE = "1"
      RTDB_ENGINE    = var.cell.domain_storage
    }
    follower = {
      RTDB_ADVERTISE = "1"
      RTDB_ENGINE    = "modules: [!CloudWatch {namespace: ${local.metrics_namespace}}]\n${var.cell.domain_storage}"
    }
  }

  # ECS secrets, resolved by the cell's node execution role.
  secrets = {
    node   = var.cell.node_configuration_secret == null ? {} : { RTDB_ENGINE = var.cell.node_configuration_secret }
    worker   = {}
    follower = {}
  }

  ports = {
    node   = [local.peer_port, local.client_port, local.cache_port]
    worker   = [local.jobs_port, local.cache_port]
    follower = [local.peer_port]
  }

  # OD-SP12: a node drains its holdings within 80 s of SIGTERM (`DRAIN_WITHIN`), inside `stopTimeout = 90`; a follower
  # finishes its relayed reads within 20 s (`FOLLOWER_DRAIN_WITHIN`), inside `stopTimeout = 30`.
  stop_timeout = { node = 90, worker = 30, follower = 30 }
}

resource "aws_cloudwatch_log_group" "unit" {
  for_each          = local.units
  name              = "/ecs/${var.cell.name}/${var.pool}-${each.key}"
  retention_in_days = 30
  tags              = var.tags
}

resource "aws_ecs_task_definition" "unit" {
  for_each                 = local.units
  family                   = "${var.cell.name}-${var.pool}-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = each.value.size.cpu
  memory                   = each.value.size.memory
  task_role_arn            = aws_iam_role.unit[each.key].arn
  execution_role_arn       = var.cell.execution_roles[each.key]
  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }
  container_definitions = jsonencode([{
    name       = "rtdb"
    image      = var.image
    essential  = true
    user       = "20000:20000"
    entryPoint = ["/bin/sh", "-ec"]
    command    = [var.cell.launcher, "rtdb"]
    environment = [for name, value in merge(
      {
        AWS_REGION      = var.cell.region
        RTDB_TRUST      = var.cell.trust
        RTDB_DEPLOYMENT = var.cell.deployment
        RTDB_PROCESS    = local.process[each.key]
      },
      local.environment[each.key],
    ) : { name = name, value = value } if value != null]
    secrets         = [for name, value in local.secrets[each.key] : { name = name, valueFrom = value }]
    stopTimeout     = local.stop_timeout[each.key]
    portMappings    = [for port in local.ports[each.key] : { containerPort = port, protocol = "tcp" }]
    linuxParameters = { capabilities = { drop = ["ALL"] } }
    logConfiguration = { logDriver = "awslogs", options = {
      awslogs-group         = aws_cloudwatch_log_group.unit[each.key].name
      awslogs-region        = var.cell.region
      awslogs-stream-prefix = "${var.pool}-${each.key}"
    } }
  }])
  tags = var.tags
}

resource "aws_ecs_service" "unit" {
  for_each         = local.units
  name             = "${var.pool}-${each.key}"
  cluster          = var.cell.cluster_arn
  task_definition  = aws_ecs_task_definition.unit[each.key].arn
  desired_count    = each.value.size.min
  launch_type      = "FARGATE"
  platform_version = "1.4.0"
  # New tasks start before old ones stop: a draining node releases to a successor that is already a member.
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  network_configuration {
    subnets          = var.cell.subnet_ids
    security_groups  = [var.cell.security_groups[each.key]]
    assign_public_ip = false
  }
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
  # Application Auto Scaling owns the count: target tracking on CPU for nodes and workers (R8), on their bounded read
  # load for followers (R13).
  lifecycle {
    ignore_changes = [desired_count]
    # The class's sizing, as overridden, still runs at least one task and scales no lower than it starts.
    precondition {
      condition     = each.value.size.min >= 1 && each.value.size.max >= each.value.size.min && floor(each.value.size.min) == each.value.size.min && floor(each.value.size.max) == each.value.size.max
      error_message = "Run at least one ${each.key}, with max >= min."
    }
  }
  depends_on = [
    aws_iam_role_policy.storage,
    aws_iam_role_policy.registers,
    aws_iam_role_policy.node_pool,
    aws_iam_role_policy.node_disposal,
    aws_iam_role_policy.follower_pool,
  ]
  tags = var.tags
}

resource "aws_appautoscaling_target" "unit" {
  for_each           = local.units
  service_namespace  = "ecs"
  scalable_dimension = "ecs:service:DesiredCount"
  resource_id        = "service/${var.cell.cluster_name}/${aws_ecs_service.unit[each.key].name}"
  min_capacity       = each.value.size.min
  max_capacity       = each.value.size.max
  tags               = var.tags
}

resource "aws_appautoscaling_policy" "unit" {
  for_each           = { for role, target in aws_appautoscaling_target.unit : role => target if role != "follower" }
  name               = "${var.cell.name}-${var.pool}-${each.key}-cpu"
  policy_type        = "TargetTrackingScaling"
  service_namespace  = each.value.service_namespace
  scalable_dimension = each.value.scalable_dimension
  resource_id        = each.value.resource_id
  target_tracking_scaling_policy_configuration {
    target_value = 60
    predefined_metric_specification {
      predefined_metric_type = "ECSServiceAverageCPUUtilization"
    }
    scale_in_cooldown  = 300
    scale_out_cooldown = 60
  }
}


# Read followers scale on their own read load (Bijection R13; the client sends no demand signal): each follower
# publishes the bounded reads relayed to it, which are the only reads a follower serves (fd-linear), as
# `rtdb.follower.bounded_reads.count` of its cell and pool, one point a minute; the service tracks their average per
# follower at the class's `followers.target` bounded reads per second, between the class's floor and ceiling. A
# linearizable read goes to the writer and never counts, so it never adds a follower.
resource "aws_appautoscaling_policy" "follower_reads" {
  name               = "${var.cell.name}-${var.pool}-follower-reads"
  policy_type        = "TargetTrackingScaling"
  service_namespace  = aws_appautoscaling_target.unit["follower"].service_namespace
  scalable_dimension = aws_appautoscaling_target.unit["follower"].scalable_dimension
  resource_id        = aws_appautoscaling_target.unit["follower"].resource_id
  target_tracking_scaling_policy_configuration {
    target_value = local.sizing.followers.target * 60
    customized_metric_specification {
      namespace   = local.metrics_namespace
      metric_name = local.follower_reads
      statistic   = "Average"
      unit        = "Count"
      dimensions {
        name  = "cell"
        value = local.cell
      }
      dimensions {
        name  = "pool"
        value = var.pool
      }
    }
    scale_in_cooldown  = 300
    scale_out_cooldown = 60
  }
}
