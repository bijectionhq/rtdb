# One pool of an RTDB cell, internal to rtdb-cell: the cell runs one instance for each pool that it names (rtdb-cell
# pools.tf) and passes its `pool_contract` as `cell`. No caller applies this module. Adding or retiring a pool changes
# nothing of the cell's policies or of another pool.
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
#                  the role). Their count follows the pool's read demand its nodes publish (R13b), from
#                  zero to RTDB's ceiling; no input sets it. Scaled in, a follower drains on SIGTERM.
# Each joins its account's private subnets and role security groups. Each process runs the cell's launcher over the same
# deployment document, with its own process section.

data "aws_caller_identity" "current" {}
data "aws_region" "current" {}
data "aws_partition" "current" {}
data "aws_availability_zones" "current" {
  state = "available"
}

data "aws_subnet" "member" {
  for_each = local.member_subnets
  id       = each.value
}

data "aws_security_group" "member" {
  for_each = local.member_groups
  id       = each.value
  filter {
    name   = "owner-id"
    values = [local.account]
  }
}

data "aws_ec2_transit_gateway_vpc_attachment" "member" {
  count = var.cell_account_network == null ? 0 : 1
  id    = var.cell_account_network.transit_gateway_attachment_id
  filter {
    name   = "state"
    values = ["available"]
  }
}

locals {
  account                   = data.aws_caller_identity.current.account_id
  member                    = local.account != var.cell.identity.home_account
  member_cluster_prefix     = "arn:${data.aws_partition.current.partition}:ecs:${var.cell.identity.region}:${local.account}:cluster/"
  cluster_arn               = local.member ? var.cell_account_cluster_arn : var.cell.process.cluster_arn
  cluster_name              = local.member ? basename(coalesce(var.cell_account_cluster_arn, "-")) : var.cell.process.cluster_name
  member_pool               = can(regex("^m-[0-9]{12}-.+$", var.pool))
  member_subnets            = var.cell_account_network == null ? {} : var.cell_account_network.private_subnet_ids
  member_groups             = var.cell_account_network == null ? {} : tomap(var.cell_account_network.security_groups)
  node_configuration_secret = local.member ? var.cell_account_node_configuration_secret : var.cell.process.node_configuration_secret
  node_secret_arn           = local.node_configuration_secret == null ? "" : join(":", slice(split(":", local.node_configuration_secret), 0, min(7, length(split(":", local.node_configuration_secret)))))
  # Availability Zone letters can name different physical zones in different accounts.
  zone_names = {
    for zone, id in zipmap(data.aws_availability_zones.current.names, data.aws_availability_zones.current.zone_ids) :
    zone => var.cell.network.home_zones[id] if contains(keys(var.cell.network.home_zones), id)
  }
  # RTDB's defaults (pool-classes.json, published in the release manifest as `pool_classes`). The pool's class overrides
  # their limits and node and worker sizing field by field, and what the cell states for this pool overrides both.
  # The followers' floor, ceiling, target and task size are RTDB's alone: it sizes followers from its pool's read demand,
  # and no input sets them (R13b).
  published = jsondecode(file("${path.module}/pool-classes.json"))
  defaults  = local.published.classes.default
  class    = var.pool_classes[var.class]
  limits   = { for name, value in local.defaults.limits : name => coalesce(var.limits[name], local.class.limits[name], value) }
  # The Cell's designated recovery node is the one node of its pool (rtdb-cell recovery_node.tf): the pool runs it
  # alone, and a rollout stops it before its successor starts, so two nodes never coordinate recovery passes at once.
  designated = var.cell.storage.recovery_pool == var.pool
  sizing = {
    node = { for name, value in local.defaults.node : name => (
      local.designated && contains(["min", "max"], name) ? 1 : coalesce(var.node[name], local.class.node[name], value)
    ) }
    worker    = { for name, value in local.defaults.worker : name => coalesce(var.worker[name], local.class.worker[name], value) }
    followers = local.defaults.followers
  }

  # The deployment's CloudWatch namespace is shared by the node exporter, the node's IAM grant and the follower
  # alarms. They read the counter `rtdb.pool.bounded_reads` of the node's cell and pool, which counts every client
  # caller-bounded read a node routes (R13b) and each head read the writer certifies (R49). The CloudWatch
  # exporter names it with its `.count` suffix, one point per node per minute and no node dimension, so its Sum over a
  # minute is the pool's bounded reads that minute. Nodes always run, so the series exists while no follower does.
  metrics_namespace = yamldecode(var.cell.process.deployment).deployment.cloud.metrics.namespace
  pool_demand       = "rtdb.pool.bounded_reads.count"

  # Follower scaling (R13b): the number of followers is the number of `followers.target`-wide bands a minute's demand
  # reaches, so `band` is one follower's bounded reads per minute. Demand for `demand_minutes` consecutive minutes sets
  # that number, so the first sustained demand starts the first follower; no demand for `idle_minutes` consecutive
  # minutes sets it to zero; a lower number is set at most once a `cooldown`. Both windows and the cooldown are owed to
  # measurement (E14), with `followers.target`.
  follower_scaling = {
    band           = local.sizing.followers.target * 60
    demand_minutes = 3
    idle_minutes   = 15
    cooldown       = 300
  }

  cell        = var.cell.identity.cell
  peer_port   = 3001
  client_port = 6432
  cache       = "/var/lib/rtdb/cache"
  gib         = 1024 * 1024 * 1024
  cache_bytes = { node = local.sizing.node.disk_cache_max_size_bytes, worker = local.gib, follower = 0 }

  # Services, keyed by process role. Each has its own task role, `rtdb.<cell>.<pool>.<process>`, which the issuance
  # function maps to a certificate naming `{node, cell, pool}` (identity issuance.rs).
  units = {
    node     = { size = local.sizing.node, role_name = "rtdb.${local.cell}.${var.pool}.node" }
    worker   = { size = local.sizing.worker, role_name = "rtdb.${local.cell}.${var.pool}.worker" }
    follower = { size = local.sizing.followers, role_name = "rtdb.${local.cell}.${var.pool}.follower" }
  }
  memory_limit = { for role, unit in local.units : role => tostring(floor(unit.size.memory * 0.75) * 1048576) }

  # The engine binds no client socket: the node's client front hands its pgwire service `postgresql` connections and its
  # gRPC services `h2` ones. A client's authority is a capability chain from a registered root, admitted against the key
  # its TLS connection proved (Pass M §3.1), or a grant of the cell's one configured access policy.
  node_settings = <<-YAML
    diskCache:
      path: ${local.cache}
      maxSizeBytes: ${local.cache_bytes.node}
  YAML

  # Each unit's `process` section. No node id is passed: a node's `me` is its transport's SPKI digest, taken from the
  # certificate the issuance function returns, so a separate id could only disagree with it. Both bound their
  # execution memory to their own task size.
  process = {
    node     = <<-YAML
      process:
        node:
          peer: '[::]:${local.peer_port}'
          advertiseHost: '@ADVERTISE_HOST@'
          zone: '@ZONE@'
          clientPort: ${local.client_port}
          cache: ${local.cache}
          quotaBytes: ${local.limits.quota_bytes}
          maxRecordBytes: ${local.limits.max_record_bytes}
          poolClass: '${var.class}'
          maxHoldings: ${local.limits.max_open_per_node}
          maxNodes: ${local.units.node.size.max}
          followerReadTarget: ${local.sizing.followers.target}
          pgwire: ${var.pgwire}
          memoryLimitBytes: ${local.memory_limit.node}
    YAML
    worker   = <<-YAML
      process:
        worker:
          peer: '[::]:${local.peer_port}'
          advertiseHost: '@ADVERTISE_HOST@'
          zone: '@ZONE@'
          cache: ${local.cache}
          memoryLimitBytes: ${local.memory_limit.worker}
    YAML
    follower = <<-YAML
      process:
        follower:
          peer: '[::]:${local.peer_port}'
          advertiseHost: '@ADVERTISE_HOST@'
          zone: '@ZONE@'
          cache: ${local.cache}
          memoryLimitBytes: ${local.memory_limit.follower}
    YAML
  }

  environment = {
    node = {
      RTDB_ADVERTISE      = "1"
      # Every node's `diskCache`, `domainStorage` and `authn` come from the pool and cell contracts. The launcher
      # appends them after any `RTDB_ENGINE` secret, so duplicate-key YAML decoding refuses a secret that tries to
      # override them.
      RTDB_DISK_CACHE     = local.node_settings
      RTDB_DOMAIN_STORAGE = var.cell.storage.domain_storage
      RTDB_AUTHN          = "authn: ${indent(2, var.cell.process.configured_access)}"
    }
    worker = {
      RTDB_ADVERTISE      = "1"
      RTDB_DOMAIN_STORAGE = var.cell.storage.domain_storage
    }
    follower = {
      RTDB_ADVERTISE      = "1"
      RTDB_DOMAIN_STORAGE = var.cell.storage.domain_storage
    }
  }

  # The metrics agent beside each process (README, "Metrics"): a Prometheus in agent mode that takes the process's OTLP
  # on loopback and sends it to the cell's workspace. The process never waits for it. The agent has its own memory, in
  # a task made larger by the smallest step that Fargate offers at the task's CPU, and at most a small share of a busy CPU.
  # It promotes the resource attributes that RTDB's alert rules group by (monitoring/prometheus.yml).
  agent = {
    port   = local.published.metrics_agent.port
    cpu    = 64
    memory = 512
    config = var.cell.process.metrics == null ? null : jsonencode({
      otlp = {
        translation_strategy        = "UnderscoreEscapingWithSuffixes"
        promote_resource_attributes = ["rtdb.role", "rtdb.cell", "rtdb.pool", "rtdb.node.id"]
      }
      remote_write = [{ url = var.cell.process.metrics.remote_write_url, sigv4 = { region = var.cell.process.metrics.region } }]
    })
  }
  task_memory = { for role, unit in local.units : role => unit.size.memory + (
    var.cell.process.metrics == null ? 0 : unit.size.cpu >= 16384 ? 8192 : unit.size.cpu >= 8192 ? 4096 : 1024
  ) }
  metrics_modules = var.cell.process.metrics == null ? null : <<-YAML
    modules:
      - !Otlp
        endpoint: http://[::1]:${local.agent.port}/api/v1/otlp/v1/metrics
        interval: PT1M
  YAML

  # ECS secrets are resolved by the pool's account-local node execution role.
  secrets = {
    node     = local.node_configuration_secret == null ? {} : { RTDB_ENGINE = local.node_configuration_secret }
    worker   = {}
    follower = {}
  }

  ports = {
    node     = [local.peer_port, local.client_port]
    worker   = [local.peer_port]
    follower = [local.peer_port]
  }

  # OD-SP12: a node drains its holdings within 80 s of SIGTERM (`DRAIN_WITHIN`), inside `stopTimeout = 90`; a follower
  # finishes its relayed reads within 20 s (`FOLLOWER_DRAIN_WITHIN`), inside `stopTimeout = 30`.
  stop_timeout = { node = 90, worker = 30, follower = 30 }
}

resource "aws_cloudwatch_log_group" "unit" {
  for_each          = local.units
  name              = "/ecs/${var.cell.identity.name}/${var.pool}-${each.key}"
  retention_in_days = 30
  tags              = var.tags
}

resource "aws_ecs_task_definition" "unit" {
  for_each                 = local.units
  family                   = "${var.cell.identity.name}-${var.pool}-${each.key}"
  requires_compatibilities = [var.nvme == null ? "FARGATE" : "EC2"]
  network_mode             = "awsvpc"
  cpu                      = each.value.size.cpu
  memory                   = local.task_memory[each.key]
  task_role_arn            = aws_iam_role.unit[each.key].arn
  execution_role_arn       = local.member ? aws_iam_role.member_execution[each.key].arn : var.cell.process.execution_roles[each.key]
  # Leave room for the image and scratch I/O outside the disk cache.
  dynamic "ephemeral_storage" {
    for_each = var.nvme == null ? [1] : []
    content {
      size_in_gib = max(21, 10 + 2 * ceil(local.cache_bytes[each.key] / local.gib))
    }
  }
  dynamic "volume" {
    for_each = var.nvme == null ? [] : [1]
    content {
      name      = "nvme"
      host_path = "/run/rtdb-nvme"
    }
  }
  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }
  container_definitions = jsonencode(concat([merge({
    name       = "rtdb"
    image      = var.image
    essential  = true
    user       = "20000:20000"
    entryPoint = ["/bin/sh", "-ec"]
    command    = [var.cell.process.launcher, "rtdb"]
    environment = [for name, value in merge(
      {
        AWS_REGION      = var.cell.identity.region
        RTDB_TRUST      = var.cell.process.trust
        RTDB_DEPLOYMENT = var.cell.process.deployment
        RTDB_PROCESS    = local.process[each.key]
        RTDB_ZONES      = local.member ? jsonencode(local.zone_names) : null
        RTDB_MODULES    = local.metrics_modules
      },
      local.environment[each.key],
      var.nvme == null ? {} : { RTDB_NVME_CAP = tostring(coalesce(var.nvme.maximum_bytes, 0)) },
    ) : { name = name, value = value } if value != null]
    secrets         = [for name, value in local.secrets[each.key] : { name = name, valueFrom = value }]
    stopTimeout     = local.stop_timeout[each.key]
    portMappings    = [for port in local.ports[each.key] : { containerPort = port, protocol = "tcp" }]
    linuxParameters = { capabilities = { drop = ["ALL"] } }
    logConfiguration = { logDriver = "awslogs", options = {
      awslogs-group         = aws_cloudwatch_log_group.unit[each.key].name
      awslogs-region        = var.cell.identity.region
      awslogs-stream-prefix = "${var.pool}-${each.key}"
    } }
    }, var.nvme == null ? {} : {
    mountPoints = [{ sourceVolume = "nvme", containerPath = "/mnt/rtdb-nvme", readOnly = false }]
    }, {
    # Beside an agent, the process keeps the memory that it has without one.
    for name, value in { cpu = each.value.size.cpu - local.agent.cpu, memory = each.value.size.memory } :
    name => value if var.cell.process.metrics != null
    })], [for metrics in var.cell.process.metrics == null ? [] : [var.cell.process.metrics] : {
    name       = "metrics"
    image      = var.image
    essential  = false
    user       = "20000:20000"
    cpu        = local.agent.cpu
    memory     = local.agent.memory
    entryPoint = ["/bin/sh", "-ec"]
    command = [<<-SH
      printf '%s' "$AGENT_CONFIG" > /tmp/agent.json
      exec /usr/local/bin/rtdb-metrics-agent --agent --config.file=/tmp/agent.json --storage.agent.path=/tmp/agent \
        --storage.agent.wal-truncate-frequency=5m --storage.agent.retention.min-time=1m --storage.agent.retention.max-time=30m \
        --web.enable-otlp-receiver --web.listen-address='[::1]:${local.agent.port}' --log.level=warn
    SH
    ]
    environment = [
      { name = "AGENT_CONFIG", value = local.agent.config },
      { name = "AWS_REGION", value = metrics.region },
      { name = "GOMAXPROCS", value = "1" },
      { name = "GOMEMLIMIT", value = "400MiB" },
    ]
    restartPolicy   = { enabled = true, restartAttemptPeriod = 60 }
    linuxParameters = { capabilities = { drop = ["ALL"] } }
    logConfiguration = { logDriver = "awslogs", options = {
      awslogs-group         = aws_cloudwatch_log_group.unit[each.key].name
      awslogs-region        = var.cell.identity.region
      awslogs-stream-prefix = "${var.pool}-${each.key}"
    } }
  }]))
  lifecycle {
    # The agent reserves another 256 MiB. No two tasks can share a host,
    # even during a rolling deployment. Leave room for the kernel as well.
    precondition {
      condition = var.nvme == null ? true : (
        !local.member && each.value.size.cpu <= var.nvme.host_cpu &&
        each.value.size.memory * 2 >= var.nvme.host_memory &&
        local.task_memory[each.key] + 768 <= var.nvme.host_memory
      )
      error_message = "Use a home pool and a host that fits every task with 768 MiB spare and at most twice each RTDB container's memory."
    }
    precondition {
      condition     = local.cache_bytes.node >= 1 && floor(local.cache_bytes.node) == local.cache_bytes.node && local.cache_bytes.node <= 95 * local.gib
      error_message = "Use a whole positive node.disk_cache_max_size_bytes of at most 95 GiB, so that the task has room for scratch I/O and its image."
    }
    precondition {
      condition     = data.aws_region.current.region == var.cell.identity.region
      error_message = "Place the pool in the cell's AWS region."
    }
    precondition {
      condition = local.member ? (
        var.cell.network.cell_account_pools_enabled && try(var.cell_account_network.account == local.account, false) &&
        startswith(var.pool, "m-${local.account}-") && local.member_pool &&
        can(regex("^${local.member_cluster_prefix}[a-zA-Z0-9_-]+$", var.cell_account_cluster_arn))
      ) : !local.member_pool && var.cell_account_network == null && var.cell_account_cluster_arn == null && var.cell_account_node_configuration_secret == null && length(var.cell_account_secrets_kms_key_arns) == 0
      error_message = "For a member pool, use the local cluster and member network in its m-<account>- pool namespace."
    }
    precondition {
      condition = var.cell_account_network == null ? true : (
        data.aws_ec2_transit_gateway_vpc_attachment.member[0].vpc_id == var.cell_account_network.vpc_id &&
        data.aws_ec2_transit_gateway_vpc_attachment.member[0].vpc_owner_id == local.account &&
        data.aws_ec2_transit_gateway_vpc_attachment.member[0].transit_gateway_id == var.cell.network.member_transit.gateways[var.cell_account_network.gateway].gateway_id &&
        data.aws_ec2_transit_gateway_vpc_attachment.member[0].ipv6_support == "enable" &&
        alltrue([for zone, subnet in data.aws_subnet.member :
          subnet.vpc_id == var.cell_account_network.vpc_id && subnet.owner_id == local.account &&
          subnet.availability_zone_id == zone && !subnet.map_public_ip_on_launch &&
          subnet.assign_ipv6_address_on_creation && can(cidrhost(subnet.ipv6_cidr_block, 0))
        ]) &&
        alltrue([for group in data.aws_security_group.member :
          group.vpc_id == var.cell_account_network.vpc_id
        ])
      )
      error_message = "Use private subnets in their declared AZs and role groups owned by the member VPC, attached to the cell gateway with IPv6 enabled."
    }
    precondition {
      condition = !local.member || (
        (var.cell.process.node_configuration_secret == null || var.cell_account_node_configuration_secret != null) &&
        (var.cell_account_node_configuration_secret == null || can(regex(
          "^arn:[^:]+:(secretsmanager|ssm):${var.cell.identity.region}:${local.account}:",
          var.cell_account_node_configuration_secret,
        ))) &&
        alltrue([for arn in var.cell_account_secrets_kms_key_arns : can(regex(
          "^arn:[^:]+:kms:${var.cell.identity.region}:${local.account}:key/", arn,
        ))])
      )
      error_message = "Use an account-local node engine secret in the cell's region when home uses a secret."
    }
  }
  tags = var.tags
}

resource "aws_ecs_service" "unit" {
  for_each             = local.units
  name                 = "${var.pool}-${each.key}"
  cluster              = local.cluster_arn
  task_definition      = aws_ecs_task_definition.unit[each.key].arn
  desired_count        = each.value.size.min
  launch_type          = var.nvme == null ? "FARGATE" : null
  platform_version     = var.nvme == null ? "1.4.0" : null
  force_new_deployment = var.nvme != null
  dynamic "capacity_provider_strategy" {
    for_each = var.nvme == null ? [] : [var.nvme.provider_name]
    content {
      capacity_provider = capacity_provider_strategy.value
      weight            = 1
    }
  }
  # New tasks start before old ones stop: a draining node releases to a successor that is already a member.
  # The designated recovery node is the exception: it stops before its one successor starts.
  deployment_minimum_healthy_percent = local.designated && each.key == "node" ? 0 : 100
  deployment_maximum_percent         = local.designated && each.key == "node" ? 100 : 200
  network_configuration {
    subnets          = local.member ? values(local.member_subnets) : var.cell.network.subnet_ids
    security_groups = local.member ? compact([lookup(local.member_groups, each.key, null)]) : concat(
      [var.cell.network.security_groups[each.key]],
      contains(["node", "follower"], each.key) ? [var.cell.network.keeper_client_group] : [],
    )
    assign_public_ip = false
  }
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
  # Application Auto Scaling owns the count: target tracking on CPU for nodes and workers (R8), step scaling on their
  # pool's read demand for followers (R13b).
  lifecycle {
    ignore_changes = [desired_count]
    # The sizing, as overridden, still runs at least one node and one worker, followers from zero, and scales no
    # lower than it starts.
    precondition {
      condition     = each.value.size.min >= (each.key == "follower" ? 0 : 1) && each.value.size.max >= max(each.value.size.min, 1) && floor(each.value.size.min) == each.value.size.min && floor(each.value.size.max) == each.value.size.max
      error_message = "Run at least one ${each.key} (a follower from zero), with max >= min and max >= 1."
    }
  }
  depends_on = [
    aws_iam_role_policy_attachment.member_execution,
    aws_iam_role_policy.member_node_secret,
    aws_iam_role_policy.storage,
    aws_iam_role_policy.registers,
    aws_iam_role_policy_attachment.node,
    aws_iam_role_policy.node_pool,
    aws_iam_role_policy.node_disposal,
    aws_iam_role_policy.recovery_node,
    aws_iam_role_policy.follower_pool,
    aws_iam_role_policy.worker_pool,
    aws_iam_role_policy.metrics,
  ]
  tags = var.tags
}

resource "aws_appautoscaling_target" "unit" {
  for_each           = local.units
  service_namespace  = "ecs"
  scalable_dimension = "ecs:service:DesiredCount"
  resource_id        = "service/${local.cluster_name}/${aws_ecs_service.unit[each.key].name}"
  min_capacity       = each.value.size.min
  max_capacity       = each.value.size.max
  tags               = var.tags
}

resource "aws_appautoscaling_policy" "unit" {
  for_each           = { for role, target in aws_appautoscaling_target.unit : role => target if role != "follower" }
  name               = "${var.cell.identity.name}-${var.pool}-${each.key}-cpu"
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


# Read followers scale on their pool's read demand (R13b; the client sends no demand signal), from zero.
# Target tracking cannot: it scales a per-capacity metric in proportion to the running count, which from zero stays
# zero, and its per-capacity metric has no capacity to divide by. Step scaling with exact capacities needs no running
# count: the number of followers is a function of the pool's demand alone. An alarm with an Auto Scaling action invokes
# its policy once a minute for as long as it stays in ALARM (CloudWatch alarm actions), so:
#   demand  ALARM after `demand_minutes` consecutive minutes with at least one bounded read; while it stays there, its
#           policy sets the count to the band the minute's demand reaches (band k, [k-1, k) followers' worth, sets k;
#           the last is open), from 1 to RTDB's ceiling. A lower count waits out its cooldown.
#   idle    ALARM after `idle_minutes` consecutive minutes with none (or no node reporting); its policy sets zero.
# The two alarms are never in ALARM together, and a demand that comes and goes between them moves neither, so the count
# does not flap. Certified head reads still count while no follower is available, so they can scale the pool from zero.
# Caller-bounded reads can use the nodes' own replicas.
resource "aws_cloudwatch_metric_alarm" "follower_demand" {
  alarm_name          = "${var.cell.identity.name}-${var.pool}-follower-demand"
  alarm_description   = "The pool's bounded reads per minute, for ${local.follower_scaling.demand_minutes} minutes: its followers follow their band."
  namespace           = local.metrics_namespace
  metric_name         = local.pool_demand
  dimensions          = { cell = local.cell, pool = var.pool }
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = local.follower_scaling.demand_minutes
  datapoints_to_alarm = local.follower_scaling.demand_minutes
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_appautoscaling_policy.follower_demand.arn]
  tags                = var.tags
}

resource "aws_appautoscaling_policy" "follower_demand" {
  name               = "${var.cell.identity.name}-${var.pool}-follower-demand"
  policy_type        = "StepScaling"
  service_namespace  = aws_appautoscaling_target.unit["follower"].service_namespace
  scalable_dimension = aws_appautoscaling_target.unit["follower"].scalable_dimension
  resource_id        = aws_appautoscaling_target.unit["follower"].resource_id
  step_scaling_policy_configuration {
    adjustment_type         = "ExactCapacity"
    cooldown                = local.follower_scaling.cooldown
    metric_aggregation_type = "Maximum"
    dynamic "step_adjustment" {
      for_each = range(1, local.sizing.followers.max + 1)
      content {
        metric_interval_lower_bound = (step_adjustment.value - 1) * local.follower_scaling.band
        metric_interval_upper_bound = step_adjustment.value == local.sizing.followers.max ? null : step_adjustment.value * local.follower_scaling.band
        scaling_adjustment          = step_adjustment.value
      }
    }
  }
}

resource "aws_cloudwatch_metric_alarm" "follower_idle" {
  alarm_name          = "${var.cell.identity.name}-${var.pool}-follower-idle"
  alarm_description   = "No bounded read in the pool for ${local.follower_scaling.idle_minutes} minutes: it runs no follower."
  namespace           = local.metrics_namespace
  metric_name         = local.pool_demand
  dimensions          = { cell = local.cell, pool = var.pool }
  statistic           = "Sum"
  period              = 60
  evaluation_periods  = local.follower_scaling.idle_minutes
  datapoints_to_alarm = local.follower_scaling.idle_minutes
  comparison_operator = "LessThanThreshold"
  threshold           = 1
  treat_missing_data  = "breaching"
  alarm_actions       = [aws_appautoscaling_policy.follower_idle.arn]
  tags                = var.tags
}

resource "aws_appautoscaling_policy" "follower_idle" {
  name               = "${var.cell.identity.name}-${var.pool}-follower-idle"
  policy_type        = "StepScaling"
  service_namespace  = aws_appautoscaling_target.unit["follower"].service_namespace
  scalable_dimension = aws_appautoscaling_target.unit["follower"].scalable_dimension
  resource_id        = aws_appautoscaling_target.unit["follower"].resource_id
  step_scaling_policy_configuration {
    adjustment_type         = "ExactCapacity"
    cooldown                = local.follower_scaling.cooldown
    metric_aggregation_type = "Maximum"
    step_adjustment {
      metric_interval_upper_bound = 0
      scaling_adjustment          = 0
    }
  }
}
