# Multi mode (IDEAL draft 4, the candidate for SPEC revision 4): one module instance is one cell. ECS services from
# the one `rtdb` image, each with its own task role (OD-SP14, OD-SP16, R8):
#   <pool>-node   per pool, a node (`rtdb run`): writers; terminates client TLS on its client port (6432) with the
#                 cell's client certificate, then serves pgwire and Flight from loopback; peer listener for its pool's
#                 nodes and the control role; runs its pool's timers by rank; drains on SIGTERM (OD-SP12).
#   <pool>-worker per pool, a worker (`rtdb run`): compaction jobs from nodes. Nodes, not workers, collect the domain
#                 (R5, OD-SP14).
#   ingress       once per cell, `rtdb run` of the edge (IDEAL §9), the only service behind the public NLB; a
#                 stateless layer-4 splice that reads each ClientHello's SNI, never terminates TLS and holds no
#                 certificate.
# There is no reconciler (IDEAL §1 "What the laws remove"). The control-plane state is object-store registers in the
# cell's registers bucket (multi_registers.tf), not a DynamoDB table: `head/`, `name/`, `member/` and `due/` per pool,
# and versioned `route/<cell>/` rows, written by pool nodes and operators.
# Every pool shares the cell's one storage domain (storage.tf; O3's default, one domain per cell).
# Every node and worker obtains its node certificate from the cell's issuance function (P6) and trusts the cell CA, by
# default the ones multi_identity.tf creates. Ingress obtains none.
# Each process runs `rtdb run --config` over one configuration document: the cell's `deployment` (its media, the same
# for every process) and the process's own `process` section, with a node's or worker's engine settings under `engine`.

# A supplied identity's CA, read for the deployment's `trust` when no `ca_trust_pem` is given. Without `var.multi.identity`, the
# module's own CA (multi_identity.tf) is the trust anchor.
data "aws_acmpca_certificate_authority" "multi_cell" {
  count = local.multi_services && try(var.multi.identity.ca_trust_pem == null, false) ? 1 : 0
  arn   = var.multi.identity.ca_arn
}

locals {
  multi_services = var.multi != null
  multi_config   = var.multi
  # Role kinds: one security group and one execution role each.
  multi_roles = local.multi_services ? toset(["node", "worker", "ingress"]) : toset([])

  # Services, keyed `<pool>-node`, `<pool>-worker` and `ingress`. Pool keys end in `-node` or `-worker`,
  # so no two collide. Each service has its own task role: `rtdb.<cell>.<pool>.<process>` for a pool's node and
  # worker, which the issuance function maps to a certificate naming `{node, cell, pool}` (identity issuance.rs), and
  # `rtdb.<cell>.ingress` for the edge, which the issuance function refuses.
  multi_units = !local.multi_services ? {} : merge(
    { for pair in setproduct(keys(local.multi_config.pools), ["node", "worker"]) : "${pair[0]}-${pair[1]}" => {
      role      = pair[1]
      pool      = pair[0]
      size      = local.multi_config.pools[pair[0]][pair[1]]
      role_name = "rtdb.${local.multi_config.cell}.${pair[0]}.${pair[1]}"
    } },
    {
      ingress = { role = "ingress", pool = null, size = local.multi_config.ingress_tasks, role_name = "rtdb.${local.multi_config.cell}.ingress" }
    },
  )
  multi_node_units = { for key, unit in local.multi_units : key => unit if unit.role == "node" }

  multi_peer_port    = 3001
  multi_client_port  = 6432
  multi_jobs_port    = 3002
  multi_cache_port   = 3003
  multi_pgwire_port  = 5432
  multi_flight_port  = 3000
  multi_cache        = "/var/lib/rtdb/cache"
  multi_flight       = try(local.multi_config.ingress.flight, false)
  multi_registers    = local.multi_services ? aws_s3_bucket.multi_registers[0].bucket : null
  multi_domain       = try(local.multi_config.storage.domain, null)
  multi_data_root    = try(local.multi_config.storage.prefix == null || local.multi_config.storage.prefix == "" ? "data/${local.multi_domain}" : "${trimsuffix(local.multi_config.storage.prefix, "/")}/data/${local.multi_domain}", null)
  multi_memory_limit = { for key, unit in local.multi_units : key => tostring(floor(unit.size.memory * 0.75) * 1048576) }

  # The cell's deployment, the same for every process: its trust anchors and identity, the registers bucket, the keepers'
  # zones and `q`, the storage domain's objects and its key home under the domain's KMS keys, and the cell's client
  # certificate (read only by nodes).
  multi_deployment = !local.multi_services ? "" : <<-YAML
    deployment:
      cloud:
        trust: trust.pem
        identity: {issued: {url: '${local.multi_identity_url}'}}
        registers: {bucket: ${local.multi_registers}}
        keepers:
          zones: [${join(", ", distinct([for keeper in local.multi_config.logkeeper.keepers : keeper.zone]))}]
          quietMs: ${local.multi_config.logkeeper.q_ms}
        domain: ${local.multi_domain}
        objects:
          s3:
            bucket: ${aws_s3_bucket.data[0].bucket}
            %{if local.multi_config.storage.prefix != null}prefix: ${local.multi_config.storage.prefix}
            %{endif}
        keys:
          primaryBucket: ${aws_s3_bucket.primary_keys[0].bucket}
          replicaBucket: ${aws_s3_bucket.replica_keys[0].bucket}
          kmsKeyArn: ${aws_kms_key.domain[0].arn}
          replicaKmsKeyArn: ${aws_kms_replica_key.domain[0].arn}
        clientTls: {certificate: tls-certificate.pem, privateKey: tls-private-key.pem}
  YAML

  # The engine's `domainStorage` settings every storage-backed process reads (node, worker); the media are the
  # deployment's.
  multi_domain_storage = !local.multi_services ? "" : <<-YAML
    domainStorage:
      collectionInterval: ${local.multi_config.storage.collection_interval}
      jobInterval: ${local.multi_config.storage.job_interval}
  YAML

  # The node binds both client listeners to loopback; the host enforces it as well.
  multi_node_configuration = "${local.multi_node_settings}${local.multi_domain_storage}"
  multi_node_settings      = <<-YAML
    diskCache:
      path: ${local.multi_cache}
      maxSizeBytes: 8589934592
    server:
      host: 127.0.0.1
      port: 0
    flightSql:
      host: 127.0.0.1
      port: 0
    authn: !SingleRootUser
      password: !Env RTDB_ROOT_PASSWORD
  YAML

  # Run as `sh -ec SCRIPT rtdb`. It writes the trust anchor and the node's client TLS files to a private directory, then
  # the configuration document: the deployment, the process section with the task's address and zone filled in, and the
  # engine settings indented under the process section's `engine`.
  multi_launcher = <<-SH
    umask 077
    cd "$(mktemp -d /tmp/rtdb.XXXXXXXX)"
    printf '%s' "$RTDB_TRUST" > trust.pem
    if [ -n "$${RTDB_TLS_CERTIFICATE:-}" ]; then
      printf '%s' "$RTDB_TLS_CERTIFICATE" > tls-certificate.pem
      printf '%s' "$RTDB_TLS_PRIVATE_KEY" > tls-private-key.pem
    fi
    address=127.0.0.1
    zone=local
    if [ "$${RTDB_ADVERTISE:-0}" = 1 ]; then
      address=$(curl --fail --silent --max-time 5 "$ECS_CONTAINER_METADATA_URI_V4" | jq -er '[.Networks[] | select(.NetworkMode == "awsvpc") | .IPv4Addresses[]] | if length == 1 then .[0] else error("Expected one task IPv4 address") end')
      zone=$(curl --fail --silent --max-time 5 "$ECS_CONTAINER_METADATA_URI_V4/task" | jq -er '.AvailabilityZone')
    fi
    {
      printf '%s\n' "$RTDB_DEPLOYMENT"
      printf '%s\n' "$RTDB_PROCESS" | sed -e "s/@ADVERTISE_HOST@/$address/" -e "s/@ZONE@/$zone/"
      if [ -n "$${RTDB_ENGINE:-}" ]; then
        printf '    engine:\n'
        printf '%s\n' "$RTDB_ENGINE" | sed 's/^/      /'
      fi
    } > config.yaml
    unset RTDB_TRUST RTDB_DEPLOYMENT RTDB_PROCESS RTDB_ENGINE RTDB_TLS_CERTIFICATE RTDB_TLS_PRIVATE_KEY
    exec /usr/local/bin/rtdb run --config "$PWD/config.yaml"
  SH

  # Each unit's `process` section. No node id is passed: a node's `me` is its transport's SPKI digest, taken from the
  # certificate the issuance function returns, so a separate id could only disagree with it. Every process but ingress
  # bounds its execution memory to its own task size.
  multi_process = !local.multi_services ? {} : { for key, unit in local.multi_units : key => {
    node    = <<-YAML
      process:
        node:
          peer: 0.0.0.0:${local.multi_peer_port}
          advertiseHost: '@ADVERTISE_HOST@'
          zone: '@ZONE@'
          clientPort: ${local.multi_client_port}
          cache: ${local.multi_cache}
          peerCachePort: ${local.multi_cache_port}
          quotaBytes: ${local.multi_config.limits.quota_bytes}
          maxRecordBytes: ${local.multi_config.limits.max_record_bytes}
          memoryLimitBytes: ${local.multi_memory_limit[key]}
    YAML
    worker  = <<-YAML
      process:
        worker:
          listen: 0.0.0.0:${local.multi_jobs_port}
          advertiseHost: '@ADVERTISE_HOST@'
          zone: '@ZONE@'
          cache: ${local.multi_cache}
          peerCachePort: ${local.multi_cache_port}
          memoryLimitBytes: ${local.multi_memory_limit[key]}
    YAML
    ingress = <<-YAML
      process:
        ingress:
          cell: ${local.multi_config.cell}
          listen: 0.0.0.0:${local.multi_pgwire_port}
          nodeClientPort: ${local.multi_client_port}
          shutdownGraceSecs: 20
          %{if local.multi_flight}flightListen: 0.0.0.0:${local.multi_flight_port}
          %{endif}
    YAML
  }[unit.role] }

  multi_environment = try({
    node = {
      RTDB_ADVERTISE = "1"
      RTDB_ENGINE    = local.multi_config.node_configuration_secret == null ? local.multi_node_configuration : null
    }
    worker = {
      RTDB_ADVERTISE = "1"
      RTDB_ENGINE    = local.multi_domain_storage
    }
    ingress = {}
  }, {})

  # ECS secrets: Secrets Manager selectors or SSM parameter ARNs, resolved by each service's own execution role.
  multi_secrets = try({
    node = merge(
      { RTDB_ROOT_PASSWORD = var.root_password_secret },
      local.multi_config.node_configuration_secret == null ? {} : { RTDB_ENGINE = local.multi_config.node_configuration_secret },
      {
        RTDB_TLS_CERTIFICATE = local.multi_config.client_tls.certificate_secret
        RTDB_TLS_PRIVATE_KEY = local.multi_config.client_tls.private_key_secret
      },
    )
    worker  = {}
    ingress = {}
  }, {})

  multi_ports = {
    node    = [local.multi_peer_port, local.multi_client_port, local.multi_cache_port]
    worker  = [local.multi_jobs_port, local.multi_cache_port]
    ingress = concat([local.multi_pgwire_port], local.multi_flight ? [local.multi_flight_port] : [])
  }

  # OD-SP12: a node drains its holdings within 80 s of SIGTERM (`DRAIN_WITHIN`), inside `stopTimeout = 90`.
  multi_stop_timeout = { node = 90, worker = 30, ingress = 30 }
}

resource "aws_cloudwatch_log_group" "multi" {
  for_each          = local.multi_units
  name              = "/ecs/${var.name}/${each.key}"
  retention_in_days = 30
  tags              = var.tags
}

resource "aws_ecs_task_definition" "multi" {
  for_each                 = local.multi_units
  family                   = "${var.name}-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = each.value.size.cpu
  memory                   = each.value.size.memory
  task_role_arn            = aws_iam_role.multi[each.key].arn
  execution_role_arn       = aws_iam_role.multi_execution[each.value.role].arn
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
    command    = [local.multi_launcher, "rtdb"]
    environment = [for name, value in merge(
      {
        AWS_REGION      = data.aws_region.current.region
        RTDB_TRUST      = local.multi_trust
        RTDB_DEPLOYMENT = local.multi_deployment
        RTDB_PROCESS    = local.multi_process[each.key]
      },
      local.multi_environment[each.value.role],
    ) : { name = name, value = value } if value != null]
    secrets         = [for name, value in local.multi_secrets[each.value.role] : { name = name, valueFrom = value }]
    stopTimeout     = local.multi_stop_timeout[each.value.role]
    portMappings    = [for port in local.multi_ports[each.value.role] : { containerPort = port, protocol = "tcp" }]
    linuxParameters = { capabilities = { drop = ["ALL"] } }
    logConfiguration = { logDriver = "awslogs", options = {
      awslogs-group         = aws_cloudwatch_log_group.multi[each.key].name
      awslogs-region        = data.aws_region.current.region
      awslogs-stream-prefix = each.key
    } }
  }])
  tags = var.tags
}

resource "aws_ecs_service" "multi" {
  for_each         = local.multi_units
  name             = each.key
  cluster          = aws_ecs_cluster.cluster.arn
  task_definition  = aws_ecs_task_definition.multi[each.key].arn
  desired_count    = each.value.size.min
  launch_type      = "FARGATE"
  platform_version = "1.4.0"
  # New tasks start before old ones stop: a draining node releases to a successor that is already a member.
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  network_configuration {
    subnets = var.private_subnet_ids
    security_groups = concat(
      [aws_security_group.multi[each.value.role].id],
      each.value.role == "node" && var.log_client_security_group_id != null ? [var.log_client_security_group_id] : [],
    )
    assign_public_ip = false
  }
  dynamic "load_balancer" {
    for_each = each.value.role == "ingress" ? local.multi_ingress_listeners : {}
    content {
      target_group_arn = aws_lb_target_group.multi_ingress[load_balancer.key].arn
      container_name   = "rtdb"
      container_port   = load_balancer.value.container_port
    }
  }
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
  # Application Auto Scaling owns the count: target tracking for nodes, workers and ingress (R8).
  lifecycle {
    ignore_changes = [desired_count]
  }
  depends_on = [
    aws_iam_role_policy.multi,
    aws_iam_role_policy.multi_node_disposal,
    aws_iam_role_policy.multi_registers,
    aws_iam_role_policy.multi_execution,
    aws_iam_role_policy_attachment.multi_execution,
    aws_lb_listener.multi_ingress,
    aws_vpc_security_group_ingress_rule.multi_peer,
    aws_vpc_security_group_ingress_rule.multi_client,
    aws_vpc_security_group_ingress_rule.multi_jobs,
    aws_vpc_security_group_ingress_rule.multi_peer_cache,
    aws_vpc_security_group_ingress_rule.multi_ingress,
    aws_vpc_security_group_egress_rule.multi,
  ]
  tags = var.tags
}

resource "aws_appautoscaling_target" "multi" {
  for_each           = local.multi_units
  service_namespace  = "ecs"
  scalable_dimension = "ecs:service:DesiredCount"
  resource_id        = "service/${aws_ecs_cluster.cluster.name}/${aws_ecs_service.multi[each.key].name}"
  min_capacity       = each.value.size.min
  max_capacity       = each.value.size.max
  tags               = var.tags
}

resource "aws_appautoscaling_policy" "multi" {
  for_each           = aws_appautoscaling_target.multi
  name               = "${var.name}-${each.key}-cpu"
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
