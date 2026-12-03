# Multi mode (SPEC revision 3, §6.1): one module instance is one cell. ECS services from the one `rtdb-multi` image,
# each with its own task role (OD-SP14, OD-SP16, R8):
#   <pool>-node   per pool, `rtdb-multi node`: holdings; pgwire and Flight on loopback only; peer listener for
#                 ingress, nodes and reconcile; drains on SIGTERM (OD-SP12).
#   <pool>-worker per pool, `rtdb-multi worker`: compaction jobs from nodes. Nodes, not workers, collect the domain
#                 (R5, OD-SP14).
#   ingress       once per cell, `rtdb-multi ingress`: the only service behind the public NLB; terminates the cell's
#                 public TLS.
#   reconcile     once per cell, `rtdb-multi reconcile`: classes `deadlines` and `drill`, 2+ tasks, fixed count.
# Every pool shares the cell's one storage domain (storage.tf; O3's default, one domain per cell).
# Every task obtains its node certificate from the cell's issuance function (P6) and trusts the cell CA, by default
# the ones multi_identity.tf creates.

# A supplied identity's CA, read for `--trust` when no `ca_trust_pem` is given. Without `var.multi.identity`, the
# module's own CA (multi_identity.tf) is the trust anchor.
data "aws_acmpca_certificate_authority" "multi_cell" {
  count = local.multi_services && try(var.multi.identity.ca_trust_pem == null, false) ? 1 : 0
  arn   = var.multi.identity.ca_arn
}

locals {
  multi_services = var.multi != null
  multi_config   = var.multi
  # Role kinds: one security group and one execution role each.
  multi_roles = local.multi_services ? toset(["node", "worker", "ingress", "reconcile"]) : toset([])

  # Services, keyed `<pool>-node`, `<pool>-worker`, `ingress` and `reconcile`. Pool keys end in `-node` or `-worker`,
  # so no two collide. Each service has its own task role, named for the issuance function: pool roles
  # `rtdb.<cell>.<pool>.<role>`, the cell-wide roles `rtdb.<cell>.<role>` (identity issuance.rs).
  multi_units = !local.multi_services ? {} : merge(
    { for pair in setproduct(keys(local.multi_config.pools), ["node", "worker"]) : "${pair[0]}-${pair[1]}" => {
      role      = pair[1]
      pool      = pair[0]
      size      = local.multi_config.pools[pair[0]][pair[1]]
      role_name = "rtdb.${local.multi_config.cell}.${pair[0]}.${pair[1]}"
    } },
    {
      ingress   = { role = "ingress", pool = null, size = local.multi_config.ingress_tasks, role_name = "rtdb.${local.multi_config.cell}.ingress" }
      reconcile = { role = "reconcile", pool = null, size = local.multi_config.reconcile, role_name = "rtdb.${local.multi_config.cell}.reconcile" }
    },
  )
  multi_node_units = { for key, unit in local.multi_units : key => unit if unit.role == "node" }

  multi_peer_port    = 3001
  multi_jobs_port    = 3002
  multi_cache_port   = 3003
  multi_pgwire_port  = 5432
  multi_flight_port  = 3000
  multi_cache        = "/var/lib/rtdb/cache"
  multi_flight       = try(local.multi_config.ingress.flight, false)
  multi_table        = local.multi_table_name == null ? null : "dynamodb:${local.multi_table_name}"
  multi_domain       = try(local.multi_config.storage.domain, null)
  multi_domains      = try(distinct(concat([local.multi_domain], local.multi_config.reconcile_domains)), [])
  multi_data_root    = try(local.multi_config.storage.prefix == null || local.multi_config.storage.prefix == "" ? "data/${local.multi_domain}" : "${trimsuffix(local.multi_config.storage.prefix, "/")}/data/${local.multi_domain}", null)
  multi_memory_limit = { for key, unit in local.multi_units : key => tostring(floor(unit.size.memory * 0.75) * 1048576) }

  # The hosted `domainStorage` section every storage-backed process reads (node, worker, reconcile's drill).
  multi_domain_storage = !local.multi_services ? "" : <<-YAML
    domainStorage:
      bucket: ${aws_s3_bucket.data[0].bucket}
      %{if local.multi_config.storage.prefix != null}prefix: ${local.multi_config.storage.prefix}
      %{endif}domain: ${local.multi_domain}
      collectionInterval: ${local.multi_config.storage.collection_interval}
      collectionGrace: ${local.multi_config.storage.collection_grace}
      jobInterval: ${local.multi_config.storage.job_interval}
      %{if local.multi_config.storage.retired_generation_grace != null}retiredGenerationGrace: ${local.multi_config.storage.retired_generation_grace}
      %{endif}keyService:
        primaryBucket: ${aws_s3_bucket.primary_keys[0].bucket}
        replicaBucket: ${aws_s3_bucket.replica_keys[0].bucket}
        kmsKeyArn: ${aws_kms_key.domain[0].arn}
        replicaKmsKeyArn: ${aws_kms_replica_key.domain[0].arn}
  YAML

  # The node binds both client listeners to loopback; `start_node` enforces it as well.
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

  # Run as `sh -ec SCRIPT rtdb-multi ARGUMENTS...`, so `"$@"` is ARGUMENTS. It writes the trust anchor, the
  # configuration, the ingress TLS files and the journal anchors to a private directory, then appends the task's
  # address and zone for the processes that advertise a member item (RTDB_ADVERTISE=1).
  multi_launcher = <<-SH
    umask 077
    cd "$(mktemp -d /tmp/rtdb-multi.XXXXXXXX)"
    printf '%s' "$RTDB_TRUST" > trust.pem
    if [ -n "$${RTDB_CONFIGURATION:-}" ]; then printf '%s' "$RTDB_CONFIGURATION" > config.yaml; fi
    if [ -n "$${RTDB_TLS_CERTIFICATE:-}" ]; then
      printf '%s' "$RTDB_TLS_CERTIFICATE" > tls-certificate.pem
      printf '%s' "$RTDB_TLS_PRIVATE_KEY" > tls-private-key.pem
    fi
    for journal in $(env | sed -n 's/^RTDB_ANCHOR_\([0-9a-f]*\)=.*/\1/p'); do
      mkdir -p anchors
      printenv "RTDB_ANCHOR_$journal" | base64 -d > "anchors/$journal"
      unset "RTDB_ANCHOR_$journal"
      export LOGKEEPER_ANCHORS="$PWD/anchors"
    done
    unset RTDB_TRUST RTDB_CONFIGURATION RTDB_TLS_CERTIFICATE RTDB_TLS_PRIVATE_KEY
    if [ "$${RTDB_ADVERTISE:-0}" = 1 ]; then
      address=$(curl --fail --silent --max-time 5 "$ECS_CONTAINER_METADATA_URI_V4" | jq -er '[.Networks[] | select(.NetworkMode == "awsvpc") | .IPv4Addresses[]] | if length == 1 then .[0] else error("Expected one task IPv4 address") end')
      zone=$(curl --fail --silent --max-time 5 "$ECS_CONTAINER_METADATA_URI_V4/task" | jq -er '.AvailabilityZone')
      exec /usr/local/bin/rtdb-multi "$@" --advertise-host "$address" --zone "$zone"
    fi
    exec /usr/local/bin/rtdb-multi "$@"
  SH

  multi_identity_arguments = local.multi_services ? ["--trust", "trust.pem", "--identity-url", local.multi_identity_url] : []

  multi_role_command = try({
    node = concat(["node"], local.multi_identity_arguments, [
      "--table", local.multi_table,
      "--journal", local.multi_config.journal_id,
      "--config", "config.yaml",
      "--cache", local.multi_cache,
      "--peer", "0.0.0.0:${local.multi_peer_port}",
      "--peer-cache-port", tostring(local.multi_cache_port),
      "--q-cell-ms", tostring(local.multi_config.limits.q_cell_ms),
      "--quota-bytes", tostring(local.multi_config.limits.quota_bytes),
      "--max-record-bytes", tostring(local.multi_config.limits.max_record_bytes),
      "--max-batch-bytes", tostring(local.multi_config.limits.max_batch_bytes),
    ])
    worker = concat(["worker"], local.multi_identity_arguments, [
      "--table", local.multi_table,
      "--config", "config.yaml",
      "--listen", "0.0.0.0:${local.multi_jobs_port}",
      "--cache", local.multi_cache,
      "--peer-cache-port", tostring(local.multi_cache_port),
    ])
    ingress = concat(["ingress"], local.multi_identity_arguments, [
      "--table", local.multi_table,
      "--listen", "0.0.0.0:${local.multi_pgwire_port}",
      "--tls-certificate", "tls-certificate.pem",
      "--tls-private-key", "tls-private-key.pem",
      "--shutdown-grace", "20",
      ], local.multi_flight ? ["--flight-listen", "0.0.0.0:${local.multi_flight_port}"] : []
    )
    reconcile = concat(["reconcile"], local.multi_identity_arguments, [
      "--table", local.multi_table,
      "--domains", join(",", local.multi_domains),
      ], length(local.multi_config.drill_names) == 0 ? [] : [
      "--drill-names", join(",", local.multi_config.drill_names),
      "--config", "config.yaml",
    ])
  }, {})

  # Every process but ingress and a drill-less reconciler bounds its execution memory to its own task size.
  multi_command = { for key, unit in local.multi_units : key => concat(
    local.multi_role_command[unit.role],
    unit.role == "ingress" || (unit.role == "reconcile" && length(local.multi_config.drill_names) == 0) ? [] : ["--memory-limit", local.multi_memory_limit[key]],
  ) }

  multi_environment = try({
    node = {
      RTDB_ADVERTISE           = "1"
      RTDB_CONFIGURATION       = local.multi_config.node_configuration_secret == null ? local.multi_node_configuration : null
      LOGKEEPER_DISCOVERY      = local.multi_config.logkeeper.discovery_domain
      LOGKEEPER_KEEPERS        = local.multi_config.logkeeper.keepers
      LOGKEEPER_ARCHIVE_BUCKET = local.multi_config.logkeeper.archive_bucket
    }
    worker = {
      RTDB_ADVERTISE     = "1"
      RTDB_CONFIGURATION = local.multi_domain_storage
    }
    ingress = {}
    reconcile = {
      RTDB_CONFIGURATION       = length(local.multi_config.drill_names) == 0 ? null : local.multi_domain_storage
      LOGKEEPER_ARCHIVE_BUCKET = local.multi_config.logkeeper.archive_bucket
    }
  }, {})

  # ECS secrets: Secrets Manager selectors or SSM parameter ARNs, resolved by each service's own execution role.
  multi_secrets = try({
    node = merge(
      { RTDB_ROOT_PASSWORD = var.root_password_secret },
      local.multi_config.node_configuration_secret == null ? {} : { RTDB_CONFIGURATION = local.multi_config.node_configuration_secret },
      { for journal, arn in local.multi_config.logkeeper.anchor_parameter_arns : "RTDB_ANCHOR_${journal}" => arn },
    )
    worker = {}
    ingress = {
      RTDB_TLS_CERTIFICATE = local.multi_config.ingress.tls_certificate_secret
      RTDB_TLS_PRIVATE_KEY = local.multi_config.ingress.tls_private_key_secret
    }
    reconcile = {}
  }, {})

  multi_ports = {
    node      = [local.multi_peer_port, local.multi_cache_port]
    worker    = [local.multi_jobs_port, local.multi_cache_port]
    ingress   = concat([local.multi_pgwire_port], local.multi_flight ? [local.multi_flight_port] : [])
    reconcile = []
  }

  # OD-SP12: a node drains its holdings within 80 s of SIGTERM (`DRAIN_WITHIN`), inside `stopTimeout = 90`.
  multi_stop_timeout = { node = 90, worker = 30, ingress = 30, reconcile = 30 }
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
    command    = concat([local.multi_launcher, "rtdb-multi"], local.multi_command[each.key])
    environment = [for name, value in merge(
      { AWS_REGION = data.aws_region.current.region, RTDB_TRUST = local.multi_trust },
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
  desired_count    = each.value.role == "reconcile" ? each.value.size.count : each.value.size.min
  launch_type      = "FARGATE"
  platform_version = "1.4.0"
  # New tasks start before old ones stop: a draining node releases to a successor that is already a member.
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  network_configuration {
    subnets = var.private_subnet_ids
    security_groups = concat(
      [aws_security_group.multi[each.value.role].id],
      each.value.role == "node" && var.journal_client_security_group_id != null ? [var.journal_client_security_group_id] : [],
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
  # Application Auto Scaling owns the count: target tracking for nodes, workers and ingress (R8), a fixed count
  # for the reconciler.
  lifecycle {
    ignore_changes = [desired_count]
  }
  depends_on = [
    aws_iam_role_policy.multi,
    aws_iam_role_policy.multi_node_disposal,
    aws_iam_role_policy.multi_execution,
    aws_iam_role_policy_attachment.multi_execution,
    aws_lb_listener.multi_ingress,
    aws_vpc_security_group_ingress_rule.multi_peer,
    aws_vpc_security_group_ingress_rule.multi_jobs,
    aws_vpc_security_group_ingress_rule.multi_peer_cache,
    aws_vpc_security_group_ingress_rule.multi_ingress,
    aws_vpc_security_group_egress_rule.multi,
  ]
  tags = var.tags
}

# The reconciler's count is fixed: its scalable target pins min = max = count, so a count change still applies.
resource "aws_appautoscaling_target" "multi" {
  for_each           = local.multi_units
  service_namespace  = "ecs"
  scalable_dimension = "ecs:service:DesiredCount"
  resource_id        = "service/${aws_ecs_cluster.cluster.name}/${aws_ecs_service.multi[each.key].name}"
  min_capacity       = each.value.role == "reconcile" ? each.value.size.count : each.value.size.min
  max_capacity       = each.value.role == "reconcile" ? each.value.size.count : each.value.size.max
  tags               = var.tags
}

resource "aws_appautoscaling_policy" "multi" {
  for_each           = { for key, target in aws_appautoscaling_target.multi : key => target if local.multi_units[key].role != "reconcile" }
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
