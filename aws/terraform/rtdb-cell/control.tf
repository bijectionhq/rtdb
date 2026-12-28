# The cell's control process (Pass C §1.3, §3.2): the replicas that host the lifecycle desk, write the cell's routes and
# administer its grant roots, each under a certificate of the cell's `control` pool, which the issuance function issues
# to the `rtdb.<cell>.control` task role (registers.tf). Nodes reach the control listener on the peer port to relay
# lifecycle requests, dispose of registers and rotate roots in-band.
#
# Genesis (round 28 items 6 and 8): when `assignment_root` is given, the module reads the public half of the cell's
# KMS assignment key and passes it in the control process's section. The first control replica to start registers it
# as the cell's first grant root, `assignment`, under its own live tenure, and only while the cell has published no
# root set; a later start, a second replica or a changed key registers nothing, and the root rotates in-band. No
# operator, stored credential or RTDB control principal of the deployer takes part.

data "aws_kms_public_key" "assignment" {
  count  = var.assignment_root == null ? 0 : 1
  key_id = var.assignment_root.kms_key_arn
  lifecycle {
    postcondition {
      condition     = self.key_usage == "SIGN_VERIFY" && contains(["ECC_NIST_P256", "ECC_NIST_EDWARDS25519"], self.customer_master_key_spec)
      error_message = "The assignment root is an asymmetric SIGN_VERIFY key of spec ECC_NIST_P256 or ECC_NIST_EDWARDS25519."
    }
  }
}

locals {
  # The cell's one access policy, in the node engine `authn` shape. Control records its digest and every pool's nodes
  # enforce it, both rendered from this value (pools.tf, `pool_contract.process.configured_access`), so a rendered deployment cannot drift.
  configured_access = trimspace(coalesce(var.configured_access, "!UserList {users: {}, rules: [], grants: {}}"))

  # `configuredAccess` is a tagged YAML value, which yamlencode cannot emit, so it closes the control mapping as text.
  operator_port = 3006
  control_settings = yamlencode({
    process = {
      control = merge({
        peer          = "[::]:${local.peer_port}"
        operator      = "[::]:${local.operator_port}"
        advertiseHost = "@ADVERTISE_HOST@"
        # The same required bound every node states: a control process refuses to start without it.
        legalErasureBound = var.storage.legal_erasure_bound
        }, var.cell_accounts == null ? {} : {
        homeAccount = local.account
        }, var.assignment_root == null ? {} : {
        assignmentRoot = one(data.aws_kms_public_key.assignment).public_key
        }, length(local.genesis_databases) == 0 ? {} : {
        genesisDatabases = [for key, database in local.genesis_databases : merge({
          databaseId           = database.database_id
          name                 = database.name
          pool                 = database.pool
          access               = merge({ state = "granted" }, local.genesis_declarations[key].creator)
          statement            = local.genesis_declarations[key].statement
          staleWorkBoundMicros = local.genesis_declarations[key].stale_work_bound_micros
          }, local.genesis_declarations[key].tenant_grants == null ? {} : {
          tenantGrants = [for selector in local.genesis_declarations[key].tenant_grants : {
            for field, value in selector : field => value if value != null
          }]
          }, local.genesis_declarations[key].explicit_ceilings == null ? {} : {
          explicitCeilings = [for ceiling in local.genesis_declarations[key].explicit_ceilings : {
            identity = { kind = "capability_key", cell = ceiling.cell, key_digest = ceiling.key_digest }
            rights   = ceiling.rights
          }]
        })]
      })
    }
  })
  control_process = "${local.control_settings}    configuredAccess: ${indent(6, local.configured_access)}\n"

  metrics_remote_write_url = var.keepers.metrics == null ? null : "https://aps-workspaces.${local.region}.${local.aws_suffix}/workspaces/${reverse(split("/", var.keepers.metrics.workspace_arn))[0]}/api/v1/remote_write"
  metrics_agent_port = jsondecode(file("${path.module}/../rtdb-pool/pool-classes.json")).metrics_agent.port
  # The metrics agent beside each replica, as beside each pool process (rtdb-pool, "Metrics"): what a control process alone
  # finds, such as a fork attach that nobody can finish, reaches the workspace that the alert rules read. The process keeps
  # its memory, in a task made larger by 1 GiB, and never waits for the agent.
  control_metrics = var.keepers.metrics == null ? null : {
    port   = local.metrics_agent_port
    cpu    = 64
    memory = 512
    region = local.region
    config = jsonencode({
      otlp = {
        translation_strategy        = "UnderscoreEscapingWithSuffixes"
        promote_resource_attributes = ["rtdb.role", "rtdb.cell", "rtdb.pool", "rtdb.node.id"]
      }
      remote_write = [{ url = local.metrics_remote_write_url, sigv4 = { region = local.region } }]
    })
  }
  control_modules = local.control_metrics == null ? null : <<-YAML
    modules:
      - !Otlp
        endpoint: http://[::1]:${local.control_metrics.port}/api/v1/otlp/v1/metrics
        interval: PT1M
  YAML
}

# The agent writes samples to the cell's workspace, and reads nothing in it.
resource "aws_iam_role_policy" "control_metrics" {
  count = var.keepers.metrics == null ? 0 : 1
  name  = "rtdb-metrics"
  role  = aws_iam_role.control.id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Sid = "SendMetrics", Effect = "Allow", Action = "aps:RemoteWrite", Resource = var.keepers.metrics.workspace_arn }]
  })
}

# Operator security groups reach only the operator listener.
resource "aws_vpc_security_group_ingress_rule" "control" {
  for_each                     = var.control_tasks.operator_security_group_ids
  security_group_id            = aws_security_group.role["control"].id
  referenced_security_group_id = each.value
  ip_protocol                  = "tcp"
  from_port                    = local.operator_port
  to_port                      = local.operator_port
}

resource "aws_vpc_security_group_ingress_rule" "control_trusted" {
  for_each          = local.trusted_prefix_lists
  security_group_id = aws_security_group.role["control"].id
  prefix_list_id    = data.aws_ec2_managed_prefix_list.trusted[each.key].id
  ip_protocol       = "tcp"
  from_port         = local.peer_port
  to_port           = local.peer_port
}

resource "aws_cloudwatch_log_group" "control" {
  name              = "/ecs/${var.name}/control"
  retention_in_days = 30
  tags              = var.tags
}

resource "aws_ecs_task_definition" "control" {
  family                   = "${var.name}-control"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = local.control_tasks.cpu
  memory                   = local.control_tasks.memory + (local.control_metrics == null ? 0 : 1024)
  task_role_arn            = aws_iam_role.control.arn
  execution_role_arn       = aws_iam_role.execution["control"].arn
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
    command    = [local.launcher, "rtdb"]
    environment = [for name, value in {
      AWS_REGION      = local.region
      RTDB_ADVERTISE  = "1"
      RTDB_TRUST      = local.trust
      RTDB_DEPLOYMENT = local.deployment
      RTDB_PROCESS    = local.control_process
      RTDB_MODULES    = local.control_modules
    } : { name = name, value = value } if value != null]
    stopTimeout     = 30
    portMappings    = [for port in [local.peer_port, local.operator_port] : { containerPort = port, protocol = "tcp" }]
    linuxParameters = { capabilities = { drop = ["ALL"] } }
    logConfiguration = { logDriver = "awslogs", options = {
      awslogs-group         = aws_cloudwatch_log_group.control.name
      awslogs-region        = local.region
      awslogs-stream-prefix = "control"
    } }
    }, {
    # Beside an agent, the process keeps the memory that it has without one.
    for name, value in { cpu = local.control_tasks.cpu - 64, memory = local.control_tasks.memory } :
    name => value if local.control_metrics != null
    })], [for agent in local.control_metrics == null ? [] : [local.control_metrics] : {
    name       = "metrics"
    image      = var.image
    essential  = false
    user       = "20000:20000"
    cpu        = agent.cpu
    memory     = agent.memory
    entryPoint = ["/bin/sh", "-ec"]
    command = [<<-SH
      printf '%s' "$AGENT_CONFIG" > /tmp/agent.json
      exec /usr/local/bin/rtdb-metrics-agent --agent --config.file=/tmp/agent.json --storage.agent.path=/tmp/agent \
        --storage.agent.wal-truncate-frequency=5m --storage.agent.retention.min-time=1m --storage.agent.retention.max-time=30m \
        --web.enable-otlp-receiver --web.listen-address='[::1]:${agent.port}' --log.level=warn
    SH
    ]
    environment = [
      { name = "AGENT_CONFIG", value = agent.config },
      { name = "AWS_REGION", value = agent.region },
      { name = "GOMAXPROCS", value = "1" },
      { name = "GOMEMLIMIT", value = "400MiB" },
    ]
    restartPolicy   = { enabled = true, restartAttemptPeriod = 60 }
    linuxParameters = { capabilities = { drop = ["ALL"] } }
    logConfiguration = { logDriver = "awslogs", options = {
      awslogs-group         = aws_cloudwatch_log_group.control.name
      awslogs-region        = local.region
      awslogs-stream-prefix = "control"
    } }
  }]))
  tags = var.tags
}

resource "aws_ecs_service" "control" {
  name                               = "control"
  cluster                            = aws_ecs_cluster.cell.arn
  task_definition                    = aws_ecs_task_definition.control.arn
  desired_count                      = local.control_tasks.count
  launch_type                        = "FARGATE"
  platform_version                   = "1.4.0"
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.role["control"].id]
    assign_public_ip = false
  }
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
  depends_on = [
    aws_iam_role_policy.control_registers,
    aws_s3_bucket_lifecycle_configuration.registers,
    aws_iam_role_policy.control_issuance,
    aws_iam_role_policy.control_due_signing,
    aws_iam_role_policy.control_metrics,
    aws_iam_role_policy_attachment.execution,
    aws_vpc_security_group_egress_rule.role_ipv6,
    aws_vpc_security_group_egress_rule.role_aws_https,
    aws_vpc_security_group_ingress_rule.control_trusted,
  ]
  tags = var.tags
}
