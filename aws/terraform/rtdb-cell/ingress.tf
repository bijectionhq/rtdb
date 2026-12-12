# The cell's reachability (SPEC §1, §5.1, OD-SP16):
#   store clients ─► internal network load balancer, admitting the Cell trusted prefix lists (TCP
#                    pass-through, no TLS termination) ─► ingress
#   ingress ─► node client listener (6432)                       pgwire TLS spliced by SNI
#   ingress ─► node peer listener (3001)                         HTTP/2 RPCs over a shared authenticated relay
#   node ─► node peer listener (3001)                            mTLS between the cell's processes
#   node ─► worker jobs listener (3002)                          the worker admits `node` certificates only
#   node, worker ◄─► node, worker peer-cache listener (3003)      disk-cache reads within the zone; mTLS admits the
#                                                                 cell's `node` and `worker` certificates only
# The Cell-owned edge and data role groups follow the serving VPC. Other member role groups live with their pools.
# Tasks keep open TCP egress for AWS APIs, keepers and peers.

locals {
  # Clients reach pgwire on 5432 and Flight on 443.
  ingress_listeners = { for name, listener in {
    pgwire = { port = local.pgwire_port, container_port = local.pgwire_port, enabled = true }
    flight = { port = 443, container_port = local.flight_port, enabled = local.flight }
  } : name => { port = listener.port, container_port = listener.container_port } if listener.enabled }
  # Peer-cache listeners: every (listening role, source role) pair of nodes and workers, both directions.
  peer_cache_pairs = { for pair in setproduct(["node", "worker"], ["node", "worker"]) : "${pair[0]}-from-${pair[1]}" => {
    listener = pair[0]
    source   = pair[1]
  } }

  # The HTTP/2 ingress obtains the cell's client wildcard and authenticates client pool grants.
  ingress_process = <<-YAML
    process:
      ingress:
        cell: ${var.cell}
        listen: '[::]:${local.pgwire_port}'
        nodeClientPort: ${local.client_port}
        shutdownGraceSecs: 20
        %{if local.flight}flightListen: '[::]:${local.flight_port}'
        clientCaPem: ${jsonencode(var.ingress.client_ca_pem)}
        %{endif}
  YAML
}

resource "aws_vpc_security_group_egress_rule" "role" {
  for_each          = local.role_kinds
  security_group_id = aws_security_group.role[each.key].id
  ip_protocol       = "tcp"
  from_port         = 1
  to_port           = 65535
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_vpc_security_group_egress_rule" "role_ipv6" {
  for_each          = local.role_kinds
  security_group_id = aws_security_group.role[each.key].id
  ip_protocol       = "tcp"
  from_port         = 1
  to_port           = 65535
  cidr_ipv6         = "::/0"
}

# Workers and ingress use node membership on the peer listener. The ingress also routes HTTP/2 requests to it.
resource "aws_vpc_security_group_ingress_rule" "peer" {
  for_each          = local.trusted_prefix_lists
  security_group_id = aws_security_group.role["node"].id
  prefix_list_id    = data.aws_ec2_managed_prefix_list.trusted[each.key].id
  ip_protocol       = "tcp"
  from_port         = local.peer_port
  to_port           = local.peer_port
}

# The node's client listener: the edge's spliced client connections, and nothing else.
resource "aws_vpc_security_group_ingress_rule" "client" {
  security_group_id            = aws_security_group.role["node"].id
  referenced_security_group_id = aws_security_group.role["ingress"].id
  ip_protocol                  = "tcp"
  from_port                    = local.client_port
  to_port                      = local.client_port
}

# A read follower's peer listener: its pool's nodes relay reads to it, and nothing else reaches it.
resource "aws_vpc_security_group_ingress_rule" "follower" {
  security_group_id            = aws_security_group.role["follower"].id
  referenced_security_group_id = aws_security_group.role["node"].id
  ip_protocol                  = "tcp"
  from_port                    = local.peer_port
  to_port                      = local.peer_port
}

# The worker's jobs listener: nodes only (OD-SP14).
resource "aws_vpc_security_group_ingress_rule" "jobs" {
  security_group_id            = aws_security_group.role["worker"].id
  referenced_security_group_id = aws_security_group.role["node"].id
  ip_protocol                  = "tcp"
  from_port                    = local.jobs_port
  to_port                      = local.jobs_port
}

# The peer-cache listener of nodes and workers (zone_peers.rs): other nodes and workers only, in both directions.
resource "aws_vpc_security_group_ingress_rule" "peer_cache" {
  for_each                     = local.peer_cache_pairs
  security_group_id            = aws_security_group.role[each.value.listener].id
  referenced_security_group_id = aws_security_group.role[each.value.source].id
  ip_protocol                  = "tcp"
  from_port                    = local.cache_port
  to_port                      = local.cache_port
}

data "aws_ec2_transit_gateway_vpc_attachment" "serving" {
  count = var.member_transit == null ? 0 : 1
  id    = var.serving_network.member_attachment_id
  filter {
    name   = "state"
    values = ["available"]
  }
}

data "aws_subnet" "serving" {
  for_each = merge(
    { for index, subnet in var.serving_network.subnet_ids : "pool/${index}" => subnet },
    { for index, subnet in var.keepers.subnet_ids : "keeper/${index}" => subnet },
  )
  id = each.value
}

locals {
  serving_attachment = one(data.aws_ec2_transit_gateway_vpc_attachment.serving)
  serving_ranges = [
    for range in local.gateway_ranges : range
    if local.member_gateways[range.gateway].gateway_id == local.serving_attachment.transit_gateway_id
  ]
  serving_subnet_ranges = flatten([
    for subnet in data.aws_subnet.serving : [
      { cidr = subnet.cidr_block, ipv4 = true }, { cidr = subnet.ipv6_cidr_block, ipv4 = false }
    ]
  ])
}

resource "aws_security_group" "nlb" {
  name        = "${var.name}-nlb"
  description = "RTDB cell ingress load balancer"
  vpc_id      = var.serving_network.vpc_id
  tags        = var.tags
}

# Round 60 E3/G6: customer workloads live in a separate sandbox VPC per member.
# That VPC has no transit attachment, and its address pool is absent from both trusted prefix lists.
resource "aws_vpc_security_group_ingress_rule" "nlb" {
  for_each = {
    for pair in setproduct(keys(local.ingress_listeners), keys(local.trusted_prefix_lists)) :
    "${pair[0]}/${pair[1]}" => { port = local.ingress_listeners[pair[0]].port, family = pair[1] }
  }
  security_group_id = aws_security_group.nlb.id
  prefix_list_id    = data.aws_ec2_managed_prefix_list.trusted[each.value.family].id
  ip_protocol       = "tcp"
  from_port         = each.value.port
  to_port           = each.value.port
}

resource "aws_vpc_security_group_egress_rule" "nlb" {
  for_each                     = local.ingress_listeners
  security_group_id            = aws_security_group.nlb.id
  referenced_security_group_id = aws_security_group.role["ingress"].id
  ip_protocol                  = "tcp"
  from_port                    = each.value.container_port
  to_port                      = each.value.container_port
}

# Ingress tasks accept client traffic, and load balancer health checks, from the load balancer only.
resource "aws_vpc_security_group_ingress_rule" "ingress" {
  for_each                     = local.ingress_listeners
  security_group_id            = aws_security_group.role["ingress"].id
  referenced_security_group_id = aws_security_group.nlb.id
  ip_protocol                  = "tcp"
  from_port                    = each.value.container_port
  to_port                      = each.value.container_port
}

resource "aws_lb" "ingress" {
  name                             = "${var.name}-edge"
  internal                         = true
  load_balancer_type               = "network"
  ip_address_type                  = "dualstack"
  security_groups                  = [aws_security_group.nlb.id]
  subnets                          = var.serving_network.subnet_ids
  enable_cross_zone_load_balancing = true
  tags                             = var.tags
  lifecycle {
    precondition {
      condition = (
        alltrue([for subnet in data.aws_subnet.serving : (
          subnet.vpc_id == var.serving_network.vpc_id && !subnet.map_public_ip_on_launch &&
          subnet.assign_ipv6_address_on_creation &&
          can(cidrnetmask(subnet.cidr_block)) && can(cidrhost(subnet.ipv6_cidr_block, 0))
        )]) &&
        (var.member_transit == null ? true : (
          local.serving_attachment.vpc_id == var.serving_network.vpc_id &&
          local.serving_attachment.vpc_owner_id != local.account &&
          local.serving_attachment.ipv6_support == "enable" &&
          alltrue([for subnet in data.aws_subnet.serving : subnet.owner_id == local.serving_attachment.vpc_owner_id]) &&
          alltrue([for subnet in local.serving_subnet_ranges : anytrue([
            for range in local.serving_ranges : try(
              subnet.ipv4 == range.ipv4 &&
              tonumber(split("/", subnet.cidr)[1]) >= tonumber(split("/", range.cidr)[1]) &&
              cidrhost("${split("/", subnet.cidr)[0]}/${split("/", range.cidr)[1]}", 0) == cidrhost(range.cidr, 0), false
            )
          ])])
        ))
      )
      error_message = "Use private dual-stack serving and keeper subnets in the bootstrap VPC or in the attached member VPC's trusted gateway ranges."
    }
  }
}

resource "aws_lb_target_group" "ingress" {
  for_each             = local.ingress_listeners
  name                 = "${var.name}-${each.key == "pgwire" ? "pg" : "fl"}"
  port                 = each.value.container_port
  protocol             = "TCP"
  target_type          = "ip"
  vpc_id               = var.serving_network.vpc_id
  deregistration_delay = 30
  health_check {
    protocol = "TCP"
  }
  tags = var.tags
}

# TCP passthrough to the ingress tasks.
resource "aws_lb_listener" "ingress" {
  for_each          = local.ingress_listeners
  load_balancer_arn = aws_lb.ingress.arn
  port              = each.value.port
  protocol          = "TCP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.ingress[each.key].arn
  }
  tags = var.tags
}

# Clients name a pool as `<pool>.<hostname>`; one wildcard record sends every pool's name to the edge, so a new pool
# needs no record.
resource "aws_route53_record" "ingress" {
  zone_id = var.ingress.dns.zone_id
  name    = "*.${var.ingress.dns.hostname}"
  type    = "CNAME"
  ttl     = 60
  records = [aws_lb.ingress.dns_name]
}

# The ingress reads pool membership and the cell's routes. Its dedicated identity terminates HTTP/2 client TLS and
# authenticates request carriage to data nodes. The pgwire listener splices pool TLS.
resource "aws_iam_role" "ingress" {
  name               = "rtdb.${var.cell}.ingress"
  assume_role_policy = local.task_trust
  tags               = var.tags
}

resource "aws_iam_role_policy" "ingress_registers" {
  name   = "rtdb-ingress-registers"
  role   = aws_iam_role.ingress.id
  policy = jsonencode({ Version = "2012-10-17", Statement = local.registers_policy.ingress })
}

resource "aws_iam_role_policy" "ingress_issuance" {
  count  = local.flight ? 1 : 0
  name   = "rtdb-ingress-issuance"
  role   = aws_iam_role.ingress.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [local.issuance] })
}

resource "aws_cloudwatch_log_group" "ingress" {
  name              = "/ecs/${var.name}/ingress"
  retention_in_days = 30
  tags              = var.tags
}

resource "aws_ecs_task_definition" "ingress" {
  family                   = "${var.name}-ingress"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.ingress_tasks.cpu
  memory                   = var.ingress_tasks.memory
  task_role_arn            = aws_iam_role.ingress.arn
  execution_role_arn       = aws_iam_role.execution["ingress"].arn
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
    command    = [local.launcher, "rtdb"]
    environment = [for name, value in {
      AWS_REGION      = local.region
      RTDB_TRUST      = local.trust
      RTDB_DEPLOYMENT = local.deployment
      RTDB_PROCESS    = local.ingress_process
    } : { name = name, value = value }]
    stopTimeout     = 30
    portMappings    = [for listener in values(local.ingress_listeners) : { containerPort = listener.container_port, protocol = "tcp" }]
    linuxParameters = { capabilities = { drop = ["ALL"] } }
    logConfiguration = { logDriver = "awslogs", options = {
      awslogs-group         = aws_cloudwatch_log_group.ingress.name
      awslogs-region        = local.region
      awslogs-stream-prefix = "ingress"
    } }
  }])
  tags = var.tags
}

resource "aws_ecs_service" "ingress" {
  name                               = "ingress"
  cluster                            = aws_ecs_cluster.cell.arn
  task_definition                    = aws_ecs_task_definition.ingress.arn
  desired_count                      = var.ingress_tasks.min
  launch_type                        = "FARGATE"
  platform_version                   = "1.4.0"
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  network_configuration {
    subnets          = var.serving_network.subnet_ids
    security_groups  = [aws_security_group.role["ingress"].id]
    assign_public_ip = false
  }
  dynamic "load_balancer" {
    for_each = local.ingress_listeners
    content {
      target_group_arn = aws_lb_target_group.ingress[load_balancer.key].arn
      container_name   = "rtdb"
      container_port   = load_balancer.value.container_port
    }
  }
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }
  # Application Auto Scaling owns the count (R8).
  lifecycle {
    ignore_changes = [desired_count]
  }
  depends_on = [
    aws_iam_role_policy.ingress_registers,
    aws_iam_role_policy.ingress_issuance,
    aws_iam_role_policy_attachment.execution,
    aws_lb_listener.ingress,
    aws_vpc_security_group_ingress_rule.ingress,
    aws_vpc_security_group_egress_rule.role,
    aws_vpc_security_group_egress_rule.role_ipv6,
  ]
  tags = var.tags
}

resource "aws_appautoscaling_target" "ingress" {
  service_namespace  = "ecs"
  scalable_dimension = "ecs:service:DesiredCount"
  resource_id        = "service/${aws_ecs_cluster.cell.name}/${aws_ecs_service.ingress.name}"
  min_capacity       = var.ingress_tasks.min
  max_capacity       = var.ingress_tasks.max
  tags               = var.tags
}

resource "aws_appautoscaling_policy" "ingress" {
  name               = "${var.name}-ingress-cpu"
  policy_type        = "TargetTrackingScaling"
  service_namespace  = aws_appautoscaling_target.ingress.service_namespace
  scalable_dimension = aws_appautoscaling_target.ingress.scalable_dimension
  resource_id        = aws_appautoscaling_target.ingress.resource_id
  target_tracking_scaling_policy_configuration {
    target_value = 60
    predefined_metric_specification {
      predefined_metric_type = "ECSServiceAverageCPUUtilization"
    }
    scale_in_cooldown  = 300
    scale_out_cooldown = 60
  }
}
