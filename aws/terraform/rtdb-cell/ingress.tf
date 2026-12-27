# The cell's reachability (SPEC §1, §5.1, OD-SP16):
#   store clients ─► store_client group at the internal NLB or PrivateLink endpoint ─► TCP passthrough ─► ingress
#   ingress ─► node client listener (6432)                       pgwire TLS spliced by SNI
#   ingress ─► node peer listener (3001)                         HTTP/2 RPCs over a shared authenticated relay
#   node ─► node peer listener (3001)                            mTLS between the cell's processes
#   node ─► worker peer listener (3001)                          jobs under ALPN `rtdb-jobs/1`
#   follower ─► node peer listener (3001)                        served claims it asks its pool's nodes to keep
#   node, worker ◄─► node, worker peer listener (3001)            zone disk-cache reads under ALPN `rtdb-cache/1`; both
#                                                                 member ALPNs admit only members of the same pool
# The Cell-owned edge and data role groups follow the serving VPC. Other member role groups live with their pools.
# Tasks keep open TCP egress for AWS APIs, keepers and peers.

locals {
  # The HTTP/2 ingress obtains the cell's client wildcard and authenticates client pool grants.
  ingress_process = <<-YAML
    process:
      ingress:
        cell: ${var.cell}
        listen: '[::]:${local.edge_port}'
        shutdownGraceSecs: 20
        clientCaPem: ${jsonencode(var.ingress.client_ca_pem)}
  YAML
}

resource "aws_vpc_security_group_egress_rule" "role_ipv6" {
  for_each          = local.role_kinds
  security_group_id = aws_security_group.role[each.key].id
  ip_protocol       = "tcp"
  from_port         = 1
  to_port           = 65535
  cidr_ipv6         = "::/0"
}

# AWS HTTPS endpoints reached through the VPC's local NAT path (Round 63 item 5).
resource "aws_vpc_security_group_egress_rule" "role_aws_https" {
  for_each          = local.role_kinds
  security_group_id = aws_security_group.role[each.key].id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
  cidr_ipv4         = "0.0.0.0/0"
}

# Workers and ingress use node membership on the peer listener, and read followers ask there for their served claims. The ingress also routes HTTP/2 requests to it.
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

# The worker's peer listener: nodes dispatch jobs (`rtdb-jobs/1`, OD-SP14), and nodes and workers read its zone peer
# cache (`rtdb-cache/1`). A node's peer listener already admits both through the trusted rule above.
resource "aws_vpc_security_group_ingress_rule" "worker_peer" {
  for_each                     = toset(["node", "worker"])
  security_group_id            = aws_security_group.role["worker"].id
  referenced_security_group_id = aws_security_group.role[each.key].id
  ip_protocol                  = "tcp"
  from_port                    = local.peer_port
  to_port                      = local.peer_port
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
    { for index, subnet in var.serving_network.nlb_subnet_ids : "nlb/${index}" => subnet },
    { for index, subnet in var.keepers.subnet_ids : "keeper/${index}" => subnet },
  )
  id = each.value
}

locals {
  serving_attachment = one(data.aws_ec2_transit_gateway_vpc_attachment.serving)
  serving_ranges = local.serving_attachment == null ? [] : [
    for range in local.gateway_ranges : range
    if local.member_gateways[range.gateway].gateway_id == local.serving_attachment.transit_gateway_id
  ]
}

resource "aws_security_group" "nlb" {
  name        = "${var.name}-nlb"
  description = "RTDB cell ingress load balancer"
  vpc_id      = var.serving_network.vpc_id
  tags        = var.tags
}

resource "aws_security_group" "store_client" {
  name        = "${var.name}-store-client"
  description = "Authorized clients of the Store NLB"
  vpc_id      = var.serving_network.vpc_id
  tags        = var.tags
}

resource "aws_vpc_security_group_egress_rule" "store_client" {
  security_group_id            = aws_security_group.store_client.id
  referenced_security_group_id = aws_security_group.nlb.id
  ip_protocol                  = "tcp"
  from_port                    = local.edge_port
  to_port                      = local.edge_port
}

resource "aws_vpc_security_group_ingress_rule" "nlb" {
  security_group_id            = aws_security_group.nlb.id
  referenced_security_group_id = aws_security_group.store_client.id
  ip_protocol                  = "tcp"
  from_port                    = local.edge_port
  to_port                      = local.edge_port
}

resource "aws_vpc_security_group_egress_rule" "nlb" {
  security_group_id            = aws_security_group.nlb.id
  referenced_security_group_id = aws_security_group.role["ingress"].id
  ip_protocol                  = "tcp"
  from_port                    = local.edge_port
  to_port                      = local.edge_port
}

# Ingress tasks accept client traffic, and load balancer health checks, from the load balancer only.
resource "aws_vpc_security_group_ingress_rule" "ingress" {
  security_group_id            = aws_security_group.role["ingress"].id
  referenced_security_group_id = aws_security_group.nlb.id
  ip_protocol                  = "tcp"
  from_port                    = local.edge_port
  to_port                      = local.edge_port
}

resource "aws_lb" "ingress" {
  name                             = "${var.name}-edge"
  internal                         = true
  load_balancer_type               = "network"
  ip_address_type                  = "dualstack"
  security_groups                  = [aws_security_group.nlb.id]
  subnets                          = var.serving_network.nlb_subnet_ids
  enable_cross_zone_load_balancing = true
  tags                             = var.tags

  # PrivateLink conveys no source group to the NLB. Each accepted endpoint
  # enforces its local store_client reference. Direct traffic always takes the rule above.
  enforce_security_group_inbound_rules_on_private_link_traffic = var.ingress.endpoint_service ? "off" : "on"

  lifecycle {
    precondition {
      condition = (
        alltrue([for subnet_key, subnet in data.aws_subnet.serving : (
          subnet.vpc_id == var.serving_network.vpc_id && !subnet.map_public_ip_on_launch &&
          (startswith(subnet_key, "nlb/") || subnet.assign_ipv6_address_on_creation) &&
          can(cidrhost(subnet.ipv6_cidr_block, 0))
        )]) &&
        (var.member_transit == null ? true : (
          local.serving_attachment.vpc_id == var.serving_network.vpc_id &&
          local.serving_attachment.vpc_owner_id != local.account &&
          local.serving_attachment.ipv6_support == "enable" &&
          alltrue([for subnet in data.aws_subnet.serving : subnet.owner_id == local.serving_attachment.vpc_owner_id]) &&
          alltrue([for subnet in data.aws_subnet.serving : anytrue([
            for range in local.serving_ranges : try(
              tonumber(split("/", subnet.ipv6_cidr_block)[1]) >= tonumber(split("/", range.cidr)[1]) &&
              cidrhost("${split("/", subnet.ipv6_cidr_block)[0]}/${split("/", range.cidr)[1]}", 0) == cidrhost(range.cidr, 0), false
            )
          ])])
        ))
      )
      error_message = "Use private IPv6-enabled NLB, task and keeper subnets in the bootstrap VPC or in the attached member VPC's trusted IPv6 gateway ranges."
    }
  }
}

resource "aws_lb_target_group" "ingress" {
  name_prefix          = "rtdb-p"
  port                 = local.edge_port
  protocol             = "TCP"
  target_type          = "ip"
  ip_address_type      = "ipv6"
  vpc_id               = var.serving_network.vpc_id
  deregistration_delay = 30
  lifecycle {
    create_before_destroy = true
  }
  health_check {
    protocol = "TCP"
  }
  tags = var.tags
}

# TCP passthrough to the ingress tasks.
resource "aws_lb_listener" "ingress" {
  load_balancer_arn = aws_lb.ingress.arn
  port              = local.edge_port
  protocol          = "TCP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.ingress.arn
  }
  tags = var.tags
}

resource "aws_vpc_endpoint_service" "store" {
  count                      = var.ingress.endpoint_service ? 1 : 0
  network_load_balancer_arns = [aws_lb.ingress.arn]
  supported_ip_address_types = ["ipv6"]
  allowed_principals         = var.ingress.endpoint_principals
  acceptance_required        = true
  tags                       = var.tags
  depends_on                 = [aws_lb_listener.ingress]
}

# The wildcard publishes only the edge's IPv6 addresses for every pool, to direct clients in the zone's VPC.
resource "aws_route53_record" "ingress" {
  zone_id = var.ingress.dns.zone_id
  name    = "*.${var.ingress.dns.hostname}"
  type    = "AAAA"
  alias {
    name                   = aws_lb.ingress.dns_name
    zone_id                = aws_lb.ingress.zone_id
    evaluate_target_health = false
  }
  count = var.ingress.dns.zone_id == null ? 0 : 1
}

# The ingress reads pool membership and the cell's routes. Its dedicated identity terminates HTTP/2 client TLS and
# authenticates request carriage to data nodes. The same port splices pgwire TLS to the pool.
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
  cpu                      = local.ingress_tasks.cpu
  memory                   = local.ingress_tasks.memory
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
    portMappings    = [{ containerPort = local.edge_port, protocol = "tcp" }]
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
  desired_count                      = local.ingress_tasks.min
  launch_type                        = "FARGATE"
  platform_version                   = "1.4.0"
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  network_configuration {
    subnets          = var.serving_network.subnet_ids
    security_groups  = [aws_security_group.role["ingress"].id]
    assign_public_ip = false
  }
  load_balancer {
    target_group_arn = aws_lb_target_group.ingress.arn
    container_name   = "rtdb"
    container_port   = local.edge_port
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
    aws_vpc_security_group_egress_rule.role_ipv6,
    aws_vpc_security_group_egress_rule.role_aws_https,
  ]
  tags = var.tags
}

resource "aws_appautoscaling_target" "ingress" {
  service_namespace  = "ecs"
  scalable_dimension = "ecs:service:DesiredCount"
  resource_id        = "service/${aws_ecs_cluster.cell.name}/${aws_ecs_service.ingress.name}"
  min_capacity       = local.ingress_tasks.min
  max_capacity       = local.ingress_tasks.max
  tags               = var.tags
  lifecycle {
    precondition {
      condition     = local.ingress_tasks.max >= local.ingress_tasks.min
      error_message = "Run the ingress with max >= min. The capacity tier gives each one that ingress_tasks does not state."
    }
  }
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
