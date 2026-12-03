# Multi-mode reachability (SPEC §1, §5.1, OD-SP16):
#   clients ─► public NLB (TCP pass-through, no TLS termination) ─► ingress (reads the ClientHello's SNI, splices TCP)
#   ingress ─► node client listener (6432)                       the node terminates client TLS; its pgwire and
#                                                                 Flight listen on loopback only
#   node ─► node peer listener (3001)                            mTLS between the cell's processes
#   node ─► worker jobs listener (3002)                          the worker admits `node` certificates only
#   node, worker ◄─► node, worker peer-cache listener (3003)      disk-cache reads within the zone; mTLS admits the
#                                                                 cell's `node` and `worker` certificates only
# Every task keeps open egress for AWS APIs, keepers and peers.

locals {
  # Clients reach pgwire on 5432 and Flight on 443.
  multi_ingress_listeners = { for name, listener in {
    pgwire = { port = local.multi_pgwire_port, container_port = local.multi_pgwire_port, enabled = true }
    flight = { port = 443, container_port = local.multi_flight_port, enabled = local.multi_flight }
  } : name => { port = listener.port, container_port = listener.container_port } if local.multi_services && listener.enabled }
  multi_peer_sources = local.multi_services ? toset(["node"]) : toset([])
  # Peer-cache listeners: every (listening role, source role) pair of nodes and workers, both directions.
  multi_peer_cache_pairs = local.multi_services ? { for pair in setproduct(["node", "worker"], ["node", "worker"]) : "${pair[0]}-from-${pair[1]}" => {
    listener = pair[0]
    source   = pair[1]
  } } : {}
}

resource "aws_security_group" "multi" {
  for_each    = local.multi_roles
  name        = "${var.name}-multi-${each.key}"
  description = "RTDB Multi ${each.key} tasks"
  vpc_id      = var.vpc_id
  tags        = var.tags
}

resource "aws_vpc_security_group_egress_rule" "multi" {
  for_each          = local.multi_roles
  security_group_id = aws_security_group.multi[each.key].id
  ip_protocol       = "tcp"
  from_port         = 1
  to_port           = 65535
  cidr_ipv4         = "0.0.0.0/0"
}

# The node's peer listener: other nodes, and nothing else. The reconciler is gone (IDEAL draft 4 §1 "What the laws
# remove"): timers under `due/<pool>/` are run by the pool's own nodes, by rank.
resource "aws_vpc_security_group_ingress_rule" "multi_peer" {
  for_each                     = local.multi_peer_sources
  security_group_id            = aws_security_group.multi["node"].id
  referenced_security_group_id = aws_security_group.multi[each.key].id
  ip_protocol                  = "tcp"
  from_port                    = local.multi_peer_port
  to_port                      = local.multi_peer_port
}

# The node's client listener: the edge's spliced client connections, and nothing else.
resource "aws_vpc_security_group_ingress_rule" "multi_client" {
  count                        = local.multi_services ? 1 : 0
  security_group_id            = aws_security_group.multi["node"].id
  referenced_security_group_id = aws_security_group.multi["ingress"].id
  ip_protocol                  = "tcp"
  from_port                    = local.multi_client_port
  to_port                      = local.multi_client_port
}

# The worker's jobs listener: nodes only (OD-SP14).
resource "aws_vpc_security_group_ingress_rule" "multi_jobs" {
  count                        = local.multi_services ? 1 : 0
  security_group_id            = aws_security_group.multi["worker"].id
  referenced_security_group_id = aws_security_group.multi["node"].id
  ip_protocol                  = "tcp"
  from_port                    = local.multi_jobs_port
  to_port                      = local.multi_jobs_port
}

# The peer-cache listener of nodes and workers (zone_peers.rs): other nodes and workers only, in both directions.
resource "aws_vpc_security_group_ingress_rule" "multi_peer_cache" {
  for_each                     = local.multi_peer_cache_pairs
  security_group_id            = aws_security_group.multi[each.value.listener].id
  referenced_security_group_id = aws_security_group.multi[each.value.source].id
  ip_protocol                  = "tcp"
  from_port                    = local.multi_cache_port
  to_port                      = local.multi_cache_port
}

resource "aws_security_group" "multi_nlb" {
  count       = local.multi_services ? 1 : 0
  name        = "${var.name}-multi-nlb"
  description = "RTDB Multi public ingress load balancer"
  vpc_id      = var.vpc_id
  tags        = var.tags
}

resource "aws_vpc_security_group_ingress_rule" "multi_nlb" {
  for_each = !local.multi_services ? {} : {
    for pair in setproduct(keys(local.multi_ingress_listeners), local.multi_config.ingress.client_cidrs) : "${pair[0]} ${pair[1]}" => {
      port = local.multi_ingress_listeners[pair[0]].port
      cidr = pair[1]
    }
  }
  security_group_id = aws_security_group.multi_nlb[0].id
  cidr_ipv4         = strcontains(each.value.cidr, ":") ? null : each.value.cidr
  cidr_ipv6         = strcontains(each.value.cidr, ":") ? each.value.cidr : null
  ip_protocol       = "tcp"
  from_port         = each.value.port
  to_port           = each.value.port
}

resource "aws_vpc_security_group_egress_rule" "multi_nlb" {
  for_each                     = local.multi_ingress_listeners
  security_group_id            = aws_security_group.multi_nlb[0].id
  referenced_security_group_id = aws_security_group.multi["ingress"].id
  ip_protocol                  = "tcp"
  from_port                    = each.value.container_port
  to_port                      = each.value.container_port
}

# Ingress tasks accept client traffic, and NLB health checks, from the load balancer only.
resource "aws_vpc_security_group_ingress_rule" "multi_ingress" {
  for_each                     = local.multi_ingress_listeners
  security_group_id            = aws_security_group.multi["ingress"].id
  referenced_security_group_id = aws_security_group.multi_nlb[0].id
  ip_protocol                  = "tcp"
  from_port                    = each.value.container_port
  to_port                      = each.value.container_port
}

resource "aws_lb" "multi_ingress" {
  count                            = local.multi_services ? 1 : 0
  name                             = "${var.name}-edge"
  internal                         = local.multi_config.ingress.internal
  load_balancer_type               = "network"
  security_groups                  = [aws_security_group.multi_nlb[0].id]
  subnets                          = local.multi_config.ingress.subnet_ids
  enable_cross_zone_load_balancing = true
  tags                             = var.tags
}

resource "aws_lb_target_group" "multi_ingress" {
  for_each             = local.multi_ingress_listeners
  name                 = "${var.name}-${each.key == "pgwire" ? "pg" : "fl"}"
  port                 = each.value.container_port
  protocol             = "TCP"
  target_type          = "ip"
  vpc_id               = var.vpc_id
  deregistration_delay = 30
  health_check {
    protocol = "TCP"
  }
  tags = var.tags
}

# TCP pass-through: the NLB terminates no TLS, and neither does ingress; the node that serves the database the SNI
# names terminates it with the cell's client certificate.
resource "aws_lb_listener" "multi_ingress" {
  for_each          = local.multi_ingress_listeners
  load_balancer_arn = aws_lb.multi_ingress[0].arn
  port              = each.value.port
  protocol          = "TCP"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.multi_ingress[each.key].arn
  }
  tags = var.tags
}

resource "aws_route53_record" "multi_ingress" {
  count   = try(local.multi_config.ingress.dns != null, false) ? 1 : 0
  zone_id = local.multi_config.ingress.dns.zone_id
  name    = local.multi_config.ingress.dns.hostname
  type    = "A"
  alias {
    name                   = aws_lb.multi_ingress[0].dns_name
    zone_id                = aws_lb.multi_ingress[0].zone_id
    evaluate_target_health = true
  }
}
