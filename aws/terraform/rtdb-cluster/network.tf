# Default mode's private Flight endpoint: the node and load balancer security groups, the internal NLB, its TLS
# listener and its DNS record. Multi mode creates none of them: a cell's clients reach it through the ingress
# (multi_network.tf), and its services carry their own security groups.

resource "aws_security_group" "node" {
  count  = local.multi ? 0 : 1
  name   = "${var.name}-node"
  vpc_id = var.vpc_id
  tags   = var.tags
}

resource "aws_security_group" "flight" {
  count  = local.multi ? 0 : 1
  name   = "${var.name}-flight"
  vpc_id = var.vpc_id
  tags   = var.tags
}

resource "aws_vpc_security_group_ingress_rule" "flight" {
  for_each                     = local.multi ? {} : var.client_security_group_ids
  security_group_id            = aws_security_group.flight[0].id
  referenced_security_group_id = each.value
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}

resource "aws_vpc_security_group_egress_rule" "flight" {
  count                        = local.multi ? 0 : 1
  security_group_id            = aws_security_group.flight[0].id
  referenced_security_group_id = aws_security_group.node[0].id
  ip_protocol                  = "tcp"
  from_port                    = local.flight_port
  to_port                      = local.flight_port
}

resource "aws_vpc_security_group_ingress_rule" "node" {
  count                        = local.multi ? 0 : 1
  security_group_id            = aws_security_group.node[0].id
  referenced_security_group_id = aws_security_group.flight[0].id
  ip_protocol                  = "tcp"
  from_port                    = local.flight_port
  to_port                      = local.flight_port
}

resource "aws_vpc_security_group_egress_rule" "node" {
  count             = local.multi ? 0 : 1
  security_group_id = aws_security_group.node[0].id
  ip_protocol       = "tcp"
  from_port         = 1
  to_port           = 65535
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_lb" "flight" {
  count                            = local.multi ? 0 : 1
  name                             = "${var.name}-flight"
  internal                         = true
  load_balancer_type               = "network"
  security_groups                  = [aws_security_group.flight[0].id]
  subnets                          = var.private_subnet_ids
  enable_cross_zone_load_balancing = true
  tags                             = var.tags
}

resource "aws_lb_target_group" "flight" {
  count       = local.multi ? 0 : 1
  name        = "${var.name}-flight"
  port        = local.flight_port
  protocol    = "TCP"
  target_type = "ip"
  vpc_id      = var.vpc_id
  health_check {
    protocol = "TCP"
  }
  tags = var.tags
}

resource "aws_lb_listener" "flight" {
  count             = local.multi ? 0 : 1
  load_balancer_arn = aws_lb.flight[0].arn
  port              = 443
  protocol          = "TLS"
  alpn_policy       = "HTTP2Only"
  certificate_arn   = var.tls.certificate_arn
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.flight[0].arn
  }
  tags = var.tags
}

resource "aws_route53_record" "flight" {
  count   = local.multi ? 0 : 1
  zone_id = var.tls.zone_id
  name    = var.tls.hostname
  type    = "A"
  alias {
    name                   = aws_lb.flight[0].dns_name
    zone_id                = aws_lb.flight[0].zone_id
    evaluate_target_health = true
  }
}
