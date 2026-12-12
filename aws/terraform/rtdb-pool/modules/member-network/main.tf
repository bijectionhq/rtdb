terraform {
  required_version = ">= 1.9.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 6.0, < 7.0"
    }
  }
}

variable "cell" {
  description = "The cell root's pool_contract output."
  type = object({
    name         = string
    region       = string
    home_account = string
    trusted_prefix_lists = object({ ipv4 = string, ipv6 = string })
    member_transit = object({
      gateways = map(object({ gateway_id = string, peer_cidrs = set(string) }))
      peer_cidrs = set(string)
      ports      = object({ peer = number, client = number, jobs = number, cache = number })
    })
  })
  nullable = false
  validation {
    condition     = var.cell.member_transit != null
    error_message = "The home cell must publish its member transit contract."
  }
}

variable "network" {
  description = "The member VPC's private subnets keyed by physical AZ, distinct private route tables keyed by caller-chosen names, the gateway's Cell key, and the accepted attachment."
  type = object({
    gateway                       = string
    vpc_id                        = string
    transit_gateway_attachment_id = string
    private_subnet_ids            = map(string)
    private_route_table_ids       = map(string)
  })
  nullable = false
  validation {
    condition = (
      length(var.network.private_route_table_ids) > 0 &&
      length(distinct(values(var.network.private_route_table_ids))) == length(var.network.private_route_table_ids)
    )
    error_message = "Supply each route table used by the private subnets once."
  }
}

variable "tags" {
  type    = map(string)
  default = {}
}

data "aws_caller_identity" "member" {}
data "aws_region" "member" {}
data "aws_subnet" "private" {
  for_each = var.network.private_subnet_ids
  id       = each.value
}
data "aws_vpc" "member" {
  id = var.network.vpc_id
}
data "aws_ec2_transit_gateway_vpc_attachment" "member" {
  id = var.network.transit_gateway_attachment_id
  filter {
    name   = "state"
    values = ["available"]
  }
}

locals {
  account = data.aws_caller_identity.member.account_id
  transit = var.cell.member_transit
  ports   = local.transit.ports
  roles   = toset(["node", "worker", "follower"])

  # These ports are reached within a member, with the sending task's role group as the source.
  local_listeners = {
    follower-peer        = { source = "node", target = "follower", port = local.ports.peer }
    worker-jobs          = { source = "node", target = "worker", port = local.ports.jobs }
    node-cache-node      = { source = "node", target = "node", port = local.ports.cache }
    node-cache-worker    = { source = "worker", target = "node", port = local.ports.cache }
    worker-cache-node    = { source = "node", target = "worker", port = local.ports.cache }
    worker-cache-worker  = { source = "worker", target = "worker", port = local.ports.cache }
  }
  # Cross-VPC listeners take one rule per family; jobs, follower reads and cache stay local.
  trusted_listeners = {
    for pair in setproduct(["client", "peer"], keys(var.cell.trusted_prefix_lists)) :
    "${pair[0]}/${pair[1]}" => { port = local.ports[pair[0]], prefix_list = var.cell.trusted_prefix_lists[pair[1]] }
  }
  gateway = try(local.transit.gateways[var.network.gateway], null)
  peer_routes = {
    for pair in setproduct(keys(var.network.private_route_table_ids), local.transit.peer_cidrs) :
    "${pair[0]}/${pair[1]}" => { table = var.network.private_route_table_ids[pair[0]], cidr = pair[1], ipv4 = can(cidrnetmask(pair[1])) }
  }
  # Check the task subnets, including subnets carved out of secondary VPC ranges.
  subnet_ranges = flatten([
    for subnet in data.aws_subnet.private : [
      { cidr = subnet.cidr_block, ipv4 = true }, { cidr = subnet.ipv6_cidr_block, ipv4 = false }
    ]
  ])
  tcp_egress = {
    for pair in setproduct(local.roles, ["ipv4", "ipv6"]) :
    "${pair[0]}/${pair[1]}" => { role = pair[0], family = pair[1] }
  }
}

resource "aws_security_group" "role" {
  for_each    = local.roles
  name        = "${var.cell.name}-member-${each.key}"
  description = "RTDB member ${each.key} tasks"
  vpc_id      = var.network.vpc_id
  tags        = var.tags

  lifecycle {
    precondition {
      condition = try(
        local.account != var.cell.home_account &&
        data.aws_region.member.region == var.cell.region &&
        data.aws_vpc.member.owner_id == local.account &&
        data.aws_ec2_transit_gateway_vpc_attachment.member.vpc_id == var.network.vpc_id &&
        data.aws_ec2_transit_gateway_vpc_attachment.member.vpc_owner_id == local.account &&
        data.aws_ec2_transit_gateway_vpc_attachment.member.transit_gateway_id == local.gateway.gateway_id &&
        data.aws_ec2_transit_gateway_vpc_attachment.member.ipv6_support == "enable" &&
        alltrue([for zone, subnet in data.aws_subnet.private : (
          subnet.vpc_id == var.network.vpc_id && subnet.owner_id == local.account &&
          subnet.availability_zone_id == zone && !subnet.map_public_ip_on_launch &&
          subnet.assign_ipv6_address_on_creation
        )]) &&
        alltrue([for subnet in local.subnet_ranges : anytrue([
          for cidr in local.gateway.peer_cidrs : try(
            subnet.ipv4 == can(cidrnetmask(cidr)) &&
            tonumber(split("/", subnet.cidr)[1]) >= tonumber(split("/", cidr)[1]) &&
            cidrhost("${split("/", subnet.cidr)[0]}/${split("/", cidr)[1]}", 0) == cidrhost(cidr, 0), false
          )
        ])]), false
      )
      error_message = "Use private dual-stack subnets in the member's assigned trusted ranges and an IPv6-enabled attachment to its Cell gateway."
    }
  }
}

resource "aws_route" "peer" {
  for_each                    = local.peer_routes
  route_table_id              = each.value.table
  destination_cidr_block      = each.value.ipv4 ? each.value.cidr : null
  destination_ipv6_cidr_block = each.value.ipv4 ? null : each.value.cidr
  transit_gateway_id          = local.gateway.gateway_id
  depends_on                  = [aws_security_group.role]
}

resource "aws_vpc_security_group_egress_rule" "tcp" {
  for_each          = local.tcp_egress
  security_group_id = aws_security_group.role[each.value.role].id
  ip_protocol       = "tcp"
  from_port         = 1
  to_port           = 65535
  cidr_ipv4         = each.value.family == "ipv4" ? "0.0.0.0/0" : null
  cidr_ipv6         = each.value.family == "ipv6" ? "::/0" : null
}

resource "aws_vpc_security_group_ingress_rule" "local_listener" {
  for_each                     = local.local_listeners
  security_group_id            = aws_security_group.role[each.value.target].id
  referenced_security_group_id = aws_security_group.role[each.value.source].id
  ip_protocol                  = "tcp"
  from_port                    = each.value.port
  to_port                      = each.value.port
}

resource "aws_vpc_security_group_ingress_rule" "trusted" {
  for_each          = local.trusted_listeners
  security_group_id = aws_security_group.role["node"].id
  prefix_list_id    = each.value.prefix_list
  ip_protocol       = "tcp"
  from_port         = each.value.port
  to_port           = each.value.port
}

output "network" {
  description = "Retain this with the member account and pass it to each member pool as cell_account_network after the network is ready."
  value = {
    account                       = local.account
    region                        = var.cell.region
    gateway                       = var.network.gateway
    vpc_id                        = var.network.vpc_id
    transit_gateway_attachment_id = var.network.transit_gateway_attachment_id
    private_subnet_ids            = var.network.private_subnet_ids
    security_groups               = { for role, group in aws_security_group.role : role => group.id }
  }
  depends_on = [
    aws_route.peer,
    aws_vpc_security_group_egress_rule.tcp,
    aws_vpc_security_group_ingress_rule.local_listener,
    aws_vpc_security_group_ingress_rule.trusted,
  ]
}
