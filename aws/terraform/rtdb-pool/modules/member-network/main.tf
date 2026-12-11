terraform {
  required_version = ">= 1.9.0"
  required_providers {
    aws = {
      source                = "hashicorp/aws"
      version               = ">= 6.0, < 7.0"
      configuration_aliases = [aws.home]
    }
  }
}

variable "cell" {
  description = "The cell root's pool_contract output."
  type = object({
    name         = string
    region       = string
    home_account = string
    member_transit = object({
      gateway_id        = string
      peer_ipv4_cidrs   = set(string)
      security_groups   = object({ ingress = string, control = string, node = string, worker = string, follower = string, keeper = string })
      ports             = object({ peer = number, client = number, jobs = number, cache = number, keeper = number })
    })
  })
  nullable = false
  validation {
    condition     = var.cell.member_transit != null
    error_message = "The home cell must publish its member transit contract."
  }
}

variable "network" {
  description = "The member VPC's private subnets keyed by physical AZ, distinct private route tables keyed by caller-chosen names, and the accepted attachment."
  type = object({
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
data "aws_caller_identity" "home" {
  provider = aws.home
}
data "aws_region" "home" {
  provider = aws.home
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
  home_sources = merge({
    client = { source = "ingress", port = local.ports.client }
  }, {
    for role in ["node", "worker", "follower", "ingress", "control"] :
    "peer-${role}" => { source = role, port = local.ports.peer }
  })
  home_targets = merge({
    control       = { source = "node", target = "control", port = local.ports.peer }
    keeper-node   = { source = "node", target = "keeper", port = local.ports.keeper }
    keeper-reader = { source = "follower", target = "keeper", port = local.ports.keeper }
  }, {
    for role in local.roles : "peer-${role}" => { source = role, target = "node", port = local.ports.peer }
  })
  peer_routes = {
    for pair in setproduct(keys(var.network.private_route_table_ids), local.transit.peer_ipv4_cidrs) :
    "${pair[0]}/${pair[1]}" => { table = var.network.private_route_table_ids[pair[0]], cidr = pair[1] }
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
      condition = (
        local.account != var.cell.home_account && data.aws_caller_identity.home.account_id == var.cell.home_account &&
        data.aws_region.member.region == var.cell.region && data.aws_region.home.region == var.cell.region &&
        data.aws_vpc.member.owner_id == local.account &&
        data.aws_ec2_transit_gateway_vpc_attachment.member.vpc_id == var.network.vpc_id &&
        data.aws_ec2_transit_gateway_vpc_attachment.member.vpc_owner_id == local.account &&
        data.aws_ec2_transit_gateway_vpc_attachment.member.transit_gateway_id == local.transit.gateway_id &&
        data.aws_ec2_transit_gateway_vpc_attachment.member.security_group_referencing_support == "enable" &&
        anytrue([for cidr in local.transit.peer_ipv4_cidrs : (
          tonumber(split("/", data.aws_vpc.member.cidr_block)[1]) >= tonumber(split("/", cidr)[1]) &&
          cidrhost("${split("/", data.aws_vpc.member.cidr_block)[0]}/${split("/", cidr)[1]}", 0) == cidrhost(cidr, 0)
        )])
      )
      error_message = "Use the member and home providers in the cell region and a member VPC from the cell's address space on its gateway."
    }
  }
}

resource "aws_route" "member_peer" {
  for_each               = local.peer_routes
  route_table_id         = each.value.table
  destination_cidr_block = each.value.cidr
  transit_gateway_id     = local.transit.gateway_id
  depends_on             = [aws_security_group.role]
}

resource "aws_vpc_security_group_egress_rule" "tcp" {
  for_each         = local.roles
  security_group_id = aws_security_group.role[each.key].id
  ip_protocol       = "tcp"
  from_port         = 1
  to_port           = 65535
  cidr_ipv4         = "0.0.0.0/0"
}

resource "aws_vpc_security_group_ingress_rule" "local_listener" {
  for_each                     = local.local_listeners
  security_group_id            = aws_security_group.role[each.value.target].id
  referenced_security_group_id = aws_security_group.role[each.value.source].id
  ip_protocol                  = "tcp"
  from_port                    = each.value.port
  to_port                      = each.value.port
}

resource "aws_vpc_security_group_ingress_rule" "from_home" {
  for_each                     = local.home_sources
  security_group_id            = aws_security_group.role["node"].id
  referenced_security_group_id = local.transit.security_groups[each.value.source]
  ip_protocol                  = "tcp"
  from_port                    = each.value.port
  to_port                      = each.value.port
}

# Only node peering crosses between members. The listener authenticates the cell and applies its ALPN's
# role and pool checks. The cell's dedicated member ranges avoid a rule between each pair of VPCs.
resource "aws_vpc_security_group_ingress_rule" "member_peer" {
  for_each          = local.transit.peer_ipv4_cidrs
  security_group_id = aws_security_group.role["node"].id
  cidr_ipv4         = each.value
  ip_protocol       = "tcp"
  from_port         = local.ports.peer
  to_port           = local.ports.peer
}

resource "aws_vpc_security_group_ingress_rule" "to_home" {
  provider                     = aws.home
  for_each                     = local.home_targets
  security_group_id            = local.transit.security_groups[each.value.target]
  referenced_security_group_id = aws_security_group.role[each.value.source].id
  ip_protocol                  = "tcp"
  from_port                    = each.value.port
  to_port                      = each.value.port
}

output "network" {
  description = "Retain this with the member account and pass it to each member pool as cell_account_network after the network is ready."
  value = {
    account                       = local.account
    region                        = var.cell.region
    vpc_id                        = var.network.vpc_id
    transit_gateway_attachment_id = var.network.transit_gateway_attachment_id
    private_subnet_ids            = var.network.private_subnet_ids
    security_groups               = { for role, group in aws_security_group.role : role => group.id }
  }
  depends_on = [
    aws_route.member_peer,
    aws_vpc_security_group_egress_rule.tcp,
    aws_vpc_security_group_ingress_rule.local_listener,
    aws_vpc_security_group_ingress_rule.from_home,
    aws_vpc_security_group_ingress_rule.member_peer,
    aws_vpc_security_group_ingress_rule.to_home,
  ]
}
