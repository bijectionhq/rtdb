mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "234567890123" }
  }
  mock_data "aws_region" {
    defaults = { region = "eu-north-1" }
  }
  mock_data "aws_subnet" {
    defaults = {
      vpc_id                          = "vpc-22222222"
      owner_id                        = "234567890123"
      cidr_block                      = "10.64.1.0/24"
      ipv6_cidr_block                 = "fd00:2:1::/64"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  mock_data "aws_vpc" {
    defaults = { owner_id = "234567890123", cidr_block = "10.64.0.0/16" }
  }
  mock_data "aws_ec2_transit_gateway_vpc_attachment" {
    defaults = {
      vpc_id             = "vpc-22222222"
      vpc_owner_id       = "234567890123"
      transit_gateway_id = "tgw-22222222"
      ipv6_support       = "enable"
    }
  }
}

variables {
  cell = {
    name                 = "rtdb-test"
    region               = "eu-north-1"
    home_account         = "123456789012"
    trusted_prefix_lists = { ipv6 = "pl-22222222" }
    member_transit = {
      gateways = {
        home = { gateway_id = "tgw-11111111", peer_cidrs = ["fd00:1::/40"] }
        next = { gateway_id = "tgw-22222222", peer_cidrs = ["fd00:2::/40"] }
      }
      peer_cidrs = ["fd00:1::/40", "fd00:2::/40"]
      ports      = { client = 6432, peer = 3001, jobs = 3002, cache = 3003 }
    }
  }
  network = {
    gateway                       = "next"
    vpc_id                        = "vpc-22222222"
    transit_gateway_attachment_id = "tgw-attach-22222222"
    private_subnet_ids            = { eun1-az1 = "subnet-33333333", eun1-az2 = "subnet-44444444" }
    private_route_table_ids       = { tasks = "rtb-33333333" }
  }
}

override_data {
  target = data.aws_subnet.private["eun1-az1"]
  values = {
    availability_zone_id            = "eun1-az1"
    vpc_id                          = "vpc-22222222"
    owner_id                        = "234567890123"
    cidr_block                      = "10.64.1.0/24"
    ipv6_cidr_block                 = "fd00:2:1::/64"
    map_public_ip_on_launch         = false
    assign_ipv6_address_on_creation = true
  }
}

override_data {
  target = data.aws_subnet.private["eun1-az2"]
  values = {
    availability_zone_id            = "eun1-az2"
    vpc_id                          = "vpc-22222222"
    owner_id                        = "234567890123"
    cidr_block                      = "10.64.2.0/24"
    ipv6_cidr_block                 = "fd00:2:2::/64"
    map_public_ip_on_launch         = false
    assign_ipv6_address_on_creation = true
  }
}

run "member_roles_route_ipv6_with_overlapping_local_ipv4" {
  command = apply

  override_resource {
    target = aws_security_group.role["node"]
    values = { id = "sg-77777777" }
  }
  override_resource {
    target = aws_security_group.role["worker"]
    values = { id = "sg-88888888" }
  }
  override_resource {
    target = aws_security_group.role["follower"]
    values = { id = "sg-99999999" }
  }

  assert {
    condition = (
      output.network.account == "234567890123" && output.network.region == "eu-north-1" &&
      output.network.private_subnet_ids == var.network.private_subnet_ids &&
      alltrue([for group in aws_security_group.role : group.vpc_id == var.network.vpc_id]) &&
      toset(values(output.network.security_groups)) == toset(["sg-77777777", "sg-88888888", "sg-99999999"])
    )
    error_message = "The retained network names each account-local role group and the private subnets."
  }
  assert {
    condition = (
      toset([for rule in aws_vpc_security_group_ingress_rule.local_listener : "${rule.referenced_security_group_id}/${rule.security_group_id}/${rule.from_port}"]) == toset([
        "sg-77777777/sg-99999999/3001",
        "sg-77777777/sg-88888888/3002",
        "sg-77777777/sg-77777777/3003", "sg-88888888/sg-77777777/3003",
        "sg-77777777/sg-88888888/3003", "sg-88888888/sg-88888888/3003",
      ])
    )
    error_message = "Local jobs, follower reads and peer cache use only their named role groups."
  }
  assert {
    condition = (
      alltrue([for route in values(aws_route.peer) : route.destination_cidr_block == null]) &&
      toset([for route in values(aws_route.peer) : route.destination_ipv6_cidr_block if route.destination_ipv6_cidr_block != null]) == toset(["fd00:1::/40", "fd00:2::/40"]) &&
      alltrue([for route in values(aws_route.peer) : route.transit_gateway_id == "tgw-22222222"]) &&
      output.network.gateway == "next"
    )
    error_message = "The member routes only IPv6 peer ranges through its own gateway."
  }
  assert {
    condition = (
      length(aws_vpc_security_group_ingress_rule.trusted) == 2 &&
      toset([for rule in values(aws_vpc_security_group_ingress_rule.trusted) : "${rule.from_port}/${rule.prefix_list_id}"]) == toset([
        "3001/pl-22222222", "6432/pl-22222222",
      ]) &&
      alltrue([for rule in values(aws_vpc_security_group_ingress_rule.trusted) :
        rule.security_group_id == "sg-77777777" && rule.cidr_ipv4 == null && rule.cidr_ipv6 == null &&
        rule.referenced_security_group_id == null && rule.from_port == rule.to_port
      ])
    )
    error_message = "The member node admits the trusted IPv6 list once on each client and peer listener."
  }
  assert {
    condition = length(aws_vpc_security_group_egress_rule.tcp) == 3 && alltrue([
      for rule in aws_vpc_security_group_egress_rule.tcp : rule.cidr_ipv4 == null && rule.cidr_ipv6 == "::/0"
    ])
    error_message = "Each member role has one IPv6 egress rule."
  }
  assert {
    condition = length(aws_vpc_security_group_egress_rule.aws_https) == 3 && alltrue([
      for rule in aws_vpc_security_group_egress_rule.aws_https :
      rule.cidr_ipv4 == "0.0.0.0/0" && rule.ip_protocol == "tcp" && rule.from_port == 443 && rule.to_port == 443
    ])
    error_message = "Each role has only the local AWS HTTPS egress rule for IPv4."
  }
}

run "a_member_subnet_outside_its_ipv6_gateway_range_is_refused" {
  command = plan
  override_data {
    target = data.aws_subnet.private["eun1-az2"]
    values = {
      availability_zone_id            = "eun1-az2"
      vpc_id                          = "vpc-22222222"
      owner_id                        = "234567890123"
      cidr_block                      = "10.64.2.0/24"
      ipv6_cidr_block                 = "fd00:1:2::/64"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  expect_failures = [aws_security_group.role]
}
