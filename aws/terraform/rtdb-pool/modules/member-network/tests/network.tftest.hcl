mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "234567890123" }
  }
  mock_data "aws_region" {
    defaults = { region = "eu-north-1" }
  }
  mock_data "aws_vpc" {
    defaults = { owner_id = "234567890123", cidr_block = "10.65.0.0/16" }
  }
  mock_data "aws_ec2_transit_gateway_vpc_attachment" {
    defaults = {
      vpc_id                             = "vpc-22222222"
      vpc_owner_id                       = "234567890123"
      transit_gateway_id                 = "tgw-11111111"
      security_group_referencing_support = "enable"
    }
  }
}

mock_provider "aws" {
  alias = "home"
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_region" {
    defaults = { region = "eu-north-1" }
  }
}

variables {
  cell = {
    name         = "rtdb-test"
    region       = "eu-north-1"
    home_account = "123456789012"
    member_transit = {
      gateway_id      = "tgw-11111111"
      peer_ipv4_cidrs = ["10.64.0.0/12"]
      security_groups = {
        ingress  = "sg-11111111"
        control  = "sg-22222222"
        node     = "sg-33333333"
        worker   = "sg-44444444"
        follower = "sg-55555555"
        keeper   = "sg-66666666"
      }
      ports = { client = 6432, peer = 3001, jobs = 3002, cache = 3003, keeper = 5448 }
    }
  }
  network = {
    vpc_id                        = "vpc-22222222"
    transit_gateway_attachment_id = "tgw-attach-22222222"
    private_subnet_ids            = { eun1-az1 = "subnet-33333333", eun1-az2 = "subnet-44444444" }
    private_route_table_ids       = { tasks = "rtb-33333333" }
  }
}

run "role_groups_admit_local_roles_and_only_use_cidrs_for_transit_peers" {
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
      ]) &&
      toset([for rule in aws_vpc_security_group_ingress_rule.from_home : rule.referenced_security_group_id if rule.from_port == 6432]) == toset(["sg-11111111"]) &&
      toset([for rule in aws_vpc_security_group_ingress_rule.to_home : rule.referenced_security_group_id if rule.security_group_id == "sg-22222222" && rule.from_port == 3001]) == toset(["sg-77777777"]) &&
      toset([for rule in aws_vpc_security_group_ingress_rule.to_home : rule.referenced_security_group_id if rule.security_group_id == "sg-66666666" && rule.from_port == 5448]) == toset(["sg-77777777", "sg-99999999"])
    )
    error_message = "The home splice, control, keeper, local jobs, follower and cache listeners admit their named process roles."
  }
  assert {
    condition = (
      one(values(aws_route.member_peer)).destination_cidr_block == "10.64.0.0/12" &&
      one(values(aws_route.member_peer)).transit_gateway_id == "tgw-11111111" &&
      one(values(aws_vpc_security_group_ingress_rule.member_peer)).security_group_id == "sg-77777777" &&
      one(values(aws_vpc_security_group_ingress_rule.member_peer)).cidr_ipv4 == "10.64.0.0/12" &&
      one(values(aws_vpc_security_group_ingress_rule.member_peer)).from_port == 3001 &&
      one(values(aws_vpc_security_group_ingress_rule.member_peer)).to_port == 3001
    )
    error_message = "Member-to-member routing uses the cell ranges and ingress admits exactly the node peer port."
  }
}
