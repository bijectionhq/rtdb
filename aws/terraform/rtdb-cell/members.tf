# Control opens accounts in a dedicated cell OU. The gateway share names the OU once.
variable "cell_accounts" {
  description = "The dedicated cell OU path and the AWS Organizations management account that owns it."
  type = object({
    organization_path                  = string
    organization_management_account_id = string
  })
  default = null
  validation {
    condition = var.cell_accounts == null ? true : (
      can(regex("^o-[a-z0-9]{10,32}/r-[a-z0-9]{4,32}/(ou-[a-z0-9]{4,32}-[a-z0-9]{8,32}/)+$", var.cell_accounts.organization_path)) &&
      can(regex("^[0-9]{12}$", var.cell_accounts.organization_management_account_id))
    )
    error_message = "Use an exact Organizations OU path ending in a slash and a twelve-digit management account id."
  }
}

variable "member_transit" {
  description = "The cell-owned Transit Gateway, its available home VPC attachment and the private IPv4 IPAM ranges dedicated to this cell's member VPCs. Required with cell_accounts."
  type = object({
    gateway_id         = string
    home_attachment_id = string
    peer_ipv4_cidrs    = set(string)
  })
  default = null

  validation {
    condition     = (var.cell_accounts == null) == (var.member_transit == null)
    error_message = "Configure the member OU and its private Transit Gateway together."
  }
  validation {
    condition = var.member_transit == null ? true : (
      can(regex("^tgw-[0-9a-f]+$", var.member_transit.gateway_id)) &&
      can(regex("^tgw-attach-[0-9a-f]+$", var.member_transit.home_attachment_id)) &&
      length(var.member_transit.peer_ipv4_cidrs) > 0 &&
      alltrue([for cidr in var.member_transit.peer_ipv4_cidrs : try(
        cidrnetmask(cidr) != "" && cidrhost(cidr, 0) == split("/", cidr)[0] && (
          (tonumber(split("/", cidr)[1]) >= 8 && cidrhost("${split("/", cidr)[0]}/8", 0) == "10.0.0.0") ||
          (tonumber(split("/", cidr)[1]) >= 12 && cidrhost("${split("/", cidr)[0]}/12", 0) == "172.16.0.0") ||
          (tonumber(split("/", cidr)[1]) >= 16 && cidrhost("${split("/", cidr)[0]}/16", 0) == "192.168.0.0")
        ), false
      )])
    )
    error_message = "Supply a Transit Gateway and attachment ID and at least one canonical private IPv4 CIDR."
  }
}

data "aws_availability_zones" "current" {
  state = "available"
}

data "aws_ec2_transit_gateway" "members" {
  count = var.member_transit == null ? 0 : 1
  id    = var.member_transit.gateway_id
}

data "aws_ec2_transit_gateway_vpc_attachment" "home" {
  count = var.member_transit == null ? 0 : 1
  id    = var.member_transit.home_attachment_id
  filter {
    name   = "state"
    values = ["available"]
  }
}

locals {
  member_org = var.cell_accounts == null ? null : split("/", var.cell_accounts.organization_path)[0]
  member_ou = var.cell_accounts == null ? null : reverse(split("/", trimsuffix(var.cell_accounts.organization_path, "/")))[0]
  member_roles = toset(["node", "worker", "follower"])
  pool_tag     = "$${aws:PrincipalTag/rtdb_pool}"
  # A member cannot act as the home or another member account's pool, even with its own IAM administrator.
  member_conditions = {
    for role in (var.cell_accounts == null ? toset([]) : local.member_roles) : role => {
      ArnLike = { "aws:PrincipalArn" = "arn:${local.partition}:iam::*:role/rtdb.${var.cell}.${local.pool_tag}.${role}" }
      StringEquals = { "aws:PrincipalOrgID" = local.member_org }
      StringNotEquals = { "aws:PrincipalAccount" = local.account }
      StringLike = { "aws:PrincipalTag/rtdb_pool" = "m-$${aws:PrincipalAccount}-*" }
      "ForAnyValue:StringEquals" = { "aws:PrincipalOrgPaths" = var.cell_accounts.organization_path }
    }
  }
}

resource "aws_ram_resource_share" "members" {
  count                     = var.cell_accounts == null ? 0 : 1
  name                      = "${var.name}-member-transit"
  allow_external_principals = false
  tags                      = var.tags
}

resource "aws_ram_principal_association" "member_ou" {
  count              = var.cell_accounts == null ? 0 : 1
  principal          = "arn:${local.partition}:organizations::${var.cell_accounts.organization_management_account_id}:ou/${local.member_org}/${local.member_ou}"
  resource_share_arn = aws_ram_resource_share.members[0].arn
}

resource "aws_ram_resource_association" "member_transit" {
  count              = var.member_transit == null ? 0 : 1
  resource_arn       = data.aws_ec2_transit_gateway.members[0].arn
  resource_share_arn = aws_ram_resource_share.members[0].arn
  lifecycle {
    precondition {
      condition = (
        data.aws_ec2_transit_gateway.members[0].owner_id == local.account &&
        data.aws_ec2_transit_gateway.members[0].security_group_referencing_support == "enable" &&
        data.aws_ec2_transit_gateway.members[0].auto_accept_shared_attachments == "disable" &&
        data.aws_ec2_transit_gateway.members[0].default_route_table_association == "disable" &&
        data.aws_ec2_transit_gateway.members[0].default_route_table_propagation == "disable" &&
        data.aws_ec2_transit_gateway_vpc_attachment.home[0].transit_gateway_id == var.member_transit.gateway_id &&
        data.aws_ec2_transit_gateway_vpc_attachment.home[0].vpc_id == var.vpc_id &&
        data.aws_ec2_transit_gateway_vpc_attachment.home[0].vpc_owner_id == local.account &&
        data.aws_ec2_transit_gateway_vpc_attachment.home[0].security_group_referencing_support == "enable"
      )
      error_message = "Use a home-account gateway attached to the home VPC with security group referencing enabled on both and with explicit attachment acceptance and route admission."
    }
  }
}
