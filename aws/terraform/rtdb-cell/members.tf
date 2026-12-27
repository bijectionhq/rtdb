# Control opens accounts in a dedicated cell OU. The network share names the OU once.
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

variable "trusted_prefix_lists" {
  description = "The Cell-managed IPv6 prefix list for the trusted gateway aggregates and Home ranges. Guest sandbox ranges must never appear in it."
  type        = object({ ipv6 = string })
  nullable    = false
  validation {
    condition     = can(regex("^pl-[0-9a-f]+$", var.trusted_prefix_lists.ipv6))
    error_message = "Supply the Cell's managed IPv6 prefix list ID."
  }
}

variable "member_transit" {
  description = "Cell-owned gateways and their trusted ranges, a home attachment, and the accepted regional peering between each gateway pair."
  type = object({
    home_gateway       = string
    home_attachment_id = string
    gateways = map(object({
      gateway_id     = string
      route_table_id = string
      peer_cidrs     = set(string)
    }))
    peerings = map(object({
      requester     = string
      accepter      = string
      attachment_id = string
    }))
  })
  default = null

  validation {
    condition     = (var.cell_accounts == null) == (var.member_transit == null)
    error_message = "Configure the member OU and its private Transit Gateway set together."
  }
  validation {
    condition = var.member_transit == null ? true : (
      contains(keys(var.member_transit.gateways), var.member_transit.home_gateway) &&
      can(regex("^tgw-attach-[0-9a-f]+$", var.member_transit.home_attachment_id)) &&
      length(distinct([for gateway in values(var.member_transit.gateways) : gateway.gateway_id])) == length(var.member_transit.gateways) &&
      alltrue([for gateway in values(var.member_transit.gateways) : (
        can(regex("^tgw-[0-9a-f]+$", gateway.gateway_id)) &&
        can(regex("^tgw-rtb-[0-9a-f]+$", gateway.route_table_id)) &&
        length(gateway.peer_cidrs) > 0 &&
        alltrue([for cidr in gateway.peer_cidrs : try(
          strcontains(cidr, ":") && cidrhost(cidr, 0) == split("/", cidr)[0] && tonumber(split("/", cidr)[1]) > 0, false
        )])
      )])
    )
    error_message = "Give each gateway a distinct ID, its route table, and canonical IPv6 trusted ranges."
  }
  validation {
    condition = var.member_transit == null ? true : (
      alltrue([for peering in values(var.member_transit.peerings) : (
        contains(keys(var.member_transit.gateways), peering.requester) &&
        contains(keys(var.member_transit.gateways), peering.accepter) &&
        peering.requester != peering.accepter &&
        can(regex("^tgw-attach-[0-9a-f]+$", peering.attachment_id))
      )]) &&
      length(distinct([for peering in values(var.member_transit.peerings) : jsonencode(sort([peering.requester, peering.accepter]))])) == length(var.member_transit.peerings) &&
      length(var.member_transit.peerings) == length(var.member_transit.gateways) * (length(var.member_transit.gateways) - 1) / 2
    )
    error_message = "Supply exactly one accepted peering attachment for every pair of cell gateways."
  }
}

data "aws_availability_zones" "current" {
  state = "available"
}

data "aws_ec2_transit_gateway" "members" {
  for_each = local.member_gateways
  id       = each.value.gateway_id
}

data "aws_ec2_transit_gateway_vpc_attachment" "home" {
  count = var.member_transit == null ? 0 : 1
  id    = var.member_transit.home_attachment_id
  filter {
    name   = "state"
    values = ["available"]
  }
}

data "aws_ec2_managed_prefix_list" "trusted" {
  for_each = local.trusted_prefix_lists
  id       = each.value
  lifecycle {
    postcondition {
      condition     = self.owner_id == local.account && self.address_family == "IPv6" && length(self.entries) > 0
      error_message = "The nonempty trusted IPv6 prefix list must belong to the cell account."
    }
    postcondition {
      condition     = var.member_transit == null || toset([for entry in self.entries : entry.cidr]) == local.member_peer_cidrs
      error_message = "The Cell's trusted IPv6 prefix list must contain exactly the gateway aggregates and the Home ranges carried by the home gateway."
    }
  }
}

data "aws_ec2_transit_gateway_peering_attachment" "members" {
  for_each = local.member_peerings
  id       = each.value.attachment_id
  filter {
    name   = "state"
    values = ["available"]
  }
  lifecycle {
    postcondition {
      condition = (
        self.transit_gateway_id == local.member_gateways[each.value.requester].gateway_id &&
        self.peer_transit_gateway_id == local.member_gateways[each.value.accepter].gateway_id &&
        self.peer_account_id == local.account && self.peer_region == local.region
      )
      error_message = "Use an accepted peering between the named Cell gateways in the Cell account and region."
    }
  }
}

locals {
  trusted_prefix_lists = tomap(var.trusted_prefix_lists)
  member_gateways      = var.member_transit == null ? {} : var.member_transit.gateways
  member_peerings      = var.member_transit == null ? {} : var.member_transit.peerings
  member_peer_cidrs    = toset(flatten([for gateway in values(local.member_gateways) : tolist(gateway.peer_cidrs)]))
  gateway_ranges = flatten([
    for gateway, settings in local.member_gateways : [
      for cidr in settings.peer_cidrs : { gateway = gateway, cidr = cidr }
    ]
  ])
  conflicting_gateway_ranges = flatten([
    for left in local.gateway_ranges : [
      for right in local.gateway_ranges : { left = left.cidr, right = right.cidr }
      if left.gateway != right.gateway
    ]
  ])
  peering_routes = merge({}, [
    for key, peering in local.member_peerings : {
      for route in concat(
        [for cidr in local.member_gateways[peering.accepter].peer_cidrs : { source = peering.requester, cidr = cidr }],
        [for cidr in local.member_gateways[peering.requester].peer_cidrs : { source = peering.accepter, cidr = cidr }]
      ) : "${key}/${route.source}/${route.cidr}" => {
        source = route.source
        cidr   = route.cidr
        peer   = key
      }
    }
  ]...)
}

resource "aws_ec2_transit_gateway_route" "peer" {
  for_each                       = local.peering_routes
  destination_cidr_block         = each.value.cidr
  transit_gateway_route_table_id = local.member_gateways[each.value.source].route_table_id
  transit_gateway_attachment_id  = data.aws_ec2_transit_gateway_peering_attachment.members[each.value.peer].id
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

# Each member role may write to the workspace of `keepers.metrics` by its own account's policy (rtdb-pool iam.tf, `metrics`),
# and the workspace, which is another account's, has to admit it as well. A workspace has one resource policy, and it
# serves one cell, so the cell owns it.
resource "aws_prometheus_resource_policy" "members" {
  count        = var.cell_accounts == null || var.keepers.metrics == null ? 0 : 1
  workspace_id = reverse(split("/", var.keepers.metrics.workspace_arn))[0]
  policy_document = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "SendMemberPoolMetrics"
      Effect    = "Allow"
      Principal = { AWS = "*" }
      Action    = "aps:RemoteWrite"
      Resource  = var.keepers.metrics.workspace_arn
      # The members' conditions differ only in the role name.
      Condition = merge(local.member_conditions.node, {
        ArnLike = { "aws:PrincipalArn" = [for conditions in values(local.member_conditions) : conditions.ArnLike["aws:PrincipalArn"]] }
      })
    }]
  })
  lifecycle {
    precondition {
      condition     = split(":", var.keepers.metrics.workspace_arn)[4] == local.account
      error_message = "With cell_accounts, the workspace of keepers.metrics must belong to the cell's account, which writes its resource policy."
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
  for_each           = local.member_gateways
  resource_arn       = data.aws_ec2_transit_gateway.members[each.key].arn
  resource_share_arn = aws_ram_resource_share.members[0].arn
  lifecycle {
    precondition {
      condition = (
        data.aws_ec2_transit_gateway.members[each.key].owner_id == local.account &&
        data.aws_ec2_transit_gateway.members[each.key].auto_accept_shared_attachments == "disable" &&
        data.aws_ec2_transit_gateway.members[each.key].default_route_table_association == "disable" &&
        data.aws_ec2_transit_gateway.members[each.key].default_route_table_propagation == "disable" &&
        data.aws_ec2_transit_gateway_vpc_attachment.home[0].transit_gateway_id == local.member_gateways[var.member_transit.home_gateway].gateway_id &&
        data.aws_ec2_transit_gateway_vpc_attachment.home[0].vpc_id == var.vpc_id &&
        data.aws_ec2_transit_gateway_vpc_attachment.home[0].vpc_owner_id == local.account &&
        data.aws_ec2_transit_gateway_vpc_attachment.home[0].ipv6_support == "enable"
      )
      error_message = "Use Cell-owned gateways with explicit attachment acceptance and route admission, and an IPv6-enabled home attachment."
    }
    precondition {
      condition = alltrue([for pair in local.conflicting_gateway_ranges : try(
        cidrhost("${split("/", pair.left)[0]}/${min(tonumber(split("/", pair.left)[1]), tonumber(split("/", pair.right)[1]))}", 0) !=
        cidrhost("${split("/", pair.right)[0]}/${min(tonumber(split("/", pair.left)[1]), tonumber(split("/", pair.right)[1]))}", 0), false
      )])
      error_message = "Different gateways must own disjoint trusted ranges."
    }
  }
}

resource "aws_ram_resource_association" "trusted_prefix_list" {
  for_each           = var.cell_accounts == null ? {} : local.trusted_prefix_lists
  resource_arn       = data.aws_ec2_managed_prefix_list.trusted[each.key].arn
  resource_share_arn = aws_ram_resource_share.members[0].arn
}
