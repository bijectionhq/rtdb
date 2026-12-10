# Control opens member accounts in one cell OU and passes their ids when sharing the home's network and issuer.
# S3 and KMS name the OU once. Neither their policies nor the network share list any pool.
variable "membership" {
  description = "The cell's AWS Organizations OU path and the Control-opened accounts directly in it."
  type = object({
    organization_path = string
    accounts          = set(string)
  })
  default = null
  validation {
    condition = var.membership == null ? true : (
      can(regex("^o-[a-z0-9]{10,32}/r-[a-z0-9]{4,32}/(ou-[a-z0-9]{4,32}-[a-z0-9]{8,32}/)+$", var.membership.organization_path)) &&
      alltrue([for account in var.membership.accounts : can(regex("^[0-9]{12}$", account))])
    )
    error_message = "Use an exact Organizations OU path ending in a slash and twelve-digit member account ids."
  }
}

data "aws_availability_zones" "current" {
  state = "available"
}

locals {
  member_accounts = var.membership == null ? toset([]) : var.membership.accounts
  member_org = var.membership == null ? null : split("/", var.membership.organization_path)[0]
  member_roles = toset(["node", "worker", "follower"])
  pool_tag     = "$${aws:PrincipalTag/rtdb_pool}"
  # A member cannot act as the home or another member account's pool, even with its own IAM administrator.
  member_conditions = {
    for role in (var.membership == null ? toset([]) : local.member_roles) : role => {
      ArnLike = { "aws:PrincipalArn" = "arn:${local.partition}:iam::*:role/rtdb.${var.cell}.${local.pool_tag}.${role}" }
      StringEquals = { "aws:PrincipalOrgID" = local.member_org }
      StringNotEquals = { "aws:PrincipalAccount" = local.account }
      StringLike = { "aws:PrincipalTag/rtdb_pool" = "m-$${aws:PrincipalAccount}-*" }
      "ForAnyValue:StringEquals" = { "aws:PrincipalOrgPaths" = var.membership.organization_path }
    }
  }
}

resource "aws_ram_resource_share" "members" {
  count                     = var.membership == null ? 0 : 1
  name                      = "${var.name}-pools"
  allow_external_principals = false
  tags                      = var.tags
}

resource "aws_ram_principal_association" "member" {
  for_each           = local.member_accounts
  principal          = each.key
  resource_share_arn = aws_ram_resource_share.members[0].arn
  lifecycle {
    precondition {
      condition     = each.key != local.account
      error_message = "The home account cannot also be a member account."
    }
  }
}

resource "aws_ram_resource_association" "member_subnet" {
  for_each           = var.membership == null ? toset([]) : toset(var.private_subnet_ids)
  resource_arn       = "arn:${local.partition}:ec2:${local.region}:${local.account}:subnet/${each.key}"
  resource_share_arn = aws_ram_resource_share.members[0].arn
}

resource "aws_ram_resource_association" "member_security_group" {
  for_each           = var.membership == null ? toset([]) : local.member_roles
  resource_arn       = aws_security_group.role[each.key].arn
  resource_share_arn = aws_ram_resource_share.members[0].arn
}
