# Control opens accounts in a dedicated cell OU. The home network share names the OU once.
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

data "aws_availability_zones" "current" {
  state = "available"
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
  name                      = "${var.name}-pools"
  allow_external_principals = false
  tags                      = var.tags
}

resource "aws_ram_principal_association" "member_ou" {
  count              = var.cell_accounts == null ? 0 : 1
  principal          = "arn:${local.partition}:organizations::${var.cell_accounts.organization_management_account_id}:ou/${local.member_org}/${local.member_ou}"
  resource_share_arn = aws_ram_resource_share.members[0].arn
}

resource "aws_ram_resource_association" "member_subnet" {
  for_each           = var.cell_accounts == null ? toset([]) : toset(var.private_subnet_ids)
  resource_arn       = "arn:${local.partition}:ec2:${local.region}:${local.account}:subnet/${each.key}"
  resource_share_arn = aws_ram_resource_share.members[0].arn
}

resource "aws_ram_resource_association" "member_security_group" {
  for_each           = var.cell_accounts == null ? toset([]) : local.member_roles
  resource_arn       = aws_security_group.role[each.key].arn
  resource_share_arn = aws_ram_resource_share.members[0].arn
}
