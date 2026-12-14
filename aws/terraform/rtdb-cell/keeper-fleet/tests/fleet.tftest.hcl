mock_provider "aws" {
  mock_resource "aws_iam_instance_profile" {
    defaults = { arn = "arn:aws:iam::123456789012:instance-profile/cell-a-keeper" }
  }
  mock_resource "aws_launch_template" {
    defaults = { id = "lt-0123456789abcdef0" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws", dns_suffix = "amazonaws.com" }
  }
  mock_data "aws_region" {
    defaults = { region = "eu-west-1" }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_ami" {
    defaults = { architecture = "arm64", root_device_name = "/dev/xvda" }
  }
  mock_data "aws_ec2_instance_type" {
    defaults = {
      hypervisor              = "nitro"
      supported_architectures = ["arm64"]
      instance_disks          = [{ count = 1, size = 1250, type = "ssd" }]
    }
  }
  mock_data "aws_subnet" {
    defaults = {
      vpc_id                  = "vpc-11111111"
      map_public_ip_on_launch = false
      ipv6_cidr_block         = "2001:db8:0:1::/64"
    }
  }
}

override_data {
  target = data.aws_subnet.keeper["subnet-aaaaaaaa"]
  values = { availability_zone = "eu-west-1b", availability_zone_id = "euw1-az1", vpc_id = "vpc-11111111", map_public_ip_on_launch = false, ipv6_cidr_block = "2001:db8:0:1::/64" }
}
override_data {
  target = data.aws_subnet.keeper["subnet-bbbbbbbb"]
  values = { availability_zone = "eu-west-1c", availability_zone_id = "euw1-az2", vpc_id = "vpc-11111111", map_public_ip_on_launch = false, ipv6_cidr_block = "2001:db8:0:1::/64" }
}
override_data {
  target = data.aws_subnet.keeper["subnet-cccccccc"]
  values = { availability_zone = "eu-west-1a", availability_zone_id = "euw1-az3", vpc_id = "vpc-11111111", map_public_ip_on_launch = false, ipv6_cidr_block = "2001:db8:0:1::/64" }
}

variables {
  name                      = "cell-a"
  cell                      = "cell-a"
  vpc_id                    = "vpc-11111111"
  private_subnet_ids        = ["subnet-aaaaaaaa", "subnet-bbbbbbbb", "subnet-cccccccc"]
  client_security_group_ids = { node = "sg-11111111" }
  ami_id                    = "ami-11111111"
  image_repository_name     = "logkeeper"
  image_digest              = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  registers_bucket_name     = "rtdb-registers"
  issuer = {
    url          = "https://issuer.lambda-url.eu-west-1.on.aws/"
    function_arn = "arn:aws:lambda:eu-west-1:123456789012:function:cell-a-issuer"
    https_ca_pem = "issuer endpoint anchors"
    cell_ca_pem  = "cell certificate anchors"
  }
  timings = { quiet_ms = 10000 }
}

run "groups_and_discovery_use_the_physical_zone_ids" {
  command = apply

  assert {
    condition = (
      keys(output.keeper_groups) == tolist(["euw1-az1", "euw1-az2", "euw1-az3"]) &&
      aws_autoscaling_group.keeper["euw1-az3"].name == "cell-a-keepers-euw1-az3" &&
      one(aws_autoscaling_group.keeper["euw1-az3"].vpc_zone_identifier) == "subnet-cccccccc" &&
      one(aws_autoscaling_group.keeper["euw1-az3"].tag).value == "euw1-az3"
    )
    error_message = "The group and its tag identify its subnet by regional AZ ID."
  }

  assert {
    condition = (
      toset(flatten([
        for grant in jsondecode(aws_iam_role_policy.keeper.policy).Statement : grant.Action
        if anytrue([for action in flatten([grant.Action]) : startswith(action, "lambda:") || startswith(action, "acm-pca:")])
      ])) == toset(["lambda:InvokeFunctionUrl", "lambda:InvokeFunction"]) &&
      alltrue([
        for grant in jsondecode(aws_iam_role_policy.keeper.policy).Statement :
        grant.Resource == var.issuer.function_arn &&
        grant.Condition.ArnLike["ec2:SourceInstanceARN"] == "arn:aws:ec2:eu-west-1:123456789012:instance/*" &&
        grant.Condition.NumericEquals["ec2:RoleDelivery"] == "2.0"
        if startswith(try(grant.Sid, ""), "InvokeKeeperIssuer")
      ]) &&
      one(aws_launch_template.keeper.metadata_options).http_tokens == "required"
    )
    error_message = "Issuance grants the two URL invocation actions for IMDSv2 credentials and the cell's issuer ARN."
  }

  assert {
    condition = (
      toset(jsondecode(aws_iam_role_policy.keeper_registers.policy).Statement[*].Sid) == toset(["KeeperHints", "KeeperBootstrapList"]) &&
      one([
        for grant in jsondecode(aws_iam_role_policy.keeper_registers.policy).Statement : grant
        if grant.Sid == "KeeperBootstrapList"
      ]) == jsondecode(jsonencode({
        Sid       = "KeeperBootstrapList"
        Effect    = "Allow"
        Action    = ["s3:ListBucket"]
        Resource  = "arn:aws:s3:::rtdb-registers"
        Condition = { StringLike = { "s3:prefix" = ["hint/cell-a/*"] } }
      }))
    )
    error_message = "A fleet without bound pools may list only the cell's hint prefix in its own bucket."
  }

  assert {
    condition = alltrue([
      for group in aws_autoscaling_group.keeper :
      group.max_size == group.desired_capacity + 1 &&
      one(group.instance_maintenance_policy).min_healthy_percentage == 100 &&
      one(group.launch_template).version == "$Default"
      ]) && length(aws_autoscaling_lifecycle_hook.drain) == 3 && alltrue([
      for hook in aws_autoscaling_lifecycle_hook.drain :
      hook.lifecycle_transition == "autoscaling:EC2_INSTANCE_TERMINATING" && hook.heartbeat_timeout > 195
    ])
    error_message = "A rolling refresh starts replacements before terminating keepers and gives keepers time to drain."
  }
}

run "keeper_hints_and_advance_directory_use_the_home_bucket" {
  command = apply

  variables {
    cell                  = "c1"
    registers_bucket_name = "cell.registers"
    packages_prebaked     = true
    advance_directory = {
      pools = [
        { domain = "d1", name = "p1" },
        { domain = "d1", name = "p2" },
        { domain = "d12", name = "p3" },
      ]
    }
  }

  assert {
    condition = (
      aws_iam_role_policy.keeper_registers.role == aws_iam_role.keeper.name &&
      toset(jsondecode(aws_iam_role_policy.keeper_registers.policy).Statement[*].Sid) == toset(["KeeperHints", "KeeperAdvanceDirectory", "KeeperBootstrapList"]) &&
      alltrue([
        for grant in jsondecode(aws_iam_role_policy.keeper_registers.policy).Statement :
        grant.Effect == "Allow" && toset(grant.Action) == toset(["s3:GetObject", "s3:PutObject"]) &&
        toset(flatten([grant.Resource])) == (
          grant.Sid == "KeeperHints" ? toset(["arn:aws:s3:::cell.registers/hint/c1/*"]) : toset([
            "arn:aws:s3:::cell.registers/dir/c1/d1/p1/*",
            "arn:aws:s3:::cell.registers/dir/c1/d1/p2/*",
            "arn:aws:s3:::cell.registers/dir/c1/d12/p3/*",
          ])
        )
        if grant.Sid != "KeeperBootstrapList"
      ]) &&
      !strcontains(aws_iam_role_policy.keeper.policy, "s3:")
    )
    error_message = "The materialized keeper role grants hint and directory object reads and writes only in the home bucket and bound scopes."
  }

  assert {
    condition = alltrue([
      for grant in jsondecode(aws_iam_role_policy.keeper_registers.policy).Statement :
      grant.Effect == "Allow" && toset(grant.Action) == toset(["s3:ListBucket"]) &&
      grant.Resource == "arn:aws:s3:::cell.registers" &&
      keys(grant.Condition) == tolist(["StringLike"]) &&
      keys(grant.Condition.StringLike) == tolist(["s3:prefix"]) &&
      toset(grant.Condition.StringLike["s3:prefix"]) == toset([
        "hint/c1/*",
        "dir/c1/d1/p1/*",
        "dir/c1/d1/p2/*",
        "dir/c1/d12/p3/*",
      ])
      if grant.Sid == "KeeperBootstrapList"
    ])
    error_message = "Keeper listing is limited to this cell's hints and the exact bound directory prefixes of the home bucket."
  }

  assert {
    condition = (
      local.keeper_deployment.log_group == aws_cloudwatch_log_group.keeper.name &&
      length(local.keeper_packages) == 0
    )
    error_message = "Keeper containers ship logs to the fleet's log group and baked AMIs can boot without package installs."
  }
}
