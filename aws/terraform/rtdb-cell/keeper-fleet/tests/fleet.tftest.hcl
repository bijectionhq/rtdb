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
  cluster                   = "cell-a"
  vpc_id                    = "vpc-11111111"
  private_subnet_ids        = ["subnet-aaaaaaaa", "subnet-bbbbbbbb", "subnet-cccccccc"]
  client_security_group_ids = { node = "sg-11111111" }
  ami_id                    = "ami-11111111"
  image_repository_name     = "logkeeper"
  image_digest              = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  registers_bucket_name     = "rtdb-log-registers"
  pool_bindings = {
    bucket = "rtdb-registers"
    prefix = "registers/rtdb/pool/"
    suffix = "/pool-create/rtdb-identity/pool-domain/domain"
    policy = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Sid\":\"ReadKeeperPoolBindings\",\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\"],\"Resource\":[\"arn:aws:s3:::rtdb-registers/registers/rtdb/pool/*/pool-create/rtdb-identity/pool-domain/domain\"]}]}"
  }
  key_buckets               = { primary = "rtdb-log-keys", secondary = "rtdb-log-keys-replica", secondary_region = "eu-central-1", scopes = ["main"] }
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
      tolist(keys(output.keeper_groups)) == tolist(["euw1-az1", "euw1-az2", "euw1-az3"]) &&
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
    condition = alltrue([
      for group in aws_autoscaling_group.keeper :
      group.max_size == group.desired_capacity + 1 &&
      one(group.instance_maintenance_policy).min_healthy_percentage == 100 &&
      one(group.launch_template).version == "$Default"
      ]) && length(aws_autoscaling_lifecycle_hook.drain) == 3 && alltrue([
      for hook in aws_autoscaling_lifecycle_hook.drain :
      hook.lifecycle_transition == "autoscaling:EC2_INSTANCE_TERMINATING" && hook.heartbeat_timeout == 1800
    ])
    error_message = "A rolling refresh starts replacements before terminating keepers and gives keepers time to drain."
  }

  assert {
    condition = alltrue([
      for hook in aws_autoscaling_lifecycle_hook.drain : hook.default_result == "ABANDON"
      ]) && alltrue([
      for group in aws_autoscaling_group.keeper :
      one(one(group.instance_lifecycle_policy).retention_triggers).terminate_hook_abandon == "retain"
    ])
    error_message = "A keeper that did not say that it may go, or a dead host, is retained when the hook times out."
  }

  assert {
    condition = length(aws_autoscaling_lifecycle_hook.serves) == 3 && alltrue([
      for hook in aws_autoscaling_lifecycle_hook.serves :
      hook.lifecycle_transition == "autoscaling:EC2_INSTANCE_LAUNCHING" && hook.default_result == "ABANDON" &&
      hook.heartbeat_timeout == 7200 && hook.name == local.keeper_deployment.launch_hook
    ]) && local.keeper_deployment.launch_hook != local.keeper_deployment.drain_hook
    error_message = "An instance is in service only once its host says that the keeper serves."
  }

  assert {
    condition = alltrue([
      for zone, group in aws_autoscaling_group.keeper : group.name == "${var.name}-keepers-${zone}"
      ]) && length(aws_autoscaling_group.keeper) == 3 &&
      aws_cloudwatch_composite_alarm.refresh.alarm_name == "${var.name}-keepers-refresh" && alltrue([
      for alarm in concat(values(aws_cloudwatch_metric_alarm.not_serving), values(aws_cloudwatch_metric_alarm.retained)) :
      strcontains(aws_cloudwatch_composite_alarm.refresh.alarm_rule, "ALARM(\"${alarm.alarm_name}\")")
    ])
    error_message = "The command of the README finds each zone's group, and the alarm that stops its refresh while a keeper of any zone does not serve or is retained."
  }
}

run "the_role_takes_no_write_from_the_caller" {
  command = plan
  variables {
    pool_bindings = merge(var.pool_bindings, { policy = replace(var.pool_bindings.policy, "s3:GetObject", "s3:PutObject") })
  }
  expect_failures = [var.pool_bindings]
}

run "keeper_hints_and_directories_stay_in_the_cluster_and_its_scopes" {
  command = apply

  variables {
    cluster               = "c1"
    key_buckets           = { primary = "rtdb-log-keys", secondary = "rtdb-log-keys-replica", secondary_region = "eu-central-1", scopes = ["d1"] }
    registers_bucket_name = "cell.registers"
    packages_prebaked     = true
  }

  assert {
    condition = (
      aws_iam_role_policy.keeper_registers.role == aws_iam_role.keeper.name &&
      toset(jsondecode(aws_iam_role_policy.keeper_registers.policy).Statement[*].Sid) ==
      toset(["KeeperHints", "KeeperWritesAreConditional", "KeeperAdvanceDirectory"]) &&
      one([for grant in jsondecode(aws_iam_role_policy.keeper_registers.policy).Statement :
      [grant.Effect, grant.Action, grant.Condition.Null["s3:if-none-match"], grant.Condition.Null["s3:if-match"]] if grant.Sid == "KeeperWritesAreConditional"]) == ["Deny", "s3:PutObject", "true", "true"] &&
      one([for grant in jsondecode(aws_iam_role_policy.keeper_registers.policy).Statement :
      grant.Resource if grant.Sid == "KeeperHints"]) == "arn:aws:s3:::cell.registers/hint/c1/*" &&
      one([for grant in jsondecode(aws_iam_role_policy.keeper_registers.policy).Statement :
      grant.Resource if grant.Sid == "KeeperAdvanceDirectory"]) == ["arn:aws:s3:::cell.registers/dir/c1/d1/*"] &&
      local.keeper_deployment.cluster == "c1" && local.keeper_deployment.group == "keepers" && local.keeper_deployment.scopes == tolist(["d1"]) &&
      local.keeper_deployment.registers_bucket == "cell.registers" &&
      local.keeper_deployment.pool_bindings_bucket == var.pool_bindings.bucket &&
      local.keeper_deployment.pool_register_prefix == var.pool_bindings.prefix &&
      local.keeper_deployment.pool_binding_suffix == var.pool_bindings.suffix &&
      aws_iam_role_policy.keeper_pool_bindings.role == aws_iam_role.keeper.name &&
      aws_iam_role_policy.keeper_pool_bindings.policy == var.pool_bindings.policy &&
      length(aws_iam_role_policy.keeper_registers.policy) <= 10240
    )
    error_message = "The keeper role grants access to the cluster's hints and the directories of its scopes, and the host reads pool bindings where the caller says."
  }

  assert {
    condition = (
      aws_iam_role_policy.keeper_keys.role == aws_iam_role.keeper.name &&
      jsondecode(aws_iam_role_policy.keeper_keys.policy).Statement == [{
        Sid    = "KeeperSegmentKeys"
        Effect = "Allow"
        Action = "s3:GetObject"
        Resource = [
          "arn:aws:s3:::rtdb-log-keys/keys/d1/log/*/seg/*",
          "arn:aws:s3:::rtdb-log-keys-replica/keys/d1/log/*/seg/*",
        ]
      }] &&
      local.keeper_deployment.key_buckets == {
        primary          = "s3://rtdb-log-keys"
        secondary        = "s3://rtdb-log-keys-replica"
        secondary_region = "eu-central-1"
      }
    )
    error_message = "Keepers read segment key objects in both key buckets and nothing else of the key home."
  }

  assert {
    condition = (
      local.keeper_deployment.log_group == aws_cloudwatch_log_group.keeper.name &&
      length(local.keeper_packages) == 0
    )
    error_message = "Keeper containers ship logs to the fleet's log group and baked AMIs can boot without package installs."
  }
}

run "no_metrics_leave_a_keeper_without_a_workspace" {
  command = apply

  assert {
    condition     = length(aws_iam_role_policy.keeper_metrics) == 0 && local.keeper_deployment.metrics == null
    error_message = "Without a workspace the keeper role writes no metrics and the host runs no agent."
  }
}

run "without_a_topic_the_alarms_only_stop_a_refresh" {
  command = apply

  assert {
    condition = alltrue([
      for alarm in concat(values(aws_cloudwatch_metric_alarm.not_serving), values(aws_cloudwatch_metric_alarm.retained)) :
      length(coalesce(alarm.alarm_actions, [])) == 0 && length(coalesce(alarm.ok_actions, [])) == 0
    ]) && length(aws_cloudwatch_metric_alarm.not_serving) == 3 && length(aws_cloudwatch_metric_alarm.retained) == 3
    error_message = "Without a receiver the alarms exist and tell nobody."
  }
}

run "a_retained_keeper_reaches_the_configured_topic" {
  command = apply

  variables {
    retained_alarm_topic_arn = "arn:aws:sns:eu-west-1:123456789012:cell-a-operators"
  }

  assert {
    condition = length(aws_cloudwatch_metric_alarm.retained) == 3 && alltrue([
      for zone, alarm in aws_cloudwatch_metric_alarm.retained :
      alarm.namespace == "AWS/AutoScaling" &&
      alarm.dimensions == tomap({ AutoScalingGroupName = aws_autoscaling_group.keeper[zone].name }) &&
      contains(aws_autoscaling_group.keeper[zone].enabled_metrics, alarm.metric_name) &&
      alarm.comparison_operator == "GreaterThanThreshold" && alarm.threshold == 0 &&
      alarm.treat_missing_data == "ignore" &&
      toset(alarm.alarm_actions) == toset([var.retained_alarm_topic_arn]) &&
      toset(alarm.ok_actions) == toset([var.retained_alarm_topic_arn])
    ])
    error_message = "Each zone's alarm reads a metric that its group publishes, fires on one retained instance and tells the topic."
  }

  assert {
    condition = length(aws_cloudwatch_metric_alarm.not_serving) == 3 && alltrue([
      for zone, alarm in aws_cloudwatch_metric_alarm.not_serving :
      alarm.namespace == "AWS/AutoScaling" &&
      alarm.dimensions == tomap({ AutoScalingGroupName = aws_autoscaling_group.keeper[zone].name }) &&
      contains(aws_autoscaling_group.keeper[zone].enabled_metrics, alarm.metric_name) &&
      alarm.statistic == "Minimum" && alarm.evaluation_periods * alarm.period < 3600 &&
      alarm.treat_missing_data == "ignore" &&
      toset(alarm.alarm_actions) == toset([var.retained_alarm_topic_arn])
    ])
    error_message = "Each zone's alarm fires on a new keeper that does not serve, within the hour that Auto Scaling goes on trying."
  }
}

run "metrics_go_to_the_configured_workspace_and_open_no_port" {
  command = apply

  variables {
    metrics = {
      workspace_arn         = "arn:aws:aps:eu-west-1:123456789012:workspace/ws-0a1b2c3d"
      image_repository_name = "prometheus"
      image_digest          = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
      agent_port            = 9090
    }
  }

  assert {
    condition = (
      local.keeper_deployment.metrics.port == var.metrics.agent_port &&
      local.keeper_deployment.metrics.remote_write_url == "https://aps-workspaces.eu-west-1.amazonaws.com/workspaces/ws-0a1b2c3d/api/v1/remote_write" &&
      one([for grant in jsondecode(aws_iam_role_policy.keeper_metrics[0].policy).Statement :
      grant.Resource if grant.Action == "aps:RemoteWrite"]) == var.metrics.workspace_arn
    )
    error_message = "The agent writes to the configured workspace, and the role may write to no other."
  }

  assert {
    condition = (
      local.keeper_deployment.metrics_listen == "[::1]:9448" &&
      alltrue([for rule in aws_vpc_security_group_ingress_rule.client : rule.from_port == 5448 && rule.to_port == 5448])
    )
    error_message = "The metrics endpoint stays on loopback and the keepers admit only the segment wire."
  }
}
