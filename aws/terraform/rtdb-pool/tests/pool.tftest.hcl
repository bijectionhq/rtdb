mock_provider "aws" {
  mock_resource "aws_appautoscaling_policy" {
    defaults = { arn = "arn:aws:autoscaling:eu-north-1:234567890123:scalingPolicy:11111111-1111-1111-1111-111111111111:resource/ecs/service/rtdb-test/app-follower:policyName/follower-demand" }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::234567890123:role/rtdb-test-unit" }
  }
  mock_resource "aws_iam_policy" {
    defaults = { arn = "arn:aws:iam::234567890123:policy/rtdb-test-node" }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_region" {
    defaults = { region = "eu-north-1" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws", dns_suffix = "amazonaws.com" }
  }
  mock_data "aws_availability_zones" {
    defaults = { names = ["eu-north-1a", "eu-north-1b"], zone_ids = ["eun1-az1", "eun1-az2"] }
  }
  mock_data "aws_subnet" {
    defaults = {
      owner_id                        = "234567890123"
      vpc_id                          = "vpc-22222222"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
      ipv6_cidr_block                 = "fd00:2:1::/64"
    }
  }
  mock_data "aws_security_group" {
    defaults = { vpc_id = "vpc-22222222" }
  }
  mock_data "aws_ec2_transit_gateway_vpc_attachment" {
    defaults = {
      vpc_id             = "vpc-22222222"
      vpc_owner_id       = "234567890123"
      transit_gateway_id = "tgw-11111111"
      ipv6_support       = "enable"
    }
  }
}

variables {
  pool   = "app"
  class  = "default"
  image  = "123456789012.dkr.ecr.eu-north-1.amazonaws.com/rtdb@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  limits = { quota_bytes = 1073741824, max_record_bytes = 1048576 }
  cell = {
    identity = {
      name         = "rtdb-test"
      cell         = "cell-a"
      region       = "eu-north-1"
      home_account = "123456789012"
    }
    network = {
      cell_account_pools_enabled = true
      home_zones                 = { eun1-az1 = "eu-north-1b", eun1-az2 = "eu-north-1a" }
      vpc_id                     = "vpc-11111111"
      subnet_ids                 = ["subnet-11111111", "subnet-22222222"]
      keeper_client_group        = "sg-44444444"
      security_groups            = { node = "sg-11111111", worker = "sg-22222222", follower = "sg-33333333" }
      member_transit             = { gateways = { home = { gateway_id = "tgw-aaaaaaa" }, next = { gateway_id = "tgw-11111111" } } }
      client_hostname            = "cell-a.example.com"
    }
    storage = {
      domain            = "main"
      registers_arn     = "arn:aws:s3:::rtdb-test-reg-123456789012-eu-north-1"
      key_buckets       = ["arn:aws:s3:::rtdb-test-keys-123456789012-eu-north-1", "arn:aws:s3:::rtdb-test-keys-123456789012-eu-west-1"]
      grants = {
        node          = "[{\"Sid\":\"DataRead\",\"Effect\":\"Allow\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::data/*\"}]"
        worker        = "[{\"Sid\":\"DataRead\",\"Effect\":\"Allow\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::data/*\"}]"
        follower      = "[{\"Sid\":\"DataRead\",\"Effect\":\"Allow\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::data/*\"}]"
        node_keys     = "[{\"Sid\":\"KeyObjectsRead\",\"Effect\":\"Allow\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::keys/*\"}]"
        node_log      = "[{\"Sid\":\"LogClient0\",\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\"],\"Resource\":[\"arn:aws:s3:::log-registers/head/main/*\"]}]"
        node_disposal = "[{\"Sid\":\"DisposalAndDestroy\",\"Effect\":\"Allow\",\"Action\":\"s3:DeleteObject\",\"Resource\":\"arn:aws:s3:::data/*\"}]"
      }
      domain_storage = "domainStorage:\n  collectionInterval: PT10M\n  jobInterval: PT30S\n"
    }
    process = {
      cluster_arn  = "arn:aws:ecs:eu-north-1:123456789012:cluster/rtdb-test"
      cluster_name = "rtdb-test"
      execution_roles = {
        node     = "arn:aws:iam::123456789012:role/rtdb-test-node-execution"
        worker   = "arn:aws:iam::123456789012:role/rtdb-test-worker-execution"
        follower = "arn:aws:iam::123456789012:role/rtdb-test-follower-execution"
      }
      launcher          = "exec /usr/local/bin/rtdb run --config \"$PWD/config.yaml\""
      deployment        = "deployment:\n  cloud:\n    domain: main\n    metrics: {namespace: rtdb.test.metrics}\n"
      trust             = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
      configured_access = "!UserList\n  users: {}\n  rules: []\n  grants: {alice: {orders: [read]}}"
    }
  }
}

run "a_member_pool_runs_locally_and_points_to_home_storage" {
  command = apply
  variables {
    pool                     = "m-234567890123-app"
    cell_account_cluster_arn = "arn:aws:ecs:eu-north-1:234567890123:cluster/rtdb-member"
    cell_account_network = {
      account                       = "234567890123"
      region                        = "eu-north-1"
      gateway                       = "next"
      vpc_id                        = "vpc-22222222"
      transit_gateway_attachment_id = "tgw-attach-22222222"
      private_subnet_ids            = { eun1-az1 = "subnet-33333333", eun1-az2 = "subnet-44444444" }
      security_groups               = { node = "sg-55555555", worker = "sg-66666666", follower = "sg-77777777" }
    }
  }
  override_data {
    target = data.aws_caller_identity.current
    values = { account_id = "234567890123" }
  }
  override_data {
    target = data.aws_subnet.member["eun1-az1"]
    values = {
      availability_zone_id            = "eun1-az1"
      owner_id                        = "234567890123"
      vpc_id                          = "vpc-22222222"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
      ipv6_cidr_block                 = "fd00:2:1::/64"
    }
  }
  override_data {
    target = data.aws_subnet.member["eun1-az2"]
    values = {
      availability_zone_id            = "eun1-az2"
      owner_id                        = "234567890123"
      vpc_id                          = "vpc-22222222"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
      ipv6_cidr_block                 = "fd00:2:1::/64"
    }
  }
  assert {
    condition = (
      output.pool.account == "234567890123" &&
      aws_ecs_service.unit["node"].cluster == var.cell_account_cluster_arn &&
      aws_ecs_task_definition.unit["node"].execution_role_arn == aws_iam_role.member_execution["node"].arn &&
      aws_iam_role.unit["node"].tags.rtdb_pool == var.pool
    )
    error_message = "The member owns the cluster, execution role and pool-scoped task role."
  }
  assert {
    condition = alltrue([for role, service in aws_ecs_service.unit :
      one(service.network_configuration).subnets == toset(values(var.cell_account_network.private_subnet_ids)) &&
      one(service.network_configuration).security_groups == toset([var.cell_account_network.security_groups[role]]) &&
      !one(service.network_configuration).assign_public_ip
    ])
    error_message = "Every member service uses its VPC's private subnets and its own role group."
  }
  assert {
    condition = (
      one([
        for item in jsondecode(aws_ecs_task_definition.unit["node"].container_definitions)[0].environment :
        jsondecode(item.value)["eu-north-1a"] if item.name == "RTDB_ZONES"
      ]) == "eu-north-1b" &&
      strcontains(aws_iam_policy.node["registers"].policy, var.cell.storage.registers_arn) &&
      aws_iam_policy.node["log"].policy == jsonencode({ Version = "2012-10-17", Statement = jsondecode(var.cell.storage.grants.node_log) }) &&
      strcontains(aws_iam_role_policy.storage["node"].policy, "arn:aws:s3:::data/*")
    )
    error_message = "Member tasks translate zone names to home and retain home register and storage authority."
  }
}

run "a_member_cluster_cannot_fall_back_to_the_home_network" {
  command = plan
  variables {
    pool                     = "m-234567890123-app"
    cell_account_cluster_arn = "arn:aws:ecs:eu-north-1:234567890123:cluster/rtdb-member"
  }
  override_data {
    target = data.aws_caller_identity.current
    values = { account_id = "234567890123" }
  }
  expect_failures = [var.cell_account_network]
}

run "a_pool_root_runs_its_node_and_worker_under_its_own_roles" {
  command = apply
  assert {
    condition = (
      aws_iam_role.unit["node"].name == "rtdb.cell-a.app.node" &&
      aws_iam_role.unit["worker"].name == "rtdb.cell-a.app.worker" &&
      aws_ecs_service.unit["node"].name == "app-node" &&
      aws_ecs_service.unit["node"].cluster == var.cell.process.cluster_arn &&
      one(aws_ecs_service.unit["node"].network_configuration).subnets == toset(var.cell.network.subnet_ids) &&
      one(aws_ecs_service.unit["node"].network_configuration).security_groups == toset([var.cell.network.security_groups.node, var.cell.network.keeper_client_group]) &&
      output.pool.endpoint == "app.cell-a.example.com"
    )
    error_message = "A pool's services join the cell's cluster under the task roles the issuance function maps to the pool."
  }
  assert {
    condition = (
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "quotaBytes: 1073741824") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "domain: main") &&
      local.environment.node.RTDB_AUTHN == "authn: ${indent(2, var.cell.process.configured_access)}" &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "grants: {alice: {orders: [read]}}") &&
      aws_ecs_task_definition.unit["node"].execution_role_arn == var.cell.process.execution_roles.node
    )
    error_message = "A node runs the cell's deployment with its pool's limits and enforces the cell's one configured access policy."
  }
}

run "a_pool_runs_no_recovery_coordinator_unless_designated" {
  command = apply
  variables {
    cell = merge(var.cell, { storage = merge(var.cell.storage, {
      recovery_pool = "other"
      grants = merge(var.cell.storage.grants, {
        recovery_node = "[{\"Sid\":\"AssumeSourceDeclaredLossReader\",\"Effect\":\"Allow\",\"Action\":[\"sts:AssumeRole\"],\"Resource\":\"arn:aws:iam::111122223333:role/rtdb-loss/cell-b\"}]"
      })
    }) })
  }
  assert {
    condition = (
      length(aws_iam_role_policy.recovery_node) == 0 &&
      aws_ecs_service.unit["node"].deployment_minimum_healthy_percent == 100
    )
    error_message = "Only the designated recovery pool's node holds the partner recovery grants or rolls one-for-one."
  }
}

run "the_designated_recovery_pool_runs_exactly_one_coordinating_node" {
  command = apply
  variables {
    cell = merge(var.cell, { storage = merge(var.cell.storage, { recovery_pool = "app" }) })
    node = { min = 3, max = 9 }
  }
  assert {
    condition = (
      aws_appautoscaling_target.unit["node"].min_capacity == 1 &&
      aws_appautoscaling_target.unit["node"].max_capacity == 1 &&
      aws_ecs_service.unit["node"].deployment_minimum_healthy_percent == 0 &&
      aws_ecs_service.unit["node"].deployment_maximum_percent == 100 &&
      aws_ecs_service.unit["worker"].deployment_minimum_healthy_percent == 100
    )
    error_message = "The designated recovery pool runs one node, which stops before its successor starts."
  }
  assert {
    condition     = length(aws_iam_role_policy.recovery_node) == 0
    error_message = "A Cell that is no partner grants its designated node nothing beyond every node's grants."
  }
}

run "a_partner_cells_designated_pool_alone_carries_the_source_grants" {
  command = apply
  variables {
    cell = merge(var.cell, { storage = merge(var.cell.storage, {
      recovery_pool = "app"
      grants = merge(var.cell.storage.grants, {
        recovery_node = "[{\"Sid\":\"AssumeSourceDeclaredLossReader\",\"Effect\":\"Allow\",\"Action\":[\"sts:AssumeRole\"],\"Resource\":\"arn:aws:iam::111122223333:role/rtdb-loss/cell-b\"}]"
      })
    }) })
  }
  assert {
    condition     = jsondecode(one(aws_iam_role_policy.recovery_node).policy).Statement[0].Sid == "AssumeSourceDeclaredLossReader"
    error_message = "Only the designated node's role holds a partner Cell's source grants."
  }
}

run "the_registers_about_a_log_are_in_rtdbs_own_bucket" {
  command = apply
  assert {
    condition = alltrue([
      for statement in concat(local.registers_policy.node, local.registers_policy.follower) :
      toset(statement.Resource) == toset(["${var.cell.storage.registers_arn}/registers/rtdb/keepers/main/*"])
      if strcontains(statement.Sid, "KeeperSidecars")
      ]) && toset([
      for statement in concat(local.registers_policy.node, local.registers_policy.follower) : statement.Sid if strcontains(statement.Sid, "KeeperSidecars")
    ]) == toset(["NodeKeeperSidecarsRead", "NodeKeeperSidecarsWrite", "FollowerKeeperSidecarsRead"])
    error_message = "RTDB's registers about its logs are in RTDB's bucket: a node reads and writes those of its domain and deletes none, and a follower only reads them."
  }
}

run "a_pool_root_writes_only_its_own_pool" {
  command = apply
  assert {
    condition = alltrue([for statement in jsondecode(aws_iam_policy.node["registers"].policy).Statement :
      alltrue([for resource in flatten([statement.Resource]) :
        !strcontains(resource, "/rtdb/pool/") || startswith(resource, "${var.cell.storage.registers_arn}/registers/rtdb/pool/app/") ||
        !anytrue([for action in flatten([statement.Action]) : contains(["s3:PutObject", "s3:DeleteObject"], action)])
      ])
    ])
    error_message = "A node writes pool-scoped registers of its own pool only."
  }
  assert {
    condition = (
      strcontains(aws_iam_role_policy.node_pool.policy, "/keys/main/due-signing/v1/cell-a/app/*") &&
      strcontains(aws_iam_role_policy.node_pool.policy, "/keys/main/session-state/v1/cell-a/app/*") &&
      aws_iam_role_policy.storage["node"].policy == jsonencode({ Version = "2012-10-17", Statement = jsondecode(var.cell.storage.grants.node) }) &&
      aws_iam_policy.node["keys"].policy == jsonencode({ Version = "2012-10-17", Statement = jsondecode(var.cell.storage.grants.node_keys) }) &&
      toset([for attached in aws_iam_role_policy_attachment.node : attached.role]) == toset([aws_iam_role.unit["node"].name]) &&
      aws_iam_policy.node["log"].policy == jsonencode({ Version = "2012-10-17", Statement = jsondecode(var.cell.storage.grants.node_log) }) &&
      length(aws_iam_role_policy_attachment.node) == 3
    )
    error_message = "A node reads its own pool's due signing keys and carries the cell's storage grants."
  }
}

run "a_role_whose_inline_policies_are_too_long_is_refused" {
  command = plan
  variables {
    cell = merge(var.cell, { storage = merge(var.cell.storage, { grants = merge(var.cell.storage.grants, {
      worker = jsonencode([{ Sid = "DataRead", Effect = "Allow", Action = "s3:GetObject", Resource = [for index in range(200) : "arn:aws:s3:::data/a-prefix-of-some-length/${index}/*"] }])
    }) }) })
  }
  expect_failures = [output.pool]
}

run "a_node_whose_key_policy_is_too_long_is_refused" {
  command = plan
  variables {
    cell = merge(var.cell, { storage = merge(var.cell.storage, { grants = merge(var.cell.storage.grants, {
      node_keys = jsonencode([{ Sid = "DataRead", Effect = "Allow", Action = "s3:GetObject", Resource = [for index in range(120) : "arn:aws:s3:::data/a-prefix-of-some-length/${index}/*"] }])
    }) }) })
  }
  expect_failures = [aws_iam_policy.node["keys"]]
}

run "a_pool_named_control_is_refused" {
  command = plan
  variables {
    pool = "control"
  }
  expect_failures = [var.pool]
}

run "a_pool_named_keepers_is_refused" {
  command = plan
  variables {
    pool = "keepers"
  }
  expect_failures = [var.pool]
}

run "a_pool_whose_role_name_overflows_is_refused" {
  command = plan
  variables {
    pool = "a-pool-name-long-enough-to-overflow-the-iam-role-name-limit"
  }
  expect_failures = [var.pool]
}

run "a_pool_runs_its_read_followers_under_the_follower_role_with_read_only_grants" {
  command = apply
  assert {
    condition = (
      aws_iam_role.unit["follower"].name == "rtdb.cell-a.app.follower" &&
      aws_ecs_task_definition.unit["follower"].execution_role_arn == var.cell.process.execution_roles.follower &&
      strcontains(aws_ecs_task_definition.unit["follower"].container_definitions, "follower:") &&
      !strcontains(aws_ecs_task_definition.unit["follower"].container_definitions, "role:") &&
      aws_iam_role_policy.storage["follower"].policy == jsonencode({ Version = "2012-10-17", Statement = jsondecode(var.cell.storage.grants.follower) })
    )
    error_message = "A follower runs under rtdb.<cell>.<pool>.follower, which alone names its role, with the cell's follower grants; its configuration names no role."
  }
  assert {
    condition = (
      toset([for statement in jsondecode(aws_iam_role_policy.registers["follower"].policy).Statement :
        statement.Sid if anytrue([for action in statement.Action : contains(["s3:PutObject", "s3:DeleteObject"], action)])
      ]) == toset(["FollowerPoolSelfWrite", "FollowerPoolSelfDelete"]) &&
      alltrue([for statement in jsondecode(aws_iam_role_policy.registers["follower"].policy).Statement :
        statement.Resource == ["${var.cell.storage.registers_arn}/registers/rtdb/pool/${var.pool}/self/*"] &&
        (statement.Sid != "FollowerPoolSelfDelete" || try(
          statement.Condition.Null["s3:if-match"] == "false" &&
          statement.Condition.StringNotEquals["s3:if-match"] == "*", false
        ))
        if contains(["FollowerPoolSelfWrite", "FollowerPoolSelfDelete"], statement.Sid)
      ])
    )
    error_message = "A follower can put membership records and conditionally delete them only in its own pool."
  }
  assert {
    condition = (
      strcontains(aws_iam_role_policy.follower_pool.policy, "/keys/main/session-state/v1/cell-a/app/*") &&
      !strcontains(aws_iam_role_policy.follower_pool.policy, "s3:PutObject")
    )
    error_message = "A follower opens its pool's staged session-state key and creates none."
  }
}

run "a_pools_followers_scale_from_zero_on_the_read_demand_its_nodes_publish" {
  command = apply
  assert {
    condition = (
      jsondecode(file("pool-classes.json")).classes.default.followers.min == 0 &&
      aws_appautoscaling_target.unit["follower"].min_capacity == 0 &&
      aws_appautoscaling_target.unit["follower"].max_capacity == jsondecode(file("pool-classes.json")).classes.default.followers.max &&
      aws_ecs_service.unit["follower"].desired_count == 0 &&
      aws_ecs_task_definition.unit["follower"].memory == tostring(jsondecode(file("pool-classes.json")).classes.default.followers.memory) &&
      aws_ecs_task_definition.unit["follower"].cpu == tostring(jsondecode(file("pool-classes.json")).classes.default.followers.cpu)
    )
    error_message = "A pool's follower service starts at zero and runs between zero and RTDB's ceiling, at RTDB's task size."
  }
  assert {
    condition = alltrue([for alarm in [aws_cloudwatch_metric_alarm.follower_demand, aws_cloudwatch_metric_alarm.follower_idle] : (
      alarm.namespace == "rtdb.test.metrics" &&
      alarm.metric_name == "rtdb.pool.bounded_reads.count" &&
      alarm.statistic == "Sum" &&
      alarm.period == 60 &&
      alarm.dimensions == tomap({ cell = "cell-a", pool = "app" })
    )])
    error_message = "Both follower alarms read the pool's demand, the per-minute Sum of the bounded reads its nodes route, of its cell and pool and no node."
  }
  assert {
    condition = (
      aws_cloudwatch_metric_alarm.follower_demand.comparison_operator == "GreaterThanThreshold" &&
      aws_cloudwatch_metric_alarm.follower_demand.threshold == 0 &&
      aws_cloudwatch_metric_alarm.follower_demand.evaluation_periods == 3 &&
      aws_cloudwatch_metric_alarm.follower_demand.datapoints_to_alarm == 3 &&
      aws_cloudwatch_metric_alarm.follower_demand.treat_missing_data == "notBreaching" &&
      aws_cloudwatch_metric_alarm.follower_demand.alarm_actions == toset([aws_appautoscaling_policy.follower_demand.arn]) &&
      aws_cloudwatch_metric_alarm.follower_idle.comparison_operator == "LessThanThreshold" &&
      aws_cloudwatch_metric_alarm.follower_idle.threshold == 1 &&
      aws_cloudwatch_metric_alarm.follower_idle.evaluation_periods == 15 &&
      aws_cloudwatch_metric_alarm.follower_idle.datapoints_to_alarm == 15 &&
      aws_cloudwatch_metric_alarm.follower_idle.treat_missing_data == "breaching" &&
      aws_cloudwatch_metric_alarm.follower_idle.alarm_actions == toset([aws_appautoscaling_policy.follower_idle.arn])
    )
    error_message = "Three minutes of demand start followers; fifteen minutes of none stop the last; no window alarms both."
  }
  assert {
    condition = alltrue([for policy in [aws_appautoscaling_policy.follower_demand, aws_appautoscaling_policy.follower_idle] : (
      policy.policy_type == "StepScaling" &&
      policy.resource_id == aws_appautoscaling_target.unit["follower"].resource_id &&
      policy.step_scaling_policy_configuration[0].adjustment_type == "ExactCapacity" &&
      policy.step_scaling_policy_configuration[0].cooldown == 300
    )])
    error_message = "Followers scale by exact capacities from the pool's demand, needing no running count, and set a lower count at most once in five minutes."
  }
  assert {
    condition = (
      length(aws_appautoscaling_policy.follower_demand.step_scaling_policy_configuration[0].step_adjustment) == jsondecode(file("pool-classes.json")).classes.default.followers.max &&
      alltrue([for step in aws_appautoscaling_policy.follower_demand.step_scaling_policy_configuration[0].step_adjustment : (
        tonumber(step.metric_interval_lower_bound) == (step.scaling_adjustment - 1) * jsondecode(file("pool-classes.json")).classes.default.followers.target * 60 &&
        (step.scaling_adjustment == jsondecode(file("pool-classes.json")).classes.default.followers.max ?
          step.metric_interval_upper_bound == null || step.metric_interval_upper_bound == "" :
        tonumber(step.metric_interval_upper_bound) == step.scaling_adjustment * jsondecode(file("pool-classes.json")).classes.default.followers.target * 60)
      )]) &&
      [for step in aws_appautoscaling_policy.follower_idle.step_scaling_policy_configuration[0].step_adjustment : step.scaling_adjustment] == [0] &&
      alltrue([for step in aws_appautoscaling_policy.follower_idle.step_scaling_policy_configuration[0].step_adjustment : tonumber(step.metric_interval_upper_bound) == 0])
    )
    error_message = "Demand sets one follower per target's band of bounded reads per minute, up to the ceiling; idleness sets none."
  }
  assert {
    condition = (
      !contains(keys(aws_appautoscaling_policy.unit), "follower") &&
      contains(keys(aws_appautoscaling_policy.unit), "node") &&
      contains(keys(aws_appautoscaling_policy.unit), "worker")
    )
    error_message = "Only nodes and workers track CPU; followers follow their pool's read demand."
  }
  assert {
    condition = alltrue([
      for task in aws_ecs_task_definition.unit :
      one([for entry in one(jsondecode(task.container_definitions)).environment :
        yamldecode(entry.value).deployment.cloud.metrics.namespace if entry.name == "RTDB_DEPLOYMENT"
      ]) == "rtdb.test.metrics"
      ]) && one([
      for statement in jsondecode(aws_iam_role_policy.node_pool.policy).Statement :
      statement.Condition.StringEquals["cloudwatch:namespace"] if statement.Action == "cloudwatch:PutMetricData"
    ]) == "rtdb.test.metrics"
    error_message = "The pool's tasks and the node's publisher use the namespace the demand alarms read."
  }
  assert {
    condition     = jsondecode(aws_ecs_task_definition.unit["follower"].container_definitions)[0].stopTimeout >= 30
    error_message = "A scaled-in follower has its stop timeout to finish its relayed reads (FOLLOWER_DRAIN_WITHIN, 20 s) and stop."
  }
}

run "a_metrics_agent_beside_each_process_can_neither_stop_nor_starve_it" {
  command = apply
  variables {
    cell = merge(var.cell, { process = merge(var.cell.process, { metrics = {
      region           = "eu-north-1"
      remote_write_url = "https://aps-workspaces.eu-north-1.amazonaws.com/workspaces/ws-1/api/v1/remote_write"
      workspace_arn    = "arn:aws:aps:eu-north-1:123456789012:workspace/ws-1"
    } }) })
  }
  assert {
    condition = alltrue([for role, task in aws_ecs_task_definition.unit : (
      jsondecode(task.container_definitions)[0].essential &&
      !contains(keys(jsondecode(task.container_definitions)[0]), "dependsOn") &&
      !jsondecode(task.container_definitions)[1].essential &&
      jsondecode(task.container_definitions)[1].image == jsondecode(task.container_definitions)[0].image &&
      jsondecode(task.container_definitions)[0].memory + jsondecode(task.container_definitions)[1].memory <= tonumber(task.memory) &&
      jsondecode(task.container_definitions)[0].cpu + jsondecode(task.container_definitions)[1].cpu <= tonumber(task.cpu)
    )])
    error_message = "The agent is not essential, no process waits for it, it needs no image of its own, and both containers fit their limits in the task."
  }
  assert {
    condition = alltrue([for role in ["node", "worker", "follower"] : (
      jsondecode(aws_ecs_task_definition.unit[role].container_definitions)[0].memory == jsondecode(file("pool-classes.json")).classes.default[role == "follower" ? "followers" : role].memory &&
      strcontains(aws_ecs_task_definition.unit[role].container_definitions, "http://[::1]:${jsondecode(file("pool-classes.json")).metrics_agent.port}/api/v1/otlp/v1/metrics") &&
      jsondecode(aws_iam_role_policy.metrics[role].policy).Statement[0].Resource == var.cell.process.metrics.workspace_arn
    )])
    error_message = "Each process keeps its own memory, exports to its own agent, and may write to the cell's workspace only."
  }
}

run "dedicated_hosts_mount_the_ring_for_each_data_role" {
  command = apply
  variables {
    nvme = { provider_name = "rtdb-test-nvme", host_memory = 8192, host_cpu = 4096, maximum_bytes = 107374182400 }
  }
  assert {
    condition = alltrue([for role, task in aws_ecs_task_definition.unit : (
      one(task.requires_compatibilities) == "EC2" &&
      one(aws_ecs_service.unit[role].capacity_provider_strategy).capacity_provider == "rtdb-test-nvme" &&
      length(task.ephemeral_storage) == 0 &&
      one(task.volume).host_path == "/run/rtdb-nvme" &&
      one(jsondecode(task.container_definitions)[0].mountPoints).containerPath == "/mnt/rtdb-nvme" &&
      one([for entry in jsondecode(task.container_definitions)[0].environment : entry.value if entry.name == "RTDB_NVME_CAP"]) == "107374182400"
    )])
    error_message = "Each data role needs its host's private mount and byte cap on EC2."
  }
}

run "a_pool_given_no_limits_or_sizing_takes_the_published_defaults" {
  command = apply
  variables {
    limits = {}
  }
  assert {
    condition = (
      alltrue([for task in aws_ecs_task_definition.unit :
        one(task.requires_compatibilities) == "FARGATE" && length(task.volume) == 0 &&
        !strcontains(task.container_definitions, "RTDB_NVME_CAP")
      ]) &&
      one(aws_ecs_task_definition.unit["node"].ephemeral_storage).size_in_gib == 26 &&
      alltrue([for role in ["worker", "follower"] : one(aws_ecs_task_definition.unit[role].ephemeral_storage).size_in_gib == 21]) &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxSizeBytes: 8589934592")
    )
    error_message = "Fargate ephemeral storage covers the configured cache and the task's remaining disk use."
  }

  assert {
    condition = (
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "poolClass: 'default'") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "quotaBytes: ${jsondecode(file("pool-classes.json")).classes.default.limits.quota_bytes}") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxRecordBytes: ${jsondecode(file("pool-classes.json")).classes.default.limits.max_record_bytes}") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxHoldings: ${jsondecode(file("pool-classes.json")).classes.default.limits.max_open_per_node}") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxNodes: ${jsondecode(file("pool-classes.json")).classes.default.node.max}") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "followerReadTarget: ${jsondecode(file("pool-classes.json")).classes.default.followers.target}") &&
      aws_ecs_task_definition.unit["node"].memory == tostring(jsondecode(file("pool-classes.json")).classes.default.node.memory) &&
      aws_appautoscaling_target.unit["worker"].min_capacity == jsondecode(file("pool-classes.json")).classes.default.worker.min
    )
    error_message = "A pool given no limits or sizing runs the default class of pool-classes.json, which the release manifest publishes."
  }
}

run "a_pool_overrides_the_defaults_field_by_field" {
  command = apply
  variables {
    limits = { quota_bytes = 2147483648 }
    node   = { max = 20 }
  }
  assert {
    condition = (
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "quotaBytes: 2147483648") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxRecordBytes: ${jsondecode(file("pool-classes.json")).classes.default.limits.max_record_bytes}") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxNodes: 20") &&
      aws_appautoscaling_target.unit["node"].min_capacity == jsondecode(file("pool-classes.json")).classes.default.node.min
    )
    error_message = "A limit or size that the pool states replaces only that field of its class."
  }
}

run "a_deployment_names_and_sizes_its_own_pool_classes" {
  command = apply
  variables {
    class  = "hot"
    limits = { quota_bytes = 2147483648 }
    node   = { max = 20 }
    pool_classes = {
      cold = {}
      hot = {
        limits = { quota_bytes = 4294967296, max_open_per_node = 768 }
        node   = { max = 16, memory = 8192 }
        worker = { min = 4 }
      }
    }
  }
  assert {
    condition = (
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "poolClass: 'hot'") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxHoldings: 768") &&
      aws_ecs_task_definition.unit["node"].memory == "8192" &&
      aws_appautoscaling_target.unit["worker"].min_capacity == 4
    )
    error_message = "A pool runs the limits and sizes that its class states."
  }
  assert {
    condition = (
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "quotaBytes: 2147483648") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxNodes: 20")
    )
    error_message = "What the pool states replaces the class's field."
  }
  assert {
    condition = (
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxRecordBytes: ${jsondecode(file("pool-classes.json")).classes.default.limits.max_record_bytes}") &&
      aws_appautoscaling_target.unit["node"].min_capacity == jsondecode(file("pool-classes.json")).classes.default.node.min &&
      aws_appautoscaling_target.unit["worker"].max_capacity == jsondecode(file("pool-classes.json")).classes.default.worker.max &&
      aws_appautoscaling_target.unit["follower"].max_capacity == jsondecode(file("pool-classes.json")).classes.default.followers.max
    )
    error_message = "A field that neither the pool nor its class states is RTDB's default, as is all follower sizing."
  }
}

run "a_pool_of_an_undeclared_class_is_refused" {
  command = plan
  variables {
    class = "hot"
  }
  expect_failures = [var.class]
}

run "a_malformed_pool_class_name_is_refused" {
  command = plan
  variables {
    pool_classes = { default = {}, "hot/cold" = {} }
  }
  expect_failures = [var.pool_classes]
}

run "a_pool_class_with_a_fractional_limit_is_refused" {
  command = plan
  variables {
    pool_classes = { default = { limits = { quota_bytes = 1.5 } } }
  }
  expect_failures = [var.pool_classes]
}

run "a_pool_class_sized_to_run_no_node_is_refused" {
  command = plan
  variables {
    pool_classes = { default = { node = { min = 0 } } }
  }
  expect_failures = [var.pool_classes]
}

run "a_pool_class_that_scales_below_where_it_starts_is_refused" {
  command = plan
  variables {
    pool_classes = { default = { node = { min = 13 } } }
  }
  expect_failures = [aws_ecs_service.unit]
}

run "a_pool_sized_to_run_no_node_is_refused" {
  command = plan
  variables {
    node = { min = 0 }
  }
  expect_failures = [aws_ecs_service.unit]
}

run "larger_node_cache_reserves_more_ephemeral_storage" {
  command = plan
  variables {
    node = { disk_cache_max_size_bytes = 17179869184 }
  }
  assert {
    condition = (
      one(aws_ecs_task_definition.unit["node"].ephemeral_storage).size_in_gib == 42 &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxSizeBytes: 17179869184")
    )
    error_message = "The task and the generated engine settings use the same node disk cache budget."
  }
}

run "a_class_sizes_the_node_cache_of_its_pools" {
  command = plan
  variables {
    pool_classes = { default = { node = { disk_cache_max_size_bytes = 17179869184 } } }
  }
  assert {
    condition     = local.cache_bytes.node == 17179869184 && one(aws_ecs_task_definition.unit["node"].ephemeral_storage).size_in_gib == 42
    error_message = "A pool that states no disk cache takes its class's."
  }
}

run "a_node_cache_that_fargate_has_no_disk_for_is_refused" {
  command = plan
  variables {
    node = { disk_cache_max_size_bytes = 103079215104 }
  }
  expect_failures = [aws_ecs_task_definition.unit]
}

run "a_node_configuration_secret_keeps_pool_disk_cache_and_cell_domain_storage" {
  command = apply
  variables {
    node = { disk_cache_max_size_bytes = 17179869184 }
    cell = merge(var.cell, { process = merge(var.cell.process, {
      node_configuration_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:node-engine-fixture"
    }) })
  }
  assert {
    condition = (
      { for entry in jsondecode(aws_ecs_task_definition.unit["node"].container_definitions)[0].secrets : entry.name => entry.valueFrom } ==
      { RTDB_ENGINE = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:node-engine-fixture" } &&
      !contains([for entry in jsondecode(aws_ecs_task_definition.unit["node"].container_definitions)[0].environment : entry.name], "RTDB_ENGINE") &&
      strcontains(one([for entry in jsondecode(aws_ecs_task_definition.unit["node"].container_definitions)[0].environment :
        entry.value if entry.name == "RTDB_DISK_CACHE"]), "maxSizeBytes: 17179869184") &&
      one([for entry in jsondecode(aws_ecs_task_definition.unit["node"].container_definitions)[0].environment :
        entry.value if entry.name == "RTDB_DOMAIN_STORAGE"]) == var.cell.storage.domain_storage &&
      one([for entry in jsondecode(aws_ecs_task_definition.unit["node"].container_definitions)[0].environment :
        entry.value if entry.name == "RTDB_AUTHN"]) == "authn: ${indent(2, var.cell.process.configured_access)}"
    )
    error_message = "A node configuration secret supplies RTDB_ENGINE without stripping RTDB_DISK_CACHE, RTDB_DOMAIN_STORAGE or RTDB_AUTHN."
  }
  assert {
    condition = alltrue([for role in ["worker", "follower"] : (
      length(jsondecode(aws_ecs_task_definition.unit[role].container_definitions)[0].secrets) == 0 &&
      !contains([for entry in jsondecode(aws_ecs_task_definition.unit[role].container_definitions)[0].environment : entry.name], "RTDB_ENGINE") &&
      one([for entry in jsondecode(aws_ecs_task_definition.unit[role].container_definitions)[0].environment :
        entry.value if entry.name == "RTDB_DOMAIN_STORAGE"]) == var.cell.storage.domain_storage
    )])
    error_message = "Workers and followers receive RTDB_DOMAIN_STORAGE consistently and carry no RTDB_ENGINE secret."
  }
}
