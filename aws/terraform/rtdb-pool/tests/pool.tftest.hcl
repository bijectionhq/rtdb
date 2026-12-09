mock_provider "aws" {}

variables {
  pool   = "app"
  class  = "tenant"
  image  = "123456789012.dkr.ecr.eu-north-1.amazonaws.com/rtdb@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  limits = { quota_bytes = 1073741824, max_record_bytes = 1048576 }
  cell = {
    name            = "rtdb-test"
    cell            = "cell-a"
    region          = "eu-north-1"
    vpc_id          = "vpc-11111111"
    cluster_arn     = "arn:aws:ecs:eu-north-1:123456789012:cluster/rtdb-test"
    cluster_name    = "rtdb-test"
    subnet_ids      = ["subnet-11111111", "subnet-22222222"]
    security_groups = { node = "sg-11111111", worker = "sg-22222222", follower = "sg-33333333" }
    execution_roles = {
      node     = "arn:aws:iam::123456789012:role/rtdb-test-node-execution"
      worker   = "arn:aws:iam::123456789012:role/rtdb-test-worker-execution"
      follower = "arn:aws:iam::123456789012:role/rtdb-test-follower-execution"
    }
    registers_arn  = "arn:aws:s3:::rtdb-test-reg-123456789012-eu-north-1"
    node_roles     = "arn:aws:iam::123456789012:role/rtdb.cell-a.*.node"
    domain         = "main"
    key_homes      = ["arn:aws:s3:::rtdb-test-keys-123456789012-eu-north-1/keys/main", "arn:aws:s3:::rtdb-test-keys-123456789012-eu-west-1/keys/main"]
    deployment     = "deployment:\n  cloud:\n    domain: main\n"
    trust          = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
    launcher       = "exec /usr/local/bin/rtdb run --config \"$PWD/config.yaml\""
    domain_storage = "domainStorage:\n  collectionInterval: PT10M\n  jobInterval: PT30S\n"
    grants = {
      node          = "[{\"Sid\":\"DataRead\",\"Effect\":\"Allow\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::data/*\"}]"
      worker        = "[{\"Sid\":\"DataRead\",\"Effect\":\"Allow\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::data/*\"}]"
      follower      = "[{\"Sid\":\"DataRead\",\"Effect\":\"Allow\",\"Action\":\"s3:GetObject\",\"Resource\":\"arn:aws:s3:::data/*\"}]"
      node_disposal = "[{\"Sid\":\"DisposalAndDestroy\",\"Effect\":\"Allow\",\"Action\":\"s3:DeleteObject\",\"Resource\":\"arn:aws:s3:::data/*\"}]"
    }
    client_hostname = "cell-a.example.com"
  }
}

run "a_pool_root_runs_its_node_and_worker_under_its_own_roles" {
  command = apply
  assert {
    condition = (
      aws_iam_role.unit["node"].name == "rtdb.cell-a.app.node" &&
      aws_iam_role.unit["worker"].name == "rtdb.cell-a.app.worker" &&
      aws_ecs_service.unit["node"].name == "app-node" &&
      aws_ecs_service.unit["node"].cluster == var.cell.cluster_arn &&
      output.pool.endpoint == "app.cell-a.example.com"
    )
    error_message = "A pool's services join the cell's cluster under the task roles the issuance function maps to the pool."
  }
  assert {
    condition = (
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "quotaBytes: 1073741824") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "domain: main") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "authn: !UserList") &&
      aws_ecs_task_definition.unit["node"].execution_role_arn == var.cell.execution_roles.node
    )
    error_message = "A node runs the cell's deployment with its pool's limits and admits capability chains only."
  }
}

run "a_pool_root_writes_only_its_own_pool" {
  command = apply
  assert {
    condition = alltrue([for statement in jsondecode(aws_iam_role_policy.registers["node"].policy).Statement :
      alltrue([for resource in flatten([statement.Resource]) :
        !strcontains(resource, "/rtdb/pool/") || startswith(resource, "${var.cell.registers_arn}/rtdb/pool/app/") ||
        !anytrue([for action in flatten([statement.Action]) : contains(["s3:PutObject", "s3:DeleteObject"], action)])
      ])
    ])
    error_message = "A node writes pool-scoped registers of its own pool only."
  }
  assert {
    condition = (
      strcontains(aws_iam_role_policy.node_pool.policy, "/keys/main/due-signing/v1/cell-a/app/*") &&
      strcontains(aws_iam_role_policy.node_pool.policy, "/retry/app/v3/*") &&
      strcontains(aws_iam_role_policy.node_pool.policy, "/keys/main/session-state/v1/cell-a/app/*") &&
      aws_iam_role_policy.storage["node"].policy == jsonencode({ Version = "2012-10-17", Statement = jsondecode(var.cell.grants.node) })
    )
    error_message = "A node reads its own pool's due signing keys, expires its own pool's retry receipts, and carries the cell's storage grants."
  }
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
      aws_ecs_task_definition.unit["follower"].execution_role_arn == var.cell.execution_roles.follower &&
      strcontains(aws_ecs_task_definition.unit["follower"].container_definitions, "follower:") &&
      !strcontains(aws_ecs_task_definition.unit["follower"].container_definitions, "role:") &&
      aws_iam_role_policy.storage["follower"].policy == jsonencode({ Version = "2012-10-17", Statement = jsondecode(var.cell.grants.follower) })
    )
    error_message = "A follower runs under rtdb.<cell>.<pool>.follower, which alone names its role, with the cell's follower grants; its configuration names no role."
  }
  assert {
    condition = alltrue([for statement in jsondecode(aws_iam_role_policy.registers["follower"].policy).Statement :
      statement.Sid == "FollowerPoolSelfWrite" ||
      !anytrue([for action in flatten([statement.Action]) : contains(["s3:PutObject", "s3:DeleteObject"], action)])
    ])
    error_message = "A follower writes no register but its own member record."
  }
  assert {
    condition = (
      strcontains(aws_iam_role_policy.follower_pool.policy, "/keys/main/session-state/v1/cell-a/app/*") &&
      !strcontains(aws_iam_role_policy.follower_pool.policy, "s3:PutObject")
    )
    error_message = "A follower opens its pool's staged session-state key and creates none."
  }
}

run "a_pools_followers_scale_on_their_bounded_read_load_between_their_classs_floor_and_ceiling" {
  command = apply
  assert {
    condition = (
      aws_appautoscaling_target.unit["follower"].min_capacity == jsondecode(file("pool-classes.json")).classes.tenant.followers.min &&
      aws_appautoscaling_target.unit["follower"].max_capacity == jsondecode(file("pool-classes.json")).classes.tenant.followers.max &&
      aws_ecs_service.unit["follower"].desired_count == jsondecode(file("pool-classes.json")).classes.tenant.followers.min &&
      aws_ecs_task_definition.unit["follower"].memory == tostring(jsondecode(file("pool-classes.json")).classes.tenant.followers.memory) &&
      aws_ecs_task_definition.unit["follower"].cpu == tostring(jsondecode(file("pool-classes.json")).classes.tenant.followers.cpu)
    )
    error_message = "A pool's follower service runs between its class's follower floor and ceiling, at its class's task size."
  }
  assert {
    condition = (
      aws_appautoscaling_policy.follower_reads.policy_type == "TargetTrackingScaling" &&
      aws_appautoscaling_policy.follower_reads.resource_id == aws_appautoscaling_target.unit["follower"].resource_id &&
      aws_appautoscaling_policy.follower_reads.target_tracking_scaling_policy_configuration[0].target_value == jsondecode(file("pool-classes.json")).classes.tenant.followers.target * 60 &&
      aws_appautoscaling_policy.follower_reads.target_tracking_scaling_policy_configuration[0].customized_metric_specification[0].namespace == "rtdb.metrics" &&
      aws_appautoscaling_policy.follower_reads.target_tracking_scaling_policy_configuration[0].customized_metric_specification[0].metric_name == "rtdb.follower.bounded_reads.count" &&
      aws_appautoscaling_policy.follower_reads.target_tracking_scaling_policy_configuration[0].customized_metric_specification[0].statistic == "Average" &&
      toset([for dimension in aws_appautoscaling_policy.follower_reads.target_tracking_scaling_policy_configuration[0].customized_metric_specification[0].dimensions : "${dimension.name}=${dimension.value}"]) == toset(["cell=cell-a", "pool=app"])
    )
    error_message = "A pool's followers track the average per follower of the bounded reads relayed to them, of their cell and pool, at the class's target."
  }
  assert {
    condition = (
      !contains(keys(aws_appautoscaling_policy.unit), "follower") &&
      contains(keys(aws_appautoscaling_policy.unit), "node") &&
      contains(keys(aws_appautoscaling_policy.unit), "worker")
    )
    error_message = "Only nodes and workers track CPU; followers track their read load."
  }
  assert {
    condition = (
      strcontains(aws_ecs_task_definition.unit["follower"].container_definitions, "!CloudWatch {namespace: rtdb.metrics}") &&
      strcontains(aws_iam_role_policy.follower_pool.policy, "cloudwatch:PutMetricData") &&
      jsondecode(aws_iam_role_policy.follower_pool.policy).Statement[2].Condition.StringEquals["cloudwatch:namespace"] == "rtdb.metrics"
    )
    error_message = "A follower publishes its read load to the one namespace its service tracks, and may publish to no other."
  }
  assert {
    condition     = jsondecode(aws_ecs_task_definition.unit["follower"].container_definitions)[0].stopTimeout >= 30
    error_message = "A scaled-in follower has its stop timeout to finish its relayed reads (FOLLOWER_DRAIN_WITHIN, 20 s) and stop."
  }
}

run "no_root_input_sets_a_follower_count" {
  command = plan
  assert {
    condition = (
      !can(regex("variable\\s+\"follower\"", file("variables.tf"))) &&
      !strcontains(file("main.tf"), "var.follower")
    )
    error_message = "RTDB alone sizes a pool's followers from their read load: no root input sets their count, floor or ceiling."
  }
}

run "a_pool_given_no_limits_or_sizing_takes_its_classs_published_defaults" {
  command = apply
  variables {
    class  = "cell"
    limits = {}
  }
  assert {
    condition = (
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "quotaBytes: ${jsondecode(file("pool-classes.json")).classes.cell.limits.quota_bytes}") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxRecordBytes: ${jsondecode(file("pool-classes.json")).classes.cell.limits.max_record_bytes}") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxHoldings: ${jsondecode(file("pool-classes.json")).classes.cell.limits.max_open_per_node}") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxNodes: ${jsondecode(file("pool-classes.json")).classes.cell.node.max}") &&
      aws_ecs_task_definition.unit["node"].memory == tostring(jsondecode(file("pool-classes.json")).classes.cell.node.memory) &&
      aws_appautoscaling_target.unit["worker"].min_capacity == jsondecode(file("pool-classes.json")).classes.cell.worker.min
    )
    error_message = "A pool given no limits or sizing runs its class's entry of pool-classes.json, the defaults the release manifest publishes."
  }
}

run "a_pool_overrides_its_classs_defaults_field_by_field" {
  command = apply
  variables {
    limits = { quota_bytes = 2147483648 }
    node   = { max = 20 }
  }
  assert {
    condition = (
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "quotaBytes: 2147483648") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxRecordBytes: ${jsondecode(file("pool-classes.json")).classes.tenant.limits.max_record_bytes}") &&
      strcontains(aws_ecs_task_definition.unit["node"].container_definitions, "maxNodes: 20") &&
      aws_appautoscaling_target.unit["node"].min_capacity == jsondecode(file("pool-classes.json")).classes.tenant.node.min
    )
    error_message = "A limit or size the pool root is given replaces only that field of its class's entry."
  }
}

run "a_pool_of_an_unpublished_class_is_refused" {
  command = plan
  variables {
    class = "records"
  }
  expect_failures = [var.class]
}

run "a_pool_sized_to_run_no_node_is_refused" {
  command = plan
  variables {
    node = { min = 0 }
  }
  expect_failures = [aws_ecs_service.unit]
}
