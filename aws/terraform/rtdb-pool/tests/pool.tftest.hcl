mock_provider "aws" {}

variables {
  pool   = "app"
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
    security_groups = { node = "sg-11111111", worker = "sg-22222222" }
    execution_roles = {
      node   = "arn:aws:iam::123456789012:role/rtdb-test-node-execution"
      worker = "arn:aws:iam::123456789012:role/rtdb-test-worker-execution"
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
