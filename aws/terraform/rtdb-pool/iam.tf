# The pool's task roles (OD-SP14, OD-SP10's split by privilege): `rtdb.<cell>.<pool>.node`, `.worker` and `.follower`. The role name is the identity input: the issuance function maps it to the
# certificate's `{cell, pool}` and, for `.follower` alone, the follower role (P6, Pass M), and the cell's
# registers bucket policy recognises every pool's node role by the pattern `rtdb.<cell>.*.node`.
#
# Each role carries the cell's storage grants for its process role (rtdb-cell grants.tf, passed in `cell.grants`),
# which name the storage domain and never a pool, and the statements scoped to this pool: its registers
# (`rtdb iam-policy pool`, rendered over this pool), its due signing keys and its retry receipts.
# A node also swaps heads within its storage domain under an ETag.

locals {
  # The inline policies of each role. IAM limits their sum, without white space, and `jsonencode` writes none.
  inline_policies = {
    node = concat(
      [aws_iam_role_policy.storage["node"].policy, aws_iam_role_policy.node_pool.policy, aws_iam_role_policy.node_disposal.policy],
      aws_iam_role_policy.recovery_node[*].policy,
      [for role, attached in aws_iam_role_policy.metrics : attached.policy if role == "node"],
    )
    worker = concat(
      [aws_iam_role_policy.storage["worker"].policy, aws_iam_role_policy.registers["worker"].policy, aws_iam_role_policy.worker_pool.policy],
      [for role, attached in aws_iam_role_policy.metrics : attached.policy if role == "worker"],
    )
    follower = concat(
      [aws_iam_role_policy.storage["follower"].policy, aws_iam_role_policy.registers["follower"].policy, aws_iam_role_policy.follower_pool.policy],
      [for role, attached in aws_iam_role_policy.metrics : attached.policy if role == "follower"],
    )
    node_execution = aws_iam_role_policy.member_node_secret[*].policy
  }
  inline_policy_bytes = { for role, policies in local.inline_policies : role => sum(concat([0], [for policy in policies : length(policy)])) }
  registers_policy = jsondecode(templatefile("${path.module}/registers-policy.json.tftpl", {
    registers  = var.cell.registers_arn
    cell       = local.cell
    domain     = var.cell.domain
    pool       = var.pool
  }))
  # The task role identifies a pool shared by its replicas. Member records are keyed by certificate identity.
  task_trust = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole", Condition = {
      StringEquals = { "aws:SourceAccount" = local.account }
      ArnLike      = { "aws:SourceArn" = "arn:${data.aws_partition.current.partition}:ecs:${var.cell.region}:${local.account}:*" }
    } }]
  })
}

resource "aws_iam_role" "unit" {
  for_each           = local.units
  name               = each.value.role_name
  assume_role_policy = local.task_trust
  tags               = merge(var.tags, { rtdb_pool = var.pool })
}

resource "aws_iam_role" "member_execution" {
  for_each           = local.member ? local.units : {}
  name               = "exec.${trimprefix(each.value.role_name, "rtdb.")}"
  assume_role_policy = local.task_trust
  tags               = var.tags
}

resource "aws_iam_role_policy_attachment" "member_execution" {
  for_each   = aws_iam_role.member_execution
  role       = each.value.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "member_node_secret" {
  count = local.member && local.node_configuration_secret != null ? 1 : 0
  name  = "rtdb-node-engine"
  role  = aws_iam_role.member_execution["node"].name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([{
      Effect   = "Allow"
      Action   = strcontains(local.node_secret_arn, ":secretsmanager:") ? "secretsmanager:GetSecretValue" : "ssm:GetParameters"
      Resource = local.node_secret_arn
    }], length(var.cell_account_secrets_kms_key_arns) == 0 ? [] : [{
      Effect   = "Allow"
      Action   = "kms:Decrypt"
      Resource = sort(tolist(var.cell_account_secrets_kms_key_arns))
    }])
  })
}

resource "aws_iam_role_policy" "storage" {
  for_each = local.units
  name     = "rtdb-${each.key}"
  role     = aws_iam_role.unit[each.key].id
  policy   = jsonencode({ Version = "2012-10-17", Statement = jsondecode(var.cell.grants[each.key]) })
}

# IAM accepts 10,240 characters of inline policy for one role, and a node's statements together are longer. Its key home
# and its registers are therefore managed policies, each with a limit of its own.
resource "aws_iam_policy" "node" {
  for_each = {
    keys      = jsondecode(var.cell.grants.node_keys)
    registers = local.registers_policy.node
  }
  name   = "${local.units.node.role_name}-${each.key}"
  policy = jsonencode({ Version = "2012-10-17", Statement = each.value })
  tags   = merge(var.tags, { rtdb_pool = var.pool })

  lifecycle {
    precondition {
      condition     = length(jsonencode({ Version = "2012-10-17", Statement = each.value })) <= 6144
      error_message = "The node's ${each.key} policy is longer than the 6144 characters that IAM accepts. Shorten the cell's name, cell or storage.domain, or the pool's name."
    }
  }
}

resource "aws_iam_role_policy_attachment" "node" {
  for_each   = aws_iam_policy.node
  role       = aws_iam_role.unit["node"].name
  policy_arn = each.value.arn
}

resource "aws_iam_role_policy" "registers" {
  for_each = { for role, unit in local.units : role => unit if role != "node" }
  name     = "rtdb-${each.key}-registers"
  role     = aws_iam_role.unit[each.key].id
  policy   = jsonencode({ Version = "2012-10-17", Statement = local.registers_policy[each.key] })
}

# The node's statements scoped to its own pool: its due signing keys in both key buckets, its pool's session-state
# key, which the first node of the pool stages (create-only) and every node opens, and its pool's retry receipts. It reads every pool's reserved fork receipts, `retry/*/v3/`, a prefix whatever the pool count.
# It publishes its metrics, its pool's read demand among them (R13b), to the one CloudWatch namespace the follower
# service's scaling alarms read.
resource "aws_iam_role_policy" "node_pool" {
  name = "rtdb-node-pool"
  role = aws_iam_role.unit["node"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReadPoolDueSigningKeys"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = [for home in var.cell.key_homes : "${home}/due-signing/v1/${local.cell}/${var.pool}/*"]
      },
      {
        Sid      = "ReadPoolSessionStateKey"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = [for home in var.cell.key_homes : "${home}/session-state/v1/${local.cell}/${var.pool}/*"]
      },
      {
        Sid       = "StagePoolSessionStateKey"
        Effect    = "Allow"
        Action    = "s3:PutObject"
        Resource  = [for home in var.cell.key_homes : "${home}/session-state/v1/${local.cell}/${var.pool}/*"]
        Condition = { StringEquals = { "s3:if-none-match" = "*" } }
      },
      {
        Sid      = "ReadReservedForkReceipts"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = ["${var.cell.registers_arn}/retry/*/v3/*"]
      },
      {
        Sid       = "ExpirePoolRetryReceipt"
        Effect    = "Allow"
        Action    = "s3:DeleteObject"
        Resource  = ["${var.cell.registers_arn}/retry/${var.pool}/v3/*"]
        Condition = { Null = { "s3:if-match" = "false" } }
      },
      {
        Sid       = "PublishReadDemand"
        Effect    = "Allow"
        Action    = "cloudwatch:PutMetricData"
        Resource  = "*"
        Condition = { StringEquals = { "cloudwatch:namespace" = local.metrics_namespace } }
      },
    ]
  })
}

# The read follower's statements scoped to its own pool: it reads its pool's due signing keys and the session-state
# key its pool's nodes staged, creates neither, and publishes metrics to the deployment's one CloudWatch namespace.
resource "aws_iam_role_policy" "follower_pool" {
  name   = "rtdb-follower-pool"
  role   = aws_iam_role.unit["follower"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "ReadPoolDueSigningKeys"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = [for home in var.cell.key_homes : "${home}/due-signing/v1/${local.cell}/${var.pool}/*"]
      },
      {
        Sid      = "ReadPoolSessionStateKey"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = [for home in var.cell.key_homes : "${home}/session-state/v1/${local.cell}/${var.pool}/*"]
      },
      {
        Sid       = "PublishFollowerMetrics"
        Effect    = "Allow"
        Action    = "cloudwatch:PutMetricData"
        Resource  = "*"
        Condition = { StringEquals = { "cloudwatch:namespace" = local.metrics_namespace } }
      },
    ]
  })
}

resource "aws_iam_role_policy" "worker_pool" {
  name   = "rtdb-worker-pool"
  role   = aws_iam_role.unit["worker"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "PublishWorkerMetrics"
        Effect    = "Allow"
        Action    = "cloudwatch:PutMetricData"
        Resource  = "*"
        Condition = { StringEquals = { "cloudwatch:namespace" = local.metrics_namespace } }
      },
    ]
  })
}

# The agent beside each process writes samples to the cell's workspace, and reads nothing in it. A member account's
# roles also need the workspace's own resource policy to admit them.
resource "aws_iam_role_policy" "metrics" {
  for_each = var.cell.metrics == null ? {} : local.units
  name     = "rtdb-metrics"
  role     = aws_iam_role.unit[each.key].id
  policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Sid = "SendMetrics", Effect = "Allow", Action = "aps:RemoteWrite", Resource = var.cell.metrics.workspace_arn }]
  })
}

resource "aws_iam_role_policy" "node_disposal" {
  name   = "rtdb-node-disposal"
  role   = aws_iam_role.unit["node"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = jsondecode(var.cell.grants.node_disposal) })
}

# In a partner Cell, the designated recovery node's reads of the source and its assume-role of the source's
# declared-loss reader (rtdb-cell recovery_node.tf). Only the designated pool's node role carries them, and only in the
# Cell's home account, whose node roles the source's resource policies and reader trust name. A Cell that is no
# partner grants nothing here: every node role already reaches the serving recovery bucket (rtdb-cell grants.tf).
resource "aws_iam_role_policy" "recovery_node" {
  count  = local.designated && length(jsondecode(var.cell.grants.recovery_node)) > 0 ? 1 : 0
  name   = "rtdb-recovery-node"
  role   = aws_iam_role.unit["node"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = jsondecode(var.cell.grants.recovery_node) })

  lifecycle {
    precondition {
      condition     = !local.member
      error_message = "Run a partner Cell's designated recovery pool in the Cell's home account."
    }
  }
}
