locals {
  pool_register_prefix = "registers/rtdb/pool/"
  pool_binding_suffix  = "/pool-create/rtdb-cell/pool-domain/domain"
  keeper_directory_prefix = "dir/${var.cell}/${var.storage_domain}/"
  keeper_prefix        = "hint/${var.cell}/"
  source_instance = {
    ArnLike       = { "ec2:SourceInstanceARN" = "arn:${local.partition}:ec2:${local.region}:${local.account}:instance/*" }
    NumericEquals = { "ec2:RoleDelivery" = "2.0" }
  }
}

resource "aws_iam_role" "keeper" {
  name = "${var.name}-keeper"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
}

resource "aws_iam_instance_profile" "keeper" {
  name = aws_iam_role.keeper.name
  role = aws_iam_role.keeper.name
}

resource "aws_iam_role_policy" "keeper" {
  name = "logkeeper"
  role = aws_iam_role.keeper.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "InvokeKeeperIssuerUrl"
        Effect   = "Allow"
        Action   = "lambda:InvokeFunctionUrl"
        Resource = var.issuer.function_arn
        Condition = merge(local.source_instance, {
          StringEquals = { "lambda:FunctionUrlAuthType" = "AWS_IAM" }
        })
      },
      {
        Sid      = "InvokeKeeperIssuerViaUrl"
        Effect   = "Allow"
        Action   = "lambda:InvokeFunction"
        Resource = var.issuer.function_arn
        Condition = merge(local.source_instance, {
          Bool = { "lambda:InvokedViaFunctionUrl" = "true" }
        })
      },
      {
        # A keeper publishes its UUID and the image its host started on its
        # own instance, and nothing else.
        Effect   = "Allow"
        Action   = "ec2:CreateTags"
        Resource = "arn:${local.partition}:ec2:${local.region}:${local.account}:instance/*"
        Condition = {
          StringEquals                = { "aws:ResourceTag/LogkeeperPool" = var.name }
          "ForAllValues:StringEquals" = { "aws:TagKeys" = ["LogkeeperId", "LogkeeperRunning"] }
        }
      },
      {
        Effect = "Allow"
        Action = [
          # SSM sessions and Run Command for operator access.
          "ssm:UpdateInstanceInformation",
          "ssmmessages:CreateControlChannel", "ssmmessages:CreateDataChannel",
          "ssmmessages:OpenControlChannel", "ssmmessages:OpenDataChannel",
          "ec2messages:AcknowledgeMessage", "ec2messages:DeleteMessage", "ec2messages:FailMessage",
          "ec2messages:GetEndpoint", "ec2messages:GetMessages", "ec2messages:SendReply",
        ]
        Resource = "*"
      },
      {
        # That its keeper serves, and that it may go.
        Sid       = "CompleteKeeperLifecycle"
        Effect    = "Allow"
        Action    = "autoscaling:CompleteLifecycleAction"
        Resource  = "arn:${local.partition}:autoscaling:${local.region}:${local.account}:autoScalingGroup:*:autoScalingGroupName/${var.name}-keepers-*"
        Condition = local.source_instance
      },
      {
        Sid      = "ShipKeeperLogs"
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "${aws_cloudwatch_log_group.keeper.arn}:log-stream:*"
      },
      {
        Effect   = "Allow"
        Action   = "ecr:GetAuthorizationToken"
        Resource = "*"
      },
      {
        Effect = "Allow"
        Action = [
          "ecr:BatchCheckLayerAvailability", "ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer",
        ]
        Resource = local.registry_arn
      },
    ]
  })
}

# Keepers discover pool bindings and maintain owner-feed directories in the cell storage domain.
resource "aws_iam_role_policy" "keeper_registers" {
  name = "logkeeper-registers"
  role = aws_iam_role.keeper.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid      = "KeeperHints"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject"]
        Resource = "${local.registers_arn}/${local.keeper_prefix}*"
      },
      # Every write of a keeper creates a name or replaces the version it read (`logkeeper_proto::Condition`).
      {
        Sid       = "KeeperWritesAreConditional"
        Effect    = "Deny"
        Action    = "s3:PutObject"
        Resource  = "${local.registers_arn}/*"
        Condition = { Null = { "s3:if-none-match" = "true", "s3:if-match" = "true" } }
      },
      {
        Sid      = "KeeperAdvanceDirectory"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject"]
        Resource = "${local.registers_arn}/${local.keeper_directory_prefix}*"
      },
      {
        Sid      = "FindKeeperPoolBindings"
        Effect   = "Allow"
        Action   = "s3:ListBucket"
        Resource = local.registers_arn
        Condition = {
          StringEquals = { "s3:delimiter" = "/" }
          StringLike   = { "s3:prefix" = [local.pool_register_prefix, "${local.pool_register_prefix}*${local.pool_binding_suffix}"] }
        }
      },
      {
        Sid      = "ReadKeeperPoolBindings"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = "${local.registers_arn}/${local.pool_register_prefix}*${local.pool_binding_suffix}"
      },
    ]
  })
}

# Before it drops a segment, a keeper asks each key bucket by `HeadObject` whether
# the segment's key is retired (`keys/<domain>/db/<db>/seg/<segment>`). HEAD needs
# `s3:GetObject`, which it gets on those objects only: no put, no list and no other
# object of the key home. It gets no KMS permission, so it cannot fetch even a
# wrapped key. Without `s3:ListBucket` an absent key answers `403`, which like any
# unread copy keeps the records.
resource "aws_iam_role_policy" "keeper_keys" {
  name = "logkeeper-keys"
  role = aws_iam_role.keeper.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid    = "KeeperSegmentKeys"
      Effect = "Allow"
      Action = "s3:GetObject"
      Resource = [for bucket in [var.key_buckets.primary, var.key_buckets.secondary] :
        "arn:${local.partition}:s3:::${bucket}/keys/${var.storage_domain}/db/*/seg/*"
      ]
    }]
  })
}

# The host's metrics agent writes samples to the one configured workspace and pulls its own image.
resource "aws_iam_role_policy" "keeper_metrics" {
  count = var.metrics == null ? 0 : 1
  name  = "logkeeper-metrics"
  role  = aws_iam_role.keeper.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "SendKeeperMetrics"
        Effect    = "Allow"
        Action    = "aps:RemoteWrite"
        Resource  = var.metrics.workspace_arn
        Condition = local.source_instance
      },
      {
        Sid      = "PullMetricsAgent"
        Effect   = "Allow"
        Action   = ["ecr:BatchCheckLayerAvailability", "ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"]
        Resource = "arn:${local.partition}:ecr:${local.region}:${local.account}:repository/${var.metrics.image_repository_name}"
      },
    ]
  })
}
