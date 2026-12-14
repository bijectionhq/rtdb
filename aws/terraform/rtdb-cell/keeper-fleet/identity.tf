locals {
  keeper_prefix = "hint/${var.cell}/"
  keeper_directory_prefixes = var.advance_directory == null ? [] : [
    for pool in var.advance_directory.pools : "dir/${var.cell}/${pool.domain}/${pool.name}/"
  ]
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
        Sid       = "CompleteKeeperDrain"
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

# Keepers read and conditionally write their zone trie and configured pool directories.
resource "aws_iam_role_policy" "keeper_registers" {
  name = "logkeeper-registers"
  role = aws_iam_role.keeper.name
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      {
        Sid      = "KeeperHints"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject"]
        Resource = "${local.registers_arn}/${local.keeper_prefix}*"
      },
      {
        Sid      = "KeeperBootstrapList"
        Effect   = "Allow"
        Action   = ["s3:ListBucket"]
        Resource = local.registers_arn
        Condition = {
          StringLike = {
            "s3:prefix" = [for prefix in concat([local.keeper_prefix], local.keeper_directory_prefixes) : "${prefix}*"]
          }
        }
      },
      ], var.advance_directory == null ? [] : [{
        Sid    = "KeeperAdvanceDirectory"
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject"]
        Resource = [for prefix in local.keeper_directory_prefixes :
          "${local.registers_arn}/${prefix}*"
        ]
    }])
  })
}
