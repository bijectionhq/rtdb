# Only selected home pools use the cell's EC2 capacity provider.
variable "nvme_cache" {
  description = "Home pools to run on dedicated ARM64 instance-store hosts. Null keeps Fargate. maximum_bytes caps each host's 75% cache budget."
  type = object({
    pools         = set(string)
    instance_type = optional(string, "c7gd.xlarge")
    max_hosts     = number
    maximum_bytes = optional(number)
  })
  default = null

  validation {
    condition = var.nvme_cache == null ? true : (
      length(var.nvme_cache.pools) > 0 &&
      alltrue([for pool in var.nvme_cache.pools : contains(keys(var.pools), pool)]) &&
      var.nvme_cache.max_hosts >= 2 && floor(var.nvme_cache.max_hosts) == var.nvme_cache.max_hosts &&
      (var.nvme_cache.maximum_bytes == null ? true : (
        var.nvme_cache.maximum_bytes > 0 && var.nvme_cache.maximum_bytes <= 9223372036854775807 &&
        floor(var.nvme_cache.maximum_bytes) == var.nvme_cache.maximum_bytes
      ))
    )
    error_message = "Select existing home pools, at least two whole hosts and an optional positive whole byte cap within signed 64-bit arithmetic."
  }
}

data "aws_ec2_instance_type" "cache" {
  count         = var.nvme_cache == null ? 0 : 1
  instance_type = var.nvme_cache.instance_type
}

locals {
  cache_hosts = var.nvme_cache == null ? 0 : (data.aws_ec2_instance_type.cache[0].instance_storage_supported ? 1 : 0)
}

data "aws_ssm_parameter" "cache_ami" {
  count = local.cache_hosts
  name  = "/aws/service/ecs/optimized-ami/amazon-linux-2023/arm64/recommended/image_id"
}

resource "aws_iam_role" "cache_host" {
  count       = local.cache_hosts
  name_prefix = "${var.name}-ecs-"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Action    = "sts:AssumeRole"
      Principal = { Service = "ec2.amazonaws.com" }
    }]
  })
  tags = var.tags
}

resource "aws_iam_role_policy_attachment" "cache_host" {
  count      = local.cache_hosts
  role       = aws_iam_role.cache_host[0].name
  policy_arn = "arn:${local.partition}:iam::aws:policy/service-role/AmazonEC2ContainerServiceforEC2Role"
}

resource "aws_iam_instance_profile" "cache" {
  count = local.cache_hosts
  role  = aws_iam_role.cache_host[0].name
  tags  = var.tags
}

resource "aws_security_group" "cache_host" {
  count       = local.cache_hosts
  name_prefix = "${var.name}-ecs-"
  vpc_id      = var.serving_network.vpc_id
  egress {
    protocol         = "tcp"
    from_port        = 443
    to_port          = 443
    cidr_blocks      = ["0.0.0.0/0"]
    ipv6_cidr_blocks = ["::/0"]
  }
  tags = var.tags
}

resource "aws_launch_template" "cache" {
  count                  = local.cache_hosts
  name_prefix            = "${var.name}-ecs-"
  image_id               = data.aws_ssm_parameter.cache_ami[0].value
  instance_type          = var.nvme_cache.instance_type
  vpc_security_group_ids = [aws_security_group.cache_host[0].id]
  user_data              = base64encode(templatefile("${path.module}/nvme.sh.tftpl", { cluster = aws_ecs_cluster.cell.name }))
  iam_instance_profile {
    name = aws_iam_instance_profile.cache[0].name
  }
  hibernation_options {
    configured = false
  }
  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }
  # Image, ordinary disk cache and scratch only. The sealed ring never uses EBS.
  block_device_mappings {
    device_name = "/dev/xvda"
    ebs {
      volume_type           = "gp3"
      volume_size           = 128
      encrypted             = true
      delete_on_termination = true
    }
  }
  lifecycle {
    precondition {
      condition     = contains(data.aws_ec2_instance_type.cache[0].supported_architectures, "arm64")
      error_message = "Use an ARM64 instance store host for RTDB."
    }
  }
  tags = var.tags
}

resource "aws_autoscaling_group" "cache" {
  count                 = local.cache_hosts
  name_prefix           = "${var.name}-ecs-"
  vpc_zone_identifier   = var.serving_network.subnet_ids
  min_size              = 0
  max_size              = var.nvme_cache.max_hosts
  protect_from_scale_in = true
  launch_template {
    id      = aws_launch_template.cache[0].id
    version = aws_launch_template.cache[0].latest_version
  }
  tag {
    key                 = "AmazonECSManaged"
    value               = ""
    propagate_at_launch = true
  }
  depends_on = [aws_iam_role_policy_attachment.cache_host]
}

resource "aws_ecs_capacity_provider" "cache" {
  count = local.cache_hosts
  name  = "rtdb-${var.name}-nvme"
  auto_scaling_group_provider {
    auto_scaling_group_arn         = aws_autoscaling_group.cache[0].arn
    managed_termination_protection = "ENABLED"
    managed_draining               = "ENABLED"
    managed_scaling {
      status          = "ENABLED"
      target_capacity = 100
    }
  }
  tags = var.tags
}

resource "aws_ecs_cluster_capacity_providers" "cache" {
  count              = local.cache_hosts
  cluster_name       = aws_ecs_cluster.cell.name
  capacity_providers = [aws_ecs_capacity_provider.cache[0].name]
}
