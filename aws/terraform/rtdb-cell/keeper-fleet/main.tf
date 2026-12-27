# One cluster's keepers (IDEAL §0): one Auto Scaling group per availability zone
# over at least three zones, keepers on EC2 NVMe instance store. There is no
# roster or reconciler: each keeper advertises itself under `hint/<cluster>/`
# in the cluster's registers bucket, and nodes choose a segment's members from
# those hints, one keeper per zone. Keepers store ciphertext only. They have no
# KMS access, and of the key home they only ask about segment key objects, to
# drop a segment once its key is retired.

data "aws_partition" "current" {}
data "aws_region" "current" {}
data "aws_caller_identity" "current" {}

data "aws_ec2_instance_type" "keeper" {
  instance_type = var.instance_type
}

data "aws_ami" "keeper" {

  filter {
    name   = "image-id"
    values = [var.ami_id]
  }
}

data "aws_subnet" "keeper" {
  for_each = toset(var.private_subnet_ids)
  id       = each.value
}

data "aws_ec2_managed_prefix_list" "trusted" {
  for_each = var.trusted_prefix_list_ids
  id       = each.key
}

locals {
  zones           = { for id, subnet in data.aws_subnet.keeper : subnet.availability_zone_id => id }
  port            = 5448
  metrics_port    = 9448
  drain_hook      = "logkeeper-drain"
  launch_hook     = "logkeeper-serves"
  keeper_packages = var.packages_prebaked ? [] : ["awscli2", "docker", "jq", "openssl", "xfsprogs"]
  partition       = data.aws_partition.current.partition
  region          = data.aws_region.current.region
  account         = data.aws_caller_identity.current.account_id
  registry        = "${local.account}.dkr.ecr.${local.region}.${data.aws_partition.current.dns_suffix}"
  repository      = "${local.registry}/${var.image_repository_name}"
  registry_arn    = "arn:${local.partition}:ecr:${local.region}:${local.account}:repository/${var.image_repository_name}"
  keeper_image    = "${local.repository}@${var.image_digest}"
  # The keepers' certificate group: the reserved group `keepers` is what makes
  # a certificate a keeper's (IDEAL L7). Keepers serve every owner group of
  # their cluster; no log lives in `keepers`.
  keeper_group = "keepers"
  # The input of keeper.sh's `render_metrics_config`.
  metrics = var.metrics == null ? null : {
    image  = "${local.registry}/${var.metrics.image_repository_name}@${var.metrics.image_digest}"
    region = split(":", var.metrics.workspace_arn)[3]
    port   = var.metrics.agent_port
    remote_write_url = format("https://aps-workspaces.%s.%s/workspaces/%s/api/v1/remote_write",
      split(":", var.metrics.workspace_arn)[3], data.aws_partition.current.dns_suffix, split("/", var.metrics.workspace_arn)[1])
  }
}

resource "aws_security_group" "keeper" {
  name        = "${var.name}-keepers"
  description = "Logkeeper mTLS"
  vpc_id      = var.vpc_id

  lifecycle {
    precondition {
      condition = alltrue([
        for subnet in data.aws_subnet.keeper : subnet.vpc_id == var.vpc_id && !subnet.map_public_ip_on_launch
      ])
      error_message = "Every keeper subnet must be private and in the supplied VPC."
    }
    precondition {
      condition     = length(distinct([for subnet in data.aws_subnet.keeper : subnet.availability_zone_id])) == length(var.private_subnet_ids)
      error_message = "Supply one subnet per availability zone."
    }
    precondition {
      # Member networking is IPv6 only (R128): each keeper takes an IPv6
      # address from its subnet and advertises only that. A subnet's IPv4
      # block is the member's local NAT/NAT64 block, which may overlap other
      # members' and is never advertised, so it is not checked.
      condition     = alltrue([for subnet in data.aws_subnet.keeper : subnet.ipv6_cidr_block != null && subnet.ipv6_cidr_block != ""])
      error_message = "Every keeper subnet must have an IPv6 CIDR block."
    }
  }
}

# Ingress on the segment wire (5448) is IPv6 only (R128); there is no IPv4
# ingress rule. Security-group references admit same-VPC nodes whatever the
# family; the keeper itself listens and admits IPv6 only.
resource "aws_vpc_security_group_ingress_rule" "client" {
  for_each                     = var.client_security_group_ids
  security_group_id            = aws_security_group.keeper.id
  referenced_security_group_id = each.value
  ip_protocol                  = "tcp"
  from_port                    = local.port
  to_port                      = local.port
}

# Trusted IPv6 managed prefix lists (gateway aggregates, Home), one rule each.
resource "aws_vpc_security_group_ingress_rule" "trusted_prefix_list" {
  for_each          = var.trusted_prefix_list_ids
  security_group_id = aws_security_group.keeper.id
  prefix_list_id    = each.key
  ip_protocol       = "tcp"
  from_port         = local.port
  to_port           = local.port

  lifecycle {
    precondition {
      condition     = data.aws_ec2_managed_prefix_list.trusted[each.key].address_family == "IPv6"
      error_message = "Every trusted prefix list must be an IPv6 prefix list (R128)."
    }
  }
}

# Peer IPv6 CIDRs, one rule each.
resource "aws_vpc_security_group_ingress_rule" "peer_ipv6" {
  for_each          = var.peer_ipv6_cidrs
  security_group_id = aws_security_group.keeper.id
  cidr_ipv6         = each.key
  ip_protocol       = "tcp"
  from_port         = local.port
  to_port           = local.port
}

# S3 (registers bucket hints), the RTDB issuer, ECR and SSM over HTTPS (or their VPC
# endpoints). AWS service endpoints only, never member traffic: this IPv4
# rule reaches IPv4-only AWS endpoints through the member's local NAT/NAT64
# IPv4 block (RECONCILED-63 item 5), and is outside R128's IPv6-only member
# networking. Member traffic (5448) is IPv6 only.
resource "aws_vpc_security_group_egress_rule" "https" {
  security_group_id = aws_security_group.keeper.id
  cidr_ipv4         = "0.0.0.0/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

# AWS service endpoints over IPv6 (dual-stack endpoints).
resource "aws_vpc_security_group_egress_rule" "https_ipv6" {
  security_group_id = aws_security_group.keeper.id
  cidr_ipv6         = "::/0"
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

locals {
  # Common to every keeper of this deployment, the input of keeper.sh's
  # `render_config` (deploy/tests/keeper-deployment.json is an example). The
  # keeper's UUID, zone and IPv6 address come from its own disk and instance
  # metadata.
  registers_arn = "arn:${local.partition}:s3:::${var.registers_bucket_name}"

  keeper_deployment = {
    retired_ca = [for i, old in var.retired_ca : {
      pem           = "/etc/logkeeper/retired-ca-${i + 1}.pem"
      retired_at_ms = old.retired_at_ms
    }]
    region   = local.region
    registry = local.registry
    image    = local.keeper_image
    issuer = {
      url    = var.issuer.url
      region = split(":", var.issuer.function_arn)[3]
      role   = aws_iam_role.keeper.name
    }
    port = local.port
    # IPv6 only (R128): one IPv6-only socket (IPV6_V6ONLY on); metrics on
    # IPv6 loopback.
    listen               = "[::]:${local.port}"
    metrics_listen       = "[::1]:${local.metrics_port}"
    cluster              = var.cluster
    group                = local.keeper_group
    registers_bucket     = var.registers_bucket_name
    scopes               = sort(tolist(var.key_buckets.scopes))
    pool_bindings_bucket = var.pool_bindings.bucket
    pool_register_prefix = var.pool_bindings.prefix
    pool_binding_suffix  = var.pool_bindings.suffix
    log_group            = aws_cloudwatch_log_group.keeper.name
    group_prefix         = "${var.name}-keepers-"
    drain_hook           = local.drain_hook
    launch_hook          = local.launch_hook
    leave_max_segments   = var.leave_max_segments
    quiet_ms             = var.timings.quiet_ms
    segment_expiry_secs  = var.timings.segment_expiry_secs
    hint_ttl_secs        = var.timings.hint_ttl_secs
    capacity             = var.timings.capacity
    key_buckets = {
      primary          = "s3://${var.key_buckets.primary}"
      secondary        = "s3://${var.key_buckets.secondary}"
      secondary_region = var.key_buckets.secondary_region
    }
    metrics = local.metrics
  }
}

resource "aws_cloudwatch_log_group" "keeper" {
  name              = "/ec2/${var.name}/logkeeper"
  retention_in_days = 30
}

resource "aws_launch_template" "keeper" {
  name_prefix             = "${var.name}-keeper-"
  image_id                = var.ami_id
  instance_type           = var.instance_type
  disable_api_stop        = true
  disable_api_termination = true
  # A stopped keeper never resumes: its successor is a new identity.
  instance_initiated_shutdown_behavior = "terminate"
  update_default_version               = true

  # IPv6 only (R128): the keeper's interface takes one IPv6 address from its
  # subnet; keeper.sh advertises only that address.
  network_interfaces {
    device_index       = 0
    security_groups    = [aws_security_group.keeper.id]
    ipv6_address_count = 1
  }

  iam_instance_profile {
    arn = aws_iam_instance_profile.keeper.arn
  }

  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
    instance_metadata_tags      = "enabled"
  }

  # Hibernation writes the memory of the host to its root volume.
  hibernation_options {
    configured = false
  }

  block_device_mappings {
    device_name = data.aws_ami.keeper.root_device_name
    ebs {
      encrypted = true
    }
  }

  # Cloud-init files contain deployment data and public trust material.
  user_data = base64gzip("#cloud-config\n${yamlencode({
    packages = local.keeper_packages
    write_files = concat([
      { path = "/etc/logkeeper/ca.pem", permissions = "0644", content = var.issuer.cell_ca_pem },
      { path = "/etc/logkeeper/issuer-https-ca.pem", permissions = "0644", content = var.issuer.https_ca_pem },
      { path = "/etc/logkeeper/deployment.json", permissions = "0600", content = jsonencode(local.keeper_deployment) },
      { path = "/usr/local/lib/logkeeper/issuer.sh", permissions = "0644", content = file("${path.module}/issuer.sh") },
      { path = "/usr/local/sbin/logkeeper-keeper", permissions = "0755", content = file("${path.module}/keeper.sh") },
      { path = "/etc/systemd/system/logkeeper.service", permissions = "0644", content = file("${path.module}/logkeeper.service") },
      # Renews the keeper's certificate while it runs (SPEC §7.3).
      { path = "/etc/systemd/system/logkeeper-renew.service", permissions = "0644", content = file("${path.module}/logkeeper-renew.service") },
      ], [for i, old in var.retired_ca :
      { path = local.keeper_deployment.retired_ca[i].pem, permissions = "0644", content = old.pem }
      ], local.metrics == null ? [] : [
      # Scrapes the keeper on loopback and sends to the metrics workspace.
      { path = "/etc/systemd/system/logkeeper-metrics.service", permissions = "0644", content = file("${path.module}/logkeeper-metrics.service") },
    ])
    runcmd = [
      ["systemctl", "daemon-reload"],
      concat(["systemctl", "enable", "--now", "logkeeper.service", "logkeeper-renew.service"],
      local.metrics == null ? [] : ["logkeeper-metrics.service"]),
    ]
  })}")

  tag_specifications {
    resource_type = "instance"
    # The host adds `LogkeeperId` (the keeper's UUID) and `LogkeeperRunning`
    # (the image it started).
    tags = {
      Name             = "${var.name}-keeper"
      LogkeeperKeepers = var.name
      LogkeeperCluster = var.cluster
    }
  }

  lifecycle {
    precondition {
      condition     = alltrue([for ca in var.retired_ca : !strcontains(var.issuer.cell_ca_pem, trimspace(ca.pem))])
      error_message = "A retired CA cannot also be a live trust anchor."
    }
    precondition {
      condition = (
        contains(["arm64", "x86_64"], data.aws_ami.keeper.architecture) &&
        contains(data.aws_ec2_instance_type.keeper.supported_architectures, data.aws_ami.keeper.architecture)
      )
      error_message = "The keeper AMI must use arm64 or x86_64 and match the instance type."
    }
    precondition {
      # Nitro exposes instance store as NVMe. instance_disks excludes EBS.
      condition = (
        data.aws_ec2_instance_type.keeper.hypervisor == "nitro" &&
        length(data.aws_ec2_instance_type.keeper.instance_disks) == 1 &&
        alltrue([for disk in data.aws_ec2_instance_type.keeper.instance_disks : disk.count == 1 && disk.type == "ssd"])
      )
      error_message = "Keepers require Nitro instances with a single local NVMe SSD."
    }
  }
}

# One group per zone, of a fixed size. A failed instance gets a replacement
# and is retained (`instance_lifecycle_policy`). Every keeper is protected from
# scale-in, so a smaller size terminates nothing until an operator chooses
# which keeper goes.
resource "aws_autoscaling_group" "keeper" {
  depends_on                       = [aws_iam_role_policy.keeper, aws_iam_role_policy.keeper_registers, aws_iam_role_policy.keeper_pool_bindings, aws_iam_role_policy.keeper_keys, aws_iam_role_policy.keeper_metrics]
  for_each                         = local.zones
  name                             = "${var.name}-keepers-${each.key}"
  vpc_zone_identifier              = [each.value]
  min_size                         = var.keepers_per_zone
  max_size                         = var.keepers_per_zone + 1
  desired_capacity                 = var.keepers_per_zone
  health_check_type                = "EC2"
  protect_from_scale_in            = true
  suspended_processes              = ["AZRebalance"]
  wait_for_capacity_timeout        = "0"
  default_instance_warmup          = 180
  capacity_rebalance               = false
  termination_policies             = ["Default"]
  max_instance_lifetime            = 0
  ignore_failed_scaling_activities = true
  enabled_metrics                  = ["GroupPendingInstances", "GroupTerminatingRetainedInstances"]

  # Publish a new default without replacing stateful keepers in every zone at once.
  # Operators start one zone's instance refresh at a time, with the command in
  # RTDB's rtdb-cell README, Keepers. It names this group and the alarm
  # `<name>-keepers-refresh`. An `instance_refresh` block here would start every
  # zone at once.
  launch_template {
    id      = aws_launch_template.keeper.id
    version = "$Default"
  }

  # A refresh starts the replacement first. It takes the old keeper out only
  # when the new instance is in service, so only when the new keeper serves.
  instance_maintenance_policy {
    min_healthy_percentage = 100
    max_healthy_percentage = 200
  }

  # Without this, a termination hook that times out still terminates.
  instance_lifecycle_policy {
    retention_triggers {
      terminate_hook_abandon = "retain"
    }
  }

  tag {
    key                 = "LogkeeperZone"
    value               = each.key
    propagate_at_launch = true
  }
}

# An instance that runs is not a keeper that serves. keeper.sh completes this
# action once its keeper serves, and the instance is not in service before that.
# The longest timeout there is: a keeper that serves already holds segments, so
# a host that cannot reach Auto Scaling for a while must not lose its instance.
# After it the group replaces the instance. The alarm below says so long before.
resource "aws_autoscaling_lifecycle_hook" "serves" {
  for_each               = aws_autoscaling_group.keeper
  name                   = local.launch_hook
  autoscaling_group_name = each.value.name
  lifecycle_transition   = "autoscaling:EC2_INSTANCE_LAUNCHING"
  heartbeat_timeout      = 7200
  default_result         = "ABANDON"
}

# keeper.sh completes this action only when `logkeeper leave` permits it. A
# refusal and a dead host both end in the timeout, and the group then retains
# the instance until an operator terminates it.
resource "aws_autoscaling_lifecycle_hook" "drain" {
  for_each               = aws_autoscaling_group.keeper
  name                   = local.drain_hook
  autoscaling_group_name = each.value.name
  lifecycle_transition   = "autoscaling:EC2_INSTANCE_TERMINATING"
  heartbeat_timeout      = 1800
  default_result         = "ABANDON"
}

# The group's count is a CloudWatch metric. The host's agent scrapes only the
# keeper, so no Prometheus rule can see it. Missing data keeps the last state:
# a silent metric does not mean that the instance is gone.
resource "aws_cloudwatch_metric_alarm" "retained" {
  for_each            = aws_autoscaling_group.keeper
  alarm_name          = "${each.value.name}-retained"
  alarm_description   = "A keeper in ${each.key} may not go yet, or its host is dead, and the group retains its instance. Refresh no other zone. RTDB's rtdb-cell README, Keepers, says what to check."
  namespace           = "AWS/AutoScaling"
  metric_name         = "GroupTerminatingRetainedInstances"
  dimensions          = { AutoScalingGroupName = each.value.name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "ignore"
  alarm_actions       = local.alarm_actions
  ok_actions          = local.alarm_actions
}

# A new keeper serves a few minutes after its launch. One that does not within
# 15 is waiting for something, such as the registers bucket, or its host is
# broken. A replacement of that replacement would do no better.
resource "aws_cloudwatch_metric_alarm" "not_serving" {
  for_each            = aws_autoscaling_group.keeper
  alarm_name          = "${each.value.name}-not-serving"
  alarm_description   = "A new keeper in ${each.key} has not served for 15 minutes after its launch. Its instance refresh stops, and no other keeper goes. Read the keeper's log. RTDB's rtdb-cell README, Keepers, says what to check."
  namespace           = "AWS/AutoScaling"
  metric_name         = "GroupPendingInstances"
  dimensions          = { AutoScalingGroupName = each.value.name }
  statistic           = "Minimum"
  period              = 60
  evaluation_periods  = 15
  comparison_operator = "GreaterThanThreshold"
  threshold           = 0
  treat_missing_data  = "ignore"
  alarm_actions       = local.alarm_actions
  ok_actions          = local.alarm_actions
}

# What stops an instance refresh of any zone. Auto Scaling fails a running one
# when this fires, and starts none while it does. It covers every zone, so no
# zone is refreshed while another one is not back.
resource "aws_cloudwatch_composite_alarm" "refresh" {
  alarm_name        = "${var.name}-keepers-refresh"
  alarm_description = "A keeper zone is not back: refresh none. The alarm of the zone says why."
  alarm_rule = join(" OR ", [
    for alarm in concat(values(aws_cloudwatch_metric_alarm.not_serving), values(aws_cloudwatch_metric_alarm.retained)) :
    "ALARM(\"${alarm.alarm_name}\")"
  ])
}

locals {
  # The operators' topic, if there is one. An instance refresh reads the alarms either way.
  alarm_actions = var.retained_alarm_topic_arn == null ? [] : [var.retained_alarm_topic_arn]
}
