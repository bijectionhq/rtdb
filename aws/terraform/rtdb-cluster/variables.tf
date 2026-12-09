variable "name" {
  description = "Cluster name, unique within this AWS account and region."
  type        = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,25}$", var.name))
    error_message = "Use 1–26 lowercase letters, digits or hyphens, starting with a letter."
  }
}

variable "image" {
  description = "Immutable Linux ARM64 RTDB runtime image reference."
  type        = string
  validation {
    condition     = can(regex("@sha256:[0-9a-f]{64}$", var.image))
    error_message = "Pin the RTDB image by its SHA-256 digest."
  }
}

variable "vpc_id" {
  type = string
}

variable "private_subnet_ids" {
  description = "Routed private subnets for the nodes and their internal Flight endpoint."
  type        = list(string)
  validation {
    condition     = length(distinct(var.private_subnet_ids)) >= 2
    error_message = "Supply private subnets in at least two availability zones."
  }
}

variable "client_security_group_ids" {
  description = "Default mode: map from stable client names to security group IDs allowed to connect to Flight. Multi mode takes none."
  type        = map(string)
  default     = {}
  nullable    = false
}

variable "mode" {
  description = "Default runs the Kafka driver. Multi provisions the domainStorage buckets and KMS keys; the control-plane files run the Multi services."
  type        = string
  default     = "default"
  validation {
    condition     = contains(["default", "multi"], var.mode)
    error_message = "RTDB mode must be default or multi."
  }
}

variable "node_count" {
  type    = number
  default = 1
  validation {
    condition     = var.node_count >= 1 && floor(var.node_count) == var.node_count
    error_message = "Supply a positive whole number of RTDB nodes."
  }
}

variable "bucket" {
  description = "Default mode: name of an existing, dedicated RTDB object bucket in this region. This module manages its default encryption configuration. Multi mode takes none: it creates its own buckets (storage.tf)."
  type        = string
  default     = null
}

variable "kms_key" {
  description = "Default mode: ARN of the KMS key for RTDB storage encryption. Multi mode takes none: it creates its own domain key (storage.tf)."
  type        = string
  default     = null
}

variable "tls" {
  description = "Default mode: internal Flight hostname, private DNS zone and matching ACM certificate. Multi mode takes none: clients reach a cell through its ingress (multi_network.tf)."
  type = object({
    hostname        = string
    zone_id         = string
    certificate_arn = string
  })
  default = null
}

variable "recovery_region" {
  description = <<-EOT
    Multi mode: the storage domain's recovery region, where the replica key bucket and the domain key's replica live.
    Configure the `aws.replica` provider for this region; the module refuses a provider in any other region, and a
    recovery region equal to the primary's. Default mode takes none.
  EOT
  type        = string
  default     = null
  validation {
    condition     = (var.mode == "multi") == (var.recovery_region != null)
    error_message = "Multi mode requires recovery_region, and default mode takes none."
  }
  validation {
    condition     = var.recovery_region == null || can(regex("^[a-z]{2}(-[a-z]+)+-[0-9]+$", var.recovery_region))
    error_message = "Name the recovery region as an AWS region code, such as eu-west-1."
  }
}

variable "root_password_secret" {
  description = "Default mode: ECS Secrets Manager selector for the RTDB root password. Use a bare secret ARN or pin a version. Multi mode takes none: no account authenticates on a cell's nodes, and clients carry capability chains from a pool's registered roots."
  type        = string
  default     = null
}

variable "kafka_bootstrap" {
  description = "Comma-separated bootstrap endpoints for default mode."
  type        = string
  default     = null
}

variable "kafka_topic" {
  description = "Default-mode source topic. Provision this topic and its -replica topic before starting the cluster."
  type        = string
  default     = null
}

variable "log_client_security_group_id" {
  description = "Existing security group attached to RTDB nodes and admitted by the Logkeeper module."
  type        = string
  default     = null
}

variable "tags" {
  type    = map(string)
  default = {}
}
