terraform {
  required_version = ">= 1.9.0"
  required_providers {
    aws = {
      source                = "hashicorp/aws"
      version               = ">= 6.22, < 7.0"
      configuration_aliases = [aws.cell]
    }
  }
}

variable "service" {
  description = "The `private_link` of the cell's ingress_endpoint output."
  type = object({
    id   = string
    name = string
    host = string
    port = number
  })
  nullable = false
  validation {
    condition     = var.service.port == 5432 && endswith(var.service.name, ".${var.service.id}")
    error_message = "Use the Store PrivateLink service name with its matching service ID and TCP port 5432."
  }
}

variable "vpc_id" {
  description = "The Store client's VPC in the cell region."
  type        = string
  nullable    = false
}

variable "subnet_ids" {
  description = "IPv6-only endpoint subnets in the client VPC, one per selected service availability zone."
  type        = set(string)
  nullable    = false
  validation {
    condition     = length(var.subnet_ids) > 0
    error_message = "Select at least one endpoint subnet."
  }
}

variable "provisioning_role_arn" {
  description = "The exact IAM role that creates this endpoint. The cell admits it to the service for this endpoint. Null when the cell root names its endpoint principals."
  type        = string
  default     = null
  validation {
    condition     = var.provisioning_role_arn == null ? true : can(regex("^arn:[a-z-]+:iam::[0-9]{12}:role/([a-zA-Z0-9+=,.@_-]+/)*[a-zA-Z0-9+=,.@_-]{1,64}$", var.provisioning_role_arn))
    error_message = "Name the provisioning role by its exact IAM role ARN."
  }
}

variable "tags" {
  type    = map(string)
  default = {}
}

resource "aws_security_group" "store_client" {
  name        = "${var.service.id}-store-client"
  description = "Clients of the Store interface endpoint"
  vpc_id      = var.vpc_id
  tags        = var.tags
}

resource "aws_security_group" "endpoint" {
  name        = "${var.service.id}-store-endpoint"
  description = "Store PrivateLink interface endpoint"
  vpc_id      = var.vpc_id
  tags        = var.tags
}

resource "aws_vpc_security_group_egress_rule" "store_client" {
  security_group_id            = aws_security_group.store_client.id
  referenced_security_group_id = aws_security_group.endpoint.id
  ip_protocol                  = "tcp"
  from_port                    = var.service.port
  to_port                      = var.service.port
}

resource "aws_vpc_security_group_ingress_rule" "endpoint" {
  security_group_id            = aws_security_group.endpoint.id
  referenced_security_group_id = aws_security_group.store_client.id
  ip_protocol                  = "tcp"
  from_port                    = var.service.port
  to_port                      = var.service.port
}

resource "aws_vpc_endpoint_service_allowed_principal" "store" {
  provider                = aws.cell
  count                   = var.provisioning_role_arn == null ? 0 : 1
  vpc_endpoint_service_id = var.service.id
  principal_arn           = var.provisioning_role_arn
}

resource "aws_vpc_endpoint" "store" {
  vpc_id              = var.vpc_id
  service_name        = var.service.name
  vpc_endpoint_type   = "Interface"
  ip_address_type     = "ipv6"
  subnet_ids          = var.subnet_ids
  security_group_ids  = [aws_security_group.endpoint.id]
  private_dns_enabled = false
  dns_options {
    dns_record_ip_type = "ipv6"
  }
  tags       = var.tags
  depends_on = [aws_vpc_endpoint_service_allowed_principal.store]
}

# The cell accepts only this module's group-restricted endpoint.
resource "aws_vpc_endpoint_connection_accepter" "store" {
  provider                = aws.cell
  vpc_endpoint_service_id = var.service.id
  vpc_endpoint_id         = aws_vpc_endpoint.store.id
  depends_on              = [aws_vpc_security_group_ingress_rule.endpoint]
}

# A pending endpoint may have no DNS entries until the cell accepts it.
data "aws_vpc_endpoint" "accepted" {
  id         = aws_vpc_endpoint.store.id
  depends_on = [aws_vpc_endpoint_connection_accepter.store]
}

resource "aws_route53_zone" "store" {
  name = var.service.host
  vpc {
    vpc_id = var.vpc_id
  }
  tags = var.tags
}

resource "aws_route53_record" "store" {
  zone_id = aws_route53_zone.store.zone_id
  name    = "*.${var.service.host}"
  type    = "AAAA"
  alias {
    name                   = data.aws_vpc_endpoint.accepted.dns_entry[0].dns_name
    zone_id                = data.aws_vpc_endpoint.accepted.dns_entry[0].hosted_zone_id
    evaluate_target_health = false
  }
}

output "store_client_security_group_id" {
  description = "Attach to authorized Store clients in this VPC."
  value       = aws_security_group.store_client.id
  depends_on  = [aws_route53_record.store, aws_vpc_security_group_egress_rule.store_client]
}
