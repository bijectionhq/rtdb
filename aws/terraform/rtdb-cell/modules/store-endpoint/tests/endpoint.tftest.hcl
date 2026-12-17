mock_provider "aws" {
  mock_data "aws_vpc_endpoint" {
    defaults = {
      dns_entry = [
        { dns_name = "regional.vpce.amazonaws.com", hosted_zone_id = "Z1111111111111" },
        { dns_name = "zonal.vpce.amazonaws.com", hosted_zone_id = "Z2222222222222" },
      ]
    }
  }
}

mock_provider "aws" {
  alias = "cell"
}

variables {
  service = {
    id   = "vpce-svc-0123456789abcdef0"
    name = "com.amazonaws.vpce.eu-north-1.vpce-svc-0123456789abcdef0"
    host = "cell-a.example.com"
    port = 5432
  }
  vpc_id     = "vpc-33333333"
  subnet_ids = ["subnet-11111111", "subnet-22222222"]
}

run "only_local_store_clients_can_reach_the_accepted_endpoint" {
  command = apply
  assert {
    condition = (
      aws_vpc_endpoint.store.service_name == var.service.name &&
      aws_vpc_endpoint.store.vpc_endpoint_type == "Interface" &&
      aws_vpc_endpoint.store.ip_address_type == "ipv6" &&
      one(aws_vpc_endpoint.store.dns_options).dns_record_ip_type == "ipv6" &&
      aws_vpc_endpoint.store.vpc_id == var.vpc_id && aws_vpc_endpoint.store.subnet_ids == var.subnet_ids &&
      aws_vpc_endpoint_connection_accepter.store.vpc_endpoint_service_id == var.service.id &&
      aws_vpc_endpoint_connection_accepter.store.vpc_endpoint_id == aws_vpc_endpoint.store.id
    )
    error_message = "The cell accepts exactly the requested IPv6 endpoint for this service."
  }
  assert {
    condition = (
      aws_security_group.endpoint.vpc_id == var.vpc_id && aws_security_group.store_client.vpc_id == var.vpc_id &&
      aws_vpc_endpoint.store.security_group_ids == toset([aws_security_group.endpoint.id]) &&
      output.store_client_security_group_id == aws_security_group.store_client.id &&
      aws_vpc_security_group_egress_rule.store_client.security_group_id == aws_security_group.store_client.id &&
      aws_vpc_security_group_egress_rule.store_client.referenced_security_group_id == aws_security_group.endpoint.id &&
      aws_vpc_security_group_ingress_rule.endpoint.security_group_id == aws_security_group.endpoint.id &&
      aws_vpc_security_group_ingress_rule.endpoint.referenced_security_group_id == aws_security_group.store_client.id &&
      alltrue([for rule in [aws_vpc_security_group_egress_rule.store_client, aws_vpc_security_group_ingress_rule.endpoint] :
        rule.from_port == 5432 && rule.to_port == 5432 && rule.ip_protocol == "tcp" &&
        rule.prefix_list_id == null && rule.cidr_ipv4 == null && rule.cidr_ipv6 == null
      ])
    )
    error_message = "Only the client VPC's store_client group reaches TCP 5432 on the endpoint."
  }
  assert {
    condition = (
      one(aws_route53_zone.store.vpc).vpc_id == var.vpc_id && aws_route53_zone.store.name == var.service.host &&
      aws_route53_record.store.zone_id == aws_route53_zone.store.zone_id &&
      aws_route53_record.store.name == "*.cell-a.example.com" && aws_route53_record.store.type == "AAAA" &&
      one(aws_route53_record.store.alias).name == "regional.vpce.amazonaws.com" &&
      one(aws_route53_record.store.alias).zone_id == "Z1111111111111"
    )
    error_message = "The client's pool names resolve locally to the regional interface endpoint."
  }
}

run "the_cell_admits_only_the_role_that_creates_the_endpoint" {
  command = apply
  variables {
    provisioning_role_arn = "arn:aws:iam::345678901234:role/network/store-endpoints"
  }
  assert {
    condition = (
      one(aws_vpc_endpoint_service_allowed_principal.store).vpc_endpoint_service_id == var.service.id &&
      one(aws_vpc_endpoint_service_allowed_principal.store).principal_arn == var.provisioning_role_arn
    )
    error_message = "The service admits the endpoint's exact provisioning role."
  }
}

run "a_client_cannot_admit_an_account_or_wildcard" {
  command = plan
  variables {
    provisioning_role_arn = "arn:aws:iam::345678901234:root"
  }
  expect_failures = [var.provisioning_role_arn]
}

run "a_client_cannot_choose_another_port" {
  command = plan
  variables {
    service = {
      id   = "vpce-svc-0123456789abcdef0"
      name = "com.amazonaws.vpce.eu-north-1.vpce-svc-0123456789abcdef0"
      host = "cell-a.example.com"
      port = 3001
    }
  }
  expect_failures = [var.service]
}
