mock_provider "aws" {
  mock_resource "aws_acmpca_certificate_authority" {
    defaults = { arn = "arn:aws:acm-pca:eu-north-1:123456789012:certificate-authority/11111111-1111-1111-1111-111111111111" }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/rtdb-test" }
  }
  mock_resource "aws_lambda_function" {
    defaults = { arn = "arn:aws:lambda:eu-north-1:123456789012:function:rtdb-test-issuer" }
  }
  mock_data "aws_region" {
    defaults = { region = "eu-north-1" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws", dns_suffix = "amazonaws.com" }
  }
  # Mock ARNs are random strings; resources that validate an ARN argument need well-formed ones.
  mock_resource "aws_lb" {
    defaults = {
      arn      = "arn:aws:elasticloadbalancing:eu-north-1:123456789012:loadbalancer/net/rtdb-test/1111111111111111"
      zone_id  = "Z1111111111111"
      dns_name = "rtdb-test.elb.eu-north-1.amazonaws.com"
    }
  }
  mock_resource "aws_lb_target_group" {
    defaults = { arn = "arn:aws:elasticloadbalancing:eu-north-1:123456789012:targetgroup/rtdb-test/1111111111111111" }
  }
  mock_resource "aws_kms_key" {
    defaults = { arn = "arn:aws:kms:eu-north-1:123456789012:key/mrk-11111111111111111111111111111111" }
  }
  mock_resource "aws_s3_bucket" {
    defaults = { arn = "arn:aws:s3:::rtdb-test-reg-123456789012-eu-north-1" }
  }
  mock_resource "aws_dynamodb_table" {
    defaults = { arn = "arn:aws:dynamodb:eu-north-1:123456789012:table/rtdb-test-recovery-witness" }
  }
  # A mock policy document's `json` is a random string, which a bucket policy refuses.
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_availability_zones" {
    defaults = { names = ["eu-north-1a", "eu-north-1b"], zone_ids = ["eun1-az1", "eun1-az2"] }
  }
  mock_data "aws_subnet" {
    defaults = {
      vpc_id                          = "vpc-11111111"
      owner_id                        = "123456789012"
      cidr_block                      = "10.64.1.0/24"
      ipv6_cidr_block                 = "fd00:1:1::/64"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  mock_data "aws_ec2_managed_prefix_list" {
    defaults = { owner_id = "123456789012" }
  }
  mock_data "aws_ec2_transit_gateway_peering_attachment" {
    defaults = {
      transit_gateway_id      = "tgw-11111111"
      peer_transit_gateway_id = "tgw-22222222"
      peer_account_id         = "123456789012"
      peer_region             = "eu-north-1"
    }
  }
  mock_data "aws_ec2_transit_gateway" {
    defaults = {
      arn                                = "arn:aws:ec2:eu-north-1:123456789012:transit-gateway/tgw-11111111"
      owner_id                           = "123456789012"
      security_group_referencing_support = "enable"
      auto_accept_shared_attachments     = "disable"
      default_route_table_association    = "disable"
      default_route_table_propagation    = "disable"
    }
  }
  mock_data "aws_ec2_transit_gateway_vpc_attachment" {
    defaults = {
      transit_gateway_id = "tgw-11111111"
      vpc_id             = "vpc-11111111"
      vpc_owner_id       = "123456789012"
      ipv6_support       = "enable"
    }
  }
  mock_resource "aws_ram_resource_share" {
    defaults = { arn = "arn:aws:ram:eu-north-1:123456789012:resource-share/11111111-1111-1111-1111-111111111111" }
  }
  mock_resource "aws_security_group" {
    defaults = { arn = "arn:aws:ec2:eu-north-1:123456789012:security-group/sg-11111111" }
  }
  mock_data "aws_kms_public_key" {
    defaults = {
      key_usage                = "SIGN_VERIFY"
      customer_master_key_spec = "ECC_NIST_EDWARDS25519"
      public_key               = "MCowBQYDK2VwAyEA11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo="
    }
  }
}

mock_provider "aws" {
  alias = "replica"
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_region" {
    defaults = { region = "eu-west-1" }
  }
}

# The first member account. The other three slots hold no account in this suite.
mock_provider "aws" {
  alias = "member_1"
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::234567890123:role/rtdb-test" }
  }
  mock_resource "aws_iam_policy" {
    defaults = { arn = "arn:aws:iam::234567890123:policy/rtdb-test" }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "234567890123" }
  }
  mock_data "aws_region" {
    defaults = { region = "eu-north-1" }
  }
  mock_data "aws_partition" {
    defaults = { partition = "aws", dns_suffix = "amazonaws.com" }
  }
  mock_data "aws_availability_zones" {
    defaults = { names = ["eu-north-1a", "eu-north-1b"], zone_ids = ["eun1-az2", "eun1-az1"] }
  }
  mock_data "aws_vpc" {
    defaults = { owner_id = "234567890123" }
  }
  mock_data "aws_ec2_transit_gateway_vpc_attachment" {
    defaults = {
      transit_gateway_id = "tgw-11111111"
      vpc_id             = "vpc-33333333"
      vpc_owner_id       = "234567890123"
      ipv6_support       = "enable"
    }
  }
}

mock_provider "aws" {
  alias = "member_2"
}

mock_provider "aws" {
  alias = "member_3"
}

mock_provider "aws" {
  alias = "member_4"
}

# Match the bucket names in the grants and the mock ARNs.
override_resource {
  target = aws_s3_bucket.log_registers
  values = { arn = "arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1" }
}

override_resource {
  target = aws_s3_bucket.primary_keys
  values = { arn = "arn:aws:s3:::rtdb-test-keys-123456789012-eu-north-1" }
}

override_resource {
  target = aws_s3_bucket.replica_keys
  values = { arn = "arn:aws:s3:::rtdb-test-keys-123456789012-eu-west-1" }
}

override_resource {
  target = aws_s3_bucket.primary_log_keys
  values = { arn = "arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-north-1" }
}

override_resource {
  target = aws_s3_bucket.replica_log_keys
  values = { arn = "arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-west-1" }
}

override_resource {
  target = aws_s3_bucket.recovery_history
  values = { arn = "arn:aws:s3:::rtdb-test-history-123456789012-eu-west-1" }
}

override_data {
  target = data.aws_ec2_managed_prefix_list.trusted["ipv6"]
  values = {
    id             = "pl-22222222"
    arn            = "arn:aws:ec2:eu-north-1:123456789012:prefix-list/pl-22222222"
    address_family = "IPv6"
    max_entries    = 2
    owner_id       = "123456789012"
    entries        = [{ cidr = "fd00:1::/40", description = "home aggregate" }]
  }
}

run "package_issuer_fixture" {
  command = apply
  module {
    source = "./tests/fixtures"
  }
}

run "member_accounts_share_one_domain_but_cannot_administer_its_keys" {
  command = apply
  variables {
    recovery_node = {
      pool                   = "recovery", class = "standard", width_seconds = 3600, window_seconds = 14400,
      shipper_period_seconds = 600, bucket_period_seconds = 300, history_root = "recovery",
      pool_signers           = { app = { present = "MCowBQYDK2VwAyEA11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo=" } }
    }
    serving_network = {
      vpc_id               = "vpc-22222222"
      subnet_ids           = ["subnet-33333333", "subnet-44444444"]
      nlb_subnet_ids       = ["subnet-55555555", "subnet-66666666"]
      member_attachment_id = "tgw-attach-22222222"
    }
    cell_accounts = {
      organization_path                  = "o-abcdefghij/r-abcd/ou-abcd-efghijkl/"
      organization_management_account_id = "456789012345"
    }
    member_transit = {
      home_gateway       = "home"
      home_attachment_id = "tgw-attach-11111111"
      gateways = {
        home = {
          gateway_id     = "tgw-11111111"
          route_table_id = "tgw-rtb-11111111"
          peer_cidrs     = ["fd00:1::/40"]
        }
      }
      peerings = {}
    }
  }
  override_data {
    target = data.aws_ec2_transit_gateway_vpc_attachment.serving[0]
    values = {
      vpc_id             = "vpc-22222222"
      vpc_owner_id       = "234567890123"
      transit_gateway_id = "tgw-11111111"
      ipv6_support       = "enable"
    }
  }
  override_data {
    target = data.aws_subnet.serving
    values = {
      vpc_id                          = "vpc-22222222"
      owner_id                        = "234567890123"
      cidr_block                      = "10.64.1.0/24"
      ipv6_cidr_block                 = "fd00:1:1::/64"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  assert {
    condition = {
      for statement in jsondecode(aws_s3_bucket_policy.recovery_serving[0].policy).Statement :
      statement.Sid => flatten([statement.Action]) if statement.Effect == "Allow"
      } == {
      MemberNodeServingRecoveryList       = ["s3:ListBucket"]
      MemberNodeServingRecoveryRead       = ["s3:GetObject"]
      MemberNodeServingRecoveryCreateOnly = ["s3:PutObject"]
    }
    error_message = "The nodes of member accounts seal into the serving recovery bucket, which must allow another account itself."
  }
  assert {
    condition = (
      local.pool_contract.network.cell_account_pools_enabled &&
      one(aws_lambda_permission.member_url).principal == "*" &&
      one(aws_lambda_permission.member_url).principal_org_id == "o-abcdefghij" &&
      one(aws_lambda_permission.member_url).function_url_auth_type == "AWS_IAM" &&
      one(aws_lambda_permission.member_invoke).principal_org_id == "o-abcdefghij" &&
      one(aws_lambda_permission.member_invoke).invoked_via_function_url &&
      one(aws_ram_principal_association.member_ou).principal == "arn:aws:organizations::456789012345:ou/o-abcdefghij/ou-abcd-efghijkl" &&
      yamldecode(local.control_settings).process.control.homeAccount == local.account &&
      yamldecode(local.control_settings).process.control.legalErasureBound == var.storage.legal_erasure_bound &&
      aws_ram_resource_association.member_transit["home"].resource_arn == "arn:aws:ec2:eu-north-1:123456789012:transit-gateway/tgw-11111111" &&
      !one(aws_ram_resource_share.members).allow_external_principals &&
      local.pool_contract.network.trusted_prefix_lists == var.trusted_prefix_lists &&
      toset(keys(aws_ram_resource_association.trusted_prefix_list)) == toset(["ipv6"])
    )
    error_message = "The dedicated member OU may attach to the cell gateway and the organization can reach the signed URL."
  }
  assert {
    condition = alltrue([
      for statement in jsondecode(aws_kms_key.domain.policy).Statement :
      try(statement.Condition["ForAnyValue:StringEquals"]["aws:PrincipalOrgPaths"] == var.cell_accounts.organization_path &&
      !contains(flatten([statement.Action]), "kms:*"), false) if startswith(statement.Sid, "Member")
    ]) && aws_kms_key.domain.policy == aws_kms_replica_key.domain.policy
    error_message = "Both key policies limit member roles to use in the cell OU and reserve administration for home."
  }
  assert {
    condition = (
      toset([for statement in jsondecode(aws_kms_key.log.policy).Statement : statement.Sid]) == toset([
        "AccountAdministers", "MemberNodeKeyHomeEnvelope", "MemberNodeBucketEncryption", "MemberFollowerKeyHomeEnvelope", "MemberFollowerBucketEncryption",
      ]) &&
      [for statement in jsondecode(aws_kms_key.log.policy).Statement : statement.Sid] == [for statement in jsondecode(aws_kms_replica_key.log.policy).Statement : statement.Sid] &&
      length([for statement in jsondecode(aws_kms_key.log.policy).Statement : 1 if contains(flatten([statement.Action]), "kms:Encrypt")]) == 1 &&
      length([for statement in jsondecode(aws_kms_replica_key.log.policy).Statement : 1 if contains(flatten([statement.Action]), "kms:Encrypt")]) == 0
    )
    error_message = "Only the nodes and followers of member accounts use the log's key, no worker does, and nobody wraps under its replica."
  }
  assert {
    condition = alltrue([
      for policy in [aws_s3_bucket_policy.primary["log_keys"].policy, aws_s3_bucket_policy.replica["log_keys"].policy] : {
        for statement in jsondecode(policy).Statement : statement.Sid => length(statement.Condition.ArnLike["aws:PrincipalArn"])
        if startswith(statement.Sid, "Member")
        } == {
        MemberFollowerNodeLogKeyBucketPosture     = 2
        MemberFollowerNodeLogClient0              = 2
        MemberFollowerNodeLogClient2              = 2
        MemberFollowerNodeLogClient3              = 2
        MemberNodeLogClient5                      = 1
        MemberWorkerWorkersReadNoLogOrCustodyKeys = 1
      }
    ])
    error_message = "Of the member roles, nodes and followers alone use the log's key buckets."
  }
  assert {
    condition = (
      strcontains(aws_s3_bucket_policy.registers.policy, "$${aws:PrincipalTag/rtdb_pool}") &&
      alltrue([for policy in [aws_s3_bucket_policy.primary["data"].policy, aws_s3_bucket_policy.primary["keys"].policy, aws_s3_bucket_policy.replica["keys"].policy] :
        strcontains(policy, var.cell_accounts.organization_path) && strcontains(policy, "aws:PrincipalArn")
      ])
    )
    error_message = "Home data, both key buckets and registers admit the named role of any enrolled pool."
  }
  assert {
    condition = alltrue([
      for policy in [aws_s3_bucket_policy.primary["keys"].policy, aws_s3_bucket_policy.replica["keys"].policy] : (
        toset([
          for statement in jsondecode(policy).Statement : statement.Sid
          if startswith(statement.Sid, "DenyKeyPutMember") && statement.Effect == "Deny"
        ]) == toset(["DenyKeyPutMemberWrongOrg", "DenyKeyPutMemberWrongOu", "DenyKeyPutMemberWrongPool"]) &&
        toset(one([
          for statement in jsondecode(policy).Statement : statement.Condition.ArnNotLike["aws:PrincipalArn"]
          if statement.Sid == "DenyKeyPutOutsideWriterRoles"
          ])) == toset([
          "arn:aws:iam::123456789012:role/rtdb.${var.cell}.*.node", "arn:aws:iam::*:role/rtdb.${var.cell}.m-*.node",
          "arn:aws:iam::123456789012:role/rtdb.${var.cell}.*.worker", "arn:aws:iam::*:role/rtdb.${var.cell}.m-*.worker",
          "arn:aws:iam::123456789012:role/rtdb.${var.cell}.control",
        ]) &&
        length(one([
          for statement in jsondecode(policy).Statement : statement.Condition.ArnLike["aws:PrincipalArn"]
          if statement.Sid == "MemberFollowerNodeWorkerKeyBucketPosture"
        ])) == 3
      )
    ])
    error_message = "A member node or worker writes key objects only from the cell's organization, OU and its own account's pools."
  }
  # Roles share a statement only where their grants are the same: no worker reads a segment key, and no follower writes.
  assert {
    condition = alltrue([
      for policy in [aws_s3_bucket_policy.primary["keys"].policy, aws_s3_bucket_policy.replica["keys"].policy] : {
        for statement in jsondecode(policy).Statement : statement.Sid => length(statement.Condition.ArnLike["aws:PrincipalArn"])
        if startswith(statement.Sid, "Member")
        } == {
        MemberFollowerNodeWorkerKeyBucketPosture  = 3
        MemberFollowerNodeKeyObjectsRead          = 2
        MemberNodeKeyObjectsCreateOnly            = 1
        MemberNodeKeyringCompareAndSwap           = 1
        MemberWorkerKeyObjectsRead                = 1
        MemberWorkerWorkersReadNoLogOrCustodyKeys = 1
        MemberWorkerKeyringCreateOnly             = 1
        MemberWorkerKeyringCompareAndSwap         = 1
      }
    ])
    error_message = "Each member role keeps its own grants in the key buckets."
  }
  assert {
    condition = toset([
      for statement in jsondecode(aws_s3_bucket_policy.replica["history"].policy).Statement : statement.Sid
      if startswith(statement.Sid, "DenyHistoryMember") && statement.Effect == "Deny"
    ]) == toset(["DenyHistoryMemberWrongOrg", "DenyHistoryMemberWrongOu", "DenyHistoryMemberWrongPool"])
    error_message = "A foreign node role must match the cell's organization, OU, and account-scoped pool tag."
  }
}

# The longest names that the module takes and AWS can create: a control role's name leaves 51 characters to the cell.
run "the_longest_names_leave_room_in_the_key_bucket_policies" {
  command = plan
  variables {
    name    = join("", [for _ in range(26) : "n"])
    cell    = join("", [for _ in range(51) : "c"])
    storage = { domain = join("", [for _ in range(63) : "d"]), legal_erasure_bound = "P30D" }
    recovery_partners = [for partner in ["1", "2", "3"] : {
      cell = "${join("", [for _ in range(50) : "p"])}${partner}", account = "111122223333", pool = "recovery"
    }]
    serving_network = {
      vpc_id               = "vpc-22222222"
      subnet_ids           = ["subnet-33333333", "subnet-44444444"]
      nlb_subnet_ids       = ["subnet-55555555", "subnet-66666666"]
      member_attachment_id = "tgw-attach-22222222"
    }
    cell_accounts = {
      organization_path                  = "o-abcdefghij/r-abcd/ou-abcd-efghijkl/"
      organization_management_account_id = "456789012345"
    }
    member_transit = {
      home_gateway       = "home"
      home_attachment_id = "tgw-attach-11111111"
      gateways = {
        home = {
          gateway_id     = "tgw-11111111"
          route_table_id = "tgw-rtb-11111111"
          peer_cidrs     = ["fd00:1::/40"]
        }
      }
      peerings = {}
    }
  }
  override_data {
    target = data.aws_ec2_transit_gateway_vpc_attachment.serving[0]
    values = {
      vpc_id             = "vpc-22222222"
      vpc_owner_id       = "234567890123"
      transit_gateway_id = "tgw-11111111"
      ipv6_support       = "enable"
    }
  }
  override_data {
    target = data.aws_subnet.serving
    values = {
      vpc_id                          = "vpc-22222222"
      owner_id                        = "234567890123"
      cidr_block                      = "10.64.1.0/24"
      ipv6_cidr_block                 = "fd00:1:1::/64"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  assert {
    condition = (
      alltrue([for name, bytes in local.key_policy_bytes : (bytes > 10000 || endswith(name, "_log_keys")) && bytes <= local.key_policy_limit]) &&
      alltrue([for name in ["primary_log_keys", "replica_log_keys"] :
        anytrue([for statement in local.member_key_policy[name] : contains(statement.Action, "s3:PutObject")])
      ])
    )
    error_message = "Members, three recovery partners and the longest names fit in the 20 KiB that S3 accepts."
  }
}

run "a_key_bucket_policy_over_20_kib_fails_the_plan" {
  command = plan
  variables {
    recovery_partners = [for index in range(80) : { cell = "partner-${index}", account = "111122223333", pool = "recovery" }]
  }
  expect_failures = [aws_s3_bucket_policy.replica]
}

run "a_trusted_prefix_list_rejects_an_unrouted_ipv6_range" {
  command = plan
  variables {
    serving_network = {
      vpc_id               = "vpc-22222222"
      subnet_ids           = ["subnet-33333333", "subnet-44444444"]
      nlb_subnet_ids       = ["subnet-55555555", "subnet-66666666"]
      member_attachment_id = "tgw-attach-22222222"
    }
    cell_accounts = {
      organization_path                  = "o-abcdefghij/r-abcd/ou-abcd-efghijkl/"
      organization_management_account_id = "456789012345"
    }
    member_transit = {
      home_gateway       = "home"
      home_attachment_id = "tgw-attach-11111111"
      gateways = {
        home = {
          gateway_id     = "tgw-11111111"
          route_table_id = "tgw-rtb-11111111"
          peer_cidrs     = ["fd00:1::/40"]
        }
      }
      peerings = {}
    }
  }
  override_data {
    target = data.aws_ec2_transit_gateway_vpc_attachment.serving[0]
    values = {
      vpc_id             = "vpc-22222222"
      vpc_owner_id       = "234567890123"
      transit_gateway_id = "tgw-11111111"
      ipv6_support       = "enable"
    }
  }
  override_data {
    target = data.aws_subnet.serving
    values = {
      vpc_id                          = "vpc-22222222"
      owner_id                        = "234567890123"
      cidr_block                      = "10.64.1.0/24"
      ipv6_cidr_block                 = "fd00:1:1::/64"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  override_data {
    target = data.aws_ec2_managed_prefix_list.trusted["ipv6"]
    values = {
      id             = "pl-22222222"
      arn            = "arn:aws:ec2:eu-north-1:123456789012:prefix-list/pl-22222222"
      address_family = "IPv6"
      max_entries    = 2
      owner_id       = "123456789012"
      entries = [
        { cidr = "fd00:1::/40", description = "home aggregate" },
        { cidr = "fd00:3::/56", description = "sandbox" },
      ]
    }
  }

  expect_failures = [data.aws_ec2_managed_prefix_list.trusted["ipv6"]]
}

run "a_peered_cell_routes_ipv6_with_overlapping_local_ipv4" {
  command = apply
  variables {
    ingress = {
      dns = { zone_id = "Z1111111111111", hostname = "cell-a.example.com" }
      endpoint_service = true
      endpoint_principals = [
        "arn:aws:iam::123456789012:role/home/store-endpoints",
        "arn:aws:iam::345678901234:role/member/store-endpoints",
      ]
    }
    serving_network = {
      vpc_id               = "vpc-22222222"
      subnet_ids           = ["subnet-33333333", "subnet-44444444"]
      nlb_subnet_ids       = ["subnet-55555555", "subnet-66666666"]
      member_attachment_id = "tgw-attach-22222222"
    }
    cell_accounts = {
      organization_path                  = "o-abcdefghij/r-abcd/ou-abcd-efghijkl/"
      organization_management_account_id = "456789012345"
    }
    member_transit = {
      home_gateway       = "home"
      home_attachment_id = "tgw-attach-11111111"
      gateways = {
        home = {
          gateway_id     = "tgw-11111111"
          route_table_id = "tgw-rtb-11111111"
          peer_cidrs     = ["fd00:1::/40"]
        }
        next = {
          gateway_id     = "tgw-22222222"
          route_table_id = "tgw-rtb-22222222"
          peer_cidrs     = ["fd00:2::/40"]
        }
      }
      peerings = {
        home-next = { requester = "home", accepter = "next", attachment_id = "tgw-attach-33333333" }
      }
    }
  }
  override_data {
    target = data.aws_ec2_managed_prefix_list.trusted["ipv6"]
    values = {
      id             = "pl-22222222"
      arn            = "arn:aws:ec2:eu-north-1:123456789012:prefix-list/pl-22222222"
      address_family = "IPv6"
      max_entries    = 2
      owner_id       = "123456789012"
      entries = [
        { cidr = "fd00:1::/40", description = "home aggregate" },
        { cidr = "fd00:2::/40", description = "next aggregate" },
      ]
    }
  }
  override_data {
    target = data.aws_ec2_transit_gateway.members["next"]
    values = {
      arn                                = "arn:aws:ec2:eu-north-1:123456789012:transit-gateway/tgw-22222222"
      owner_id                           = "123456789012"
      security_group_referencing_support = "enable"
      auto_accept_shared_attachments     = "disable"
      default_route_table_association    = "disable"
      default_route_table_propagation    = "disable"
    }
  }
  override_data {
    target = data.aws_ec2_transit_gateway_vpc_attachment.serving[0]
    values = {
      vpc_id             = "vpc-22222222"
      vpc_owner_id       = "234567890123"
      transit_gateway_id = "tgw-22222222"
      ipv6_support       = "enable"
    }
  }
  override_data {
    target = data.aws_subnet.serving
    values = {
      vpc_id                          = "vpc-22222222"
      owner_id                        = "234567890123"
      cidr_block                      = "10.64.1.0/24"
      ipv6_cidr_block                 = "fd00:2:1::/64"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  assert {
    condition = (
      toset(keys(aws_ram_resource_association.member_transit)) == toset(["home", "next"]) &&
      toset(local.pool_contract.network.member_transit.peer_cidrs) == toset(["fd00:1::/40", "fd00:2::/40"]) &&
      local.pool_contract.network.member_transit.gateways.next.gateway_id == "tgw-22222222" &&
      toset([for route in values(aws_ec2_transit_gateway_route.peer) : "${route.transit_gateway_route_table_id}/${route.destination_cidr_block}"]) == toset([
        "tgw-rtb-11111111/fd00:2::/40",
        "tgw-rtb-22222222/fd00:1::/40",
      ])
    )
    error_message = "Each gateway sends the other gateway's IPv6 aggregates to its regional peering."
  }
  assert {
    condition = (
      aws_security_group.store_client.vpc_id == var.serving_network.vpc_id &&
      aws_vpc_security_group_ingress_rule.nlb.referenced_security_group_id == output.ingress_endpoint.store_client_security_group_id &&
      aws_vpc_security_group_ingress_rule.nlb.prefix_list_id == null &&
      aws_lb.ingress.enforce_security_group_inbound_rules_on_private_link_traffic == "off" &&
      one(aws_vpc_endpoint_service.store).network_load_balancer_arns == toset([aws_lb.ingress.arn]) &&
      one(aws_vpc_endpoint_service.store).allowed_principals == var.ingress.endpoint_principals &&
      one(aws_vpc_endpoint_service.store).acceptance_required &&
      toset(one(aws_vpc_endpoint_service.store).supported_ip_address_types) == toset(["ipv6"]) &&
      output.ingress_endpoint.private_link.id == one(aws_vpc_endpoint_service.store).id &&
      output.ingress_endpoint.private_link.name == one(aws_vpc_endpoint_service.store).service_name &&
      output.ingress_endpoint.private_link.port == 5432 && output.ingress_endpoint.private_link.host == var.ingress.dns.hostname
    )
    error_message = "PrivateLink requires a named role and explicit acceptance while direct ingress keeps its local group."
  }
  assert {
    condition = (
      aws_security_group.store_client.vpc_id == var.serving_network.vpc_id &&
      aws_security_group.nlb.vpc_id == var.serving_network.vpc_id &&
      toset(aws_lb.ingress.subnets) == toset(var.serving_network.nlb_subnet_ids) &&
      one(aws_ecs_service.ingress.network_configuration).subnets == toset(var.serving_network.subnet_ids) &&
      one(one(aws_route53_record.ingress).alias).name == aws_lb.ingress.dns_name &&
      one(aws_route53_record.ingress).name == "*.cell-a.example.com" &&
      local.pool_contract.network.subnet_ids == var.serving_network.subnet_ids &&
      aws_security_group.role["follower"].vpc_id == var.serving_network.vpc_id &&
      aws_security_group.role["control"].vpc_id == var.vpc_id
    )
    error_message = "Store's wildcard leads to the member VPC with the Cell-owned followers and keepers, while control stays home."
  }
}


run "store_endpoints_refuse_broad_principals" {
  command = plan
  variables {
    ingress = {
      dns                 = { zone_id = "Z1111111111111", hostname = "cell-a.example.com" }
      endpoint_service    = true
      endpoint_principals = ["*"]
    }
  }
  expect_failures = [var.ingress]
}

run "endpoint_clients_need_no_direct_name" {
  command = apply
  variables {
    ingress = {
      dns              = { hostname = "cell-a.example.com" }
      endpoint_service = true
    }
  }
  assert {
    condition = (
      length(aws_route53_record.ingress) == 0 &&
      output.ingress_endpoint.private_link.host == "cell-a.example.com" &&
      one(aws_vpc_endpoint_service.store).acceptance_required &&
      aws_lb.ingress.enforce_security_group_inbound_rules_on_private_link_traffic == "off"
    )
    error_message = "A cell whose clients all use endpoints publishes no direct Store name and still accepts each endpoint."
  }
}

run "a_cell_without_any_client_name_is_refused" {
  command = plan
  variables {
    ingress = { dns = { hostname = "cell-a.example.com" } }
  }
  expect_failures = [var.ingress]
}

run "a_member_ou_requires_private_cell_transit" {
  command = plan
  variables {
    cell_accounts = {
      organization_path                  = "o-abcdefghij/r-abcd/ou-abcd-efghijkl/"
      organization_management_account_id = "456789012345"
    }
  }
  expect_failures = [var.member_transit]
}

run "a_cell_gateway_cannot_publish_an_ipv4_range" {
  command = plan
  variables {
    serving_network = {
      vpc_id               = "vpc-22222222"
      subnet_ids           = ["subnet-33333333", "subnet-44444444"]
      nlb_subnet_ids       = ["subnet-55555555", "subnet-66666666"]
      member_attachment_id = "tgw-attach-22222222"
    }
    cell_accounts = {
      organization_path                  = "o-abcdefghij/r-abcd/ou-abcd-efghijkl/"
      organization_management_account_id = "456789012345"
    }
    member_transit = {
      home_gateway       = "home"
      home_attachment_id = "tgw-attach-11111111"
      gateways = {
        home = {
          gateway_id     = "tgw-11111111"
          route_table_id = "tgw-rtb-11111111"
          peer_cidrs     = ["10.64.0.0/16", "fd00:1::/40"]
        }
      }
      peerings = {}
    }
  }
  expect_failures = [var.member_transit]
}

run "members_receive_the_exported_log_register_grants" {
  command = apply
  # The generated mock names are shorter than real ones, and this run measures the policy.
  override_resource {
    target = aws_s3_bucket.registers
    values = { arn = "arn:aws:s3:::rtdb-test-reg-123456789012-eu-north-1" }
  }
  override_resource {
    target = aws_iam_role.control
    values = { arn = "arn:aws:iam::123456789012:role/rtdb.cell-a.control" }
  }
  variables {
    keepers = merge(var.keepers, { metrics = {
      workspace_arn         = "arn:aws:aps:eu-north-1:123456789012:workspace/ws-11111111"
    } })
    serving_network = {
      vpc_id               = "vpc-22222222"
      subnet_ids           = ["subnet-33333333", "subnet-44444444"]
      nlb_subnet_ids       = ["subnet-55555555", "subnet-66666666"]
      member_attachment_id = "tgw-attach-22222222"
    }
    cell_accounts = {
      organization_path                  = "o-abcdefghij/r-abcd/ou-abcd-efghijkl/"
      organization_management_account_id = "456789012345"
    }
    member_transit = {
      home_gateway       = "home"
      home_attachment_id = "tgw-attach-11111111"
      gateways = {
        home = {
          gateway_id     = "tgw-11111111"
          route_table_id = "tgw-rtb-11111111"
          peer_cidrs     = ["fd00:1::/40"]
        }
      }
      peerings = {}
    }
  }
  override_data {
    target = data.aws_ec2_transit_gateway_vpc_attachment.serving[0]
    values = {
      vpc_id             = "vpc-22222222"
      vpc_owner_id       = "234567890123"
      transit_gateway_id = "tgw-11111111"
      ipv6_support       = "enable"
    }
  }
  override_data {
    target = data.aws_subnet.serving
    values = {
      vpc_id                          = "vpc-22222222"
      owner_id                        = "234567890123"
      cidr_block                      = "10.64.1.0/24"
      ipv6_cidr_block                 = "fd00:1:1::/64"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  assert {
    condition = (
      length([for statement in local.grants.node_disposal : statement
        if contains(["LineageTombstone", "GenerationTombstone"], statement.Sid) &&
      statement.Action == ["s3:PutObject"] && try(statement.Condition == { Null = { "s3:if-match" = "false" } }, false)]) == 2 &&
      one([for statement in local.grants.node_disposal : statement.Effect if statement.Sid == "KeyHomesNeverDelete"]) == "Deny" &&
      one([for statement in local.grants.node_disposal : statement.Action if statement.Sid == "KeyHomesNeverDelete"]) == ["s3:DeleteObject", "s3:DeleteObjectVersion"] &&
      toset(one([for statement in local.grants.node_disposal : statement.Resource if statement.Sid == "KeyHomesNeverDelete"])) ==
      toset(concat([for bucket in local.key_buckets : "${bucket}/keys/main/*"], [for bucket in local.log_key_buckets : "${bucket}/*"]))
    )
    error_message = "Node disposal can only retire key-home objects by conditional tombstone and cannot delete their paths."
  }
  assert {
    condition = alltrue([
      for rules in [local.grants.worker, local.key_home_resource_policy.member_worker] :
      one([for statement in rules : statement.Effect if statement.Sid == "WorkersReadNoLogOrCustodyKeys"]) == "Deny" &&
      one([for statement in rules : statement.Action if statement.Sid == "WorkersReadNoLogOrCustodyKeys"]) == ["s3:GetObject", "s3:GetObjectVersion"] &&
      toset(one([for statement in rules : statement.Resource if statement.Sid == "WorkersReadNoLogOrCustodyKeys"])) ==
      toset(concat([for bucket in local.key_buckets : "${bucket}/keys/main/lineage/*/custody/*"], [for bucket in local.log_key_buckets : "${bucket}/*"]))
    ])
    error_message = "Workers cannot read custody keys or any object or version in either log key bucket."
  }
  assert {
    condition = one(aws_prometheus_resource_policy.members).workspace_id == "ws-11111111" && jsondecode(one(aws_prometheus_resource_policy.members).policy_document).Statement == [{
      Sid       = "SendMemberPoolMetrics"
      Effect    = "Allow"
      Principal = { AWS = "*" }
      Action    = "aps:RemoteWrite"
      Resource  = var.keepers.metrics.workspace_arn
      Condition = {
        ArnLike                    = { "aws:PrincipalArn" = [for role in ["follower", "node", "worker"] : "arn:aws:iam::*:role/rtdb.${var.cell}.${local.pool_tag}.${role}"] }
        StringEquals               = { "aws:PrincipalOrgID" = "o-abcdefghij" }
        StringNotEquals            = { "aws:PrincipalAccount" = "123456789012" }
        StringLike                 = { "aws:PrincipalTag/rtdb_pool" = "m-$${aws:PrincipalAccount}-*" }
        "ForAnyValue:StringEquals" = { "aws:PrincipalOrgPaths" = var.cell_accounts.organization_path }
      }
    }]
    error_message = "The metrics workspace admits every member pool's process roles, each only as a pool of its own account in the cell's OU."
  }
  assert {
    condition = jsonencode({
      for statement in jsondecode(aws_s3_bucket_policy.log_registers.policy).Statement : statement.Sid => {
        actions   = sort(statement.Action)
        resources = sort(statement.Resource)
        roles     = sort(statement.Condition.ArnLike["aws:PrincipalArn"])
      } if startswith(statement.Sid, "LogClient")
      }) == jsonencode({
      LogClient0 = {
        actions   = ["s3:GetObject"]
        resources = ["${local.log_registers_arn}/fixture/admission", "${local.log_registers_arn}/fixture/main/*"]
        roles     = [for role in ["follower", "node"] : "arn:aws:iam::*:role/rtdb.${var.cell}.${local.pool_tag}.${role}"]
      }
      LogClient1 = {
        actions   = ["s3:ListBucket"]
        resources = [local.log_registers_arn]
        roles     = [for role in ["follower", "node"] : "arn:aws:iam::*:role/rtdb.${var.cell}.${local.pool_tag}.${role}"]
      }
      LogClient5 = {
        actions   = ["s3:PutObject"]
        resources = ["${local.log_registers_arn}/fixture/main/*"]
        roles     = ["arn:aws:iam::*:role/rtdb.${var.cell}.${local.pool_tag}.node"]
      }
    })
    error_message = "Both roles read admission and the scoped objects. Only nodes write scoped objects."
  }
  assert {
    condition = (
      alltrue([
        for statement in jsondecode(aws_s3_bucket_policy.log_registers.policy).Statement :
        statement.Effect == "Allow" && statement.Principal == "*" &&
        statement.Condition.StringEquals["aws:PrincipalOrgID"] == "o-abcdefghij" &&
        statement.Condition.StringNotEquals["aws:PrincipalAccount"] == "123456789012" &&
        statement.Condition.StringLike["aws:PrincipalTag/rtdb_pool"] == "m-$${aws:PrincipalAccount}-*" &&
        statement.Condition["ForAnyValue:StringEquals"]["aws:PrincipalOrgPaths"] == var.cell_accounts.organization_path
        if startswith(statement.Sid, "LogClient")
      ]) &&
      one([
        for statement in jsondecode(aws_s3_bucket_policy.log_registers.policy).Statement : statement.Condition.Null
        if statement.Sid == "DenyUnconditionalWrites"
      ]) == { "s3:if-none-match" = "true", "s3:if-match" = "true" } &&
      length(aws_s3_bucket_policy.log_registers.policy) <= 20480
    )
    error_message = "The bucket grants account-scoped pool roles access to the cell's domain with constant-size statements, and refuses every unconditional write."
  }
  assert {
    condition = alltrue([
      for statement in jsondecode(aws_s3_bucket_policy.registers.policy).Statement :
      statement.Effect == "Deny" && toset(statement.Action) == toset(["s3:PutObject"]) && statement.Principal == "*" &&
      toset(statement.Resource) == toset(["${aws_s3_bucket.registers.arn}/registers/rtdb/keepers/*/evidence/*"]) &&
      statement.Condition.Null["s3:if-match"] == "false"
      if statement.Sid == "DenyKeeperEvidenceSwap"
      ]) && contains([for statement in jsondecode(aws_s3_bucket_policy.registers.policy).Statement : statement.Sid], "DenyKeeperEvidenceSwap") && !anytrue([
      for statement in jsondecode(aws_s3_bucket_policy.log_registers.policy).Statement :
      strcontains(jsonencode(statement.Resource), "/registers/rtdb/")
    ])
    error_message = "The evidence that RTDB keeps about a log is create-only in RTDB's own bucket, and Logkeeper's bucket holds no RTDB register."
  }
  assert {
    condition = toset(flatten([
      for statement in concat(jsondecode(aws_s3_bucket_policy.registers.policy).Statement, jsondecode(aws_s3_bucket_policy.log_registers.policy).Statement) : [
        for resource in statement.Resource : [
          for action in statement.Action : [
            for principal in try(flatten([statement.Condition.ArnLike["aws:PrincipalArn"]]), []) :
            jsonencode([reverse(split(".", principal))[0], action, resource, try(statement.Condition.Null, {}), try(statement.Condition.StringEquals["s3:if-none-match"], ""), try(statement.Condition.StringLike["s3:prefix"], []), try(statement.Condition.StringLikeIfExists["s3:prefix"], [])])
          ]
        ]
      ] if statement.Effect == "Allow"
      ])) == toset(flatten([
      for role, statements in local.member_register_grants : [
        for statement in statements : [
          for resource in statement.Resource : [
            for action in statement.Action :
            jsonencode([role, action, resource, try(statement.Condition.Null, {}), try(statement.Condition.StringEquals["s3:if-none-match"], ""), try(statement.Condition.StringLike["s3:prefix"], []), try(statement.Condition.StringLikeIfExists["s3:prefix"], [])])
          ] if anytrue([for arn in [local.registers_arn, local.log_registers_arn] : resource == arn || startswith(resource, "${arn}/")])
        ]
      ]
    ]))
    error_message = "The shared statements give each member role exactly the grants that its own section names."
  }
  assert {
    condition = alltrue(flatten([
      for bucket in [
        { arn = local.registers_arn, policy = aws_s3_bucket_policy.registers.policy },
        { arn = local.log_registers_arn, policy = aws_s3_bucket_policy.log_registers.policy },
        ] : [
        for statement in jsondecode(bucket.policy).Statement : [
          for resource in statement.Resource : resource == bucket.arn || startswith(resource, "${bucket.arn}/")
        ]
      ]
    ])) && !strcontains(jsonencode(local.registers_policy.control), local.log_registers_arn)
    error_message = "Each bucket policy names only its own bucket and RTDB's Control template grants no access to Logkeeper's bucket."
  }
  assert {
    condition = (
      length(distinct(jsondecode(aws_s3_bucket_policy.registers.policy).Statement[*].Sid)) ==
      length(jsondecode(aws_s3_bucket_policy.registers.policy).Statement)
    )
    error_message = "No two statements of the registers bucket policy share a name."
  }
}

# Use opaque object names so a local reconstruction of the upstream policies fails.
override_module {
  target          = module.keepers
  override_during = plan
  outputs = {
    keeper_groups = { eu-north-1a = "group-a", eu-north-1b = "group-b", eu-north-1c = "group-c" }
    client_policies = {
      main = {
        control = jsonencode([
          { Sid = "ControlHeadCensusRead", Effect = "Allow", Action = ["s3:GetObject"], Resource = ["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/census/*"] },
          { Sid = "ControlHeadCensusList", Effect = "Allow", Action = ["s3:ListBucket"], Resource = ["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1"], Condition = { StringLike = { "s3:prefix" = ["fixture/census/"] } } },
          { Sid = "ControlDestroyedStoresRead", Effect = "Allow", Action = ["s3:GetObject"], Resource = ["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/main/declarations/*"] },
          { Sid = "ControlDestroyedStoresWrite", Effect = "Allow", Action = ["s3:PutObject"], Resource = ["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/main/declarations/*"], Condition = { StringEquals = { "s3:if-none-match" = "*" } } },
        ])
        reader = <<-JSON
          [
            {"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/main/*","arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/admission","arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-north-1/fixture/main/*","arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-west-1/fixture/main/*"]},
            {"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1"],"Condition":{"StringLikeIfExists":{"s3:prefix":["fixture/main/*"]}}},
            {"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-north-1","arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-west-1"],"Condition":{"StringLikeIfExists":{"s3:prefix":["fixture/main/*"]}}},
            {"Effect":"Allow","Action":["s3:GetBucketVersioning"],"Resource":["arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-north-1","arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-west-1"]},
            {"Effect":"Allow","Action":["kms:Decrypt"],"Resource":["arn:aws:kms:eu-north-1:123456789012:key/reader"]}
          ]
        JSON
        writer = <<-JSON
          [
            {"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/main/*","arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/admission","arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-north-1/fixture/main/*","arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-west-1/fixture/main/*"]},
            {"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1"],"Condition":{"StringLikeIfExists":{"s3:prefix":["fixture/main/*"]}}},
            {"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-north-1","arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-west-1"],"Condition":{"StringLikeIfExists":{"s3:prefix":["fixture/main/*"]}}},
            {"Effect":"Allow","Action":["s3:GetBucketVersioning"],"Resource":["arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-north-1","arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-west-1"]},
            {"Effect":"Allow","Action":["kms:Decrypt"],"Resource":["arn:aws:kms:eu-north-1:123456789012:key/writer"]},
            {"Effect":"Allow","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/main/*","arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-north-1/fixture/main/*","arn:aws:s3:::rtdb-test-log-keys-123456789012-eu-west-1/fixture/main/*"]},
            {"Effect":"Deny","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/main/*"],"Condition":{"Null":{"s3:if-match":["true"],"s3:if-none-match":["true"]}}},
            {"Effect":"Allow","Action":["kms:Encrypt"],"Resource":["arn:aws:kms:eu-north-1:123456789012:key/writer"]}
          ]
        JSON
      }
      rtdb-test = {
        control = jsonencode([
          { Sid = "ControlHeadCensusRead", Effect = "Allow", Action = ["s3:GetObject"], Resource = ["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/census/*"] },
          { Sid = "ControlHeadCensusList", Effect = "Allow", Action = ["s3:ListBucket"], Resource = ["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1"], Condition = { StringLike = { "s3:prefix" = ["fixture/census/"] } } },
          { Sid = "ControlDestroyedStoresRead", Effect = "Allow", Action = ["s3:GetObject"], Resource = ["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/rtdb-test/declarations/*"] },
          { Sid = "ControlDestroyedStoresWrite", Effect = "Allow", Action = ["s3:PutObject"], Resource = ["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/rtdb-test/declarations/*"], Condition = { StringEquals = { "s3:if-none-match" = "*" } } },
        ])
        reader = <<-JSON
          [{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/rtdb-test/*"]}]
        JSON
        writer = <<-JSON
          [{"Effect":"Allow","Action":["s3:GetObject","s3:PutObject"],"Resource":["arn:aws:s3:::rtdb-test-log-reg-123456789012-eu-north-1/fixture/rtdb-test/*"]}]
        JSON
      }
      ddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd = {
        control = jsonencode([
          { Sid = "ControlHeadCensusRead", Effect = "Allow", Action = ["s3:GetObject"], Resource = ["arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-reg-123456789012-eu-north-1/fixture/census/*"] },
          { Sid = "ControlHeadCensusList", Effect = "Allow", Action = ["s3:ListBucket"], Resource = ["arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-reg-123456789012-eu-north-1"], Condition = { StringLike = { "s3:prefix" = ["fixture/census/"] } } },
          { Sid = "ControlDestroyedStoresRead", Effect = "Allow", Action = ["s3:GetObject"], Resource = ["arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-reg-123456789012-eu-north-1/fixture/ddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd/declarations/*"] },
          { Sid = "ControlDestroyedStoresWrite", Effect = "Allow", Action = ["s3:PutObject"], Resource = ["arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-reg-123456789012-eu-north-1/fixture/ddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd/declarations/*"], Condition = { StringEquals = { "s3:if-none-match" = "*" } } },
        ])
        reader = <<-JSON
          [
            {"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-north-1/fixture/ddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd/*","arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-west-1/fixture/ddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd/*"]},
            {"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-north-1","arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-west-1"],"Condition":{"StringLikeIfExists":{"s3:prefix":["fixture/ddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd/*"]}}},
            {"Effect":"Allow","Action":["s3:GetBucketVersioning"],"Resource":["arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-north-1","arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-west-1"]}
          ]
        JSON
        writer = <<-JSON
          [
            {"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-north-1/fixture/ddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd/*","arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-west-1/fixture/ddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd/*"]},
            {"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-north-1","arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-west-1"],"Condition":{"StringLikeIfExists":{"s3:prefix":["fixture/ddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd/*"]}}},
            {"Effect":"Allow","Action":["s3:GetBucketVersioning"],"Resource":["arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-north-1","arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-west-1"]},
            {"Effect":"Allow","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-north-1/fixture/ddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd/*","arn:aws:s3:::nnnnnnnnnnnnnnnnnnnnnnnnnn-log-keys-123456789012-eu-west-1/fixture/ddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd/*"]}
          ]
        JSON
      }
    }
  }
}

variables {
  trusted_prefix_lists = { ipv6 = "pl-22222222" }
  name                 = "rtdb-test"
  region               = "eu-north-1"
  cell                 = "cell-a"
  image                = "123456789012.dkr.ecr.eu-north-1.amazonaws.com/rtdb@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  vpc_id               = "vpc-11111111"
  serving_network = {
    vpc_id         = "vpc-11111111"
    subnet_ids     = ["subnet-11111111", "subnet-22222222"]
    nlb_subnet_ids = ["subnet-55555555", "subnet-66666666"]
  }
  private_subnet_ids  = ["subnet-11111111", "subnet-22222222"]
  recovery_region     = "eu-west-1"
  witness_region      = "eu-central-1"
  issuer              = { filename = ".terraform/issuer-test.zip" }
  issuer_https_ca_pem = "-----BEGIN CERTIFICATE-----\nfunction-url-fixture\n-----END CERTIFICATE-----"
  aws_https_ca_pem    = "-----BEGIN CERTIFICATE-----\naws-api-fixture\n-----END CERTIFICATE-----"
  keepers = {
    subnet_ids            = ["subnet-aaaaaaaa", "subnet-bbbbbbbb", "subnet-cccccccc"]
    client_security_group_id = "sg-abcdffff"
    enrollment = {
      endpoint     = "https://keeper.lambda-url.eu-north-1.on.aws/"
      region       = "eu-north-1"
      function_arn = "arn:aws:lambda:eu-north-1:123456789012:function:keeper-issuer"
      https_ca_pem = "-----BEGIN CERTIFICATE-----\nfixture\n-----END CERTIFICATE-----"
    }
    ami_id                = "ami-11111111"
    image_repository_name = "logkeeper"
    image_digest          = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
  }
  storage = { domain = "main", legal_erasure_bound = "P30D" }
  ingress = { dns = { zone_id = "Z1111111111111", hostname = "cell-a.example.com" } }
  # The upstream rule file is opaque to the cell.
  alert_definitions = {
    processes = file("../../../monitoring/rtdb-alerts.yml")
    pools     = file("../../../monitoring/rtdb-pool-alerts.yml.tftpl")
    keepers   = file(".terraform/modules/keepers/deploy/prometheus/logkeeper-alerts.yml")
  }
}

run "an_empty_cell_needs_no_named_pool_grants" {
  command = apply
  assert {
    condition = (
      strcontains(aws_s3_bucket_policy.registers.policy, "arn:aws:iam::123456789012:role/rtdb.cell-a.*.node") &&
      strcontains(aws_s3_bucket_policy.registers.policy, "ArnLike") &&
      !strcontains(aws_s3_bucket_policy.registers.policy, "ArnEquals")
    )
    error_message = "The registers bucket policy recognises every pool's node role by one pattern, not a list of roles."
  }
  assert {
    condition = alltrue([for policy in [
      aws_s3_bucket_policy.registers.policy,
      aws_s3_bucket_policy.log_registers.policy,
      aws_iam_role_policy.control_registers.policy,
      aws_iam_role_policy.control_due_signing.policy,
      aws_iam_role_policy.ingress_registers.policy,
      ] : length(regexall("rtdb/pool/[^*]", policy)) == 0
    ])
    error_message = "Every cell-wide statement reaches pools through the wildcard pool scope."
  }
  assert {
    condition     = strcontains(aws_iam_role_policy.control_due_signing.policy, "/keys/main/due-signing/v1/cell-a/*")
    error_message = "The control role reaches every pool's due signing keys through one prefix per key bucket."
  }
  assert {
    condition     = length(output.ingress_endpoint.databases) == 0
    error_message = "An empty declaration commissions no genesis databases."
  }
}

run "the_cell_pins_aws_api_origins_for_tasks_and_the_issuer" {
  command = apply
  assert {
    condition = (
      strcontains(local.pool_contract.process.launcher, base64encode(var.aws_https_ca_pem)) &&
      strcontains(local.pool_contract.process.launcher, "https://s3.eu-north-1.amazonaws.com") &&
      strcontains(local.pool_contract.process.launcher, "https://${aws_s3_bucket.recovery_history.bucket}.s3.eu-west-1.amazonaws.com") &&
      strcontains(local.pool_contract.process.launcher, "https://${aws_s3_bucket.log_registers.bucket}.s3.eu-north-1.amazonaws.com") &&
      strcontains(local.pool_contract.process.launcher, "https://${aws_s3_bucket.primary_log_keys.bucket}.s3.eu-north-1.amazonaws.com") &&
      strcontains(local.pool_contract.process.launcher, "https://${aws_s3_bucket.replica_log_keys.bucket}.s3.eu-west-1.amazonaws.com") &&
      strcontains(local.pool_contract.process.launcher, "https://kms.eu-west-1.amazonaws.com") &&
      strcontains(local.pool_contract.process.launcher, "https://monitoring.eu-north-1.amazonaws.com") &&
      strcontains(local.pool_contract.process.launcher, "export RTDB_AWS_CREDENTIALS=ecs") &&
      aws_lambda_function.issuer[0].environment[0].variables.RTDB_AWS_CREDENTIALS == "supplied" &&
      aws_lambda_function.issuer[0].environment[0].variables.RTDB_AWS_HTTPS_CA_PEM == var.aws_https_ca_pem &&
      toset(split(" ", aws_lambda_function.issuer[0].environment[0].variables.RTDB_AWS_HTTPS_ORIGINS)) == toset([
        "https://acm-pca.eu-north-1.amazonaws.com",
        "https://s3.eu-north-1.amazonaws.com",
        "https://${aws_s3_bucket.registers.bucket}.s3.eu-north-1.amazonaws.com",
      ])
    )
    error_message = "The tasks and ACM PCA issuer receive pinned grants for the AWS APIs they call."
  }
}

run "the_cell_renders_node_metrics_beside_secret_engine_settings" {
  command = apply
  variables {
    node_configuration_secret = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:node-engine-fixture"
  }
  assert {
    condition = (
      local.pool_contract.process.node_configuration_secret == var.node_configuration_secret &&
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.metrics.namespace == "rtdb.metrics" &&
      strcontains(local.pool_contract.process.launcher, "RTDB_DISK_CACHE") &&
      strcontains(local.pool_contract.process.launcher, "RTDB_DOMAIN_STORAGE") &&
      strcontains(local.pool_contract.process.launcher, "unset RTDB_TRUST RTDB_DEPLOYMENT RTDB_PROCESS RTDB_ENGINE RTDB_DISK_CACHE RTDB_DOMAIN_STORAGE RTDB_AUTHN RTDB_MODULES")
    )
    error_message = "The cell renders the node's CloudWatch destination and appends RTDB_DISK_CACHE and RTDB_DOMAIN_STORAGE beside secret engine settings."
  }
}

run "control_and_every_pool_take_the_one_configured_access_policy" {
  command = apply
  variables {
    configured_access = "!UserList\n  users: {}\n  rules: []\n  grants: {alice: {orders: [read]}}\n"
  }
  assert {
    condition = (
      local.pool_contract.process.configured_access == trimspace(var.configured_access) &&
      endswith(local.control_process, "    configuredAccess: ${indent(6, local.pool_contract.process.configured_access)}\n") &&
      strcontains(aws_ecs_task_definition.control.container_definitions, "grants: {alice: {orders: [read]}}")
    )
    error_message = "Control records and every pool's nodes enforce the same configured access policy, taken from one input."
  }
}

run "a_cell_without_configured_access_states_the_empty_policy_once" {
  command = apply
  assert {
    condition = (
      local.pool_contract.process.configured_access == "!UserList {users: {}, rules: [], grants: {}}" &&
      endswith(local.control_process, "    configuredAccess: !UserList {users: {}, rules: [], grants: {}}\n")
    )
    error_message = "Without configured access, Control and nodes both state the empty policy."
  }
}

run "the_cell_uses_logkeeper_groups_and_regional_zone_ids" {
  command = apply
  override_data {
    target = data.aws_subnet.serving["keeper/0"]
    values = { availability_zone_id = "eun1-az3" }
  }
  override_data {
    target = data.aws_subnet.serving["keeper/1"]
    values = { availability_zone_id = "eun1-az1" }
  }
  override_data {
    target = data.aws_subnet.serving["keeper/2"]
    values = { availability_zone_id = "eun1-az2" }
  }
  assert {
    condition = alltrue([
      for upstream in [jsondecode(file("../../../contracts/topology.json")).external_contracts.logkeeper] :
      upstream.revision == jsondecode(file("../../../contracts/telemetry.json")).external_contracts.logkeeper.revision &&
      strcontains(file("keepers.tf"), "git::${upstream.repository}//${upstream.module_path}?ref=${upstream.revision}\"")
    ])
    error_message = "The cluster source and the topology and telemetry contracts must pin the same Logkeeper revision."
  }
  assert {
    condition     = alltrue([for doc in [local.deployment, local.pool_contract.process.deployment] : yamldecode(doc).deployment.cloud.keepers.zones == ["eun1-az1", "eun1-az2", "eun1-az3"]])
    error_message = "Control and pool deployments must list the sorted regional AZ IDs of exactly the keeper subnets."
  }
  assert {
    condition = (
      length(toset([
        aws_s3_bucket.registers.bucket, aws_s3_bucket.log_registers.bucket, aws_s3_bucket.primary_keys.bucket, aws_s3_bucket.replica_keys.bucket,
        aws_s3_bucket.primary_log_keys.bucket, aws_s3_bucket.replica_log_keys.bucket,
      ])) == 6 &&
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.log == {
        registers = { bucket = aws_s3_bucket.log_registers.bucket }
        keys = {
          primaryBucket    = aws_s3_bucket.primary_log_keys.bucket
          replicaBucket    = aws_s3_bucket.replica_log_keys.bucket
          kmsKeyArn        = aws_kms_key.log.arn
          replicaKmsKeyArn = aws_kms_replica_key.log.arn
        }
      }
    )
    error_message = "Logkeeper's registers and segment keys have buckets and a KMS key of their own, and every process is told them."
  }
  assert {
    condition = (
      output.alert_rules.logkeeper == var.alert_definitions.keepers &&
      [for rule in flatten([for group in yamldecode(output.alert_rules.rtdb).groups : group.rules]) : jsonencode(rule) if rule.alert != "RtdbPoolSilent"] ==
      [for rule in flatten([for group in yamldecode(var.alert_definitions.processes).groups : group.rules]) : jsonencode(rule) if rule.alert != "RtdbPoolSilent"]
    )
    error_message = "The cell publishes this revision's alert rules, and changes none but RtdbPoolSilent."
  }
  assert {
    condition = [
      for rule in flatten([for group in yamldecode(output.alert_rules.rtdb).groups : group.rules]) : rule.expr if rule.alert == "RtdbPoolSilent"
    ] == ["absent(rtdb_allocator_root_memory_limit_bytes{job=\"rtdb\", rtdb_cell=\"cell-a\", rtdb_pool=\"control\", rtdb_role=\"control\"})"]
    error_message = "A cell without pools misses its control replicas alone."
  }
  assert {
    condition = (
      toset(keys(output.health_outputs)) == toset(["pools", "keeper_groups"]) &&
      length(output.health_outputs.pools) == 0 &&
      output.health_outputs.keeper_groups == module.keepers.keeper_groups &&
      output.health_outputs.keeper_groups["eu-north-1a"] == "group-a" &&
      output.operator_endpoint.port == 3006 && output.operator_endpoint.identity_url == local.identity_url &&
      one([for entry in jsondecode(aws_ecs_task_definition.control.container_definitions)[0].environment :
      entry.value if entry.name == "RTDB_DEPLOYMENT"]) == local.deployment &&
      yamldecode(local.deployment).deployment.cloud.keepers.quietMs == 10000 &&
      !can(yamldecode(local.deployment).deployment.cloud.keepers.operatorKey)
    )
    error_message = "Cell health exposes pools and Logkeeper groups. Control publishes the operator port and deployment document."
  }
}

run "alert_definitions_that_are_no_rule_file_are_refused" {
  command = plan
  variables {
    alert_definitions = merge(var.alert_definitions, { processes = "groups: []" })
  }
  expect_failures = [var.alert_definitions]
}

run "changed_keeper_rules_are_refused" {
  command = plan
  variables {
    alert_definitions = merge(var.alert_definitions, { keepers = "${var.alert_definitions.keepers}\n# changed" })
  }
  expect_failures = [output.alert_rules]
}

run "every_pool_takes_the_keepers_metrics_workspace" {
  command = apply
  variables {
    keepers = merge(var.keepers, { metrics = {
      workspace_arn         = "arn:aws:aps:eu-north-1:123456789012:workspace/ws-11111111"
    } })
  }
  assert {
    condition = (
      local.pool_contract.process.metrics.workspace_arn == var.keepers.metrics.workspace_arn &&
      strcontains(local.pool_contract.process.metrics.remote_write_url, "/workspaces/ws-11111111/api/v1/remote_write")
    )
    error_message = "The pools send to the keepers' workspace."
  }
  assert {
    condition     = length(aws_prometheus_resource_policy.members) == 0
    error_message = "A cell without member accounts opens its metrics workspace to no other account."
  }
}

run "control_sends_its_metrics_to_the_keepers_workspace" {
  command = apply
  variables {
    keepers = merge(var.keepers, { metrics = {
      workspace_arn         = "arn:aws:aps:eu-north-1:123456789012:workspace/ws-11111111"
    } })
  }
  assert {
    condition = (
      { for container in jsondecode(aws_ecs_task_definition.control.container_definitions) : container.name => [container.essential, container.memory] } ==
      { rtdb = [true, local.control_tasks.memory], metrics = [false, 512] } &&
      tonumber(aws_ecs_task_definition.control.memory) == local.control_tasks.memory + 1024
    )
    error_message = "The agent cannot stop the control process, and takes none of its memory."
  }
  assert {
    condition = (
      strcontains(one([for entry in jsondecode(aws_ecs_task_definition.control.container_definitions)[0].environment :
      entry.value if entry.name == "RTDB_MODULES"]), "endpoint: http://[::1]:${local.metrics_agent_port}/api/v1/otlp/v1/metrics") &&
      strcontains(one([for entry in jsondecode(aws_ecs_task_definition.control.container_definitions)[1].environment :
      entry.value if entry.name == "AGENT_CONFIG"]), "/workspaces/ws-11111111/api/v1/remote_write") &&
      one(jsondecode(aws_iam_role_policy.control_metrics[0].policy).Statement).Resource == var.keepers.metrics.workspace_arn
    )
    error_message = "The process sends to the agent on loopback, and the agent may write to the keepers' workspace only."
  }
}

run "the_cell_name_must_also_be_a_cluster_name" {
  command = plan
  variables {
    cell = "-cell"
  }
  expect_failures = [var.cell]
}

run "the_cell_requires_three_distinct_keeper_subnets" {
  command = plan
  variables {
    keepers = {
      subnet_ids            = ["subnet-aaaaaaaa", "subnet-bbbbbbbb"]
      client_security_group_id = "sg-abcdffff"
      enrollment = {
        endpoint     = "https://keeper.lambda-url.eu-north-1.on.aws/"
        region       = "eu-north-1"
        function_arn = "arn:aws:lambda:eu-north-1:123456789012:function:keeper-issuer"
        https_ca_pem = "-----BEGIN CERTIFICATE-----\nfixture\n-----END CERTIFICATE-----"
      }
      ami_id                = "ami-11111111"
      image_repository_name = "logkeeper"
      image_digest          = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
    }
  }
  expect_failures = [var.keepers]
}

run "the_cell_refuses_a_keeper_subnet_without_ipv6" {
  command = plan
  override_data {
    target = data.aws_subnet.serving["keeper/0"]
    values = {
      vpc_id                          = "vpc-11111111"
      owner_id                        = "123456789012"
      cidr_block                      = "10.64.1.0/24"
      ipv6_cidr_block                 = ""
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  expect_failures = [aws_lb.ingress]
}

run "log_policies_follow_the_storage_domain" {
  command = apply
  variables {
    storage = merge(var.storage, { domain = "rtdb-test" })
  }
  assert {
    condition     = one(local.log_grants.node).Resource == ["${local.log_registers_arn}/fixture/rtdb-test/*"]
    error_message = "The exported policy must follow the configured storage domain."
  }
  assert {
    condition = jsonencode([for statement in jsondecode(aws_iam_role_policy.control_registers.policy).Statement : statement
      if anytrue([for resource in statement.Resource : resource == local.log_registers_arn || startswith(resource, "${local.log_registers_arn}/")])
    ]) == jsonencode(jsondecode(module.keepers.client_policies[var.storage.domain].control))
    error_message = "Control must receive exactly the Logkeeper grants for the configured storage domain."
  }
}

run "a_cold_tier_reaches_every_process_that_reads_the_storage_domain" {
  command = apply
  variables {
    storage = { domain = "rtdb-test", legal_erasure_bound = "P30D", erase_ledger_bytes = 67108864, cold_tier = { warm_window_days = 21 } }
  }
  assert {
    condition = (
      yamldecode(local.pool_contract.storage.domain_storage).domainStorage.coldTier == { enabled = true, warmWindowDays = 21 } &&
      yamldecode(local.pool_contract.storage.domain_storage).domainStorage.eraseLedgerBytes == 67108864
    )
    error_message = "The cell gives the cold tier to its pools beside the other storage settings."
  }
}

run "a_cold_tier_without_a_window_keeps_two_weeks_warm" {
  command = apply
  variables {
    storage = { domain = "rtdb-test", legal_erasure_bound = "P30D", cold_tier = {} }
  }
  assert {
    condition     = yamldecode(local.pool_contract.storage.domain_storage).domainStorage.coldTier.warmWindowDays == 14
    error_message = "An omitted warm window is fourteen days."
  }
}

run "a_cold_tier_refuses_a_part_of_a_day" {
  command = plan
  variables {
    storage = { domain = "rtdb-test", legal_erasure_bound = "P30D", cold_tier = { warm_window_days = 1.5 } }
  }
  expect_failures = [var.storage]
}

run "the_cell_provisions_its_storage_domain" {
  command = apply
  assert {
    condition = (
      aws_kms_key.domain.multi_region &&
      aws_kms_replica_key.domain.primary_key_arn == aws_kms_key.domain.arn &&
      aws_s3_bucket.data.bucket == "rtdb-test-data-123456789012-eu-north-1" &&
      aws_s3_bucket.primary_keys.bucket == "rtdb-test-keys-123456789012-eu-north-1" &&
      aws_s3_bucket.replica_keys.bucket == "rtdb-test-keys-123456789012-eu-west-1" &&
      aws_s3_bucket.recovery_history.bucket == "rtdb-test-history-123456789012-eu-west-1"
    )
    error_message = "The cell provisions the data, key and recovery history buckets and the multi-Region KMS key pair."
  }
  assert {
    condition = (
      keys(aws_s3_bucket_policy.primary) == ["data", "keys", "log_keys"] && keys(aws_s3_bucket_policy.replica) == ["history", "keys", "log_keys"] &&
      alltrue([for name in ["primary_keys", "replica_keys", "primary_log_keys", "replica_log_keys"] :
      contains([for statement in data.aws_iam_policy_document.bucket[name].statement : statement.sid], "DenyRetainedCopies")]) &&
      toset(flatten([
        for statement in data.aws_iam_policy_document.bucket["replica_history"].statement : statement.actions
        if statement.sid == "DenyRetainedCopies" && statement.effect == "Deny"
      ])) == toset(["s3:PutBucketVersioning", "s3:PutBucketObjectLockConfiguration"])
    )
    error_message = "Key and recovery history buckets forbid versioning and Object Lock."
  }
}

# RTDB and Logkeeper send no encryption header. A negated `IfExists` test alone matches an absent header, and would refuse
# every put, the key home's included.
run "every_storage_bucket_admits_a_put_that_takes_its_default_encryption" {
  command = apply
  assert {
    condition = (
      keys(data.aws_iam_policy_document.bucket) == ["primary_data", "primary_keys", "primary_log_keys", "replica_history", "replica_keys", "replica_log_keys"] &&
      alltrue(flatten([
        for document in data.aws_iam_policy_document.bucket : [
          for sid, header in {
            DenyOtherEncryption = "s3:x-amz-server-side-encryption"
            DenyOtherKmsKeys    = "s3:x-amz-server-side-encryption-aws-kms-key-id"
            } : length([
              for statement in document.statement : statement.sid
              if statement.sid == sid && statement.effect == "Deny" && length(statement.condition) == 2 &&
              length([
                for condition in statement.condition : condition.test
                if condition.variable == header && condition.test == "StringNotEqualsIfExists"
              ]) == 1 &&
              length([
                for condition in statement.condition : condition.test
                if condition.variable == header && condition.test == "Null" && tolist(condition.values) == tolist(["false"])
              ]) == 1
          ]) == 1
        ]
      ]))
    )
    error_message = "A put without encryption headers takes the bucket's KMS default; one that names another encryption or key is denied."
  }
  assert {
    condition = alltrue([
      for document in data.aws_iam_policy_document.bucket : length([
        for statement in document.statement : statement.sid
        if statement.sid == "DenyExplicitEncryptionWithoutDomainKey" && statement.effect == "Deny" &&
        length([
          for condition in statement.condition : condition.test
          if condition.variable == "s3:x-amz-server-side-encryption" && condition.test == "StringEquals" && tolist(condition.values) == tolist(["aws:kms"])
        ]) == 1 &&
        length([
          for condition in statement.condition : condition.test
          if condition.variable == "s3:x-amz-server-side-encryption-aws-kms-key-id" && condition.test == "Null" && tolist(condition.values) == tolist(["true"])
        ]) == 1
      ]) == 1
    ])
    error_message = "A put that names KMS encryption without a key, which selects the AWS managed key, is denied on every storage bucket."
  }
  assert {
    condition = (
      alltrue([
        for role, key in { data = aws_kms_key.domain.arn, keys = aws_kms_key.domain.arn, log_keys = aws_kms_key.log.arn } :
        one(one(aws_s3_bucket_server_side_encryption_configuration.primary[role].rule).apply_server_side_encryption_by_default).kms_master_key_id == key
      ]) &&
      alltrue([
        for role, key in { history = aws_kms_replica_key.domain.arn, keys = aws_kms_replica_key.domain.arn, log_keys = aws_kms_replica_key.log.arn } :
        one(one(aws_s3_bucket_server_side_encryption_configuration.replica[role].rule).apply_server_side_encryption_by_default).kms_master_key_id == key
      ])
    )
    error_message = "Every storage bucket encrypts by default under the domain key of its own region, and the log's key buckets under the log's key."
  }
}

run "the_cell_forbids_s3_replication_on_every_storage_bucket" {
  command = apply
  assert {
    condition = (
      keys(data.aws_iam_policy_document.bucket) == ["primary_data", "primary_keys", "primary_log_keys", "replica_history", "replica_keys", "replica_log_keys"] &&
      alltrue([for name, document in data.aws_iam_policy_document.bucket : contains(
        flatten([for statement in document.statement : statement.actions if statement.sid == "DenyReplication" && statement.effect == "Deny"]),
        "s3:PutReplicationConfiguration",
      )])
    )
    error_message = "Every storage bucket, the data bucket included, must deny S3 replication: RTDB writes every cross-region copy itself."
  }
  assert {
    condition = (
      keys(aws_s3_bucket_policy.replica) == ["history", "keys", "log_keys"] &&
      aws_s3_bucket.replica_keys.bucket == "rtdb-test-keys-123456789012-eu-west-1"
    )
    error_message = "The recovery region holds the replica key and history buckets."
  }
  assert {
    condition     = aws_kms_replica_key.domain.primary_key_arn == aws_kms_key.domain.arn && aws_kms_replica_key.log.primary_key_arn == aws_kms_key.log.arn
    error_message = "The multi-Region keys the cell replicates are its own domain key and the log's key: no caller's KMS root is replicated."
  }
}

run "the_recovery_history_bucket_refuses_other_principals" {
  command = apply
  assert {
    condition = length([
      for statement in jsondecode(aws_s3_bucket_policy.replica["history"].policy).Statement : statement.Sid
      if try(
        statement.Sid == "DenyHistoryOutsideNodeRoles" && statement.Effect == "Deny" &&
        statement.Principal == "*" &&
        toset(statement.Condition.ArnNotLike["aws:PrincipalArn"]) == toset(["arn:aws:iam::123456789012:role/rtdb.${var.cell}.*.node"]) &&
        contains(statement.Action, "s3:*Object*") &&
        contains(statement.Resource, "${aws_s3_bucket.recovery_history.arn}/*"),
        false,
      )
    ]) == 1
    error_message = "Other principals are explicitly denied history object access regardless of IAM grants."
  }
  assert {
    condition = (
      contains([for g in jsondecode(local.pool_contract.storage.grants.node) : g.Sid], "SettleRecoveryHistory") &&
      !contains([for g in jsondecode(local.pool_contract.storage.grants.worker) : g.Sid], "SettleRecoveryHistory") &&
      !contains([for g in jsondecode(local.pool_contract.storage.grants.follower) : g.Sid], "SettleRecoveryHistory")
    )
    error_message = "Only node grants carry access to recovery history objects."
  }
  assert {
    condition = toset([
      for statement in jsondecode(aws_s3_bucket_policy.replica["history"].policy).Statement : statement.Sid
      if statement.Effect == "Deny" && contains(["DenyRemovingHistoryNames", "DenyUnconditionalHistoryPut"], statement.Sid)
    ]) == toset(["DenyRemovingHistoryNames", "DenyUnconditionalHistoryPut"])
    error_message = "The bucket retains history tombstones and requires a precondition for every put."
  }
}

run "only_rtdb_servers_write_the_key_buckets" {
  command = apply
  assert {
    condition = alltrue([
      for bucket in [
        { arn = aws_s3_bucket.primary_keys.arn, policy = aws_s3_bucket_policy.primary["keys"].policy },
        { arn = aws_s3_bucket.replica_keys.arn, policy = aws_s3_bucket_policy.replica["keys"].policy },
        ] : length([
          for statement in jsondecode(bucket.policy).Statement : statement.Sid if try(
            statement.Sid == "DenyKeyPutOutsideWriterRoles" && statement.Effect == "Deny" && statement.Principal == "*" &&
            toset(statement.Action) == toset(["s3:PutObject"]) && toset(statement.Resource) == toset(["${bucket.arn}/*"]) &&
            toset(statement.Condition.ArnNotLike["aws:PrincipalArn"]) == toset([
              "arn:aws:iam::123456789012:role/rtdb.cell-a.*.node",
              "arn:aws:iam::123456789012:role/rtdb.cell-a.*.worker",
              "arn:aws:iam::123456789012:role/rtdb.cell-a.control",
            ]),
            false,
          )
      ]) == 1
    ])
    error_message = "Both key buckets refuse a put from every principal but this cell's nodes, workers and control process."
  }
  assert {
    condition = alltrue([
      for policy in [aws_s3_bucket_policy.primary["log_keys"].policy, aws_s3_bucket_policy.replica["log_keys"].policy] :
      toset([for statement in jsondecode(policy).Statement : statement.Sid if startswith(statement.Sid, "DenyKey") || startswith(statement.Sid, "DenyUnconditional")]) ==
      toset(["DenyKeyObjectRemoval", "DenyKeyLifecycleRules", "DenyUnconditionalKeyPut", "DenyKeyPutOutsideWriterRoles"]) &&
      one([for statement in jsondecode(policy).Statement : statement.Condition.ArnNotLike["aws:PrincipalArn"] if statement.Sid == "DenyKeyPutOutsideWriterRoles"]) ==
      ["arn:aws:iam::123456789012:role/rtdb.cell-a.*.node"]
    ])
    error_message = "This cell's nodes alone write the log's key buckets."
  }
  assert {
    condition = alltrue([
      for bucket in [
        { arn = aws_s3_bucket.primary_keys.arn, policy = aws_s3_bucket_policy.primary["keys"].policy },
        { arn = aws_s3_bucket.replica_keys.arn, policy = aws_s3_bucket_policy.replica["keys"].policy },
        ] : length([
          for statement in jsondecode(bucket.policy).Statement : statement.Sid if try(
            statement.Sid == "DenyKeyObjectRemoval" && statement.Effect == "Deny" && statement.Principal == "*" &&
            !can(statement.Condition) && toset(statement.Resource) == toset(["${bucket.arn}/*"]) &&
            toset(statement.Action) == toset([
              "s3:DeleteObject*", "s3:PutObject?*", "s3:UpdateObject*", "s3:RestoreObject", "s3:Replicate*",
              "s3:BypassGovernanceRetention",
            ]),
            false,
          )
          ]) == 1 && length([
          for statement in jsondecode(bucket.policy).Statement : statement.Sid if try(
            statement.Sid == "DenyUnconditionalKeyPut" && statement.Effect == "Deny" && statement.Principal == "*" &&
            statement.Condition == { Null = { "s3:if-match" = "true", "s3:if-none-match" = "true" } },
            false,
          )
      ]) == 1
    ])
    error_message = "No principal deletes a key object or rewrites what it carries, and every put is a create or a replacement of the version read."
  }
  assert {
    condition = alltrue([
      for bucket in [
        { arn = aws_s3_bucket.primary_keys.arn, policy = aws_s3_bucket_policy.primary["keys"].policy },
        { arn = aws_s3_bucket.replica_keys.arn, policy = aws_s3_bucket_policy.replica["keys"].policy },
        ] : {
        for statement in jsondecode(bucket.policy).Statement : statement.Sid => {
          roles  = statement.Condition.ArnLike["aws:PrincipalArn"]
          except = statement.NotResource
        } if contains(["DenyWorkerPutOutsideKeyrings", "DenyControlPutOutsideDueSigning"], statement.Sid)
        } == {
        DenyWorkerPutOutsideKeyrings = {
          roles  = ["arn:aws:iam::123456789012:role/rtdb.cell-a.*.worker"]
          except = ["${bucket.arn}/keys/main/keyrings/*"]
        }
        DenyControlPutOutsideDueSigning = {
          roles  = ["arn:aws:iam::123456789012:role/rtdb.cell-a.control"]
          except = ["${bucket.arn}/keys/main/due-signing/v1/cell-a/*"]
        }
      }
    ])
    error_message = "A worker writes keyrings alone and the control process due signing keys alone."
  }
  assert {
    condition = alltrue([
      for bucket in [
        { arn = aws_s3_bucket.primary_keys.arn, policy = aws_s3_bucket_policy.primary["keys"].policy },
        { arn = aws_s3_bucket.replica_keys.arn, policy = aws_s3_bucket_policy.replica["keys"].policy },
        ] : length([
          for statement in jsondecode(bucket.policy).Statement : statement.Sid if try(
            statement.Sid == "DenyKeyLifecycleRules" && statement.Effect == "Deny" && statement.Principal == "*" &&
            !can(statement.Condition) && statement.Resource == [bucket.arn] &&
            statement.Action == ["s3:PutLifecycleConfiguration"],
            false,
          )
      ]) == 1
      ]) && !strcontains(aws_s3_bucket_policy.primary["data"].policy, "s3:PutLifecycleConfiguration") && !strcontains(
      aws_s3_bucket_policy.replica["history"].policy, "s3:PutLifecycleConfiguration",
    )
    error_message = "Nobody sets a lifecycle rule, which could expire keys, on a key bucket."
  }
  # The boundary restates no grant, and the role that applies the module can still change or remove the policy.
  assert {
    condition = alltrue(flatten([
      for statement in flatten(values(local.key_write_boundary)) : [
        statement.Effect == "Deny",
        [for action in statement.Action : !strcontains(action, "Bucket") && action != "s3:*"],
      ]
    ]))
    error_message = "The key write boundary only denies, and never the bucket policy itself."
  }
}

run "nothing_static_binds_a_declared_loss_operation" {
  command = apply
  variables {
    recovery_partners = [{ cell = "cell-b", account = "111122223333", pool = "recovery" }]
  }

  assert {
    condition = length([
      for statement in jsondecode(aws_s3_bucket_policy.replica["history"].policy).Statement : statement.Sid
      if try(statement.Effect == "Allow" && statement.Principal.AWS == aws_iam_role.declared_loss_reader[0].arn, false) ||
      can(statement.Condition.DateLessThan) || can(statement.Condition.DateGreaterThanEquals)
    ]) == 0
    error_message = "The history bucket names no operation's prefix or expiry; each reader session policy alone carries them."
  }

  assert {
    condition = length([
      for statement in jsondecode(aws_kms_replica_key.domain.policy).Statement : statement.Sid
      if strcontains(statement.Sid, "DeclaredLoss") || can(statement.Condition.DateLessThan)
    ]) == 0
    error_message = "The domain-key replica grants the reader nothing per operation; it decrypts through its own identity grant."
  }
}

run "only_the_commissioned_partners_designated_nodes_assume_the_declared_loss_reader" {
  command = apply
  variables {
    recovery_partners = [
      { cell = "cell-b", account = "111122223333", pool = "recovery" },
      { cell = "cell-c", account = "444455556666", pool = "rescue" },
    ]
  }

  assert {
    condition = (
      aws_iam_role.declared_loss_reader[0].name == "cell-a" &&
      aws_iam_role.declared_loss_reader[0].path == "/rtdb-loss/" &&
      aws_iam_role.declared_loss_reader[0].max_session_duration == 3600
    )
    error_message = "The source's reader is `role/rtdb-loss/<cell>`, the name that the partner checks."
  }

  assert {
    condition = (
      jsondecode(output.recovery_partner_endpoint).cell == var.cell && jsondecode(output.recovery_partner_endpoint).account == "123456789012" &&
      jsondecode(output.recovery_partner_endpoint).domain == var.storage.domain &&
      jsondecode(output.recovery_partner_endpoint).witness_table == aws_dynamodb_table.recovery_witness.name &&
      jsondecode(output.recovery_partner_endpoint).history_bucket == aws_s3_bucket.recovery_history.bucket &&
      jsondecode(output.recovery_partner_endpoint).replica_key_bucket == aws_s3_bucket.replica_keys.bucket &&
      jsondecode(output.recovery_partner_endpoint).replica_kms_key_arn == aws_kms_replica_key.domain.arn &&
      jsondecode(output.recovery_partner_endpoint).reader_role_arn == aws_iam_role.declared_loss_reader[0].arn &&
      jsondecode(output.recovery_partner_endpoint).pool_signers == {}
    )
    error_message = "A partner takes its recovery_source from the source cell's one output."
  }

  assert {
    condition = jsondecode(aws_iam_role.declared_loss_reader[0].assume_role_policy).Statement == [
      {
        Sid       = "PartnerDesignatedNode0"
        Effect    = "Allow"
        Principal = { AWS = "arn:aws:iam::111122223333:root" }
        Action    = ["sts:AssumeRole"]
        Condition = {
          ArnEquals    = { "aws:PrincipalArn" = "arn:aws:iam::111122223333:role/rtdb.cell-b.recovery.node" }
          StringEquals = { "aws:PrincipalAccount" = "111122223333", "aws:PrincipalTag/rtdb_pool" = "recovery" }
          StringLike   = { "sts:RoleSessionName" = "rtdb-loss-*" }
        }
      },
      {
        Sid       = "PartnerDesignatedNode1"
        Effect    = "Allow"
        Principal = { AWS = "arn:aws:iam::444455556666:root" }
        Action    = ["sts:AssumeRole"]
        Condition = {
          ArnEquals    = { "aws:PrincipalArn" = "arn:aws:iam::444455556666:role/rtdb.cell-c.rescue.node" }
          StringEquals = { "aws:PrincipalAccount" = "444455556666", "aws:PrincipalTag/rtdb_pool" = "rescue" }
          StringLike   = { "sts:RoleSessionName" = "rtdb-loss-*" }
        }
      },
    ]
    error_message = "Each partner's designated node role alone, from its own account with its pool tag and a loss session name, assumes the reader."
  }

  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.declared_loss_reader[0].policy).Statement : statement.Sid] ==
      ["ReadDeclaredLossHistory", "ListDeclaredLossHistory", "DecryptDeclaredLossHistory"] &&
      alltrue([
        for statement in jsondecode(aws_iam_role_policy.declared_loss_reader[0].policy).Statement :
        contains([["s3:GetObject"], ["s3:ListBucket"], ["kms:Decrypt"]], statement.Action)
      ]) &&
      jsondecode(aws_iam_role_policy.declared_loss_reader[0].policy).Statement[2].Resource == aws_kms_replica_key.domain.arn
    )
    error_message = "The reader's own grants are history reads, the history listing and Decrypt through S3 for the history bucket, which each session narrows to its prefix and expiry."
  }

  assert {
    condition = (
      one([
        for statement in jsondecode(aws_s3_bucket_policy.replica["history"].policy).Statement : statement
        if statement.Sid == "DenyHistoryOutsideNodeRoles"
        ]).Condition.ArnNotLike["aws:PrincipalArn"] == [
        "arn:aws:iam::123456789012:role/rtdb.cell-a.*.node", "arn:aws:iam::123456789012:role/rtdb-loss/cell-a",
      ] &&
      one([
        for statement in jsondecode(aws_s3_bucket_policy.replica["history"].policy).Statement : statement
        if statement.Sid == "DenyDeclaredLossOtherAccess"
      ]).Condition.ArnEquals["aws:PrincipalArn"] == "arn:aws:iam::123456789012:role/rtdb-loss/cell-a" &&
      length([
        for statement in jsondecode(aws_s3_bucket_policy.replica["history"].policy).Statement : statement.Sid
        if startswith(statement.Sid, "DeclaredLoss")
      ]) == 0
    )
    error_message = "The reader reaches the history bucket only to read and list it, and no bucket statement names an operation."
  }
}

run "a_cell_without_recovery_partners_has_no_declared_loss_reader" {
  command = apply
  assert {
    condition     = length(aws_iam_role.declared_loss_reader) == 0 && length(aws_iam_role_policy.declared_loss_reader) == 0 && output.recovery_partner_endpoint == null
    error_message = "With no commissioned partner no other Cell can assume a reader of this Cell's history."
  }
}

run "the_cell_rejects_a_replica_in_the_primary_region" {
  command = plan
  providers = {
    aws          = aws
    aws.replica  = aws
    aws.member_1 = aws.member_1
    aws.member_2 = aws.member_2
    aws.member_3 = aws.member_3
    aws.member_4 = aws.member_4
  }
  variables {
    recovery_region = "eu-north-1"
  }
  expect_failures = [aws_kms_replica_key.domain, aws_dynamodb_table.recovery_witness]
}

run "the_cell_rejects_a_replica_outside_the_recovery_region" {
  command = plan
  variables {
    recovery_region = "us-east-1"
  }
  expect_failures = [aws_kms_replica_key.domain]
}

run "the_issuer_reads_home_membership_and_pool_domain_without_write_access" {
  command = apply

  assert {
    condition = (
      toset([for name in keys(one(aws_lambda_function.issuer[0].environment).variables) : name if startswith(name, "RTDB_ISSUER_")]) == toset([
        "RTDB_ISSUER_ACCOUNT", "RTDB_ISSUER_REGISTERS_BUCKET", "RTDB_ISSUER_CELL",
        "RTDB_ISSUER_STORAGE_DOMAIN", "RTDB_ISSUER_CA_ARN", "RTDB_ISSUER_CLIENT_DOMAIN",
      ]) &&
      one(aws_lambda_function.issuer[0].environment).variables.RTDB_ISSUER_CLIENT_DOMAIN == "cell-a.example.com" &&
      one(aws_lambda_function.issuer[0].environment).variables.RTDB_ISSUER_ACCOUNT == local.account &&
      one(aws_lambda_function.issuer[0].environment).variables.RTDB_ISSUER_REGISTERS_BUCKET == aws_s3_bucket.registers.bucket &&
      one(aws_lambda_function.issuer[0].environment).variables.RTDB_ISSUER_STORAGE_DOMAIN == var.storage.domain &&
      alltrue([
        for grant in jsondecode(one(aws_iam_role_policy.issuer).policy).Statement :
        alltrue([for action in flatten([grant.Action]) : contains([
          "acm-pca:IssueCertificate", "acm-pca:GetCertificate", "logs:CreateLogStream", "logs:PutLogEvents", "s3:GetObject",
        ], action)])
      ]) &&
      alltrue([for sid in ["ReadMemberAccount", "ReadIssuerPoolDomain"] :
        contains([for grant in jsondecode(one(aws_iam_role_policy.issuer).policy).Statement : grant.Sid], sid)
      ])
    )
    error_message = "The issuer needs only cell identity settings, admission record reads, certificate issuance and logging."
  }
}

run "a_supplied_identity_is_the_trust_anchor" {
  command = apply
  variables {
    issuer = null
    identity = {
      url          = "https://issuer.lambda-url.eu-north-1.on.aws/"
      function_arn = "arn:aws:lambda:eu-north-1:123456789012:function:cell-a-issuer"
      ca_arn       = "arn:aws:acm-pca:eu-north-1:123456789012:certificate-authority/11111111-1111-1111-1111-111111111111"
      ca_trust_pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
    }
  }
  assert {
    condition = (
      output.ca_bundle == "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----" &&
      local.pool_contract.process.trust == output.ca_bundle &&
      length(aws_lambda_function.issuer) == 0
    )
    error_message = "A supplied identity's CA is every process's trust anchor, and the cell creates no issuer."
  }
}

run "retirement_keeps_the_inclusive_millisecond" {
  command = plan
  variables {
    retired_ca_pem = [{
      pem        = "-----BEGIN CERTIFICATE-----\nformer\n-----END CERTIFICATE-----"
      retired_at_ms = 1772366400999
    }]
  }
  assert {
    condition     = local.retirement_times["1772366400999"] == "2026-03-01T12:00:00.999Z"
    error_message = "The RTDB historical cutoff must preserve the inclusive millisecond."
  }
}

run "a_retired_ca_states_when_it_was_retired" {
  command = plan
  variables {
    retired_ca_pem = [{ pem = "-----BEGIN CERTIFICATE-----\nformer\n-----END CERTIFICATE-----", retired_at_ms = 1772366400 }]
  }
  expect_failures = [var.retired_ca_pem]
}

run "the_edge_serves_every_pool_under_one_wildcard_name" {
  command = apply
  assert {
    condition = (
      one(aws_route53_record.ingress).name == "*.cell-a.example.com" &&
      one(aws_route53_record.ingress).type == "AAAA" &&
      one(one(aws_route53_record.ingress).alias).name == aws_lb.ingress.dns_name &&
      one(one(aws_route53_record.ingress).alias).zone_id == aws_lb.ingress.zone_id &&
      aws_lb_target_group.ingress.ip_address_type == "ipv6" &&
      aws_lb.ingress.ip_address_type == "dualstack" &&
      alltrue([for index, subnet in var.serving_network.nlb_subnet_ids : data.aws_subnet.serving["nlb/${index}"].id == subnet]) &&
      output.ingress_endpoint.host == "cell-a.example.com" &&
      aws_security_group.store_client.vpc_id == var.vpc_id &&
      local.pool_contract.network.client_hostname == "cell-a.example.com"
    )
    error_message = "Every pool's client name resolves to the edge over IPv6."
  }
  assert {
    condition = (
      strcontains(aws_ecs_task_definition.ingress.container_definitions, "cell: cell-a") &&
      jsondecode(aws_ecs_task_definition.ingress.container_definitions)[0].image == var.image
    )
    error_message = "The edge runs the cell's image as an ingress process of the cell."
  }
}

run "the_edge_admits_only_store_clients_on_one_client_port" {
  command = apply
  assert {
    condition = (
      aws_lb.ingress.internal &&
      aws_lb.ingress.enforce_security_group_inbound_rules_on_private_link_traffic == "on" &&
      length(aws_vpc_endpoint_service.store) == 0 && output.ingress_endpoint.private_link == null &&
      toset(aws_lb.ingress.security_groups) == toset([aws_security_group.nlb.id]) &&
      output.ingress_endpoint.store_client_security_group_id == aws_security_group.store_client.id &&
      aws_security_group.store_client.vpc_id == var.serving_network.vpc_id &&
      one(aws_ecs_service.ingress.network_configuration).security_groups == toset([aws_security_group.role["ingress"].id]) &&
      output.ingress_endpoint.port == 5432 &&
      aws_lb_listener.ingress.port == 5432 && aws_lb_listener.ingress.protocol == "TCP" &&
      aws_lb_target_group.ingress.port == 5432 &&
      one(aws_ecs_service.ingress.load_balancer).container_port == 5432 &&
      one(jsondecode(aws_ecs_task_definition.ingress.container_definitions)[0].portMappings).containerPort == 5432 &&
      yamldecode(local.ingress_process).process.ingress.listen == "[::]:5432" &&
      aws_vpc_security_group_egress_rule.store_client.security_group_id == aws_security_group.store_client.id &&
      aws_vpc_security_group_egress_rule.store_client.referenced_security_group_id == aws_security_group.nlb.id &&
      aws_vpc_security_group_ingress_rule.nlb.security_group_id == aws_security_group.nlb.id &&
      aws_vpc_security_group_ingress_rule.nlb.referenced_security_group_id == aws_security_group.store_client.id &&
      aws_vpc_security_group_egress_rule.nlb.security_group_id == aws_security_group.nlb.id &&
      aws_vpc_security_group_egress_rule.nlb.referenced_security_group_id == aws_security_group.role["ingress"].id &&
      aws_vpc_security_group_ingress_rule.ingress.security_group_id == aws_security_group.role["ingress"].id &&
      aws_vpc_security_group_ingress_rule.ingress.referenced_security_group_id == aws_security_group.nlb.id &&
      alltrue([for rule in [
        aws_vpc_security_group_egress_rule.store_client, aws_vpc_security_group_ingress_rule.nlb,
        aws_vpc_security_group_egress_rule.nlb, aws_vpc_security_group_ingress_rule.ingress,
        ] : rule.from_port == 5432 && rule.to_port == 5432 && rule.ip_protocol == "tcp" &&
        rule.prefix_list_id == null && rule.cidr_ipv4 == null && rule.cidr_ipv6 == null
      ])
    )
    error_message = "Only store_client reaches the NLB and only the NLB reaches the task on TCP 5432."
  }
  assert {
    condition = (
      toset([for rule in values(aws_vpc_security_group_ingress_rule.peer) : rule.prefix_list_id]) == toset(values(var.trusted_prefix_lists)) &&
      toset([for rule in values(aws_vpc_security_group_ingress_rule.control_trusted) : rule.prefix_list_id]) == toset(values(var.trusted_prefix_lists))
    )
    error_message = "Home peer and control listeners admit the same trusted ranges."
  }
  assert {
    condition = length(aws_vpc_security_group_egress_rule.role_aws_https) == length(aws_security_group.role) && alltrue([
      for rule in aws_vpc_security_group_egress_rule.role_aws_https :
      rule.cidr_ipv4 == "0.0.0.0/0" && rule.ip_protocol == "tcp" && rule.from_port == 443 && rule.to_port == 443
    ])
    error_message = "Each role has only the local AWS HTTPS egress rule for IPv4."
  }
}

run "operators_use_only_the_dedicated_port_and_issuance_role" {
  command = plan
  variables {
    operator_principals = { alice = ["arn:aws:iam::123456789012:role/team"] }
    control_tasks       = { operator_security_group_ids = ["sg-0123456789abcdef0"] }
  }
  assert {
    condition = (
      yamldecode(local.control_settings).process.control.operator == "[::]:3006" &&
      yamldecode(local.control_settings).process.control.peer == "[::]:3001" &&
      aws_vpc_security_group_ingress_rule.control["sg-0123456789abcdef0"].from_port == local.operator_port &&
      aws_vpc_security_group_ingress_rule.control["sg-0123456789abcdef0"].to_port == local.operator_port &&
      aws_iam_role.operator["alice"].name == "rtdb.cell-a.operator.alice" &&
      length(jsondecode(aws_iam_role.control.assume_role_policy).Statement) == 1 &&
      !strcontains(aws_iam_role.control.assume_role_policy, "role/team")
    )
    error_message = "Named operators must use separate roles and a separate listener."
  }
}

run "the_control_process_registers_the_deployments_assignment_root_at_genesis" {
  command = apply
  variables {
    assignment_root = { kms_key_arn = "arn:aws:kms:eu-north-1:123456789012:key/11111111-1111-4111-8111-111111111111" }
  }
  assert {
    condition = (
      data.aws_kms_public_key.assignment[0].key_id == "arn:aws:kms:eu-north-1:123456789012:key/11111111-1111-4111-8111-111111111111" &&
      yamldecode(replace(one([
        for entry in one(jsondecode(aws_ecs_task_definition.control.container_definitions)).environment :
        entry.value if entry.name == "RTDB_PROCESS"
      ]), "!UserList ", "")).process.control.assignmentRoot == "MCowBQYDK2VwAyEA11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo="
    )
    error_message = "The control process's section carries the public half of the cell's KMS assignment key, read from KMS."
  }
  assert {
    condition = (
      aws_ecs_task_definition.control.task_role_arn == aws_iam_role.control.arn &&
      aws_ecs_service.control.desired_count == 2 &&
      one(aws_ecs_service.control.network_configuration).security_groups == toset([aws_security_group.role["control"].id])
    )
    error_message = "The control service runs its replicas under the control role, in the control security group."
  }
  assert {
    condition = (
      length(aws_vpc_security_group_ingress_rule.control) == length(var.control_tasks.operator_security_group_ids) &&
      alltrue([for k in keys(aws_vpc_security_group_ingress_rule.control) : contains(var.control_tasks.operator_security_group_ids, k)]) &&
      toset([for rule in values(aws_vpc_security_group_ingress_rule.control_trusted) : rule.prefix_list_id]) == toset(values(var.trusted_prefix_lists)) &&
      alltrue([for rule in values(aws_vpc_security_group_ingress_rule.peer) : rule.prefix_list_id == var.trusted_prefix_lists.ipv6])
    )
    error_message = "Control admits its configured operator groups and trusts the same IPv6 prefixes as the peer listener."
  }
  assert {
    condition     = length(jsondecode(aws_iam_role.control.assume_role_policy).Statement) == 1
    error_message = "Only Control tasks assume the control role."
  }
}

run "commissioned_databases_publish_the_ids_and_routes_passed_to_control" {
  command = apply
  variables {
    genesis_pools = {
      system = { pool = "pool-a", namespace = "core" }
      user   = { pool = "pool-b", namespace = "app" }
    }
    genesis_databases = [
      { role = "index_worker", pool_class = "system", statement = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a" },
      { role = "index_worker", pool_class = "user", statement = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a" },
      {
        role                    = "maintenance"
        pool_class              = "system"
        statement               = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a"
        creator                 = { subject = "maintenance-owner", incarnation = "01010101-0101-0101-0101-010101010101" }
        stale_work_bound_micros = 2592000000000
        tenant_grants = [{
          kind       = "capability_key"
          cell       = "production"
          key_digest = "abababababababababababababababababababababababababababababababab"
        }]
      },
    ]
  }
  assert {
    condition = (
      toset(keys(output.ingress_endpoint.databases)) == toset(["index_worker/system", "index_worker/user", "maintenance/system"]) &&
      output.ingress_endpoint.databases["index_worker/system"].name == "genesis.core.index_worker" &&
      output.ingress_endpoint.databases["index_worker/system"].pool == "pool-a" &&
      output.ingress_endpoint.databases["index_worker/user"].name == "genesis.app.index_worker" &&
      output.ingress_endpoint.databases["index_worker/user"].database_id == random_uuid.genesis_database["index_worker/app"].result &&
      output.ingress_endpoint.databases["index_worker/user"].pool == "pool-b" &&
      length(toset([for database in values(output.ingress_endpoint.databases) : database.database_id])) == 3 &&
      alltrue([for database in values(output.ingress_endpoint.databases) :
        can(regex("^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$", database.database_id))
      ])
    )
    error_message = "A commissioned role and class pair has its own UUID, valid database name and initial route."
  }
  assert {
    condition = toset([for entry in yamldecode(replace(one([
      for entry in one(jsondecode(aws_ecs_task_definition.control.container_definitions)).environment :
      entry.value if entry.name == "RTDB_PROCESS"
      ]), "!UserList ", "")).process.control.genesisDatabases : jsonencode(entry)]) == toset([
      for database in values(output.ingress_endpoint.databases) :
      jsonencode(merge({
        databaseId           = database.database_id
        name                 = database.name
        pool                 = database.pool
        access = merge({ state = "granted" }, database.name == "genesis.core.maintenance" ? {
          subject = "maintenance-owner", incarnation = "01010101-0101-0101-0101-010101010101"
          } : {
          subject = "rtdb", incarnation = "00000000-0000-0000-0000-000000000000"
        })
        statement            = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a"
        staleWorkBoundMicros = database.name == "genesis.core.maintenance" ? 2592000000000 : null
        }, database.name == "genesis.core.maintenance" ? {
        tenantGrants = [{
          kind       = "capability_key"
          cell       = "production"
          key_digest = "abababababababababababababababababababababababababababababababab"
        }]
      } : {}))
    ])
    error_message = "Control receives the same UUID, name and initial pool that callers receive."
  }
}

run "reordering_the_declarations_preserves_every_id" {
  command = plan
  variables {
    genesis_pools = {
      system = { pool = "pool-a", namespace = "core" }
      user   = { pool = "pool-b", namespace = "app" }
    }
    genesis_databases = [
      { role = "maintenance", pool_class = "system", statement = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a" },
      { role = "index_worker", pool_class = "user", statement = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a" },
      { role = "index_worker", pool_class = "system", statement = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a" },
    ]
  }
  assert {
    condition     = output.ingress_endpoint.databases == run.commissioned_databases_publish_the_ids_and_routes_passed_to_control.ingress_endpoint.databases
    error_message = "The database IDs are keyed by role and pool class across applies."
  }
}

run "reject_duplicate_genesis_pairs" {
  command = plan
  variables {
    genesis_pools = { system = { pool = "pool-a", namespace = "core" } }
    genesis_databases = [
      { role = "index_worker", pool_class = "system", statement = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a" },
      { role = "index_worker", pool_class = "system", statement = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a" },
    ]
  }
  expect_failures = [var.genesis_databases]
}

run "reject_a_short_birth_statement" {
  command = plan
  variables {
    genesis_pools     = { system = { pool = "pool-a", namespace = "core" } }
    genesis_databases = [{ role = "index_worker", pool_class = "system", statement = "5a" }]
  }
  expect_failures = [var.genesis_databases]
}

run "reject_a_zero_birth_statement" {
  command = plan
  variables {
    genesis_pools     = { system = { pool = "pool-a", namespace = "core" } }
    genesis_databases = [{ role = "index_worker", pool_class = "system", statement = "0000000000000000000000000000000000000000000000000000000000000000" }]
  }
  expect_failures = [var.genesis_databases]
}

run "reject_genesis_of_a_class_without_an_initial_pool" {
  command = plan
  variables {
    genesis_pools     = { system = { pool = "pool-a", namespace = "core" } }
    genesis_databases = [{ role = "index_worker", pool_class = "archive", statement = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a" }]
  }
  expect_failures = [var.genesis_databases]
}

run "reject_two_genesis_classes_of_one_namespace" {
  command = plan
  variables {
    genesis_pools = {
      system = { pool = "pool-a", namespace = "core" }
      user   = { pool = "pool-b", namespace = "core" }
    }
  }
  expect_failures = [var.genesis_pools]
}

run "reject_a_malformed_genesis_pool_class" {
  command = plan
  variables {
    genesis_pools = { "user/data" = { pool = "pool-a", namespace = "app" } }
  }
  expect_failures = [var.genesis_pools]
}

run "reject_reserved_genesis_pool_names" {
  command = plan
  variables {
    genesis_pools     = { system = { pool = "control", namespace = "core" } }
    genesis_databases = [{ role = "index_worker", pool_class = "system", statement = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a" }]
  }
  expect_failures = [var.genesis_pools]
}

run "a_cell_without_an_assignment_key_registers_no_root_at_genesis" {
  command = apply
  assert {
    condition = (
      length(data.aws_kms_public_key.assignment) == 0 &&
      !strcontains(aws_ecs_task_definition.control.container_definitions, "assignmentRoot")
    )
    error_message = "The control process registers nothing at genesis when the deployment names no assignment key."
  }
}

run "the_assignment_root_must_be_a_signing_key" {
  command = plan
  override_data {
    target = data.aws_kms_public_key.assignment[0]
    values = { key_usage = "ENCRYPT_DECRYPT", customer_master_key_spec = "SYMMETRIC_DEFAULT" }
  }
  variables {
    assignment_root = { kms_key_arn = "arn:aws:kms:eu-north-1:123456789012:key/11111111-1111-4111-8111-111111111111" }
  }
  expect_failures = [data.aws_kms_public_key.assignment]
}

# RTDB asks these when it opens the data bucket, and it refuses to start without an answer to each.
run "every_process_can_open_the_data_bucket" {
  command = apply
  assert {
    condition = alltrue([for role in ["node", "worker", "follower"] :
      length([for statement in jsondecode(local.pool_contract.storage.grants[role]) : statement
        if statement.Sid == "DataBucketPosture" && statement.Effect == "Allow" && !can(statement.Condition) &&
        toset(statement.Action) == toset(["s3:GetBucketVersioning", "s3:GetBucketObjectLockConfiguration", "s3:GetLifecycleConfiguration"])
      ]) == 1 &&
      length([for statement in jsondecode(local.pool_contract.storage.grants[role]) : statement
        if statement.Sid == "DataList" && statement.Effect == "Allow" && !can(statement.Condition)
      ]) == 1
    ])
    error_message = "Every process reads the data bucket's versioning, Object Lock and lifecycle rules, and may list it."
  }
  assert {
    condition = one([for rule in aws_s3_bucket_lifecycle_configuration.data.rule :
      rule.abort_incomplete_multipart_upload[0].days_after_initiation if rule.status == "Enabled"
    ]) == 1
    error_message = "The data bucket ends incomplete uploads after one day."
  }
}

run "a_read_follower_is_granted_the_nodes_reads_and_no_write" {
  command = apply
  assert {
    condition = alltrue([for statement in jsondecode(local.pool_contract.storage.grants.follower) :
      statement.Effect == "Deny" || !anytrue([for action in flatten([statement.Action]) :
        contains(["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion", "kms:Encrypt", "kms:GenerateDataKey"], action)
      ])
    ])
    error_message = "A read follower is allowed no write, delete or wrap in the data or key buckets."
  }
  assert {
    condition = anytrue([for statement in jsondecode(local.pool_contract.storage.grants.follower) :
      statement.Sid == "FollowersNeverWrite" && statement.Effect == "Deny"
    ])
    error_message = "A read follower's writes and deletes are denied whatever else grants them."
  }
  assert {
    condition = (
      [for statement in jsondecode(local.pool_contract.storage.grants.follower) : statement.Resource if statement.Sid == "KeyObjectsRead"] ==
      [for statement in jsondecode(local.pool_contract.storage.grants.node_keys) : statement.Resource if statement.Sid == "KeyObjectsRead"]
    )
    error_message = "A read follower reads the key objects a node reads."
  }
  assert {
    condition = (
      jsonencode([for statement in jsondecode(local.pool_contract.storage.grants.node_log) :
        { for key, value in statement : key => value if key != "Sid" }
      ]) == jsonencode(jsondecode(module.keepers.client_policies[var.storage.domain].writer)) &&
      jsonencode([for statement in jsondecode(local.pool_contract.storage.grants.follower) :
        { for key, value in statement : key => value if key != "Sid" } if startswith(statement.Sid, "LogClient")
      ]) == jsonencode(jsondecode(module.keepers.client_policies[var.storage.domain].reader)) &&
      alltrue([for statement in jsondecode(local.pool_contract.storage.grants.node_log) :
        alltrue([for resource in statement.Resource : !startswith(resource, "arn:aws:s3:::") || anytrue([
          for bucket in concat([local.log_registers_arn], local.log_key_buckets) : resource == bucket || startswith(resource, "${bucket}/")
        ])])
      ])
    )
    error_message = "A node uses the stores of the log by Logkeeper's own statements, and a read follower has the reads among them."
  }
  assert {
    condition = jsonencode(jsondecode(aws_iam_role_policy.control_registers.policy).Statement) == jsonencode(concat(
      local.registers_policy.control,
      jsondecode(module.keepers.client_policies[var.storage.domain].control),
    ))
    error_message = "Control must receive RTDB's register grants and Logkeeper's unchanged statements, including their Sids and conditions."
  }
  assert {
    condition = (
      local.pool_contract.network.security_groups.follower == aws_security_group.role["follower"].id &&
      local.pool_contract.process.execution_roles.follower == aws_iam_role.execution["follower"].arn &&
      aws_vpc_security_group_ingress_rule.follower.referenced_security_group_id == aws_security_group.role["node"].id
    )
    error_message = "A pool's followers share the cell's follower security group and execution role, and only nodes reach their peer listener."
  }
}

run "the_recovery_witness_is_one_strongly_consistent_table_across_three_regions" {
  command = plan
  assert {
    condition = (
      aws_dynamodb_table.recovery_witness.hash_key == "key" &&
      aws_dynamodb_table.recovery_witness.billing_mode == "PAY_PER_REQUEST" &&
      one(aws_dynamodb_table.recovery_witness.replica).region_name == "eu-west-1" &&
      one(aws_dynamodb_table.recovery_witness.replica).consistency_mode == "STRONG" &&
      one(aws_dynamodb_table.recovery_witness.global_table_witness).region_name == "eu-central-1" &&
      length(aws_dynamodb_table.recovery_witness.local_secondary_index) == 0 &&
      length(aws_dynamodb_table.recovery_witness.global_secondary_index) == 0
    )
    error_message = "The witness is a key-only MRSC table with a recovery-region replica and a third-region witness."
  }
  assert {
    condition = alltrue([
      for statement in jsondecode(aws_dynamodb_resource_policy.recovery_witness.policy).Statement :
      statement.Condition.ArnLike["aws:PrincipalArn"] == ["arn:aws:iam::123456789012:role/rtdb.${var.cell}.*.node"]
      if statement.Sid == "WitnessRegistersForCellRoles"
    ])
    error_message = "Only the Cell's nodes read and conditionally write its witness. Its Control sends nothing there."
  }
}

run "the_recovery_witness_needs_a_third_distinct_region" {
  command = plan
  variables {
    witness_region = "eu-west-1"
  }
  expect_failures = [aws_dynamodb_table.recovery_witness]
}

run "commissioned_recovery_partners_read_only_the_source_keys_key_replica_and_witness_replica" {
  command = apply
  variables {
    recovery_partners = [{ cell = "cell-b", account = "111122223333", pool = "recovery" }]
  }

  assert {
    condition = one([
      for statement in jsondecode(aws_s3_bucket_policy.replica["keys"].policy).Statement : statement
      if statement.Sid == "RecoveryPartnersReadSourceKeys"
      ]) == {
      Sid       = "RecoveryPartnersReadSourceKeys"
      Effect    = "Allow"
      Principal = "*"
      Action    = ["s3:GetObject", "s3:GetBucketVersioning"]
      Resource = [
        "${aws_s3_bucket.replica_keys.arn}/keys/main/lineage/*",
        "${aws_s3_bucket.replica_keys.arn}/keys/main/recovery/*",
        aws_s3_bucket.replica_keys.arn,
      ]
      Condition = {
        ArnLike = { "aws:PrincipalArn" = ["arn:aws:iam::111122223333:role/rtdb.cell-b.recovery.node"] }
      }
    }
    error_message = "A partner's designated node alone opens the recovery-region key bucket, and reads only the source lineage keys and bucket generations there."
  }

  assert {
    condition = toset([
      for statement in jsondecode(aws_s3_bucket_policy.replica["keys"].policy).Statement : statement.Sid
      if startswith(statement.Sid, "DenyRecoveryPartners")
    ]) == toset(["DenyRecoveryPartnersOutsideSourceKeys", "DenyRecoveryPartnersOtherKeyAccess"])
    error_message = "Other key objects and every other key-bucket operation are denied to partners regardless of their identity grants."
  }

  assert {
    condition = length(flatten([
      for policy in [aws_s3_bucket_policy.primary["keys"].policy, aws_s3_bucket_policy.primary["data"].policy, aws_s3_bucket_policy.replica["history"].policy] : [
        for statement in jsondecode(policy).Statement : statement.Sid if strcontains(statement.Sid, "RecoveryPartners")
      ]
    ])) == 0
    error_message = "Partners gain nothing on the serving-region buckets or the recovery history bucket."
  }

  assert {
    condition = alltrue([
      for statement in jsondecode(aws_kms_replica_key.domain.policy).Statement :
      statement.Action == ["kms:Decrypt"] &&
      statement.Condition.ArnLike["aws:PrincipalArn"] == ["arn:aws:iam::111122223333:role/rtdb.cell-b.recovery.node"]
      if statement.Effect == "Allow" && startswith(statement.Sid, "RecoveryPartners")
      ]) && toset([
      for statement in jsondecode(aws_kms_replica_key.domain.policy).Statement : statement.Sid
      if startswith(statement.Sid, "RecoveryPartners") || startswith(statement.Sid, "DenyRecoveryPartners")
    ]) == toset(["RecoveryPartnersDecryptSourceEnvelopes", "RecoveryPartnersDecryptSourceKeyHome", "RecoveryPartnersDecryptSourceKeyBucket", "DenyRecoveryPartnersOtherKeyUse"])
    error_message = "A partner's designated node alone uses, and only to decrypt, the domain key's recovery-region replica: this domain's envelopes and the key bucket's objects."
  }

  assert {
    condition = length([
      for statement in jsondecode(aws_kms_key.domain.policy).Statement : statement.Sid if strcontains(statement.Sid, "RecoveryPartners")
    ]) == 0
    error_message = "The serving-region domain key grants partners nothing."
  }

  assert {
    condition = one([
      for statement in jsondecode(aws_dynamodb_resource_policy.recovery_witness_replica.policy).Statement : statement
      if statement.Sid == "WitnessReadsForRecoveryPartners"
      ]) == {
      Sid       = "WitnessReadsForRecoveryPartners"
      Effect    = "Allow"
      Principal = "*"
      Action    = ["dynamodb:GetItem"]
      Resource  = "arn:aws:dynamodb:eu-west-1:123456789012:table/rtdb-test-recovery-witness"
      Condition = {
        ArnLike = { "aws:PrincipalArn" = [
          "arn:aws:iam::111122223333:role/rtdb.cell-b.control",
          "arn:aws:iam::111122223333:role/rtdb.cell-b.recovery.node",
        ] }
      }
    }
    error_message = "A partner's Control and designated node read the recovery-region witness replica with GetItem only."
  }

  assert {
    condition = alltrue([
      for statement in jsondecode(aws_dynamodb_resource_policy.recovery_witness_replica.policy).Statement :
      contains(statement.Condition.ArnNotLike["aws:PrincipalArn"], "arn:aws:iam::111122223333:role/rtdb.cell-b.control") &&
      contains(statement.Condition.ArnNotLike["aws:PrincipalArn"], "arn:aws:iam::111122223333:role/rtdb.cell-b.recovery.node") &&
      !contains(statement.Condition.ArnNotLike["aws:PrincipalArn"], "arn:aws:iam::111122223333:role/rtdb.cell-b.*.node")
      if statement.Sid == "DenyWitnessWritesOutsideCellRoles"
      ]) && alltrue([
      for statement in jsondecode(aws_dynamodb_resource_policy.recovery_witness_replica.policy).Statement :
      contains(statement.Condition.ArnNotLike["aws:PrincipalArn"], "arn:aws:iam::111122223333:role/rtdb.cell-b.control")
      if statement.Sid == "DenyWitnessReadsOutsideCellRolesAndPartners"
    ])
    error_message = "The witness replica denies every partner node role but the designated one every write and admits partner reads."
  }

  assert {
    condition = one([
      for statement in jsondecode(aws_dynamodb_resource_policy.recovery_witness_replica.policy).Statement : statement
      if statement.Sid == "WitnessLossFenceForRecoveryPartnerControls"
      ]) == {
      Sid       = "WitnessLossFenceForRecoveryPartnerControls"
      Effect    = "Allow"
      Principal = "*"
      Action    = ["dynamodb:PutItem"]
      Resource  = "arn:aws:dynamodb:eu-west-1:123456789012:table/rtdb-test-recovery-witness"
      Condition = {
        ArnLike                     = { "aws:PrincipalArn" = ["arn:aws:iam::111122223333:role/rtdb.cell-b.control"] }
        "ForAllValues:StringEquals" = { "dynamodb:LeadingKeys" = ["cell/63656c6c2d61"] }
      }
    }
    error_message = "A partner Control puts only this Cell's witness record, `cell/` and the hex of `cell-a`, where the loss is admitted and the writer fenced."
  }

  assert {
    condition = one([
      for statement in jsondecode(aws_dynamodb_resource_policy.recovery_witness_replica.policy).Statement : statement
      if statement.Sid == "DenyRecoveryPartnerControlsOtherWitnessItems"
      ]) == {
      Sid       = "DenyRecoveryPartnerControlsOtherWitnessItems"
      Effect    = "Deny"
      Principal = "*"
      Action    = ["dynamodb:PutItem"]
      Resource  = "arn:aws:dynamodb:eu-west-1:123456789012:table/rtdb-test-recovery-witness"
      Condition = {
        ArnLike                       = { "aws:PrincipalArn" = ["arn:aws:iam::111122223333:role/rtdb.cell-b.control"] }
        "ForAnyValue:StringNotEquals" = { "dynamodb:LeadingKeys" = ["cell/63656c6c2d61"] }
      }
    }
    error_message = "Every other witness item stays unwritable to a partner Control, whatever its identity grants."
  }

  assert {
    condition = one([
      for statement in jsondecode(aws_dynamodb_resource_policy.recovery_witness_replica.policy).Statement : statement
      if statement.Sid == "WitnessExposuresForRecoveryPartnerNodes"
      ]) == {
      Sid       = "WitnessExposuresForRecoveryPartnerNodes"
      Effect    = "Allow"
      Principal = "*"
      Action    = ["dynamodb:PutItem"]
      Resource  = "arn:aws:dynamodb:eu-west-1:123456789012:table/rtdb-test-recovery-witness"
      Condition = {
        ArnLike                   = { "aws:PrincipalArn" = ["arn:aws:iam::111122223333:role/rtdb.cell-b.recovery.node"] }
        "ForAllValues:StringLike" = { "dynamodb:LeadingKeys" = ["exposure/63656c6c2d61/*"] }
      }
    }
    error_message = "A partner's designated node puts only this Cell's restore exposures, `exposure/` and the hex of `cell-a`."
  }

  assert {
    condition = one([
      for statement in jsondecode(aws_dynamodb_resource_policy.recovery_witness_replica.policy).Statement : statement
      if statement.Sid == "DenyRecoveryPartnerNodesOtherWitnessItems"
      ]) == {
      Sid       = "DenyRecoveryPartnerNodesOtherWitnessItems"
      Effect    = "Deny"
      Principal = "*"
      Action    = ["dynamodb:PutItem"]
      Resource  = "arn:aws:dynamodb:eu-west-1:123456789012:table/rtdb-test-recovery-witness"
      Condition = {
        ArnLike                     = { "aws:PrincipalArn" = ["arn:aws:iam::111122223333:role/rtdb.cell-b.recovery.node"] }
        "ForAnyValue:StringNotLike" = { "dynamodb:LeadingKeys" = ["exposure/63656c6c2d61/*"] }
      }
    }
    error_message = "Every witness item outside this Cell's exposures, its record included, stays unwritable to a partner's designated node."
  }

  assert {
    condition = length([
      for statement in jsondecode(aws_dynamodb_resource_policy.recovery_witness.policy).Statement : statement.Sid
      if strcontains(statement.Sid, "RecoveryPartner") || try(contains(statement.Condition.ArnNotLike["aws:PrincipalArn"], "arn:aws:iam::111122223333:role/rtdb.cell-b.control"), false)
    ]) == 0
    error_message = "The serving-region witness table admits no partner."
  }
}

run "a_cell_without_recovery_partners_grants_no_cross_cell_recovery_reads" {
  command = apply
  assert {
    condition = length(flatten([
      for policy in [
        aws_s3_bucket_policy.replica["keys"].policy, aws_kms_replica_key.domain.policy,
        aws_dynamodb_resource_policy.recovery_witness_replica.policy, aws_dynamodb_resource_policy.recovery_witness.policy,
        ] : [
        for statement in jsondecode(policy).Statement : statement.Sid if strcontains(statement.Sid, "RecoveryPartners")
      ]
    ])) == 0
    error_message = "With no commissioned partner, no other Cell reads this Cell's keys or witness."
  }
}

run "recovery_partners_are_distinct_other_cells_with_their_accounts" {
  command = plan
  variables {
    recovery_partners = [{ cell = "cell-a", account = "111122223333", pool = "recovery" }]
  }
  expect_failures = [var.recovery_partners]
}

run "a_cell_without_a_designated_recovery_node_ships_nothing" {
  command = apply
  assert {
    condition = (
      length(aws_s3_bucket.recovery_serving) == 0 && local.pool_contract.storage.recovery_pool == null &&
      jsondecode(local.pool_contract.storage.grants.recovery_node) == [] &&
      !anytrue([for g in jsondecode(local.pool_contract.storage.grants.node) : startswith(g.Sid, "ServingRecovery")]) &&
      !strcontains(local.pool_contract.process.deployment, "recoveryShipping") &&
      !strcontains(local.pool_contract.process.deployment, "recoveryPartner") &&
      length(aws_iam_role_policy.control_recovery_source) == 0
    )
    error_message = "With no recovery node a Cell renders no shipping, no serving recovery bucket and no recovery grants."
  }
}

run "every_node_of_a_shipping_cell_seals_into_its_encrypted_serving_bucket" {
  command = apply
  variables {
    recovery_node = {
      pool                   = "recovery", class = "standard", width_seconds = 3600, window_seconds = 14400,
      shipper_period_seconds = 600, bucket_period_seconds = 300, history_root = "recovery",
      pool_signers           = { app = { present = "MCowBQYDK2VwAyEA11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo=" } }
    }
  }
  assert {
    condition = (
      local.pool_contract.storage.recovery_pool == "recovery" &&
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.recoveryShipping.pool == "recovery" &&
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.recoveryShipping.class == "standard" &&
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.recoveryShipping.servingBucket == aws_s3_bucket.recovery_serving[0].bucket &&
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.recoveryShipping.historyRoot == "recovery" &&
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.recoveryShipping.poolSigners.app.present == var.recovery_node.pool_signers.app.present &&
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.domain == "main" &&
      !strcontains(local.pool_contract.process.deployment, "maxUncoveredCommits") &&
      !strcontains(local.pool_contract.process.deployment, "recoveryPartner")
    )
    error_message = "Every process's document names recoveryShipping, its designated pool and its serving bucket."
  }
  assert {
    condition = (
      one(one(aws_s3_bucket_server_side_encryption_configuration.recovery_serving[0].rule).apply_server_side_encryption_by_default).sse_algorithm == "aws:kms" &&
      one(one(aws_s3_bucket_server_side_encryption_configuration.recovery_serving[0].rule).apply_server_side_encryption_by_default).kms_master_key_id == aws_kms_key.domain.arn &&
      aws_s3_bucket_public_access_block.recovery_serving[0].restrict_public_buckets
    )
    error_message = "The serving recovery bucket is private and encrypted under the domain key."
  }
  assert {
    condition = length([
      for statement in jsondecode(aws_s3_bucket_policy.recovery_serving[0].policy).Statement : statement.Sid
      if try(
        statement.Sid == "DenyServingRecoveryOutsideNodeRoles" && statement.Effect == "Deny" &&
        statement.Condition.ArnNotLike["aws:PrincipalArn"] == ["arn:aws:iam::123456789012:role/rtdb.${var.cell}.*.node"],
        false,
      )
    ]) == 1
    error_message = "Every principal but the Cell's node roles is denied the serving recovery bucket."
  }
  assert {
    condition = {
      for statement in jsondecode(aws_s3_bucket_policy.recovery_serving[0].policy).Statement :
      statement.Sid => jsonencode([statement.Effect, statement.Principal, statement.Action, statement.Resource, try(statement.Condition, null)])
      if contains(["DenyInsecureTransport", "DenyServingRecoveryCopies"], statement.Sid)
      } == {
      DenyInsecureTransport = jsonencode([
        "Deny", "*", ["s3:*"], [aws_s3_bucket.recovery_serving[0].arn, "${aws_s3_bucket.recovery_serving[0].arn}/*"],
        { Bool = { "aws:SecureTransport" = "false" } },
      ])
      DenyServingRecoveryCopies = jsonencode([
        "Deny", "*",
        ["s3:PutReplicationConfiguration", "s3:PutBucketVersioning", "s3:PutBucketObjectLockConfiguration"],
        [aws_s3_bucket.recovery_serving[0].arn], null,
      ])
    }
    error_message = "The serving recovery bucket takes no request without TLS and keeps no replica, version or lock."
  }
  assert {
    condition = {
      for statement in jsondecode(aws_s3_bucket_policy.recovery_serving[0].policy).Statement : statement.Sid => jsonencode(statement.Condition)
      if statement.Effect == "Deny" && strcontains(jsonencode(try(statement.Condition, {})), "s3:x-amz-server-side-encryption")
      } == {
      DenyServingRecoveryOtherEncryption = jsonencode({
        StringNotEqualsIfExists = { "s3:x-amz-server-side-encryption" = "aws:kms" }
        Null                    = { "s3:x-amz-server-side-encryption" = "false" }
      })
      DenyServingRecoveryOtherKey = jsonencode({
        StringNotEqualsIfExists = { "s3:x-amz-server-side-encryption-aws-kms-key-id" = aws_kms_key.domain.arn }
        Null                    = { "s3:x-amz-server-side-encryption-aws-kms-key-id" = "false" }
      })
      DenyServingRecoveryEncryptionWithoutDomainKey = jsonencode({
        StringEquals = { "s3:x-amz-server-side-encryption" = "aws:kms" }
        Null         = { "s3:x-amz-server-side-encryption-aws-kms-key-id" = "true" }
      })
      DenyServingRecoveryCustomerKeys = jsonencode({
        Null = { "s3:x-amz-server-side-encryption-customer-algorithm" = "false" }
      })
    }
    error_message = "A serving recovery put without encryption headers takes the bucket's KMS default; one that names another encryption or key is denied."
  }
  assert {
    condition = (
      toset([for g in jsondecode(local.pool_contract.storage.grants.node) : g.Sid if startswith(g.Sid, "ServingRecovery")]) ==
      toset(["ServingRecoveryList", "ServingRecoveryRead", "ServingRecoveryCreateOnly"]) &&
      !anytrue([for g in jsondecode(local.pool_contract.storage.grants.worker) : startswith(g.Sid, "ServingRecovery")]) &&
      jsondecode(local.pool_contract.storage.grants.recovery_node) == []
    )
    error_message = "Every node role, and no worker, seals the databases it holds into the serving recovery bucket; a Cell that is no partner grants its designated node nothing more."
  }
}

run "a_partner_cells_roles_read_only_their_commissioned_source" {
  command = apply
  variables {
    recovery_node = {
      pool                   = "recovery", class = "standard", width_seconds = 3600, window_seconds = 14400,
      shipper_period_seconds = 600, bucket_period_seconds = 300, history_root = "recovery",
      pool_signers           = { app = { present = "MCowBQYDK2VwAyEA11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo=" } }
    }
    recovery_source = jsonencode({
      cell                = "cell-b"
      account             = "111122223333"
      domain              = "source"
      witness_table       = "rtdb-cell-b-witness"
      history_bucket      = "rtdb-cell-b-history-111122223333-eu-north-1"
      replica_key_bucket  = "rtdb-cell-b-keys-111122223333-eu-north-1"
      replica_kms_key_arn = "arn:aws:kms:eu-north-1:111122223333:key/mrk-1111"
      reader_role_arn     = "arn:aws:iam::111122223333:role/rtdb-loss/cell-b"
      pool_signers        = { app = { present = "MCowBQYDK2VwAyEAPUAXw+hDiVqStwqnTRt+vJyYLM8uxJaMwM1V8Sr0Zgw=", former = ["MCowBQYDK2VwAyEA/FHNjmIYoaONpH7QAjDwWAgW7RO6MwOsXeuRFUiQgCU="] } }
    })
  }
  assert {
    condition = (
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.recoveryShipping.pool == "recovery" &&
      !can(yamldecode(local.pool_contract.process.deployment).deployment.cloud.recoveryPartner.pool) &&
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.recoveryPartner.sourceCell == "cell-b" &&
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.recoveryPartner.readerRoleArn == jsondecode(var.recovery_source).reader_role_arn &&
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.recoveryPartner.sourcePoolSigners.app.former == jsondecode(var.recovery_source).pool_signers.app.former &&
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.metrics.namespace == "rtdb.metrics"
    )
    error_message = "Every process of a partner Cell names its source Cell and designated pool."
  }
  assert {
    condition = (
      toset([for statement in jsondecode(local.pool_contract.storage.grants.recovery_node) : statement.Sid]) == toset([
        "ReadSourceWitnessReplica", "OpenSourceKeyBucket", "RegisterSourceRestoreExposures", "ReadSourceRecoveryKeys", "DecryptSourceKeyEnvelopes",
        "DecryptSourceKeyHome", "DecryptSourceKeyBucket", "AssumeSourceDeclaredLossReader",
      ]) &&
      alltrue([
        for statement in jsondecode(local.pool_contract.storage.grants.recovery_node) :
        statement.Action != "*" && !contains(flatten([statement.Action]), "s3:PutObject") &&
        (!contains(flatten([statement.Action]), "dynamodb:PutItem") || statement.Sid == "RegisterSourceRestoreExposures")
      ])
    )
    error_message = "The designated node reads the source, registers its restore exposures and assumes its declared-loss reader."
  }
  assert {
    condition = one([
      for statement in jsondecode(local.pool_contract.storage.grants.recovery_node) : statement
      if statement.Sid == "RegisterSourceRestoreExposures"
      ]) == {
      Sid       = "RegisterSourceRestoreExposures"
      Effect    = "Allow"
      Action    = ["dynamodb:PutItem"]
      Resource  = "arn:aws:dynamodb:eu-north-1:111122223333:table/rtdb-cell-b-witness"
      Condition = { "ForAllValues:StringLike" = { "dynamodb:LeadingKeys" = ["exposure/63656c6c2d62/*"] } }
    }
    error_message = "The designated node puts only the source Cell's restore exposures, `exposure/` and the hex of `cell-b`, on the source witness replica in its own region."
  }
  assert {
    condition = (
      [for statement in jsondecode(aws_iam_role_policy.control_recovery_source[0].policy).Statement : statement.Sid] == ["ReadSourceWitnessReplica", "FenceSourceWitnessRecord"] &&
      alltrue([
        for statement in jsondecode(aws_iam_role_policy.control_recovery_source[0].policy).Statement :
        statement.Resource == "arn:aws:dynamodb:eu-north-1:111122223333:table/rtdb-cell-b-witness"
      ]) &&
      jsondecode(aws_iam_role_policy.control_recovery_source[0].policy).Statement[1].Action == ["dynamodb:PutItem"] &&
      jsondecode(aws_iam_role_policy.control_recovery_source[0].policy).Statement[1].Condition ==
      { "ForAllValues:StringEquals" = { "dynamodb:LeadingKeys" = ["cell/63656c6c2d62"] } }
    )
    error_message = "A partner Control reads the source witness replica in its own region and puts only the source Cell's record, `cell/` and the hex of `cell-b`."
  }
}

run "a_recovery_source_names_another_cell" {
  command = plan
  variables {
    recovery_source = jsonencode({
      cell               = "cell-a", account = "111122223333", domain = "source", witness_table = "w", history_bucket = "h",
      replica_key_bucket = "k", replica_kms_key_arn = "arn:aws:kms:eu-north-1:111122223333:key/mrk-1",
      reader_role_arn    = "arn:aws:iam::111122223333:role/rtdb-loss/cell-a", pool_signers = { app = { present = "MCowBQYDK2VwAyEAPUAXw+hDiVqStwqnTRt+vJyYLM8uxJaMwM1V8Sr0Zgw=", former = [] } }
    })
  }
  expect_failures = [var.recovery_source]
}

run "a_recovery_signer_key_is_named_once" {
  command = plan
  variables {
    recovery_node = {
      pool                   = "recovery", class = "standard", width_seconds = 3600, window_seconds = 14400,
      shipper_period_seconds = 600, bucket_period_seconds = 300, history_root = "recovery",
      pool_signers           = { app = { present = "MCowBQYDK2VwAyEA11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo=", former = ["MCowBQYDK2VwAyEA11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo="] } }
    }
  }
  expect_failures = [var.recovery_node]
}

# No run applies a pool: `terraform_data.commissioned_pool` would refuse the next run, which names none.
run "ebs_only_classes_leave_the_pool_on_fargate" {
  command = plan
  variables {
    pools      = { app = { class = "default" } }
    nvme_cache = { pools = ["app"], instance_type = "c7g.xlarge", max_hosts = 72 }
  }
  override_data {
    target = data.aws_ec2_instance_type.cache[0]
    values = { instance_storage_supported = false }
  }
  assert {
    condition     = length(aws_launch_template.cache) == 0 && length(aws_ecs_capacity_provider.cache) == 0
    error_message = "An EBS-only instance type must provision no host fleet."
  }
}

run "cache_hosts_prepare_only_instance_store_before_ecs" {
  command = plan
  variables {
    pools      = { app = { class = "default" } }
    nvme_cache = { pools = ["app"], max_hosts = 72 }
  }
  override_data {
    target = data.aws_ec2_instance_type.cache[0]
    values = {
      instance_storage_supported = true
      supported_architectures    = ["arm64"]
      default_vcpus              = 4
      memory_size                = 8192
    }
  }
  assert {
    condition = (
      aws_autoscaling_group.cache[0].max_size == 72 &&
      strcontains(base64decode(aws_launch_template.cache[0].user_data), "Amazon EC2 NVMe Instance Storage") &&
      strcontains(base64decode(aws_launch_template.cache[0].user_data), "Before=docker.service ecs.service") &&
      strcontains(local.launcher, "--nvme-cache-dir /mnt/rtdb-nvme --nvme-cache-bytes")
    )
    error_message = "Prepare the private instance store before the agent launches tasks and supply both flags together."
  }
}

run "one_cell_runs_its_home_pools" {
  command = plan
  variables {
    pools = {
      app   = { class = "standard" }
      batch = { class = "large", image = "123456789012.dkr.ecr.eu-north-1.amazonaws.com/rtdb@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd" }
    }
    pool_classes  = { standard = {}, large = { node = { memory = 8192 } } }
    genesis_pools = { standard = { pool = "app", namespace = "core" } }
  }
  assert {
    condition = (
      toset(keys(module.pool)) == toset(["app", "batch"]) &&
      module.pool["app"].pool.endpoint == "app.${output.ingress_endpoint.host}" &&
      module.pool["app"].pool.account == "123456789012" &&
      module.pool["batch"].pool.services == { node = "batch-node", worker = "batch-worker", follower = "batch-follower" }
    )
    error_message = "Each entry of pools is one pool in the home account, served under the cell's name."
  }
  assert {
    condition = output.health_outputs.pools == {
      app   = { state = "serving", position = tonumber(null) }
      batch = { state = "serving", position = tonumber(null) }
    }
    error_message = "A pool that runs has no receipt."
  }
  assert {
    condition = toset([
      for rule in flatten([for group in yamldecode(output.alert_rules.rtdb).groups : group.rules]) : rule.expr if rule.alert == "RtdbPoolSilent"
      ]) == toset([for process in ["control/control", "app/node", "app/worker", "batch/node", "batch/worker"] :
      "absent(rtdb_allocator_root_memory_limit_bytes{job=\"rtdb\", rtdb_cell=\"cell-a\", rtdb_pool=\"${split("/", process)[0]}\", rtdb_role=\"${split("/", process)[1]}\"})"
    ])
    error_message = "RtdbPoolSilent watches the nodes and the workers of every declared pool."
  }
}

run "a_member_account_runs_its_pools_through_the_cell" {
  command = plan
  variables {
    serving_network = {
      vpc_id               = "vpc-22222222"
      subnet_ids           = ["subnet-33333333", "subnet-44444444"]
      nlb_subnet_ids       = ["subnet-55555555", "subnet-66666666"]
      member_attachment_id = "tgw-attach-22222222"
    }
    cell_accounts = {
      organization_path                  = "o-abcdefghij/r-abcd/ou-abcd-efghijkl/"
      organization_management_account_id = "456789012345"
    }
    member_transit = {
      home_gateway       = "home"
      home_attachment_id = "tgw-attach-11111111"
      gateways = {
        home = {
          gateway_id     = "tgw-11111111"
          route_table_id = "tgw-rtb-11111111"
          peer_cidrs     = ["fd00:1::/40"]
        }
      }
      peerings = {}
    }
    member_accounts = {
      member_1 = {
        account = "234567890123"
        network = {
          gateway                       = "home"
          vpc_id                        = "vpc-33333333"
          transit_gateway_attachment_id = "tgw-attach-33333333"
          private_subnet_ids            = { eun1-az1 = "subnet-77777777", eun1-az2 = "subnet-88888888" }
          private_route_table_ids       = { tasks = "rtb-33333333" }
        }
        pools = { app = { class = "default" } }
      }
    }
  }
  override_data {
    target = data.aws_ec2_transit_gateway_vpc_attachment.serving[0]
    values = {
      vpc_id             = "vpc-22222222"
      vpc_owner_id       = "234567890123"
      transit_gateway_id = "tgw-11111111"
      ipv6_support       = "enable"
    }
  }
  override_data {
    target = data.aws_subnet.serving
    values = {
      vpc_id                          = "vpc-22222222"
      owner_id                        = "234567890123"
      ipv6_cidr_block                 = "fd00:1:2::/64"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  override_data {
    target = module.member_1["member_1"].module.network.data.aws_subnet.private["eun1-az1"]
    values = {
      availability_zone_id            = "eun1-az1"
      vpc_id                          = "vpc-33333333"
      owner_id                        = "234567890123"
      ipv6_cidr_block                 = "fd00:1:2::/64"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  override_data {
    target = module.member_1["member_1"].module.pool["app"].data.aws_subnet.member["eun1-az1"]
    values = {
      availability_zone_id            = "eun1-az1"
      vpc_id                          = "vpc-33333333"
      owner_id                        = "234567890123"
      ipv6_cidr_block                 = "fd00:1:2::/64"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  override_data {
    target = module.member_1["member_1"].module.network.data.aws_subnet.private["eun1-az2"]
    values = {
      availability_zone_id            = "eun1-az2"
      vpc_id                          = "vpc-33333333"
      owner_id                        = "234567890123"
      ipv6_cidr_block                 = "fd00:1:2::/64"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  override_data {
    target = module.member_1["member_1"].module.pool["app"].data.aws_subnet.member["eun1-az2"]
    values = {
      availability_zone_id            = "eun1-az2"
      vpc_id                          = "vpc-33333333"
      owner_id                        = "234567890123"
      ipv6_cidr_block                 = "fd00:1:2::/64"
      map_public_ip_on_launch         = false
      assign_ipv6_address_on_creation = true
    }
  }
  assert {
    condition     = output.health_outputs.pools == { "m-234567890123-app" = { state = "serving", position = tonumber(null) } }
    error_message = "The cell names a member account's pool after the account."
  }
  assert {
    condition     = length(module.member_1) == 1 && length(module.member_2) == 0 && length(module.member_3) == 0 && length(module.member_4) == 0
    error_message = "An account runs under the provider of its own slot alone."
  }
}

run "a_retired_pool_keeps_its_receipt_and_runs_nothing" {
  command = plan
  variables {
    pools         = { next = { class = "default" } }
    retired_pools = { app = { position = 42 } }
  }
  assert {
    condition = (
      toset(keys(module.pool)) == toset(["next"]) &&
      toset(local.reporting_processes[*].pool) == toset(["control", "next"]) &&
      output.health_outputs.pools["app"] == { state = "retired", position = 42 } &&
      toset(keys(terraform_data.commissioned_pool)) == toset(["app", "next"]) &&
      toset(keys(terraform_data.retired_pool)) == toset(["app"])
    )
    error_message = "A receipt takes the pool's infrastructure away and keeps its name."
  }
}

run "a_pool_cannot_run_beside_its_receipt" {
  command = plan
  variables {
    pools         = { app = { class = "default" } }
    retired_pools = { app = { position = 42 } }
  }
  expect_failures = [var.retired_pools]
}

run "a_home_pool_cannot_take_a_member_pools_name" {
  command = plan
  variables {
    pools = { "m-234567890123-app" = { class = "default" } }
  }
  expect_failures = [var.pools]
}

run "a_member_account_needs_a_provider_slot_and_member_transit" {
  command = plan
  variables {
    member_accounts = {
      other = {
        account = "234567890123"
        network = {
          gateway                       = "home"
          vpc_id                        = "vpc-33333333"
          transit_gateway_attachment_id = "tgw-attach-33333333"
          private_subnet_ids            = {}
          private_route_table_ids       = {}
        }
      }
    }
  }
  expect_failures = [var.member_accounts]
}

run "a_genesis_class_starts_in_a_pool_of_that_class" {
  command = plan
  variables {
    pools         = { app = { class = "default" } }
    genesis_pools = { other = { pool = "app", namespace = "core" } }
  }
  expect_failures = [var.genesis_pools]
}

run "the_capacity_tier_sizes_what_no_input_states" {
  command = plan
  variables {
    capacity_tier = "large"
    ingress_tasks = { max = 16 }
  }
  assert {
    condition = (
      aws_ecs_service.control.desired_count == 3 &&
      aws_appautoscaling_target.ingress.min_capacity == 4 &&
      aws_appautoscaling_target.ingress.max_capacity == 16 &&
      local.keeper_hosts == { per_zone = 3, instance_type = "i8g.xlarge" }
    )
    error_message = "A tier sizes the control, ingress and keeper services, and a stated size replaces the tier's."
  }
}

run "an_unknown_capacity_tier_is_refused" {
  command = plan
  variables {
    capacity_tier = "huge"
  }
  expect_failures = [var.capacity_tier]
}

run "the_cell_refuses_a_provider_of_another_region" {
  command = plan
  variables {
    region = "eu-central-1"
  }
  expect_failures = [aws_ecs_cluster.cell]
}

run "the_keepers_can_admit_a_longer_silence_than_the_nodes_take" {
  command = plan
  variables {
    keepers = merge(var.keepers, { max_q_ms = 20000 })
  }
  assert {
    condition     = yamldecode(local.pool_contract.process.deployment).deployment.cloud.keepers.quietMs == 10000
    error_message = "Raising what the keepers admit leaves the nodes' silence alone."
  }
}

run "every_process_knows_the_operator_whose_word_about_a_store_counts" {
  command = plan
  variables {
    keepers = merge(var.keepers, { operator_key = join("", [for _ in range(32) : "07"]) })
  }
  assert {
    condition = (
      yamldecode(local.deployment).deployment.cloud.keepers.operatorKey == var.keepers.operator_key &&
      yamldecode(local.pool_contract.process.deployment).deployment.cloud.keepers.operatorKey == var.keepers.operator_key &&
      yamldecode(local.deployment).deployment.cloud.domain == local.domain
    )
    error_message = "The deployment names the operator's key as text, also one of digits alone, and what follows it is as before."
  }
}

run "the_cell_refuses_an_operator_key_that_no_process_can_read" {
  command = plan
  variables {
    keepers = merge(var.keepers, { operator_key = join("", [for _ in range(32) : "AB"]) })
  }
  expect_failures = [var.keepers]
}

run "the_keepers_cannot_admit_less_than_the_nodes_take" {
  command = plan
  variables {
    keepers = merge(var.keepers, { max_q_ms = 5000 })
  }
  expect_failures = [var.keepers]
}
