# The cell's identity (SPEC P6, OD-SP13): a managed private CA in short-lived mode and the stateless issuance
# function in front of it. Created when `var.identity` is null; a cell that supplies its own issuance function and CA
# through `var.identity` gets neither.
#
#   task role ─SigV4─► function URL (AWS_IAM) ─► Lambda `bootstrap` (rust/crates/identity-issuer)
#                                                   └─► acm-pca:IssueCertificate, GetCertificate on this CA only
#
# The function maps the caller's assumed-role ARN to `{cell, pool}` (`rtdb.<cell>.<pool>.node` and `.worker` name
# `<pool>`, `rtdb.<cell>.control` names the reserved pool `control`).
# It reads a data pool's storage-domain SAN from the create-only PoolDomain binding.
# It takes the node id from the ECS task id, and issues for T_cert = 24 h with the BlankEndEntityCertificate_APIPassthrough template. Processes
# renew every T_cert/3 = 8 h over the same key.
#
# `var.ca.type` selects the CA: ROOT (the default, for preview cells) is self-signed; SUBORDINATE is signed by
# `ca.parent_arn`, the regional root, so that every cell's certificates verify under one root (P6).

locals {
  own_identity        = var.identity == null
  ca_root             = var.ca.type == "ROOT"
  pca_template        = "arn:${local.partition}:acm-pca:::template"
  issuer_ec2_endpoint = "https://ec2.${local.region}.${local.aws_suffix}"
  # The issuance function signs with SHA256WITHECDSA (identity-aws), so every cell CA, the module's own or a supplied
  # one, has an EC key and signs with it; keepers request their certificates from it with the same algorithm.
  signing_algorithm = "SHA256WITHECDSA"
}

# SHORT_LIVED_CERTIFICATE caps what this CA issues at seven days (T_cert = 24 h fits) and makes it the last CA of its
# hierarchy (hence the PathLen0 subordinate template). It does not cap the CA's own certificate: AWS Private CA does
# not check the validity of root CA certificates, and a subordinate's certificate is issued by its parent under the
# parent's mode ("Understand AWS Private CA CA modes", privateca user guide). `ca.validity_years` (default 10) stands.
resource "aws_acmpca_certificate_authority" "cell" {
  count      = local.own_identity ? 1 : 0
  type       = var.ca.type
  usage_mode = "SHORT_LIVED_CERTIFICATE"
  certificate_authority_configuration {
    key_algorithm     = "EC_prime256v1"
    signing_algorithm = local.signing_algorithm
    subject {
      common_name  = "rtdb ${var.cell} cell"
      organization = "rtdb"
    }
  }
  permanent_deletion_time_in_days = 7
  tags                            = var.tags
}

# The CA's own certificate: self-signed for a root, signed by the regional root for a subordinate.
resource "aws_acmpca_certificate" "cell" {
  count                       = local.own_identity ? 1 : 0
  certificate_authority_arn   = local.ca_root ? aws_acmpca_certificate_authority.cell[0].arn : var.ca.parent_arn
  certificate_signing_request = aws_acmpca_certificate_authority.cell[0].certificate_signing_request
  signing_algorithm           = local.ca_root ? local.signing_algorithm : var.ca.parent_signing_algorithm
  template_arn                = local.ca_root ? "${local.pca_template}/RootCACertificate/V1" : "${local.pca_template}/SubordinateCACertificate_PathLen0/V1"
  validity {
    type  = "YEARS"
    value = var.ca.validity_years
  }
}

resource "aws_acmpca_certificate_authority_certificate" "cell" {
  count                     = local.own_identity ? 1 : 0
  certificate_authority_arn = aws_acmpca_certificate_authority.cell[0].arn
  certificate               = aws_acmpca_certificate.cell[0].certificate
  certificate_chain         = local.ca_root ? null : aws_acmpca_certificate.cell[0].certificate_chain
}

# The function can read membership and pool-domain records, sign with this CA and write to its own log group.
resource "aws_iam_role" "issuer" {
  count = local.own_identity ? 1 : 0
  name  = "${var.name}-issuer"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = var.tags
}

resource "aws_iam_role_policy" "issuer" {
  count = local.own_identity ? 1 : 0
  name  = "rtdb-issuer"
  role  = aws_iam_role.issuer[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      {
        Sid       = "IssueNodeCertificates"
        Effect    = "Allow"
        Action    = "acm-pca:IssueCertificate"
        Resource  = aws_acmpca_certificate_authority.cell[0].arn
        Condition = { StringEquals = { "acm-pca:TemplateArn" = "${local.pca_template}/BlankEndEntityCertificate_APIPassthrough/V1" } }
      },
      {
        Sid      = "FetchNodeCertificates"
        Effect   = "Allow"
        Action   = "acm-pca:GetCertificate"
        Resource = aws_acmpca_certificate_authority.cell[0].arn
      },
      {
        Sid       = "AttestKeeperPlacement"
        Effect    = "Allow"
        Action    = "ec2:DescribeInstances"
        Resource  = "*"
        Condition = { StringEquals = { "aws:RequestedRegion" = local.region } }
      },
      {
        Sid      = "WriteOwnLogs"
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "${aws_cloudwatch_log_group.issuer[0].arn}:*"
      },
    ], local.registers_policy.issuer)
  })
}

# The function's log group, created here so the role needs no `logs:CreateLogGroup` and the retention is ours.
resource "aws_cloudwatch_log_group" "issuer" {
  count             = local.own_identity ? 1 : 0
  name              = "/aws/lambda/${var.name}-issuer"
  retention_in_days = var.issuer_log_retention_days
  tags              = var.tags
}

# The package is a zip whose root holds `bootstrap`, the `rtdb-identity-issuer` binary built for Linux arm64.
resource "aws_lambda_function" "issuer" {
  count            = local.own_identity ? 1 : 0
  function_name    = "${var.name}-issuer"
  role             = aws_iam_role.issuer[0].arn
  runtime          = "provided.al2023"
  handler          = "bootstrap"
  architectures    = ["arm64"]
  filename         = var.issuer.filename
  source_code_hash = filebase64sha256(var.issuer.filename)
  memory_size      = 128
  # Issuance polls GetCertificate for up to 5 s.
  timeout = 15
  environment {
    variables = {
      RTDB_ISSUER_ACCOUNT          = local.account
      RTDB_ISSUER_REGISTERS_BUCKET = aws_s3_bucket.registers.bucket
      RTDB_ISSUER_CELL             = var.cell
      RTDB_ISSUER_STORAGE_DOMAIN   = local.domain
      RTDB_ISSUER_CA_ARN           = aws_acmpca_certificate_authority.cell[0].arn
      RTDB_ISSUER_KEEPER_ROLE      = "${var.name}-keeper"
      RTDB_ISSUER_EC2_ENDPOINT     = local.issuer_ec2_endpoint
      # The Lambda runtime supplies the function role's session; the function selects it explicitly.
      RTDB_AWS_CREDENTIALS  = "supplied"
      RTDB_AWS_HTTPS_CA_PEM = var.aws_https_ca_pem
      RTDB_AWS_HTTPS_ORIGINS = join(" ", [
        "https://acm-pca.${local.region}.${local.aws_suffix}",
        local.issuer_ec2_endpoint,
        "https://${local.s3_primary}",
        "https://${aws_s3_bucket.registers.bucket}.${local.s3_primary}",
      ])
      # The ingress certificate names the wildcard. The pgwire node's certificate names its own pool hostname.
      RTDB_ISSUER_CLIENT_DOMAIN = var.ingress.dns.hostname
    }
  }
  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.issuer[0].name
  }
  # The CA issues only once its own certificate is installed.
  depends_on = [aws_iam_role_policy.issuer, aws_acmpca_certificate_authority_certificate.cell]
  tags       = var.tags
}

resource "aws_lambda_function_url" "issuer" {
  count              = local.own_identity ? 1 : 0
  function_name      = aws_lambda_function.issuer[0].function_name
  authorization_type = "AWS_IAM"
}

# IAM authenticates organization callers. The issuer admits only a caller with an Open account
# record and a task role in that account's pool namespace.
resource "aws_lambda_permission" "member_url" {
  count                  = local.own_identity && var.cell_accounts != null ? 1 : 0
  statement_id           = "OrganizationFunctionUrl"
  action                 = "lambda:InvokeFunctionUrl"
  function_name          = local.issuer_arn
  principal              = "*"
  principal_org_id       = local.member_org
  function_url_auth_type = "AWS_IAM"
}

resource "aws_lambda_permission" "member_invoke" {
  count                    = local.own_identity && var.cell_accounts != null ? 1 : 0
  statement_id             = "OrganizationFunctionUrlInvoke"
  action                   = "lambda:InvokeFunction"
  function_name            = local.issuer_arn
  principal                = "*"
  principal_org_id         = local.member_org
  invoked_via_function_url = true
}

# A supplied identity's CA, read for the trust anchors when no `ca_trust_pem` is given.
data "aws_acmpca_certificate_authority" "supplied" {
  count = try(var.identity.ca_trust_pem == null, false) ? 1 : 0
  arn   = var.identity.ca_arn
}

locals {
  # What every process's identity URL, trust anchors and invoke grant use: `var.identity` when given, else the
  # resources above.
  identity_url = local.own_identity ? aws_lambda_function_url.issuer[0].function_url : var.identity.url
  issuer_arn   = local.own_identity ? aws_lambda_function.issuer[0].arn : var.identity.function_arn
  ca_arn       = local.own_identity ? aws_acmpca_certificate_authority.cell[0].arn : var.identity.ca_arn
  trust = local.own_identity ? join("\n", compact([
    aws_acmpca_certificate_authority_certificate.cell[0].certificate,
    aws_acmpca_certificate_authority_certificate.cell[0].certificate_chain,
    ])) : var.identity.ca_trust_pem != null ? var.identity.ca_trust_pem : join("\n", compact([
    data.aws_acmpca_certificate_authority.supplied[0].certificate,
    data.aws_acmpca_certificate_authority.supplied[0].certificate_chain,
  ]))
}

# A named operator gets only the issuance grant.
resource "aws_iam_role" "operator" {
  for_each = var.operator_principals
  name     = "rtdb.${var.cell}.operator.${each.key}"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { AWS = each.value }, Action = "sts:AssumeRole" }]
  })
  tags = var.tags
}

resource "aws_iam_role_policy" "operator_issuance" {
  for_each = aws_iam_role.operator
  name     = "rtdb-operator-issuance"
  role     = each.value.id
  policy   = jsonencode({ Version = "2012-10-17", Statement = [local.issuance] })
}
