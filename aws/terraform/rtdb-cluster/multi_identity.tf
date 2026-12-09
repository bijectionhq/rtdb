# The cell's identity (SPEC P6, OD-SP13): a managed private CA in short-lived mode and the stateless issuance
# function in front of it. Created when `var.multi.identity` is null; a cell that supplies its own issuance function
# and CA through `var.multi.identity` gets neither.
#
#   task role ─SigV4─► function URL (AWS_IAM) ─► Lambda `bootstrap` (rust/crates/identity-issuer)
#                                                   └─► acm-pca:IssueCertificate, GetCertificate on this CA only
#
# The function maps the caller's assumed-role ARN to `{cell, pool}` (`rtdb.<cell>.<pool>.node` and `.worker` name
# `<pool>`, `rtdb.<cell>.control` names the reserved pool `control`); a certificate names no role. It takes the node
# id from the ECS task id, and issues for T_cert = 24 h with the BlankEndEntityCertificate_APIPassthrough template. Processes
# renew every T_cert/3 = 8 h over the same key.
#
# `var.multi.ca.type` selects the CA: ROOT (the default, for preview cells) is self-signed; SUBORDINATE is signed by
# `ca.parent_arn`, the regional root, so that every cell's certificates verify under one root (P6).

locals {
  multi_certified_units = { for key, unit in local.multi_units : key => unit if unit.role != "ingress" }
  multi_own_identity    = local.multi_services && try(local.multi_config.identity == null, false)
  multi_ca              = try(local.multi_config.ca, null)
  multi_ca_root         = try(local.multi_ca.type == "ROOT", true)
  multi_pca_template    = "arn:${data.aws_partition.current.partition}:acm-pca:::template"
  # The issuance function signs with SHA256WITHECDSA (identity-aws), so every cell CA, the module's own or a supplied
  # one, has an EC key and signs with it; keepers request their certificates from it with the same algorithm.
  multi_signing_algorithm = "SHA256WITHECDSA"
}

# SHORT_LIVED_CERTIFICATE caps what this CA issues at seven days (T_cert = 24 h fits) and makes it the last CA of its
# hierarchy (hence the PathLen0 subordinate template). It does not cap the CA's own certificate: AWS Private CA does
# not check the validity of root CA certificates, and a subordinate's certificate is issued by its parent under the
# parent's mode ("Understand AWS Private CA CA modes", privateca user guide). `ca.validity_years` (default 10) stands.
resource "aws_acmpca_certificate_authority" "multi_cell" {
  count      = local.multi_own_identity ? 1 : 0
  type       = local.multi_ca.type
  usage_mode = "SHORT_LIVED_CERTIFICATE"
  certificate_authority_configuration {
    key_algorithm     = "EC_prime256v1"
    signing_algorithm = local.multi_signing_algorithm
    subject {
      common_name  = "rtdb ${local.multi_config.cell} cell"
      organization = "rtdb"
    }
  }
  permanent_deletion_time_in_days = 7
  tags                            = var.tags
}

# The CA's own certificate: self-signed for a root, signed by the regional root for a subordinate.
resource "aws_acmpca_certificate" "multi_cell" {
  count                       = local.multi_own_identity ? 1 : 0
  certificate_authority_arn   = local.multi_ca_root ? aws_acmpca_certificate_authority.multi_cell[0].arn : local.multi_ca.parent_arn
  certificate_signing_request = aws_acmpca_certificate_authority.multi_cell[0].certificate_signing_request
  signing_algorithm           = local.multi_ca_root ? local.multi_signing_algorithm : local.multi_ca.parent_signing_algorithm
  template_arn                = local.multi_ca_root ? "${local.multi_pca_template}/RootCACertificate/V1" : "${local.multi_pca_template}/SubordinateCACertificate_PathLen0/V1"
  validity {
    type  = "YEARS"
    value = local.multi_ca.validity_years
  }
}

resource "aws_acmpca_certificate_authority_certificate" "multi_cell" {
  count                     = local.multi_own_identity ? 1 : 0
  certificate_authority_arn = aws_acmpca_certificate_authority.multi_cell[0].arn
  certificate               = aws_acmpca_certificate.multi_cell[0].certificate
  certificate_chain         = local.multi_ca_root ? null : aws_acmpca_certificate.multi_cell[0].certificate_chain
}

# The function's own role: it may issue and fetch certificates from this CA, with the passthrough template only, and
# write to its own log group; nothing else (no other CA, no other log group, no log group creation).
resource "aws_iam_role" "multi_issuer" {
  count = local.multi_own_identity ? 1 : 0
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

resource "aws_iam_role_policy" "multi_issuer" {
  count = local.multi_own_identity ? 1 : 0
  name  = "rtdb-issuer"
  role  = aws_iam_role.multi_issuer[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "IssueNodeCertificates"
        Effect    = "Allow"
        Action    = "acm-pca:IssueCertificate"
        Resource  = aws_acmpca_certificate_authority.multi_cell[0].arn
        Condition = { StringEquals = { "acm-pca:TemplateArn" = "${local.multi_pca_template}/BlankEndEntityCertificate_APIPassthrough/V1" } }
      },
      {
        Sid      = "FetchNodeCertificates"
        Effect   = "Allow"
        Action   = "acm-pca:GetCertificate"
        Resource = aws_acmpca_certificate_authority.multi_cell[0].arn
      },
      {
        Sid      = "WriteOwnLogs"
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "${aws_cloudwatch_log_group.multi_issuer[0].arn}:*"
      },
    ]
  })
}

# The function's log group, created here so the role needs no `logs:CreateLogGroup` and the retention is ours.
resource "aws_cloudwatch_log_group" "multi_issuer" {
  count             = local.multi_own_identity ? 1 : 0
  name              = "/aws/lambda/${var.name}-issuer"
  retention_in_days = var.issuer_log_retention_days
  tags              = var.tags
}

# The package is a zip whose root holds `bootstrap`, the `rtdb-identity-issuer` binary built for Linux arm64.
resource "aws_lambda_function" "multi_issuer" {
  count            = local.multi_own_identity ? 1 : 0
  function_name    = "${var.name}-issuer"
  role             = aws_iam_role.multi_issuer[0].arn
  runtime          = "provided.al2023"
  handler          = "bootstrap"
  architectures    = ["arm64"]
  filename         = local.multi_config.issuer.filename
  source_code_hash = filebase64sha256(local.multi_config.issuer.filename)
  memory_size      = 128
  # Issuance polls GetCertificate for up to 5 s.
  timeout = 15
  environment {
    variables = {
      RTDB_ISSUER_ACCOUNT       = data.aws_caller_identity.current.account_id
      RTDB_ISSUER_CELL          = local.multi_config.cell
      RTDB_ISSUER_CA_ARN        = aws_acmpca_certificate_authority.multi_cell[0].arn
      RTDB_ISSUER_SUBJECT_CODEC = "logkeeper"
      # Every data pool certificate also names `<pool>.<hostname>`, which its nodes present to clients.
      RTDB_ISSUER_CLIENT_DOMAIN = local.multi_config.ingress.dns.hostname
    }
  }
  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.multi_issuer[0].name
  }
  # The CA issues only once its own certificate is installed.
  depends_on = [aws_iam_role_policy.multi_issuer, aws_acmpca_certificate_authority_certificate.multi_cell]
  tags       = var.tags
}

resource "aws_lambda_function_url" "multi_issuer" {
  count              = local.multi_own_identity ? 1 : 0
  function_name      = aws_lambda_function.multi_issuer[0].function_name
  authorization_type = "AWS_IAM"
}

# Only the module's certified task roles (every pool's node and worker, and the control role; ingress holds no
# certificate) may call the URL. A function URL call needs both actions in the resource policy.
resource "aws_lambda_permission" "multi_issuer_url" {
  for_each               = local.multi_own_identity ? local.multi_certified_units : {}
  statement_id           = "url-${each.key}"
  function_name          = aws_lambda_function.multi_issuer[0].function_name
  action                 = "lambda:InvokeFunctionUrl"
  principal              = aws_iam_role.multi[each.key].arn
  function_url_auth_type = "AWS_IAM"
}

resource "aws_lambda_permission" "multi_issuer_invoke" {
  for_each                 = local.multi_own_identity ? local.multi_certified_units : {}
  statement_id             = "invoke-${each.key}"
  function_name            = aws_lambda_function.multi_issuer[0].function_name
  action                   = "lambda:InvokeFunction"
  principal                = aws_iam_role.multi[each.key].arn
  invoked_via_function_url = true
}

# The control role's certificate names the cell's `control` pool.
resource "aws_lambda_permission" "multi_issuer_url_control" {
  count                  = local.multi_own_identity ? 1 : 0
  statement_id           = "url-control"
  function_name          = aws_lambda_function.multi_issuer[0].function_name
  action                 = "lambda:InvokeFunctionUrl"
  principal              = aws_iam_role.multi_control[0].arn
  function_url_auth_type = "AWS_IAM"
}

resource "aws_lambda_permission" "multi_issuer_invoke_control" {
  count                    = local.multi_own_identity ? 1 : 0
  statement_id             = "invoke-control"
  function_name            = aws_lambda_function.multi_issuer[0].function_name
  action                   = "lambda:InvokeFunction"
  principal                = aws_iam_role.multi_control[0].arn
  invoked_via_function_url = true
}

locals {
  # What every process's `--identity-url`, `--trust` and invoke grant use: `var.multi.identity` when given, else the
  # resources above.
  multi_identity_url = !local.multi_services ? null : (
    local.multi_own_identity ? aws_lambda_function_url.multi_issuer[0].function_url : local.multi_config.identity.url
  )
  multi_issuer_arn = !local.multi_services ? null : (
    local.multi_own_identity ? aws_lambda_function.multi_issuer[0].arn : local.multi_config.identity.function_arn
  )
  multi_trust = !local.multi_services ? null : (
    local.multi_own_identity ? join("\n", compact([
      aws_acmpca_certificate_authority_certificate.multi_cell[0].certificate,
      aws_acmpca_certificate_authority_certificate.multi_cell[0].certificate_chain,
      ])) : local.multi_config.identity.ca_trust_pem != null ? local.multi_config.identity.ca_trust_pem : join("\n", compact([
      data.aws_acmpca_certificate_authority.multi_cell[0].certificate,
      data.aws_acmpca_certificate_authority.multi_cell[0].certificate_chain,
    ]))
  )
}
