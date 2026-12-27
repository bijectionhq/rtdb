# The cell's registers bucket, Logkeeper's registers bucket, and the control role (Pass C §1.9, §3.6; Pass O §3.4).
#
# Logkeeper's heads, their annexes and its hints (`head/`, `head-annex/`, `hint/`) lie in a bucket of their own, `log_registers`,
# under a policy of its own. It holds no RTDB register, so the keepers write no bucket that holds one. Both buckets are
# encrypted by S3's own key, so a keeper needs no KMS permission.
#
# Every RTDB register family is declared once in Rust via `rtdb_store::register::RegisterFamily`, whose constructor is
# the sole key builder emitting `rtdb/<scope-kind>/<scope>/<class>/<owner>/<family>/...` relative to `registers/`.
#
# Terraform writes no statement of its own: `rtdb-deploy` renders the cell's statements (ingress, control, the
# control role's break-glass statement and the policies of the two buckets) into `registers-policy.generated.json.tftpl`
# (`rtdb iam-policy cell registers`), and `cargo test -p rtdb-iam` fails when the checked-in template differs from the
# rendering. A pool's own role statements are rtdb-pool's (`rtdb iam-policy pool registers`).
#
# What a node and a follower may do with the stores of the log, this bucket and the log's key home (storage.tf), Logkeeper
# says: `rtdb iam-policy cell log` renders its statements into `log-policy.generated.json.tftpl`.

locals {
  registers_arn             = aws_s3_bucket.registers.arn
  log_registers_arn         = aws_s3_bucket.log_registers.arn
  registers_policy_document = "${path.module}/registers-policy.generated.json.tftpl"
  registers_facts = {
    registers     = local.registers_arn
    log_registers = local.log_registers_arn
    cell          = var.cell
    domain        = local.domain
    node_roles    = local.node_pattern
    control_role  = aws_iam_role.control.arn
    pool          = local.pool_tag
  }
  registers_policy = jsondecode(templatefile(local.registers_policy_document, local.registers_facts))
  log_policy_document = "${path.module}/log-policy.generated.json.tftpl"
  log_facts = {
    partition      = local.partition
    cell           = var.cell
    domain         = local.domain
    log_registers  = aws_s3_bucket.log_registers.bucket
    primary_bucket = aws_s3_bucket.primary_log_keys.bucket
    replica_bucket = aws_s3_bucket.replica_log_keys.bucket
  }
  # Logkeeper names no statement. A name here says which one it is, in a policy that holds others beside it.
  log_grants = {
    for role, statements in jsondecode(templatefile(local.log_policy_document, merge(local.log_facts, {
      primary_key = aws_kms_key.log.arn
      replica_key = aws_kms_replica_key.log.arn
    }))) : role => [for index, statement in statements : merge(statement, { Sid = "LogClient${index}" })]
  }
  # The part that the policy of a bucket repeats for the members. It leaves out the KMS keys, whose ARNs a plan does not know
  # and whose own policies say who uses them (storage.tf), and the denial, which each bucket already states for everybody.
  member_log_grants = {
    for role, statements in jsondecode(templatefile(local.log_policy_document, merge(local.log_facts, { primary_key = "", replica_key = "" }))) :
    role => [
      for index, statement in statements : merge(statement, { Sid = "LogClient${index}" })
      if statement.Effect == "Allow" && !startswith(statement.Action[0], "kms:")
    ]
  }
  # The inline policies of each role. IAM limits their sum, without white space, and `jsonencode` writes none.
  # `terraform_data.pool_prerequisites` refuses a sum above the limit.
  inline_policies = {
    control = concat(
      [aws_iam_role_policy.control_registers.policy, aws_iam_role_policy.control_issuance.policy, aws_iam_role_policy.control_due_signing.policy],
      aws_iam_role_policy.control_metrics[*].policy, aws_iam_role_policy.control_recovery_source[*].policy,
    )
    ingress              = [aws_iam_role_policy.ingress_registers.policy, aws_iam_role_policy.ingress_issuance.policy]
    issuer               = aws_iam_role_policy.issuer[*].policy
    declared_loss_reader = aws_iam_role_policy.declared_loss_reader[*].policy
    node_execution       = aws_iam_role_policy.node_execution_secrets[*].policy
  }
  inline_policy_bytes = { for role, policies in local.inline_policies : role => sum(concat([0], [for policy in policies : length(policy)])) }
  # BREAK-GLASS: allows control to delete a pool's domain binding only when explicitly enabled.
  control_statements = concat(
    local.registers_policy.control,
    var.allow_domain_rebind ? local.registers_policy.control_break_glass : [],
  )
  member_register_grants = {
    node     = concat(local.registers_policy.member_node, local.member_log_grants.node)
    worker   = local.registers_policy.member_worker
    follower = concat(local.registers_policy.member_follower, local.member_log_grants.follower)
  }
  # S3 refuses a bucket policy over 20,480 bytes, and each member statement repeats the member conditions. So roles that
  # hold the same grant on the same resource share it, and grants that differ only in the resource become one statement,
  # under the first one's name.
  member_register_grant_roles = {
    for key, grants in {
      for grant in flatten([
        for role, statements in local.member_register_grants : [
          for statement in statements : [
            for resource in statement.Resource : {
              role = role
              sid  = statement.Sid
              rule = jsonencode({
                Effect    = statement.Effect
                Action    = statement.Action
                Condition = try(statement.Condition, {})
              })
              resource = resource
            }
          ]
        ] if var.cell_accounts != null
      ]) : jsonencode([grant.rule, grant.resource]) => grant...
      } : key => {
      sid      = grants[0].sid
      rule     = grants[0].rule
      resource = grants[0].resource
      roles    = jsonencode(sort(distinct([for grant in grants : grant.role])))
    }
  }
  # Each bucket's policy names only its own resources.
  member_register_policy = { for name, arn in { registers = local.registers_arn, log_registers = local.log_registers_arn } : name => [
    for key, grants in {
      for grant in values(local.member_register_grant_roles) : jsonencode([grant.rule, grant.roles]) => grant...
      if grant.resource == arn || startswith(grant.resource, "${arn}/")
      } : {
      Sid       = grants[0].sid
      Effect    = jsondecode(grants[0].rule).Effect
      Principal = "*"
      Action    = jsondecode(grants[0].rule).Action
      Resource  = [for grant in grants : grant.resource]
      # The members' conditions differ only in the role name.
      Condition = merge(
        {
          for op in setunion(keys(local.member_conditions[jsondecode(grants[0].roles)[0]]), keys(jsondecode(grants[0].rule).Condition)) :
          op => merge(try(jsondecode(grants[0].rule).Condition[op], {}), try(local.member_conditions[jsondecode(grants[0].roles)[0]][op], {}))
        },
        { ArnLike = { "aws:PrincipalArn" = [
          for role in jsondecode(grants[0].roles) : local.member_conditions[role].ArnLike["aws:PrincipalArn"]
        ] } },
      )
    }
  ] }
  bucket_register_policy = { for name, statements in { registers = local.registers_policy.bucket, log_registers = local.registers_policy.log_bucket } : name => [
    for group_key, group in {
      for statement in statements :
      jsonencode({
        Effect    = statement.Effect
        Principal = statement.Principal
        Action    = statement.Action
        Condition = try(statement.Condition, {})
      }) => statement...
      } : merge(group[0], {
        Resource = distinct(flatten([for s in group : s.Resource]))
    })
  ] }
  registers_bucket_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = concat(local.bucket_register_policy.registers, local.member_register_policy.registers)
  })
  log_registers_bucket_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = concat(local.bucket_register_policy.log_registers, local.member_register_policy.log_registers)
  })
}

resource "aws_s3_bucket" "registers" {
  bucket = "${var.name}-reg-${local.bucket_suffix}"
  tags   = var.tags
}

resource "aws_s3_bucket_public_access_block" "registers" {
  bucket                  = aws_s3_bucket.registers.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "registers" {
  bucket = aws_s3_bucket.registers.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "registers" {
  bucket = aws_s3_bucket.registers.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "registers" {
  bucket = aws_s3_bucket.registers.id
  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

resource "aws_s3_bucket_policy" "registers" {
  bucket     = aws_s3_bucket.registers.id
  policy     = local.registers_bucket_policy
  depends_on = [aws_s3_bucket_public_access_block.registers]
  lifecycle {
    precondition {
      condition     = length(local.registers_bucket_policy) <= 20480
      error_message = "The registers bucket policy would be longer than the 20480 bytes that S3 accepts. With cell_accounts it grows with name, cell and storage.domain. Shorten one of them."
    }
  }
}

# Logkeeper's registers bucket: the heads, their annexes and the hints.
resource "aws_s3_bucket" "log_registers" {
  bucket = "${var.name}-log-reg-${local.bucket_suffix}"
  tags   = var.tags
}

resource "aws_s3_bucket_public_access_block" "log_registers" {
  bucket                  = aws_s3_bucket.log_registers.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "log_registers" {
  bucket = aws_s3_bucket.log_registers.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "log_registers" {
  bucket = aws_s3_bucket.log_registers.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "log_registers" {
  bucket = aws_s3_bucket.log_registers.id
  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

resource "aws_s3_bucket_policy" "log_registers" {
  bucket     = aws_s3_bucket.log_registers.id
  policy     = local.log_registers_bucket_policy
  depends_on = [aws_s3_bucket_public_access_block.log_registers]
  lifecycle {
    precondition {
      condition     = length(local.log_registers_bucket_policy) <= 20480
      error_message = "The policy of Logkeeper's registers bucket would be longer than the 20480 bytes that S3 accepts. With cell_accounts it grows with name, cell and storage.domain. Shorten one of them."
    }
  }
}

resource "aws_iam_role" "control" {
  name = "rtdb.${var.cell}.control"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })
  tags = var.tags
}

resource "aws_iam_role_policy" "control_registers" {
  name   = "rtdb-control-registers"
  role   = aws_iam_role.control.id
  policy = jsonencode({ Version = "2012-10-17", Statement = local.control_statements })
}

# The control role obtains a certificate of the cell's `control` pool from the issuance function.
resource "aws_iam_role_policy" "control_issuance" {
  name   = "rtdb-control-issuance"
  role   = aws_iam_role.control.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [local.issuance] })
}

# The control role creates and reads every pool's due signing keys in both key buckets, by one prefix for each bucket
# whatever the pool count, and may wrap nothing else.
resource "aws_iam_role_policy" "control_due_signing" {
  name = "rtdb-due-signing"
  role = aws_iam_role.control.id
  policy = jsonencode({ Version = "2012-10-17", Statement = concat(local.key_home_policy.control, local.bucket_encryption_write) })
}
