# The cell's registers (IDEAL draft 4 §1 "Registers (CAS)", §2.2, §7 Names, §8, §9 Authorization; Logkeeper
# docs/endgame/SPEC-r4-authority.md §5.1, §5.2): the only mutable state that decides anything, replacing the DynamoDB
# P4 table and the reconciler. Keys and writers:
#   head/<pool>/<hh>/<db>           Hot | Cold | End; `seal`'s CAS      that pool's nodes; create-only or if-match
#   name/<pool>/<name>              Bound | Dropped | Moved             that pool's nodes; create-only or if-match
#   member/<pool>/<ring>/<node>     self-written hints (T9: inert)      that pool's nodes and workers; create or if-match
#   due/<pool>/<hh>/<due_at>/...    create-only timer markers           that pool's nodes; create-only, then delete
#   route/<cell>/<name>             name → pool                         the `control` role only; create-only or if-match
#   named/<cell>/<db>               db → {name, lost_successor}         the `control` role only; create-only or if-match
#   retry/<cell>/<hh>/<p>/<key>     lifecycle retry-key record          the `control` role only; create, if-match, delete
#   due/<cell>/retry/<hh>/...       retry-key expiry timers             the `control` role only; create-only, then delete
#   keeper/<cell>/<zone>/...        self-written keeper hints           the keeper role (multi_keeper.tf)
#   retire/<cell>/<keeper>          a keeper's retirement               operators only (`keeper_retire_principals`)
# Every grant is on `<kind>/<pool>/*` (or `<kind>/<cell>/*`). An S3 ARN's `*` spans `/`, so `head/<pool>/*` matches
# the sharded `head/<pool>/<hh>/<db>` (r4 Q8); the pool stays the first segment for IAM.
# Readers (r4 §5.2): nodes read every pool's `head/` (pool moves and forks read another pool's head; the cell is the
# domain here), their own pool's `name/`, `member/` and `due/`, the cell's routes and keeper hints. Workers read their
# pool's members (job dispatch and the zone peer cache run over them). Ingress, the edge, reads routes and every
# pool's names and members (`SNI → route → pool → rank(db, members)`) and writes nothing.
#
# Which bucket: a separate registers bucket, not prefixes in the domain data bucket. Three reasons.
#   1. The data bucket holds immutable objects (L3), the registers bucket mutable ones. Only here can the bucket
#      policy deny every unconditional PutObject for every principal, operators included, without touching the data
#      bucket, whose writers (flush, compaction, ledger overwrites) are not all conditional.
#   2. Registers are scoped by pool and cell (§9), the data bucket by domain and `storage.prefix`; a bucket of their
#      own keeps the `head/<pool>/` paths exact and the two IAM families disjoint.
#   3. Registers carry no user data (L3) and no keys (L6), so they are encrypted with SSE-S3, keeping KMS out of the
#      CAS path and the member heartbeat; the data bucket's policy (storage.tf) demands the domain key.
#
# Conditional writes: `s3:if-none-match` and `s3:if-match` are S3 condition keys for PutObject (and
# CompleteMultipartUpload) in both identity and bucket policies ("Enforce conditional writes on Amazon S3 buckets",
# S3 user guide, since November 2024; available in every commercial region). Every register write grant below
# requires one of them (create: `if-none-match = "*"`; swap: `if-match` present), and the bucket policy denies any
# PutObject under `head/`, `name/`, `route/` and `due/` that carries neither, for every principal (r4 Q18). The
# code gate stays too: only the register module issues puts there. A `due/` marker is create-only by IAM alone. Deletes (fired timers, a drained member's hint) are not conditioned in IAM; the
# code deletes only what it read and owns. No role may delete a `head/` or `name/` register: `End` and a dropped name
# are values, not absences. IAM cannot confine a member write to the writer's own node id (the id is the ECS task id,
# not in the role), so a pool's nodes and workers may write any member hint of their pool; hints are inert (T9).
#
# Writer of `route/<cell>/`: a dedicated `control` role (`rtdb.<cell>.control`), not ingress. Ingress is the stateless
# edge and only reads routes (§9 Routing); giving it route writes would let the internet-facing process re-point
# names across pools. Create and pool move (§7 Lifecycle) update the route from the control plane, which assumes this
# role: ECS tasks, and the principals in `multi.control_principals`. It has no node certificate, no data and no keys.
#
# Writer of `retire/<cell>/`: an operator, never a keeper. A keeper's retirement is decided outside the keepers, so the
# keeper role reads `retire/<cell>/` and writes nothing there. The bucket policy grants PutObject on `retire/<cell>/*`
# to the principals in `multi.keeper_retire_principals`, with ListBucket and GetObject on `keeper/<cell>/` and
# `retire/<cell>/` (the operators' CLI lists the hints first), and denies PutObject anywhere under `retire/` to every
# other principal, whatever its IAM policies say (`aws:PrincipalArn` is a role's ARN for its sessions too). The CLI
# writes a retirement unconditionally, so `retire/` is not in `DenyUnconditionalWrites`: the principal-scoped deny
# guards it.

locals {
  multi_pools          = local.multi_services ? keys(local.multi_config.pools) : []
  multi_registers_arn  = one(aws_s3_bucket.multi_registers[*].arn)
  multi_route_prefix   = local.multi_services ? "route/${local.multi_config.cell}/" : null
  multi_keeper_prefix  = local.multi_services ? "keeper/${local.multi_config.cell}/" : null
  multi_retire_prefix  = local.multi_services ? "retire/${local.multi_config.cell}/" : null
  multi_retire_writers = local.multi_services ? local.multi_config.keeper_retire_principals : []
  # One element where no operator, or some operators, may write `retire/<cell>/`: the bucket policy's statements differ.
  multi_retire_unnamed = length(local.multi_retire_writers) == 0 ? [true] : []
  multi_retire_named   = length(local.multi_retire_writers) == 0 ? [] : [true]
  multi_pool_registers = ["head", "name", "member", "due"]

  # Per unit: the register prefixes it reads, creates (if-none-match), swaps (if-match) and deletes.
  multi_register_grants = { for key, unit in local.multi_units : key => (
    unit.role == "node" ? {
      read = concat(
        [for pool in local.multi_pools : "head/${pool}/"],
        [for kind in ["name", "member", "due"] : "${kind}/${unit.pool}/"],
        [local.multi_route_prefix, local.multi_keeper_prefix],
      )
      create = [for kind in local.multi_pool_registers : "${kind}/${unit.pool}/"]
      swap   = [for kind in ["head", "name", "member"] : "${kind}/${unit.pool}/"]
      delete = ["member/${unit.pool}/", "due/${unit.pool}/"]
      } : unit.role == "worker" ? {
      read   = ["member/${unit.pool}/"]
      create = ["member/${unit.pool}/"]
      swap   = ["member/${unit.pool}/"]
      delete = ["member/${unit.pool}/"]
      } : {
      read   = concat([local.multi_route_prefix], [for pool in local.multi_pools : "name/${pool}/"], [for pool in local.multi_pools : "member/${pool}/"])
      create = []
      swap   = []
      delete = []
    }
  ) }
  # The control process serves the adapter's lifecycle actions (multi/src/lifecycle_api.rs): `named/` maps a
  # database id back to its name, `retry/` holds per-principal retry keys, and `due/<cell>/retry/` their expiry
  # timers, written before the record (timer before decision). Retry records and fired timers are deleted.
  multi_control_named_prefix = local.multi_services ? "named/${local.multi_config.cell}/" : null
  multi_control_retry_prefix = local.multi_services ? "retry/${local.multi_config.cell}/" : null
  multi_control_due_prefix   = local.multi_services ? "due/${local.multi_config.cell}/retry/" : null
  multi_control_grants = {
    read   = [local.multi_route_prefix, local.multi_control_named_prefix, local.multi_control_retry_prefix, local.multi_control_due_prefix]
    create = [local.multi_route_prefix, local.multi_control_named_prefix, local.multi_control_retry_prefix, local.multi_control_due_prefix]
    swap   = [local.multi_route_prefix, local.multi_control_named_prefix, local.multi_control_retry_prefix]
    delete = [local.multi_control_retry_prefix, local.multi_control_due_prefix]
  }
}

resource "aws_s3_bucket" "multi_registers" {
  count  = local.multi_services ? 1 : 0
  bucket = "${var.name}-reg-${local.bucket_suffix}"
  tags   = var.tags
}

resource "aws_s3_bucket_public_access_block" "multi_registers" {
  count                   = local.multi_services ? 1 : 0
  bucket                  = aws_s3_bucket.multi_registers[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "multi_registers" {
  count  = local.multi_services ? 1 : 0
  bucket = aws_s3_bucket.multi_registers[0].id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "multi_registers" {
  count  = local.multi_services ? 1 : 0
  bucket = aws_s3_bucket.multi_registers[0].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_policy" "multi_registers" {
  count  = local.multi_services ? 1 : 0
  bucket = aws_s3_bucket.multi_registers[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([
      {
        Sid       = "DenyInsecureTransport"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource  = [local.multi_registers_arn, "${local.multi_registers_arn}/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      },
      # Both keys absent: a blind overwrite. Every authority register and timer write is a create or a
      # compare-and-set (r4 Q18). Member and keeper hints are left to IAM and the code: they are inert (T9).
      {
        Sid       = "DenyUnconditionalWrites"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = [for kind in ["head", "name", "route", "due", "named", "retry"] : "${local.multi_registers_arn}/${kind}/*"]
        Condition = { Null = { "s3:if-none-match" = "true", "s3:if-match" = "true" } }
      },
      ],
      # Keeper retirements are written by operators only, never by a keeper (or any other role, whatever its IAM
      # policies grant). With no operator named, nobody writes there.
      [for _ in local.multi_retire_unnamed : {
        Sid       = "OnlyOperatorsRetireKeepers"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = "${local.multi_registers_arn}/retire/*"
      }],
      [for _ in local.multi_retire_named : {
        Sid       = "OnlyOperatorsRetireKeepers"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = "${local.multi_registers_arn}/retire/*"
        Condition = { StringNotLike = { "aws:PrincipalArn" = local.multi_retire_writers } }
      }],
      [for _ in local.multi_retire_named : {
        Sid       = "OperatorsRetireKeepers"
        Effect    = "Allow"
        Principal = { AWS = local.multi_retire_writers }
        Action    = "s3:PutObject"
        Resource  = "${local.multi_registers_arn}/${local.multi_retire_prefix}*"
      }],
      # The operators' CLI lists and reads the keepers' hints before it retires one, and reads retirements back.
      [for _ in local.multi_retire_named : {
        Sid       = "OperatorsListKeeperRegisters"
        Effect    = "Allow"
        Principal = { AWS = local.multi_retire_writers }
        Action    = "s3:ListBucket"
        Resource  = local.multi_registers_arn
        Condition = { StringLike = { "s3:prefix" = ["${local.multi_keeper_prefix}*", "${local.multi_retire_prefix}*"] } }
      }],
      [for _ in local.multi_retire_named : {
        Sid       = "OperatorsReadKeeperRegisters"
        Effect    = "Allow"
        Principal = { AWS = local.multi_retire_writers }
        Action    = "s3:GetObject"
        Resource  = ["${local.multi_registers_arn}/${local.multi_keeper_prefix}*", "${local.multi_registers_arn}/${local.multi_retire_prefix}*"]
      }],
    )
  })
  depends_on = [aws_s3_bucket_public_access_block.multi_registers]
}

resource "aws_iam_role" "multi_control" {
  count = local.multi_services ? 1 : 0
  name  = "rtdb.${local.multi_config.cell}.control"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole" }],
      length(local.multi_config.control_principals) == 0 ? [] : [
        { Effect = "Allow", Principal = { AWS = local.multi_config.control_principals }, Action = "sts:AssumeRole" },
      ],
    )
  })
  tags = var.tags
}

locals {
  # One policy document per grant set: list and read the `read` prefixes, create and swap by condition, delete.
  multi_register_policy = { for key, grants in merge(
    { for key, grants in local.multi_register_grants : key => grants },
    local.multi_services ? { control = local.multi_control_grants } : {},
    ) : key => concat(
    [
      {
        Sid       = "RegistersList"
        Effect    = "Allow"
        Action    = "s3:ListBucket"
        Resource  = local.multi_registers_arn
        Condition = { StringLike = { "s3:prefix" = [for prefix in grants.read : "${prefix}*"] } }
      },
      {
        Sid      = "RegistersRead"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = [for prefix in grants.read : "${local.multi_registers_arn}/${prefix}*"]
      },
    ],
    length(grants.create) == 0 ? [] : [{
      Sid       = "RegistersCreateOnly"
      Effect    = "Allow"
      Action    = "s3:PutObject"
      Resource  = [for prefix in grants.create : "${local.multi_registers_arn}/${prefix}*"]
      Condition = { StringEquals = { "s3:if-none-match" = "*" } }
    }],
    length(grants.swap) == 0 ? [] : [{
      Sid       = "RegistersCompareAndSet"
      Effect    = "Allow"
      Action    = "s3:PutObject"
      Resource  = [for prefix in grants.swap : "${local.multi_registers_arn}/${prefix}*"]
      Condition = { Null = { "s3:if-match" = "false" } }
    }],
    length(grants.delete) == 0 ? [] : [{
      Sid      = "RegistersDelete"
      Effect   = "Allow"
      Action   = "s3:DeleteObject"
      Resource = [for prefix in grants.delete : "${local.multi_registers_arn}/${prefix}*"]
    }],
  ) }
}

resource "aws_iam_role_policy" "multi_registers" {
  for_each = local.multi_units
  name     = "rtdb-${each.value.role}-registers"
  role     = aws_iam_role.multi[each.key].id
  policy   = jsonencode({ Version = "2012-10-17", Statement = local.multi_register_policy[each.key] })
}

resource "aws_iam_role_policy" "multi_control" {
  count  = local.multi_services ? 1 : 0
  name   = "rtdb-control-routes"
  role   = aws_iam_role.multi_control[0].id
  policy = jsonencode({ Version = "2012-10-17", Statement = local.multi_register_policy["control"] })
}
