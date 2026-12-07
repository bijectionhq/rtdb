# The cell's registers (IDEAL draft 4 §1 "Registers (CAS)", §2.2, §7 Names, §8, §9 Authorization; Logkeeper
# docs/endgame/SPEC-r4-authority.md §5.1, §5.2): the only mutable state that decides anything, replacing the DynamoDB
# P4 table and the reconciler. Keys and writers:
#   head/<pool>/<hh>/<db>           Hot | Cold | End and writer epoch  that pool's nodes; create-only or if-match
#   headfeed/<pool>/<range>/<seq>     head transition or shard fold      that pool's nodes; create-only, delete at the replay floor
#   grant-roots/<pool>/current      grant trust roots                   control; CAS through the head feed
#   headfeed-current/<pool>/<root>/  initial baseline in feed-key order    that pool's nodes; create-only or if-match
#   headfeed-state/<pool>/<range>     tail, replay floor and feed batch       that pool's nodes; create-only or if-match
#   headfeed-pending/<pool>/v3/<point>/<id> pending head publications     that pool's nodes; CAS until published, then delete
#   headfeed-summary/<pool>/          root watermarks, changed keys and merge samples   that pool's nodes; CAS summary, delete updates
#   name/<pool>/v2/<hh>/<name>              Bound | Dropped | Moved             that pool's nodes; create-only or if-match
#   membership/<pool>/snapshot     versioned pool membership          that pool's nodes; create-only or if-match
#   member/<pool>/<ring>/<node>     self-written hints (T9: inert)      that pool's nodes and workers; create or if-match
#   alias/<pool>/{writer,node}/<id> a node's pointer to its member key  that pool's nodes; create or if-match
#   domain/<pool>/domain            the storage domain the pool serves  that pool's nodes; create-only; the `control`
#                                                                       role deletes it only by break-glass
#                                                                       (`allow_domain_rebind`)
#   due/<pool>/queue/<shard>/...   timer invitations                   that pool's nodes; create-only, then delete
#   due/<pool>/shards              versioned timer shard map           that pool's nodes; CAS
#   due/<pool>/summary/<shard>    next-due summaries and generation fences  that pool's nodes; CAS
#   due/<pool>/by-db/<id>          pending timers for one subject      that pool's nodes; CAS, then delete by tag
#   due/<pool>/row-deadlines/<db>  immutable row-deadline index pages  that pool's nodes; create-only
#   due/<pool>/by-db/<db>-<event>  one row deadline invitation          covered by the existing due/by-db grants
#   deadline/<pool>/slots/<db>    armed deadline roles                 that pool's nodes; CAS, then delete on disposal
#   deadline-receipt/<cell>/...   deadline edit receipts               the cell's nodes; create-only, then delete by tag
#   source-watch/<pool>/...       source index, checkpoints and waits   that pool's nodes; CAS, then delete waits and their indexes
#   dropped/<pool>/<db>             first Drop receipt             that pool's nodes; create-only, then delete
#   route/<cell>/v2/<hh>/<name>       name → pool and tier               nodes create; operators create, swap or delete
#   named/<cell>/<db>                birth, reservation and loss        nodes create; operators record or retract losses
#   fork-disposition/<pool>/<db>      attached name and tenant grants    that pool's nodes; create-only
#   retry/<pool>/v4/<hh>/<p>/<key>     lifecycle retry decision or fork expiry          that pool's nodes; create, if-match, conditional delete
#   fork-retry-watermark/<pool>/through   retired fork key time       that pool's nodes; monotone CAS
#   hint/<cell>/<zone>/b<prefix>/...      self-written keeper hints           the keeper role (multi_keeper.tf)
#   parked-seal/<cell>/<db>         exact seal at the newest parked end the cell's nodes; CAS, then delete on disposal
#   census-fence/<cell>/<db>        monotone census read fence          the cell's nodes; create-only or if-match, then delete on disposal
#   suspension/<cell>/<db>          hard suspension and its resume      the cell's nodes; create-only, then if-match;
#                                                                       the `control` role reads it (read_suspension)
#   quarantine/<cell>/<db>          writer equivocation and its resolution the cell's nodes; create-only or if-match
#                                                                       the `control` role reads it
#   terminal/<cell>/<db>            terminal decision and later drop    the cell's nodes (create-only or if-match)
#   terminal-seal/<cell>/<db>       exact seal at the terminal cut       the cell's nodes (create-only)
#   masking-mark/<domain>/<db>      acknowledged ledger positions       the domain's nodes; CAS, then delete on disposal
# An S3 ARN's `*` spans `/`, so `head/<pool>/*` matches the sharded `head/<pool>/<hh>/<db>` (r4 Q8).
# Readers (r4 §5.2): nodes read every pool's heads, names and fork attachments, plus the cell's named records, for authorized adapter lookups.
# Nodes read their own pool's members, aliases, timers and domain, the cell's routes and keeper hints.
# A destination node reads the source pool's immutable row-deadline pages during adoption.
# Control and ingress discover published pools and bootstrap gossip from their member advertisements.
# Workers bootstrap gossip from their own pool's member advertisements.
#
# Which bucket: a separate registers bucket, not prefixes in the domain data bucket. Three reasons.
#   1. The data bucket holds immutable objects (L3), the registers bucket mutable ones. Only here can the bucket
#      policy deny every unconditional PutObject for every principal, operators included, without touching the data
#      bucket, whose writers (flush, compaction, ledger overwrites) are not all conditional.
#   2. The registers bucket uses its own key layout, independent of the data bucket's `storage.prefix`.
#   3. Registers carry no user data (L3) and no keys (L6), so they are encrypted with SSE-S3, keeping KMS out of the
#      CAS path and the member heartbeat; the data bucket's policy (storage.tf) demands the domain key.
#
# Conditional writes: `s3:if-none-match` and `s3:if-match` are S3 condition keys for PutObject (and
# CompleteMultipartUpload) in both identity and bucket policies ("Enforce conditional writes on Amazon S3 buckets",
# S3 user guide, since November 2024; available in every commercial region). Every register write grant below
# requires one of them (create: `if-none-match = "*"`; swap: `if-match` present), and the bucket policy denies any
# PutObject under `head/`, `name/`, `alias/`, `domain/`, `route/`, `due/`, `named/`, `retry/`, `fork-retry-watermark/`, `dropped/`,
# `fork-disposition/`, `parked-seal/`, `quarantine/`, `suspension/`, `terminal/`, `terminal-seal/` and `masking-mark/` that carries
# neither, for every principal (r4 Q18). Aliases and the pool's domain binding go through the register module's
# compare-and-set (rust/crates/directory registers.rs `cas`, s3.rs: `If-None-Match: *` or `If-Match`), never a
# blind put. Queue invitations use create-only writes. Deletes (fired timers, a drained member's hint) are not conditioned in IAM; the code deletes only what it
# read and owns. No role may delete a `head/` or `name/` register: `End` and a dropped name are values, not
# absences. Only the break-glass `allow_domain_rebind` lets the control role delete a pool's `domain/<pool>/domain`.
# IAM cannot confine a member write to the writer's own node id (the id is the ECS task id, not in the role), so a
# pool's nodes and workers may write any member hint of their pool; hints are inert (T9).
#
# Nodes can claim unused routes, and use their pool's name register for drops and rebinds.
# Name squatting is an accepted residual risk: a compromised node can claim unused names pointing at its pool.
# This is bounded to unused names in the cell, and every claim is visible as a route row.
# The separate operator role retains route repair, cross-pool moves and tier changes.
# Its certificate names the reserved pool `control`.
# The same root register and feed grants serve the operator's due-signing-key command.

locals {
  multi_pools                    = local.multi_services ? keys(local.multi_config.pools) : []
  multi_registers_arn            = one(aws_s3_bucket.multi_registers[*].arn)
  multi_route_prefix             = local.multi_services ? "route/${local.multi_config.cell}/v2/" : null
  multi_keeper_prefix            = local.multi_services ? "hint/${local.multi_config.cell}/" : null
  multi_pool_registers           = ["head", "member", "membership", "alias", "due", "domain", "dropped", "source-watch", "deadline", "fork-retry-watermark", "headfeed", "headfeed-state", "headfeed-current", "headfeed-pending", "headfeed-summary"]
  multi_node_register_principals = [for key in keys(local.multi_node_units) : aws_iam_role.multi[key].arn]
  multi_node_protected_registers = local.multi_services ? [
    for prefix in [local.multi_route_prefix, local.multi_named_prefix] : "${local.multi_registers_arn}/${prefix}*"
  ] : []

  multi_disposal_prefixes = local.multi_services ? [
    "name-bindings/${local.multi_config.cell}/",
  ] : []
  multi_node_cas_prefixes = local.multi_services ? [
    "parked-seal/${local.multi_config.cell}/",
    "census-fence/${local.multi_config.cell}/",
    "quarantine/${local.multi_config.cell}/",
    "suspension/${local.multi_config.cell}/",
    "terminal/${local.multi_config.cell}/",
    "masking-mark/${local.multi_domain}/",
    "placed-reclaim/${local.multi_domain}/",
  ] : []
  multi_node_create_only_prefixes = local.multi_services ? [
    "terminal-seal/${local.multi_config.cell}/",
    "deadline-receipt/${local.multi_config.cell}/",
  ] : []

  # Per unit: the register prefixes it reads, creates (if-none-match), swaps (if-match) and deletes.
  multi_register_grants = { for key, unit in local.multi_units : key => (
    unit.role == "node" ? {
      read = concat(
        flatten([for pool in local.multi_pools : ["head/${pool}/", "name/${pool}/v2/", "due/${pool}/by-db/", "due/${pool}/row-deadlines/", "fork-disposition/${pool}/"]]),
        [for kind in ["member", "membership", "alias", "due", "domain", "dropped", "source-watch", "deadline", "fork-retry-watermark", "headfeed", "headfeed-state", "headfeed-current", "headfeed-pending", "headfeed-summary"] : "${kind}/${unit.pool}/"],
        [local.multi_route_prefix, local.multi_keeper_prefix, local.multi_named_prefix, "retry/${unit.pool}/v4/", "fork-retry-watermark/${unit.pool}/", "grant-roots/${unit.pool}/"],
        local.multi_node_cas_prefixes,
        local.multi_node_create_only_prefixes,
        ["member/control/"],
      )
      create = concat([for kind in local.multi_pool_registers : "${kind}/${unit.pool}/"], ["name/${unit.pool}/v2/", local.multi_route_prefix, local.multi_named_prefix, "fork-disposition/${unit.pool}/", "retry/${unit.pool}/v4/"], local.multi_node_cas_prefixes, local.multi_node_create_only_prefixes, local.multi_disposal_prefixes)
      swap   = concat([for kind in ["head", "member", "membership", "alias", "headfeed-state", "headfeed-current", "headfeed-pending", "headfeed-summary", "fork-disposition"] : "${kind}/${unit.pool}/"], ["retry/${unit.pool}/v4/", "fork-retry-watermark/${unit.pool}/", "name/${unit.pool}/v2/", "due/${unit.pool}/by-db/", "due/${unit.pool}/shards", "due/${unit.pool}/summary/", "deadline/${unit.pool}/slots/", "source-watch/${unit.pool}/index/", "source-watch/${unit.pool}/observed/", "deadline/${unit.pool}/slots/"], local.multi_node_cas_prefixes)
      delete = ["member/${unit.pool}/", "alias/${unit.pool}/", "due/${unit.pool}/", "dropped/${unit.pool}/", "deadline/${unit.pool}/slots/", "source-watch/${unit.pool}/waiting/", "source-watch/${unit.pool}/by-db/", "headfeed/${unit.pool}/", "headfeed-pending/${unit.pool}/", "headfeed-summary/${unit.pool}/", "deadline-receipt/${local.multi_config.cell}/", "retry/${unit.pool}/v4/", "parked-seal/${local.multi_config.cell}/", "census-fence/${local.multi_config.cell}/", "masking-mark/${local.multi_domain}/", "suspension/${local.multi_config.cell}/", "quarantine/${local.multi_config.cell}/", "terminal-seal/${local.multi_config.cell}/", "placed-reclaim/${local.multi_domain}/"]
      } : unit.role == "worker" ? {
      read   = ["member/${unit.pool}/"]
      create = ["member/${unit.pool}/"]
      swap   = ["member/${unit.pool}/"]
      delete = ["member/${unit.pool}/"]
      } : {
      read   = [for pool in local.multi_pools : "member/${pool}/"]
      create = []
      swap   = []
      delete = []
    }
  ) }
  # Birth and loss records are addressed by cell-wide database id.
  multi_named_prefix              = local.multi_services ? "named/${local.multi_config.cell}/" : null
  multi_control_root_records      = [for pool in local.multi_pools : "grant-roots/${pool}/"]
  multi_control_root_feed_state   = [for pool in local.multi_pools : "headfeed-state/${pool}/roots"]
  multi_control_root_feed_entries = [for pool in local.multi_pools : "headfeed/${pool}/roots/"]
  multi_control_membership        = ["member/control/"]
  multi_control_grants = {
    read = concat(
      [local.multi_route_prefix, local.multi_named_prefix], local.multi_disposal_prefixes, local.multi_control_membership,
      local.multi_control_root_records, local.multi_control_root_feed_state, local.multi_control_root_feed_entries,
      local.multi_services ? ["quarantine/${local.multi_config.cell}/", "suspension/${local.multi_config.cell}/"] : [],
      flatten([for pool in local.multi_pools : [for kind in ["member", "alias", "domain", "dropped"] : "${kind}/${pool}/"]]),
      flatten([for pool in local.multi_pools : ["name/${pool}/v2/", "fork-disposition/${pool}/", "source-watch/${pool}/by-db/",
        "due/${pool}/by-db/", "due/${pool}/summary/", "due/${pool}/queue/", "due/${pool}/row-deadlines/"]]),
    )
    create = concat([local.multi_route_prefix, local.multi_named_prefix],
      [for pool in local.multi_pools : "fork-disposition/${pool}/"],
      local.multi_control_root_records, local.multi_control_root_feed_state, local.multi_control_root_feed_entries, local.multi_control_membership)
    swap = concat([local.multi_route_prefix, local.multi_named_prefix],
      flatten([for pool in local.multi_pools : ["name/${pool}/v2/", "due/${pool}/by-db/", "due/${pool}/summary/", "fork-disposition/${pool}/"]]),
      local.multi_control_root_records, local.multi_control_root_feed_state, local.multi_control_membership)
    delete = concat([local.multi_route_prefix, local.multi_named_prefix, "terminal/${local.multi_config.cell}/"],
      local.multi_disposal_prefixes, local.multi_control_root_feed_entries, local.multi_control_membership,
      flatten([for pool in local.multi_pools : ["name/${pool}/v2/", "fork-disposition/${pool}/", "deadline/${pool}/slots/",
        "source-watch/${pool}/by-db/", "source-watch/${pool}/waiting/", "due/${pool}/by-db/", "due/${pool}/queue/", "due/${pool}/row-deadlines/"]]),
    )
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
    Statement = [
      {
        Sid       = "DenyInsecureTransport"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource  = [local.multi_registers_arn, "${local.multi_registers_arn}/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      },
      # Both keys absent: a blind overwrite. Every authority register, alias, domain binding and timer write is a
      # create or a compare-and-set (r4 Q18). Member and keeper hints are left to IAM and the code: they are inert (T9).
      {
        Sid       = "DenyHeadFeedReplacement"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = ["${local.multi_registers_arn}/headfeed/*"]
        Condition = { Null = { "s3:if-match" = "false" } }
      },
      {
        Sid       = "DenyUnconditionalWrites"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = [for kind in ["head", "headfeed", "headfeed-state", "headfeed-current", "headfeed-pending", "headfeed-summary", "grant-roots", "name", "membership", "alias", "route", "due", "source-watch", "deadline", "deadline-receipt", "named", "fork-disposition", "retry", "fork-retry-watermark", "domain", "dropped", "parked-seal", "census-fence", "quarantine", "suspension", "terminal", "terminal-seal", "name-bindings", "masking-mark", "placed-reclaim"] : "${local.multi_registers_arn}/${kind}/*"]
        Condition = { Null = { "s3:if-none-match" = "true", "s3:if-match" = "true" } }
      },
      {
        Sid       = "DenyNodeRegisterPutWithoutCreateCondition"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = local.multi_node_protected_registers
        Condition = {
          ArnEquals       = { "aws:PrincipalArn" = local.multi_node_register_principals }
          StringNotEquals = { "s3:if-none-match" = "*" }
        }
      },
      {
        Sid       = "DenyNodeRegisterCompareAndSet"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = local.multi_node_protected_registers
        Condition = {
          ArnEquals = { "aws:PrincipalArn" = local.multi_node_register_principals }
          Null      = { "s3:if-match" = "false" }
        }
      },
      {
        Sid       = "DenyNodeRegisterDelete"
        Effect    = "Deny"
        Principal = "*"
        Action    = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource  = local.multi_node_protected_registers
        Condition = { ArnEquals = { "aws:PrincipalArn" = local.multi_node_register_principals } }
      },
    ]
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
        Condition = { StringLike = { "s3:prefix" = concat(
          [for prefix in grants.read : "${prefix}*"],
          contains(["ingress", "control"], key) ? ["membership/"] : [],
        ) } }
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
  count = local.multi_services ? 1 : 0
  name  = "rtdb-control-routes"
  role  = aws_iam_role.multi_control[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(local.multi_register_policy["control"], local.multi_control_rebind)
  })
}

locals {
  # BREAK-GLASS. A pool's first node binds it to its storage domain (`domain/<pool>/domain`, create-only), and every
  # later node of another domain is refused, so a pool bound to the wrong domain stays wrong. Only with
  # `allow_domain_rebind` may the control role delete that one binding object, so the next node to start rebinds the
  # pool. Never a routine operation: enable it for the repair, apply, delete the binding, and disable it again.
  multi_control_rebind = local.multi_services && var.allow_domain_rebind ? [{
    Sid      = "BreakGlassDomainRebind"
    Effect   = "Allow"
    Action   = "s3:DeleteObject"
    Resource = [for pool in local.multi_pools : "${local.multi_registers_arn}/domain/${pool}/domain"]
  }] : []
}
