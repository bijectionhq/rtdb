# One RTDB cell: one module instance is one cell, its shared infrastructure and its pools.
#   identity.tf   the cell CA and the issuance function
#   registers.tf  the registers bucket, its policy and the control role
#   control.tf    the control process, which registers the deployment's assignment root at the cell's genesis
#   storage.tf    the storage domain: data bucket, key buckets, domain KMS key and its replica
#   keepers.tf    the Logkeeper cluster and its client network
#   ingress.tf    the edge: the ingress service behind the internal network load balancer
#   pools.tf      the pools, in the home account and in member accounts, and their retirement
#   capacity.tf   the size of the control, ingress and keeper services
#   main.tf       the ECS cluster, the per-role security groups and execution roles, and the deployment document
# Pool scoping is structural: a pool's task roles are `rtdb.<cell>.<pool>.<process>`.
# Cell-wide reads use wildcard prefixes, and member head writes use the pools' registered domain bindings.

data "aws_region" "current" {}
data "aws_partition" "current" {}
data "aws_caller_identity" "current" {}

locals {
  partition   = data.aws_partition.current.partition
  account     = data.aws_caller_identity.current.account_id
  region      = data.aws_region.current.region
  aws_suffix  = data.aws_partition.current.dns_suffix
  peer_port   = 3001
  client_port = 6432
  edge_port   = 5432
  domain      = var.storage.domain
  data_root   = var.storage.prefix == null || var.storage.prefix == "" ? "data/${local.domain}" : "${trimsuffix(var.storage.prefix, "/")}/data/${local.domain}"
  role_kinds  = toset(["node", "worker", "follower", "ingress", "control"])
  # Every pool's node task role, `rtdb.<cell>.<pool>.node`; pool names hold no dot, so nothing else matches.
  node_pattern = "arn:${local.partition}:iam::${var.cell_accounts == null ? local.account : "*"}:role/rtdb.${var.cell}.*.node"
  task_trust = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Principal = { Service = "ecs-tasks.amazonaws.com" }, Action = "sts:AssumeRole" }]
  })

  # Preserve the inclusive millisecond cutoff in the RFC 3339 field, including the fraction that timeadd omits.
  retirement_times = {
    for ms in toset([for ca in var.retired_ca_pem : ca.retired_at_ms]) :
    tostring(ms) => format("%s.%03dZ", trimsuffix(timeadd("1970-01-01T00:00:00Z", format("%ds", floor(ms / 1000))), "Z"), ms % 1000)
  }

  # The cell's deployment, the same for every process of every pool: its trust anchors and identity, the registers
  # bucket, Logkeeper's own registers bucket and key home, the writer silence `q` and operator key, the storage domain's media, its recovery shipping and designated recovery pool
  # and a partner Cell's source (recovery_node.tf), and the nodes' CloudWatch destination.
  # A node presents its own identity to clients: its certificate names `<pool>.<ingress hostname>` (identity.tf).
  deployment = <<-YAML
    deployment:
      cloud:
        trust: trust.pem
        %{if length(var.retired_ca_pem) > 0}retiredTrust: ${jsonencode([for ca in var.retired_ca_pem : { caPem = ca.pem, retiredAt = local.retirement_times[tostring(ca.retired_at_ms)] }])}
        %{endif}identity: {issued: {url: ${jsonencode(local.identity_url)}, caCertificate: ${jsonencode(var.issuer_https_ca_pem)}}}
        registers: {bucket: ${aws_s3_bucket.registers.bucket}}
        log:
          registers: {bucket: ${aws_s3_bucket.log_registers.bucket}}
          keys:
            primaryBucket: ${aws_s3_bucket.primary_log_keys.bucket}
            replicaBucket: ${aws_s3_bucket.replica_log_keys.bucket}
            kmsKeyArn: ${aws_kms_key.log.arn}
            replicaKmsKeyArn: ${aws_kms_replica_key.log.arn}
        keepers:
          zones: ${jsonencode(sort([for i, _ in var.keepers.subnet_ids : data.aws_subnet.serving["keeper/${i}"].availability_zone_id]))}
          quietMs: ${var.keepers.q_ms}
          %{if var.keepers.operator_key != null}operatorKey: ${jsonencode(var.keepers.operator_key)}
          %{endif}
        domain: ${local.domain}
        objects:
          s3:
            bucket: ${aws_s3_bucket.data.bucket}
            %{if var.storage.prefix != null}prefix: ${var.storage.prefix}
            %{endif}
        keys:
          primaryBucket: ${aws_s3_bucket.primary_keys.bucket}
          replicaBucket: ${aws_s3_bucket.replica_keys.bucket}
          kmsKeyArn: ${aws_kms_key.domain.arn}
          replicaKmsKeyArn: ${aws_kms_replica_key.domain.arn}
        recoveryHistoryBucket: ${aws_s3_bucket.recovery_history.bucket}
        recoveryWitness: {table: ${aws_dynamodb_table.recovery_witness.name}, clockErrorBoundMs: ${var.witness_clock_error_bound_ms}}
        %{if var.recovery_node != null}recoveryShipping: {pool: ${var.recovery_node.pool}, class: ${jsonencode(var.recovery_node.class)}, widthSeconds: ${var.recovery_node.width_seconds}, windowSeconds: ${var.recovery_node.window_seconds}, shipperPeriodSeconds: ${var.recovery_node.shipper_period_seconds}, bucketPeriodSeconds: ${var.recovery_node.bucket_period_seconds}, servingBucket: ${aws_s3_bucket.recovery_serving[0].bucket}, historyRoot: ${jsonencode(var.recovery_node.history_root)}, poolSigners: ${jsonencode(var.recovery_node.pool_signers)}%{if var.recovery_node.max_uncovered_commits != null}, maxUncoveredCommits: ${var.recovery_node.max_uncovered_commits}%{endif}}
        %{endif}%{if var.recovery_source != null}recoveryPartner: {sourceCell: ${local.recovery_source.cell}, sourceDomain: ${local.recovery_source.domain}, sourceWitness: {table: ${local.recovery_source.witness_table}, clockErrorBoundMs: ${var.witness_clock_error_bound_ms}}, sourceHistoryBucket: ${local.recovery_source.history_bucket}, sourceReplicaKeyBucket: ${local.recovery_source.replica_key_bucket}, sourceReplicaKmsKeyArn: ${jsonencode(local.recovery_source.replica_kms_key_arn)}, readerRoleArn: ${jsonencode(local.recovery_source.reader_role_arn)}, sourcePoolSigners: ${jsonencode(local.recovery_source.pool_signers)}}
        %{endif}metrics: {namespace: rtdb.metrics}
  YAML

  # The engine's `domainStorage` settings every storage-backed process of every pool reads (node, worker, follower); the media
  # are the deployment's.
  domain_storage = <<-YAML
    domainStorage:
      collectionInterval: ${var.storage.collection_interval}
      jobInterval: ${var.storage.job_interval}
      legalErasureBound: ${var.storage.legal_erasure_bound}
      eraseRewriteBound: ${var.storage.erase_rewrite_bound}
      eraseWindow: ${var.storage.erase_window}
      eraseInflight: ${var.storage.erase_inflight}
      eraseRewriteThroughput: ${var.storage.erase_rewrite_throughput}
      %{if var.storage.erase_ledger_bytes != null}eraseLedgerBytes: ${var.storage.erase_ledger_bytes}
      %{endif}%{if var.storage.cold_tier != null}coldTier: {enabled: true, warmWindowDays: ${var.storage.cold_tier.warm_window_days}}
      %{endif}
  YAML

  # Run as `sh -ec SCRIPT rtdb`. It writes the trust anchor to a private directory, then the configuration document:
  # the deployment, the process section with the task's address and zone filled in, and the optional engine settings
  # indented under the process section's `engine` (`RTDB_ENGINE`), followed by the pool's node disk cache
  # (`RTDB_DISK_CACHE`), the cell's storage regime (`RTDB_DOMAIN_STORAGE`), the node's `authn` section from the cell's
  # one access policy (`RTDB_AUTHN`) and the `modules` section of a pool that sends its metrics to the cell's workspace
  # (`RTDB_MODULES`). Engine settings that also state one of these repeat the key, and the process refuses the document.
  # Every process of the cell, the pools' included, runs it.
  s3_primary = "s3.${local.region}.${local.aws_suffix}"
  s3_replica = "s3.${var.recovery_region}.${local.aws_suffix}"
  # The designated recovery node's serving-region recovery bucket, and a partner Cell's source buckets and its
  # declared-loss reader's STS, all in this region.
  recovery_api_hosts = concat(
    var.recovery_node == null ? [] : ["${var.name}-recovery-${local.bucket_suffix}.${local.s3_primary}"],
    var.recovery_source == null ? [] : [
      "${local.recovery_source.history_bucket}.${local.s3_primary}",
      "${local.recovery_source.replica_key_bucket}.${local.s3_primary}",
      "sts.${local.region}.${local.aws_suffix}",
    ],
  )
  aws_api_origins = [for host in concat([
    local.s3_primary,
    local.s3_replica,
    "${aws_s3_bucket.data.bucket}.${local.s3_primary}",
    "${aws_s3_bucket.registers.bucket}.${local.s3_primary}",
    "${aws_s3_bucket.log_registers.bucket}.${local.s3_primary}",
    "${aws_s3_bucket.primary_keys.bucket}.${local.s3_primary}",
    "${aws_s3_bucket.replica_keys.bucket}.${local.s3_replica}",
    "${aws_s3_bucket.primary_log_keys.bucket}.${local.s3_primary}",
    "${aws_s3_bucket.replica_log_keys.bucket}.${local.s3_replica}",
    "${aws_s3_bucket.recovery_history.bucket}.${local.s3_replica}",
    "kms.${local.region}.${local.aws_suffix}",
    "kms.${var.recovery_region}.${local.aws_suffix}",
    "dynamodb.${local.region}.${local.aws_suffix}",
    "monitoring.${local.region}.${local.aws_suffix}",
  ], local.recovery_api_hosts) : "https://${host}"]

  launcher = <<-SH
    umask 077
    cd "$(mktemp -d /tmp/rtdb.XXXXXXXX)"
    printf '%s' "$RTDB_TRUST" > trust.pem
    export RTDB_AWS_HTTPS_CA_PEM="$(printf '%s' '${base64encode(var.aws_https_ca_pem)}' | base64 -d)"
    export RTDB_AWS_HTTPS_ORIGINS='${join(" ", local.aws_api_origins)}'
    export RTDB_AWS_CREDENTIALS=ecs
    address=::1
    zone=local
    if [ "$${RTDB_ADVERTISE:-0}" = 1 ]; then
      address=$(ip -j -6 address show scope global | jq -er '[.[].addr_info[] | select(.family == "inet6" and .scope == "global") | .local] | if length == 1 then .[0] else error("Expected one task IPv6 address") end')
      zone=$(curl --fail --silent --max-time 5 "$ECS_CONTAINER_METADATA_URI_V4/task" | jq -er '.AvailabilityZone')
      if [ -n "$${RTDB_ZONES:-}" ]; then
        zone=$(printf '%s' "$RTDB_ZONES" | jq -er --arg zone "$zone" '.[$zone]')
      fi
    fi
    {
      printf '%s\n' "$RTDB_DEPLOYMENT"
      printf '%s\n' "$RTDB_PROCESS" | sed -e "s/@ADVERTISE_HOST@/$address/" -e "s/@ZONE@/$zone/"
      if [ -n "$${RTDB_ENGINE:-}$${RTDB_DISK_CACHE:-}$${RTDB_DOMAIN_STORAGE:-}$${RTDB_AUTHN:-}$${RTDB_MODULES:-}" ]; then
        printf '    engine:\n'
      fi
      if [ -n "$${RTDB_ENGINE:-}" ]; then
        printf '%s\n' "$RTDB_ENGINE" | sed 's/^/      /'
      fi
      if [ -n "$${RTDB_DISK_CACHE:-}" ]; then
        printf '%s\n' "$RTDB_DISK_CACHE" | sed 's/^/      /'
      fi
      if [ -n "$${RTDB_DOMAIN_STORAGE:-}" ]; then
        printf '%s\n' "$RTDB_DOMAIN_STORAGE" | sed 's/^/      /'
      fi
      if [ -n "$${RTDB_AUTHN:-}" ]; then
        printf '%s\n' "$RTDB_AUTHN" | sed 's/^/      /'
      fi
      if [ -n "$${RTDB_MODULES:-}" ]; then
        printf '%s\n' "$RTDB_MODULES" | sed 's/^/      /'
      fi
    } > config.yaml
    unset RTDB_TRUST RTDB_DEPLOYMENT RTDB_PROCESS RTDB_ENGINE RTDB_DISK_CACHE RTDB_DOMAIN_STORAGE RTDB_AUTHN RTDB_MODULES
    set -- run --config "$PWD/config.yaml"
    # Only the mounted ext4 volume (magic ef53) is writable by the task.
    # The unmounted /run directory remains root-only on the host.
    if [ -n "$${RTDB_NVME_CAP:-}" ] && [ -w /mnt/rtdb-nvme ] &&
       [ "$(stat -f -c %t /mnt/rtdb-nvme)" = ef53 ] &&
       stats=$(stat -f -c '%a %S' /mnt/rtdb-nvme); then
      available=$(($${stats% *} * $${stats#* }))
      bytes=$((available / 4 * 3))
      if [ "$RTDB_NVME_CAP" -gt 0 ] && [ "$RTDB_NVME_CAP" -lt "$bytes" ]; then
        bytes=$RTDB_NVME_CAP
      fi
      if [ "$bytes" -gt 0 ]; then
        set -- "$@" --nvme-cache-dir /mnt/rtdb-nvme --nvme-cache-bytes "$bytes"
      fi
    fi
    exec /usr/local/bin/rtdb "$@"
  SH

  # Secrets Manager selectors or SSM parameter ARNs that the node execution role resolves for every pool's nodes.
  node_secrets = var.node_configuration_secret == null ? {} : { RTDB_ENGINE = var.node_configuration_secret }
  node_secret_arns = {
    secrets    = distinct([for value in values(local.node_secrets) : join(":", slice(split(":", value), 0, 7)) if split(":", value)[2] == "secretsmanager"])
    parameters = distinct([for value in values(local.node_secrets) : value if split(":", value)[2] == "ssm"])
  }
}

resource "aws_ecs_cluster" "cell" {
  name = var.name
  tags = var.tags
  lifecycle {
    precondition {
      condition     = local.region == var.region
      error_message = "Configure the cell's AWS provider for the region that `region` names."
    }
  }
}

# One home security group per process role. The rules between them name roles, never pools.
resource "aws_security_group" "role" {
  for_each    = local.role_kinds
  name        = "${var.name}-${each.key}"
  description = "RTDB ${each.key} tasks"
  vpc_id      = each.key == "control" ? var.vpc_id : var.serving_network.vpc_id
  tags        = var.tags
}

# One execution role per process role, shared by every pool. Only the node's reads a secret: its optional engine
# settings (`node_configuration_secret`).
resource "aws_iam_role" "execution" {
  for_each           = local.role_kinds
  name               = "${var.name}-${each.key}-execution"
  assume_role_policy = local.task_trust
  tags               = var.tags
}

resource "aws_iam_role_policy_attachment" "execution" {
  for_each   = local.role_kinds
  role       = aws_iam_role.execution[each.key].name
  policy_arn = "arn:${local.partition}:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "node_execution_secrets" {
  count = length(local.node_secrets) > 0 ? 1 : 0
  name  = "rtdb-node-secrets"
  role  = aws_iam_role.execution["node"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat(
      length(local.node_secret_arns.secrets) == 0 ? [] : [
        { Effect = "Allow", Action = "secretsmanager:GetSecretValue", Resource = local.node_secret_arns.secrets },
      ],
      length(local.node_secret_arns.parameters) == 0 ? [] : [
        { Effect = "Allow", Action = "ssm:GetParameters", Resource = local.node_secret_arns.parameters },
      ],
      length(var.secrets_kms_key_arns) == 0 ? [] : [
        { Effect = "Allow", Action = "kms:Decrypt", Resource = var.secrets_kms_key_arns },
      ],
    )
  })
}
