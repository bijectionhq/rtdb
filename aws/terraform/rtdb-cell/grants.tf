# The storage grants of every pool's node, worker and read follower task roles (OD-SP14, OD-SP10's split by privilege), rendered
# once by the cell and attached by each pool root to its own roles (output `pool_contract.grants`). Every statement
# here names the cell's storage domain, never a pool, so a pool root adds no statement of its own beyond what is
# scoped to its own pool (its due signing keys, its retry receipts, its registers).
#
# Storage (data bucket, the two key homes, their KMS keys and replicas) is storage.tf's: one domain per cell, shared by
# every pool. Register grants live in registers.tf and the pool root. Head grants are scoped to the registered
# storage domain, with conditional writes for nodes. The keepers'
# role is the Logkeeper module's. This file grants the domain's `data/` and key home to nodes and workers (IDEAL §9:
# "`data/` and the key home to the domain").
#
# Deletes in the data bucket (SPEC R5, OD-SP14): only the node may remove objects, for disposal and the domain's
# collection, granted in its own `node_disposal` statements. Nodes collect: the first node by `rank` of each pool
# runs `collect` (rust/crates/cell/src/disposal.rs). Workers are denied every delete and never collect.
#
# The key home (Logkeeper's `keyhome` crate, pinned in Cargo.toml: home.rs, keyring.rs, lineage.rs, custody.rs,
# aws_kms.rs, object_store_bucket.rs). There are two homes, each with two buckets and a multi-Region KMS key of its own.
# The log's home (`log_key_buckets`, `log_keys`) holds the segment keys and the pools' KEKs that wrap them, and nothing
# else; the keepers read it. RTDB's home (`key_buckets`, `domain_keys`) holds every other key. Key objects live under
# `keys/<domain>/` in both buckets of their home, each a revisioned envelope. Every keyhome write is conditional: `If-None-Match: *` to create a name, `If-Match: <etag>` to
# replace what was read. The primary bucket decides; the secondary follows by revision, create-only where it holds
# nothing and If-Match over a lower revision. Retirement is a tombstone, which overwrites the key material and keeps
# the name from being created again; nothing deletes a key object, not even a dropped segment's. A
# tombstone is itself a conditional write, If-Match over the object read, or create-only for a name never written, so
# no grant here allows a blind PutObject. IAM cannot tell a tombstone from any other If-Match write, so an If-Match
# grant on a prefix is also the right to retire every name under it.
#   path under keys/<domain>/                    what                            writers and writes
#   lineage/<lineage>                            a fork family's lineage key     node: create-only (database birth)
#   lineage/<lineage>/custody/<origin>/<group>   custody group key               node: create-only; revoke If-Match
#   keyrings/<lineage>/<keyring>                 a publication's keyring         node, worker: create-only, If-Match
#                                                                                (successors, punctures, names; and
#                                                                                retirement by tombstone, nodes)
#   log/<log>/seg/<segment>         (log's home) a Logkeeper segment's data key  node: create-only (the sealer, at
#                                                K_S (IDEAL §0.1), wrapped under  genesis); read (writers, readers);
#                                                its pool's KEK                  retire If-Match (when S drops)
#   kek/<pool>, kek/<pool>/g<generation>  (same) a pool's key-encryption keys    node: create-only (first node of
#                                                                                the pool, then a node that Control
#                                                                                asks to rotate); read
#   lineage-kek/<cell>/<pool>                    a pool's lineage KEK            node: create-only; workers: read
#   due-signing/v1/<cell>/<pool>/<version>       a pool's due signing key        control: create-only; pool nodes: read
#   <database id>/<generation>                   token keys (BucketKeyService)   node: create-only; disposal If-Match
#   recovery/<space>/<generation>                keys of the recovery buckets    node: create-only; past expiry If-Match
# KMS wraps a pool's lineage KEK under the domain key and its log KEK under the log's key, each under the exact KEK's context.
# Each process unwraps a needed pool KEK once and locally wraps and unwraps lineage or segment keys.
# The lineage key continues to seal keyrings and custody groups locally.
# A lineage key is leased for at most `L_KEY` (30 s).
# A GetObject of a name never written must answer 404, which S3 gives only to a caller with s3:ListBucket.
# BucketKeyService (rust/crates/crypt/src/bucket.rs) still keeps each database's token keys, generation 1 under the
# context {domain, database_id, generation}, created if-none-match; opening it reads both key buckets' posture and
# describes both regions' domain keys, so every process that opens domain storage needs those reads.
# Who runs what (rust/crates/storage sealing/keyrings.rs, rust/crates/db domain/lineage_secrets.rs and
# domain/collection.rs, rust/crates/server resources.rs):
#   node      creates lineage keys, publishes keyrings (create, then name their objects by If-Match), punctures and
#             retires them in collection, creates and revokes custody keys, creates token keys. As a Logkeeper
#             writer it creates its pool's lineage and log KEKs and each segment's key, and seals payloads under it;
#             as a reader it fetches segment keys; as the dropper (successor writer, parker or timer) it deletes a
#             dropped segment's key. kms:Encrypt and kms:Decrypt.
#   worker    `application::jobs`: compaction opens its inputs' keyrings and publishes its outputs' own keyring; the
#             erase job records successors and punctures by If-Match. Opening or sealing a keyring unwraps its lineage
#             key under the birth pool's lineage KEK. The writer already created both keys before publication.
#             Workers use kms:Decrypt for the lineage KEK.
#             Workers read no Logkeeper log (no keeper hints or `--log`) and open no custody group: they read only
#             lineage keys, lineage KEKs, keyrings and token keys, hold no right on the log's home, and are denied
#             its key objects and `lineage/*/custody/*`.
#   follower  a read follower (sc-follower-2): reads what a node reads to serve its pool's relayed reads, the domain's
#             objects, the key home's lineage keys, keyrings, segment keys, KEKs and token keys, and unwraps them
#             under the key of their home. It writes, creates and deletes nothing in either bucket, and opens its pool's
#             session-state key, which a node staged, without creating it.
#   ingress   no domain storage and no keys.
#   keeper    `s3:GetObject` on `log/*/seg/*` in both buckets and no KMS permission (the keeper fleet's role): it asks
#             whether a segment's key is retired before it drops the segment, and can read no key, wrapped or not.
# Every process opens both buckets of a home and may unwrap in either region, so every grant names both regions' buckets
# and keys.

locals {
  data_objects  = "${aws_s3_bucket.data.arn}/${local.data_root}/*"
  # An S3 ARN follows from the bucket's name, which a plan knows before the bucket exists. A plan can then measure the key
  # bucket policies (`key_policy_bytes`).
  key_bucket_arns = {
    for name, bucket in { primary = aws_s3_bucket.primary_keys, replica = aws_s3_bucket.replica_keys } :
    name => "arn:${local.partition}:s3:::${bucket.bucket}"
  }
  key_buckets   = [local.key_bucket_arns.primary, local.key_bucket_arns.replica]
  key_homes     = [for bucket in local.key_buckets : "${bucket}/keys/${local.domain}"]
  domain_keys   = [aws_kms_key.domain.arn, aws_kms_replica_key.domain.arn]
  # The log's key home, the same way.
  log_key_bucket_arns = {
    for name, bucket in { primary = aws_s3_bucket.primary_log_keys, replica = aws_s3_bucket.replica_log_keys } :
    name => "arn:${local.partition}:s3:::${bucket.bucket}"
  }
  log_key_buckets = [local.log_key_bucket_arns.primary, local.log_key_bucket_arns.replica]
  log_key_homes   = [for bucket in local.log_key_buckets : "${bucket}/keys/${local.domain}"]
  log_keys        = [aws_kms_key.log.arn, aws_kms_replica_key.log.arn]
  # Every pool's due signing keys, `due-signing/v1/<cell>/<pool>/<version>`, in both key buckets.
  due_signing_objects = [for home in local.key_homes : "${home}/due-signing/v1/${var.cell}/*"]
  # The start of the key home's wrapping context for those keys, in the hex that KMS conditions compare: the bytes
  # `rtdb/keyhome/due-signing/v1` and their terminating zero (`rust/crates/unit-store/src/crypt/due_signing.rs`). Terraform
  # has no function that writes hex. Control alone holds this condition (registers.tf). A pool's node and follower read the
  # wrapped keys under the same `due-signing/v1` path (rtdb-pool iam.tf) and unwrap them under their domain grant.
  due_signing_context_hex = "727464622f6b6579686f6d652f6475652d7369676e696e672f763100"
  # `keys/<domain>/<path>` in both buckets of RTDB's key home, for each path pattern.
  key_paths = { for name, path in {
    keyrings    = "keyrings/*"
    lineage     = "lineage/*"
    custody     = "lineage/*/custody/*"
    lineage_kek = "lineage-kek/*"
    # A token-key generation, `<database id>/<generation>`: the database id is 64 hex digits, which no key-home
    # directory name matches.
    tokens = "${join("", [for _ in range(64) : "?"])}/*"
    # The keys of the recovery buckets, `recovery/<space>/<generation>`.
    recovery = "recovery/*"
  } : name => [for home in local.key_homes : "${home}/${path}"] }
  # The same in the log's key home.
  log_key_paths = { for name, path in {
    segments = "log/*/seg/*"
    kek      = "kek/*"
  } : name => [for home in local.log_key_homes : "${home}/${path}"] }

  # A function URL call needs `InvokeFunctionUrl` and `InvokeFunction`. A direct invoke carries no IAM authorizer
  # context, so the function refuses it.
  issuance = {
    Sid      = "ObtainNodeCertificate"
    Effect   = "Allow"
    Action   = ["lambda:InvokeFunctionUrl", "lambda:InvokeFunction"]
    Resource = local.issuer_arn
  }

  # Not narrowed by prefix: the bucket holds only this domain's objects, and S3 answers a read of a missing name with 404
  # only to a caller that may list the bucket.
  data_list = {
    Sid      = "DataList"
    Effect   = "Allow"
    Action   = "s3:ListBucket"
    Resource = aws_s3_bucket.data.arn
  }
  # What opening the bucket asks (rust/crates/s3/src/blob_store.rs, `open_probed`), and each answer must come: its
  # versioning, its Object Lock and its lifecycle rules, one of which must end incomplete uploads (storage.tf).
  data_bucket = {
    Sid      = "DataBucketPosture"
    Effect   = "Allow"
    Action   = ["s3:GetBucketVersioning", "s3:GetBucketObjectLockConfiguration", "s3:GetLifecycleConfiguration"]
    Resource = aws_s3_bucket.data.arn
  }
  data_read = {
    Sid      = "DataRead"
    Effect   = "Allow"
    Action   = "s3:GetObject"
    Resource = local.data_objects
  }
  data_write = {
    Sid      = "DataWrite"
    Effect   = "Allow"
    Action   = ["s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
    Resource = local.data_objects
  }
  # keyhome's two conditional writes: create a name (`If-None-Match: *`), and replace the object read
  # (`If-Match: <etag>`), which is also how a tombstone retires a name.
  key_create_only = { StringEquals = { "s3:if-none-match" = "*" } }
  key_if_match    = { Null = { "s3:if-match" = "false" } }

  # Opening BucketKeyService (`open`, `requalify`), which keeps token keys, reads both key buckets' posture and refuses
  # on drift (P5): every process that opens domain storage needs it. keyhome reads the versioning of both buckets when it
  # opens and refuses a bucket that ever kept versions, and storage.tf forbids retained copies.
  key_posture = {
    Sid      = "KeyBucketPosture"
    Effect   = "Allow"
    Action   = ["s3:GetBucketVersioning", "s3:GetReplicationConfiguration", "s3:GetBucketObjectLockConfiguration"]
    Resource = local.key_buckets
  }
  # A node and a follower open the log's key home too, and ask the same of its buckets.
  log_key_posture = merge(local.key_posture, { Sid = "LogKeyBucketPosture", Resource = local.log_key_buckets })
  # What keyhome alone asks when it opens. The control process opens no BucketKeyService.
  key_versioning = {
    Sid      = "KeyBucketVersioning"
    Effect   = "Allow"
    Action   = "s3:GetBucketVersioning"
    Resource = local.key_buckets
  }
  # A `GetObject` of a key object never written must answer 404, which S3 gives only to a caller with `s3:ListBucket`;
  # without it the answer is 403, which keyhome and BucketKeyService read as "unavailable", so every create, which reads
  # first and expects nothing there, fails. The key buckets of both homes hold only this cell's domain, so the grant is not narrowed
  # by prefix (S3 evaluates this check without an `s3:prefix`).
  key_list = {
    Sid      = "KeyBucketList"
    Effect   = "Allow"
    Action   = "s3:ListBucket"
    Resource = local.key_buckets
  }
  log_key_list = merge(local.key_list, { Sid = "LogKeyBucketList", Resource = local.log_key_buckets })
  # BucketKeyService's posture check also describes both regions' replicas of the domain key (multi-Region, enabled,
  # symmetric). keyhome's `AwsKms` describes nothing.
  key_describe = {
    Sid      = "DomainKeyDescribe"
    Effect   = "Allow"
    Action   = "kms:DescribeKey"
    Resource = local.domain_keys
  }
  # Two clients wrap keys under these KMS keys, and each names the storage domain in a context entry of its own.
  # BucketKeyService (rust/crates/s3/src/key_bucket.rs) says `domain`, for the token keys and the keys of the recovery
  # buckets. Logkeeper's `AwsKms` says `scope`, for every KEK, session-state key and due signing key of RTDB's key home and
  # for all of the log's.
  key_context      = { StringEquals = { "kms:EncryptionContext:domain" = local.domain } }
  key_home_context = { StringEquals = { "kms:EncryptionContext:scope" = local.domain } }

  # storage.tf encrypts the data and key buckets with the domain key, and the log's key buckets with the log's key
  # (SSE-KMS, bucket keys), so object reads and
  # writes also use the key through S3, under S3's own encryption context: `GenerateDataKey` for any object write
  # (data files, catalog pages, key objects), `Decrypt` for any object read. This is S3's use of the
  # key on the caller's behalf, not key generation: `kms:ViaService` confines both to S3.
  bucket_encryption_read = [{
    Sid      = "BucketEncryption"
    Effect   = "Allow"
    Action   = ["kms:Decrypt"]
    Resource = local.domain_keys
    Condition = { StringEquals = { "kms:ViaService" = [
      "s3.${local.region}.${local.aws_suffix}",
      "s3.${data.aws_region.replica.region}.${local.aws_suffix}",
    ] } }
  }]

  bucket_encryption_write = [for statement in local.bucket_encryption_read : merge(statement, {
    Action = ["kms:GenerateDataKey", "kms:Decrypt"]
  })]

  # The same for a role that opens the log's key home.
  log_encryption_read  = [for statement in local.bucket_encryption_read : merge(statement, { Resource = concat(local.domain_keys, local.log_keys) })]
  log_encryption_write = [for statement in local.bucket_encryption_write : merge(statement, { Resource = concat(local.domain_keys, local.log_keys) })]

  # What each role may do to the objects of the key buckets. `grants` gives it to the pools' roles, and storage.tf to the
  # member accounts' roles.
  key_object_grants = {
    node = [
      {
        Sid      = "KeyObjectsRead"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = concat(local.key_paths.lineage, local.key_paths.keyrings, local.log_key_paths.segments, local.log_key_paths.kek, local.key_paths.lineage_kek, local.key_paths.tokens, local.key_paths.recovery)
      },
      # Create a name: a lineage key at database birth, a custody group key, a publication's keyring, a segment's key
      # at genesis, its pool's KEK (the first node of the pool wins), a generation of token keys or of a recovery bucket.
      {
        Sid       = "KeyObjectsCreateOnly"
        Effect    = "Allow"
        Action    = "s3:PutObject"
        Resource  = concat(local.key_paths.lineage, local.key_paths.keyrings, local.log_key_paths.segments, local.log_key_paths.kek, local.key_paths.lineage_kek, local.key_paths.tokens, local.key_paths.recovery)
        Condition = local.key_create_only
      },
      # Replace a keyring read: name its objects at publish, puncture an object, record an erase; and retire it by
      # tombstone once collection deleted every object it covers.
      { Sid = "KeyringCompareAndSwap", Effect = "Allow", Action = "s3:PutObject", Resource = local.key_paths.keyrings, Condition = local.key_if_match },
      # Revoke a custody group: its key is overwritten by a tombstone, If-Match over the key read.
      { Sid = "CustodyTombstone", Effect = "Allow", Action = "s3:PutObject", Resource = local.key_paths.custody, Condition = local.key_if_match },
    ]
    worker = [
      # GetObject: what its jobs read (rtdb-maintenance jobs/domain.rs): the lineage keys of its jobs' inputs and
      # outputs, lineage KEKs, keyrings and token keys.
      {
        Sid      = "KeyObjectsRead"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = concat(local.key_paths.lineage, local.key_paths.lineage_kek, local.key_paths.keyrings, local.key_paths.tokens)
      },
      # Workers read no Logkeeper log and open no custody group: no segment key, log KEK or custody key, whatever else
      # grants it (`lineage/*` above spans the custody keys below a lineage).
      {
        Sid      = "WorkersReadNoLogOrCustodyKeys"
        Effect   = "Deny"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = concat([for home in local.log_key_homes : "${home}/*"], local.key_paths.custody)
      },
      # Create a compaction output's keyring; then name its objects, or record an erase's successors and punctures,
      # If-Match over the keyring read.
      { Sid = "KeyringCreateOnly", Effect = "Allow", Action = "s3:PutObject", Resource = local.key_paths.keyrings, Condition = local.key_create_only },
      { Sid = "KeyringCompareAndSwap", Effect = "Allow", Action = "s3:PutObject", Resource = local.key_paths.keyrings, Condition = local.key_if_match },
    ]
    follower = [
      {
        Sid      = "KeyObjectsRead"
        Effect   = "Allow"
        Action   = "s3:GetObject"
        Resource = concat(local.key_paths.lineage, local.key_paths.keyrings, local.log_key_paths.segments, local.log_key_paths.kek, local.key_paths.lineage_kek, local.key_paths.tokens, local.key_paths.recovery)
      },
    ]
  }
  # Disposal retires a key by a replacement of the version read.
  key_retirement = [
    { Sid = "LineageTombstone", Effect = "Allow", Action = "s3:PutObject", Resource = local.key_paths.lineage, Condition = local.key_if_match },
    { Sid = "SegmentKeyTombstone", Effect = "Allow", Action = "s3:PutObject", Resource = local.log_key_paths.segments, Condition = local.key_if_match },
    # A database's token keys, at its disposal, and the keys of a recovery bucket past its expiry.
    { Sid = "GenerationTombstone", Effect = "Allow", Action = "s3:PutObject", Resource = concat(local.key_paths.tokens, local.key_paths.recovery), Condition = local.key_if_match },
  ]

  grants = {
    # Node: reads and writes its domain's objects. Its use of the key home is in `node_keys`, its deletes are in
    # `node_disposal`, its registers the pool root's. No Logkeeper archive access: draft 4 deletes the archive as a
    # tier (IDEAL §1 "What the laws remove").
    node = concat([
      local.issuance,
      local.data_bucket,
      local.data_list,
      local.data_read,
      local.data_write,
      {
        Sid      = "ReadRecoveryHistoryBucket"
        Effect   = "Allow"
        Action   = ["s3:GetBucketVersioning", "s3:ListBucket"]
        Resource = aws_s3_bucket.recovery_history.arn
      },
      {
        Sid      = "SettleRecoveryHistory"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject"]
        Resource = "${aws_s3_bucket.recovery_history.arn}/*"
      },
      # Writer enrollment, coverage and bucket generations in the recovery witness (witness.tf).
      local.witness_access,
      local.key_posture,
      local.key_list,
      local.key_describe,
      local.log_key_posture,
      local.log_key_list,
    ], local.log_encryption_write, local.recovery_serving_grants)
    # The node's use of the key home. It stands apart because a node's statements together are longer than IAM accepts
    # inline for one role: the pool root attaches this part as a managed policy (rtdb-pool iam.tf).
    node_keys = concat([
      # Wrap and unwrap the token-key generations and those of the recovery buckets.
      { Sid = "DomainKeyUse", Effect = "Allow", Action = ["kms:Encrypt", "kms:Decrypt"], Resource = local.domain_keys, Condition = local.key_context },
      # Wrap and unwrap the pool's lineage KEKs and its session-state keys, and unwrap its due signing keys.
      { Sid = "KeyHomeKeyUse", Effect = "Allow", Action = ["kms:Encrypt", "kms:Decrypt"], Resource = local.domain_keys, Condition = local.key_home_context },
      # Wrap and unwrap the pool's log KEKs.
      { Sid = "LogKeyUse", Effect = "Allow", Action = ["kms:Encrypt", "kms:Decrypt"], Resource = local.log_keys, Condition = local.key_home_context },
    ], local.key_object_grants.node)

    # Worker: reads and creates its domain's objects; reads the key home, publishes its jobs' keyrings and records
    # erasures in them, and unwraps lineage keys but wraps none. It may NOT delete (OD-SP14) and does not collect or
    # retire keyrings: nodes do (SPEC R5).
    worker = concat([
      local.issuance,
      local.data_bucket,
      local.data_list,
      local.data_read,
      local.data_write,
      {
        Sid      = "WorkersNeverDelete"
        Effect   = "Deny"
        Action   = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource = concat(["${aws_s3_bucket.data.arn}/*"], [for bucket in local.key_buckets : "${bucket}/*"])
      },
      local.key_posture,
      local.key_list,
      local.key_describe,
      # Unwrap the birth pool's lineage KEK for the keyrings the worker opens or writes.
      { Sid = "LineageKekUnwrap", Effect = "Allow", Action = "kms:Decrypt", Resource = local.domain_keys, Condition = local.key_home_context },
      # Unwrap the token keys of the databases whose objects it opens.
      { Sid = "TokenKeyUnwrap", Effect = "Allow", Action = "kms:Decrypt", Resource = local.domain_keys, Condition = local.key_context },
    ], local.key_object_grants.worker, local.bucket_encryption_write)

    # Read follower: the node's reads and nothing else. Every write and delete in the data and key buckets is denied,
    # whatever else grants it; it unwraps keys but wraps none.
    follower = concat([
      local.issuance,
      local.data_bucket,
      local.data_list,
      local.data_read,
      {
        Sid      = "FollowersNeverWrite"
        Effect   = "Deny"
        Action   = ["s3:PutObject", "s3:DeleteObject", "s3:DeleteObjectVersion", "s3:AbortMultipartUpload"]
        Resource = concat(["${aws_s3_bucket.data.arn}/*"], [for bucket in concat(local.key_buckets, local.log_key_buckets) : "${bucket}/*"])
      },
      local.key_posture,
      local.key_list,
      local.key_describe,
      local.log_key_posture,
      local.log_key_list,
      { Sid = "DomainKeyUnwrap", Effect = "Allow", Action = "kms:Decrypt", Resource = local.domain_keys, Condition = local.key_context },
      { Sid = "KeyHomeKeyUnwrap", Effect = "Allow", Action = "kms:Decrypt", Resource = local.domain_keys, Condition = local.key_home_context },
      { Sid = "LogKeyUnwrap", Effect = "Allow", Action = "kms:Decrypt", Resource = local.log_keys, Condition = local.key_home_context },
    ], local.key_object_grants.follower, local.log_encryption_read)

    # Disposal deletes data objects and retires keys with conditional puts.
    # The key buckets are unversioned, so a settled tombstone leaves no readable key object.
    node_disposal = concat(local.key_retirement, [
      # An erase lists every version of a name and deletes each (rust/crates/s3/src/blob_store.rs, `erase`).
      {
        Sid      = "DisposalListVersions"
        Effect   = "Allow"
        Action   = "s3:ListBucketVersions"
        Resource = aws_s3_bucket.data.arn
      },
      {
        Sid      = "DisposalAndDestroy"
        Effect   = "Allow"
        Action   = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource = local.data_objects
      },
      {
        Sid      = "KeyHomesNeverDelete"
        Effect   = "Deny"
        Action   = ["s3:DeleteObject", "s3:DeleteObjectVersion"]
        Resource = [for home in concat(local.key_homes, local.log_key_homes) : "${home}/*"]
      },
    ])
  }
}
