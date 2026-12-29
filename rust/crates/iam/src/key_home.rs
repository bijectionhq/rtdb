//! The IAM statements of RTDB's key home: who reads, creates, replaces and unwraps which key.
//!
//! Each home has two buckets and its own multi-Region KMS key.
//! Logkeeper grants access to the segment keys and the KEKs that wrap them.
//! RTDB checks the posture of the log's buckets and denies worker reads and node deletes across both buckets.
//! RTDB keeps every other key under `keys/<domain>/` in its own buckets.
//!
//! | below `keys/<domain>/`                          | what                                  | who writes                              |
//! |-------------------------------------------------|---------------------------------------|-----------------------------------------|
//! | `lineage/<lineage>`                             | a fork family's key                   | node: creates, retires                  |
//! | `lineage/<lineage>/custody/<origin>/<group>`    | a custody group's key                 | node: creates, retires                  |
//! | `keyrings/<lineage>/<keyring>`                  | a publication's keyring               | node, worker: create, replace           |
//! | `lineage-kek/<cell>/<pool>`                     | the KEK of a pool's lineage keys      | node: creates                           |
//! | `<database id>/<generation>`                    | the token keys of a database          | node: creates, retires                  |
//! | `recovery/<space>/<generation>`                 | the keys of the recovery buckets      | node: creates, retires after the expiry |
//! | `due-signing/v1/<cell>/<pool>/<version>`        | a pool's due signing keys             | control: creates                        |
//! | `session-state/v1/<cell>/<pool>/<version>`      | a pool's session-state keys           | node: creates                           |
//!
//! A worker reads the lineage keys and their KEKs, the keyrings and the token keys. It reads no log and opens no custody group. A
//! follower reads what a node reads, and writes nothing.
//!
//! - A path comes from the crate that writes it: [`rtdb_keys::names::directory`] and the two [`PoolKeyPurpose`]s.
//! - A write is conditional. `If-None-Match: *` creates a name. `If-Match` replaces the object read, which is also how a
//!   tombstone retires a key. IAM can't tell these two replacements apart.
//! - Terraform attaches the sections, and adds what names neither a key nor its wrapping: how S3 itself uses the KMS key, and what
//!   the key buckets refuse of every caller.
//! - A bucket's policy takes only the resources of its own bucket, so Terraform picks them out of the `member_`, `put_boundary` and
//!   `partner_bucket` sections. In a key's own policy the key is `*`.

use rtdb_storage_encoding::object::path::KEY_HOME_PREFIX;
use rtdb_keys::{PoolKeyPurpose, pool_keys::POOL_SIGNER, names::{DOMAIN_CONTEXT, directory}, session_state::SESSION_STATE};
use rtdb_storage_encoding::ordered_hex::hex_bytes;
use serde_json::{Value, json};

use super::{Callers, Condition, Effect, Facts, Resource, Root, Statement};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_home_w40_step;
use key_home_w40_step::{Area, Directory, Home, Keys, PoolKeys, area_of, home_of, names_domain, names_purpose, needs_pool};
pub(super) use key_home_w40_step::Wrapping;

/// The entries of the encryption context by which Logkeeper's `AwsKms` names the storage domain and what it wraps.
const SCOPE_CONTEXT: &str = "scope";
use rtdb_keys::custody::WRAPPING_CONTEXT;

const GET: &str = "s3:GetObject";
const PUT: &str = "s3:PutObject";
const LIST: &str = "s3:ListBucket";
const VERSIONING: &str = "s3:GetBucketVersioning";
const REPLICATION: &str = "s3:GetReplicationConfiguration";
const OBJECT_LOCK: &str = "s3:GetBucketObjectLockConfiguration";

fn directory_name(directory: Directory) -> &'static str {
    match directory {
        Directory::Lineages => directory::LINEAGES,
        Directory::Keyrings => directory::KEYRINGS,
        Directory::LineageKeks => directory::LINEAGE_KEKS,
        Directory::Recovery => directory::RECOVERY_KEYS,
    }
}

fn pool_pattern(keys: PoolKeys, cell: &str, pool: &str) -> String {
    let purpose = |purpose: &PoolKeyPurpose| format!("{}/*", purpose.directory(cell, pool));
    match keys {
        PoolKeys::EveryDueSigning => POOL_SIGNER.directory(cell, "*"),
        PoolKeys::DueSigning => purpose(&POOL_SIGNER),
        PoolKeys::SessionState => purpose(&SESSION_STATE),
    }
}

impl Keys {
    /// The home and the object pattern relative to each of its buckets.
    fn pattern(self, domain: &str, cell: &str, pool: &str) -> (Home, String) {
        let pattern = match area_of(self) {
            Area::Whole => "*".into(),
            Area::Directory(directory) => format!("{}/*", directory_name(directory)),
            Area::Custody => format!("{}/*/{}/*", directory::LINEAGES, directory::CUSTODY),
            Area::Tokens => format!("{}/*", "?".repeat(64)),
            Area::Pool(keys) => pool_pattern(keys, cell, pool),
        };
        match home_of(self) {
            Home::Rtdb => (Home::Rtdb, format!("{KEY_HOME_PREFIX}/{domain}/{pattern}")),
            Home::Log => (Home::Log, pattern),
        }
    }
}

/// A part of a key home, in both regions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Place {
    /// The two buckets themselves.
    Buckets(Home),
    Objects(Keys),
    /// The storage domain's KMS key and its replica.
    DomainKeys,
}

/// The facts of the key homes in one deployment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyHomeFacts {
    /// The ARNs of the two buckets of RTDB's key home.
    pub key_buckets: Vec<String>,
    /// The ARNs of the two buckets of the log's.
    pub log_key_buckets: Vec<String>,
    /// The ARNs of the storage domain's KMS key and its replica.
    pub domain_keys: Vec<String>,
    /// The ARN patterns of the worker roles that write in RTDB's key home.
    pub key_workers: Vec<String>,
    /// The control role that writes there.
    pub key_control: Vec<String>,
    /// The designated recovery node of each partner cell.
    pub partner_nodes: Vec<String>,
    /// Every role of the partner cells.
    pub partners: Vec<String>,
}

#[cfg(test)]
impl KeyHomeFacts {
    /// The key homes of the cell `c1`, with one partner cell.
    pub(crate) fn example() -> Self {
        let arns = |arns: &[&str]| arns.iter().map(|arn| (*arn).to_owned()).collect::<Vec<_>>();
        Self {
            key_buckets: arns(&["arn:aws:s3:::cell-keys", "arn:aws:s3:::cell-keys-2"]),
            log_key_buckets: arns(&["arn:aws:s3:::cell-log-keys", "arn:aws:s3:::cell-log-keys-2"]),
            domain_keys: arns(&["arn:aws:kms:r1:1:key/mrk-domain", "arn:aws:kms:r2:1:key/mrk-domain"]),
            key_workers: arns(&["arn:aws:iam::1:role/rtdb.c1.*.worker"]),
            key_control: arns(&["arn:aws:iam::1:role/rtdb.c1.control"]),
            partner_nodes: arns(&["arn:aws:iam::2:role/rtdb.c2.recovery.node"]),
            partners: arns(&["arn:aws:iam::2:role/rtdb.c2.control", "arn:aws:iam::2:role/rtdb.c2.*.node"]),
        }
    }
}

impl Place {
    #[allow(clippy::expect_used, reason = "`concrete` refuses a pool policy without a pool, and the cell root names an own pool only in its `member_` sections, which have one. A policy with a missing pool must not be rendered.")]
    pub(super) fn arns(self, facts: &Facts, pool: Option<&str>) -> Vec<String> {
        let homes = &facts.key_home;
        let buckets = |home| match home {
            Home::Rtdb => &homes.key_buckets,
            Home::Log => &homes.log_key_buckets,
        };
        match self {
            Self::Buckets(home) => buckets(home).clone(),
            Self::DomainKeys => homes.domain_keys.clone(),
            Self::Objects(keys) => {
                let pool = if needs_pool(keys) { pool.expect("pool scope was bound before rendering") } else { "" };
                let (home, pattern) = keys.pattern(facts.domain.as_str(), facts.cell.as_str(), pool);
                buckets(home).iter().map(|bucket| format!("{bucket}/{pattern}")).collect()
            }
        }
    }

    /// An HCL expression for the list of ARNs.
    pub(super) fn template(self) -> String {
        let buckets = |home| match home {
            Home::Rtdb => "key_buckets",
            Home::Log => "log_key_buckets",
        };
        match self {
            Self::Buckets(home) => buckets(home).into(),
            Self::DomainKeys => "domain_keys".into(),
            Self::Objects(keys) => {
                let (home, pattern) = keys.pattern("${domain}", "${cell}", "${pool}");
                format!(r#"[for bucket in {} : "${{bucket}}/{pattern}"]"#, buckets(home))
            }
        }
    }
}

impl Wrapping {
    /// The entry that names the storage domain.
    fn domain_entry(self) -> &'static str { if names_domain(self) { DOMAIN_CONTEXT } else { SCOPE_CONTEXT } }

    /// The pattern of the wrapping context, if only some of these keys count. Logkeeper gives KMS the context in hex.
    fn context(self) -> Option<String> {
        names_purpose(self).then(|| format!("{}*", hex_bytes(POOL_SIGNER.context_start())))
    }

    pub(super) fn concrete(self, facts: &Facts) -> Vec<(String, Value)> {
        let entry = |name: &str, value: &str| Value::Object([(format!("kms:EncryptionContext:{name}"), json!(value))].into_iter().collect());
        let domain = ("StringEquals".to_owned(), entry(self.domain_entry(), facts.domain.as_str()));
        let context = self.context().map(|context| ("StringLike".to_owned(), entry(WRAPPING_CONTEXT, &context)));
        [Some(domain), context].into_iter().flatten().collect()
    }

    pub(super) fn template(self) -> Vec<String> {
        let domain = format!(r#""StringEquals": {{"kms:EncryptionContext:{}": ${{jsonencode(domain)}}}}"#, self.domain_entry());
        let context = self.context().map(|context| format!(r#""StringLike": {{"kms:EncryptionContext:{WRAPPING_CONTEXT}": "{context}"}}"#));
        [Some(domain), context].into_iter().flatten().collect()
    }
}

fn allow(sid: &str, actions: &[&'static str], places: &[Place], condition: Option<Condition>) -> Statement {
    Statement::allow(sid.to_owned(), actions.to_vec(), places.iter().copied().map(Resource::KeyHome).collect(), condition)
}

/// A denial in a role's own policy, over whatever else grants the act.
fn refuse(sid: &str, actions: &[&'static str], places: &[Place]) -> Statement {
    Statement { effect: Effect::Deny, ..allow(sid, actions, places, None) }
}

/// A statement of a policy that a bucket or a key itself has.
fn of_resource(statement: Statement) -> Statement { Statement { every_principal: true, ..statement } }

fn objects(keys: &[Keys]) -> Vec<Place> { keys.iter().copied().map(Place::Objects).collect() }

fn read(sid: &str, keys: &[Keys]) -> Statement { allow(sid, &[GET], &objects(keys), None) }
fn create(sid: &str, keys: &[Keys]) -> Statement { allow(sid, &[PUT], &objects(keys), Some(Condition::CreateOnly)) }
fn replace(sid: &str, keys: &[Keys]) -> Statement { allow(sid, &[PUT], &objects(keys), Some(Condition::CompareAndSwap)) }

/// What `BucketKeyService` asks of both buckets when it opens, and a process of the buckets of the log's home. It refuses a bucket
/// that keeps versions, is replicated or has a lock.
const POSTURE: [&str; 3] = [VERSIONING, REPLICATION, OBJECT_LOCK];

/// S3 answers 404 for a key that nobody wrote only to a caller that may list the bucket. Otherwise it answers 403, which reads as
/// unavailable, so every create would fail. The buckets hold only this cell's domain, and S3 judges this without a prefix, so the
/// grant names none.
fn list() -> Statement { allow("KeyBucketList", &[LIST], &[Place::Buckets(Home::Rtdb)], None) }

/// `BucketKeyService` also asks whether the domain's key and its replica are enabled, symmetric and multi-Region.
fn describe(sid: &str) -> Statement { allow(sid, &["kms:DescribeKey"], &[Place::DomainKeys], None) }

fn open_rtdb() -> Vec<Statement> {
    vec![
        allow("KeyBucketPosture", &POSTURE, &[Place::Buckets(Home::Rtdb)], None),
        list(),
        describe("DomainKeyDescribe"),
    ]
}

/// Logkeeper's own statements let a node and a follower read whether the log's buckets keep versions, and this the rest.
fn open_log() -> Statement { allow("LogKeyBucketPosture", &[REPLICATION, OBJECT_LOCK], &[Place::Buckets(Home::Log)], None) }

const WRAP: [&str; 2] = ["kms:Encrypt", "kms:Decrypt"];
const UNWRAP: [&str; 1] = ["kms:Decrypt"];

fn use_key(sid: &str, uses: &[&'static str], wrapping: Wrapping) -> Statement {
    allow(sid, uses, &[Place::DomainKeys], Some(Condition::Wraps(wrapping)))
}

/// What a node reads to serve its databases, and a follower to serve relayed reads.
const NODE_KEYS: [Keys; 5] = [Keys::Lineages, Keys::Keyrings, Keys::LineageKeks, Keys::Tokens, Keys::Recovery];

fn node_objects() -> Vec<Statement> {
    vec![
        read("KeyObjectsRead", &NODE_KEYS),
        // A lineage key at a database's birth, a custody group key, a publication's keyring, the lineage KEK of its pool, a
        // generation of token keys or of a recovery bucket.
        create("KeyObjectsCreateOnly", &NODE_KEYS),
        // A node names a keyring's objects, punctures one, records an erase and retires the keyring once collection deleted every
        // object that it covers.
        replace("KeyringCompareAndSwap", &[Keys::Keyrings]),
        // The revocation of a custody group.
        replace("CustodyTombstone", &[Keys::Custody]),
    ]
}

/// A worker's jobs open the keyrings of their inputs, publish those of their outputs and record erasures. They read no log and
/// open no custody group, and the pattern of the lineages also covers the custody keys.
fn worker_objects() -> Vec<Statement> {
    vec![
        read("KeyObjectsRead", &[Keys::Lineages, Keys::LineageKeks, Keys::Keyrings, Keys::Tokens]),
        refuse("WorkersReadNoLogOrCustodyKeys", &[GET, "s3:GetObjectVersion"], &objects(&[Keys::Custody, Keys::All(Home::Log)])),
        create("KeyringCreateOnly", &[Keys::Keyrings]),
        replace("KeyringCompareAndSwap", &[Keys::Keyrings]),
    ]
}

/// A disposal retires the keys of a database, and a node the recovery keys that are past their expiry.
fn retirement() -> Vec<Statement> {
    vec![
        replace("LineageTombstone", &[Keys::Lineages]),
        replace("GenerationTombstone", &[Keys::Tokens, Keys::Recovery]),
    ]
}

/// The first node of a pool stages its session-state key, and every node opens it.
fn stage_session_state() -> Statement { create("StagePoolSessionStateKey", &[Keys::SessionState]) }

/// Control creates and reads the due signing keys of every pool, and wraps nothing else.
fn control() -> Vec<Statement> {
    vec![
        allow("KeyBucketVersioning", &[VERSIONING], &[Place::Buckets(Home::Rtdb)], None),
        list(),
        read("ReadDueSigningKeys", &[Keys::EveryDueSigning]),
        create("CreateDueSigningKeys", &[Keys::EveryDueSigning]),
        use_key("WrapDueSigningKeys", &WRAP, Wrapping::DueSigning),
    ]
}

/// What the key buckets refuse a role that may write there, whatever else grants it.
fn put_boundary() -> Vec<Statement> {
    let outside = |sid, keys, callers| Statement { all_but: true, ..of_resource(Statement {
        effect: Effect::Deny, ..allow(sid, &[PUT], &objects(&[keys]), Some(Condition::From(callers)))
    }) };
    vec![
        outside("DenyWorkerPutOutsideKeyrings", Keys::Keyrings, Callers::KeyWorkers),
        outside("DenyControlPutOutsideDueSigning", Keys::EveryDueSigning, Callers::KeyControl),
    ]
}

/// The grants of a member account's role in the key buckets: those of the home role, with its own pool's keys. S3 limits a bucket's
/// policy to 20 KiB, so the statements are as few as they can be.
fn member(grants: Vec<Statement>) -> Vec<Statement> {
    let posture = allow("KeyBucketPosture", &[POSTURE.as_slice(), &[LIST]].concat(), &[Place::Buckets(Home::Rtdb)], None);
    [vec![posture], grants].concat()
}

/// Those of a node or a follower, which also opens the log's home and its pool's own keys.
fn log_member(grants: Vec<Statement>) -> Vec<Statement> {
    member([vec![open_log()], grants, vec![read("ReadPoolKeys", &[Keys::DueSigning, Keys::SessionState])]].concat())
}

/// How a member account's role uses the KMS keys, for the keys' own policies.
fn member_use(uses: &[&'static str]) -> Vec<Statement> {
    vec![
        describe("KeyDescribe"),
        use_key("DomainEnvelope", uses, Wrapping::Generations),
        use_key("KeyHomeEnvelope", uses, Wrapping::PoolKeys),
    ]
}

/// The keys by which a partner cell restores the databases of a lost one.
const RESTORED: [Keys; 2] = [Keys::Lineages, Keys::Recovery];

/// The designated recovery node reads the lost cell's key bucket in its own region. Here the facts are the lost cell's.
fn recovery_source() -> Vec<Statement> {
    vec![
        // The key home opens no bucket before it knows that the bucket keeps no versions.
        allow("OpenSourceKeyBucket", &[VERSIONING], &[Place::Buckets(Home::Rtdb)], None),
        read("ReadSourceRecoveryKeys", &RESTORED),
        use_key("DecryptSourceKeyEnvelopes", &UNWRAP, Wrapping::Generations),
        use_key("DecryptSourceKeyHome", &UNWRAP, Wrapping::PoolKeys),
    ]
}

/// The other side of [`recovery_source`], in the policy of this cell's key bucket.
fn partner_bucket() -> Vec<Statement> {
    let restored = objects(&RESTORED);
    let opened = [restored.as_slice(), &[Place::Buckets(Home::Rtdb)]].concat();
    vec![
        of_resource(allow("RecoveryPartnersReadSourceKeys", &[GET, VERSIONING], &opened, Some(Condition::From(Callers::PartnerNodes)))),
        Statement { all_but: true, ..of_resource(Statement {
            effect: Effect::Deny,
            ..allow("DenyRecoveryPartnersOutsideSourceKeys", &[GET], &restored, Some(Condition::From(Callers::Partners)))
        }) },
    ]
}

/// The same in the policy of this cell's KMS key.
fn partner_key() -> Vec<Statement> {
    [("RecoveryPartnersDecryptSourceEnvelopes", Wrapping::Generations), ("RecoveryPartnersDecryptSourceKeyHome", Wrapping::PoolKeys)]
        .map(|(sid, wrapping)| of_resource(allow(
            sid, &UNWRAP, &[Place::DomainKeys], Some(Condition::WrapsFrom(wrapping, Callers::PartnerNodes)),
        )))
        .to_vec()
}

/// The sections `root` renders. The cell's name the storage domain and never a pool, but for the `member_` ones, which name the pool of
/// the caller. A pool's name its own.
pub(super) fn sections(root: Root) -> Vec<(&'static str, Vec<Statement>)> {
    let pool_keys = || vec![
        read("ReadPoolDueSigningKeys", &[Keys::DueSigning]),
        read("ReadPoolSessionStateKey", &[Keys::SessionState]),
    ];
    match root {
        Root::Pool => vec![
            ("node", [pool_keys(), vec![stage_session_state()]].concat()),
            ("follower", pool_keys()),
        ],
        Root::Cell => vec![
            ("control", control()),
            // A node's statements are longer than IAM accepts inline for one role, so the pool attaches these parts apart.
            ("node_open", [open_rtdb(), vec![open_log()]].concat()),
            ("node", [vec![
                use_key("DomainKeyUse", &WRAP, Wrapping::Generations),
                use_key("KeyHomeKeyUse", &WRAP, Wrapping::PoolKeys),
            ], node_objects()].concat()),
            ("node_retirement", [retirement(), vec![
                refuse("KeyHomesNeverDelete", &["s3:DeleteObject", "s3:DeleteObjectVersion"], &objects(&[Keys::All(Home::Rtdb), Keys::All(Home::Log)])),
            ]].concat()),
            // A worker unwraps the lineage KEK of a database's birth pool and the token keys, and wraps none.
            ("worker", [open_rtdb(), vec![
                use_key("LineageKekUnwrap", &UNWRAP, Wrapping::PoolKeys),
                use_key("TokenKeyUnwrap", &UNWRAP, Wrapping::Generations),
            ], worker_objects()].concat()),
            // A follower reads and unwraps what a node does, and writes nothing.
            ("follower", [open_rtdb(), vec![
                open_log(),
                use_key("DomainKeyUnwrap", &UNWRAP, Wrapping::Generations),
                use_key("KeyHomeKeyUnwrap", &UNWRAP, Wrapping::PoolKeys),
                read("KeyObjectsRead", &NODE_KEYS),
            ]].concat()),
            ("put_boundary", put_boundary()),
            ("member_node", log_member([node_objects(), retirement(), vec![stage_session_state()]].concat())),
            ("member_worker", member(worker_objects())),
            ("member_follower", log_member(vec![read("KeyObjectsRead", &NODE_KEYS)])),
            ("member_node_use", member_use(&WRAP)),
            ("member_worker_use", member_use(&UNWRAP)),
            ("member_follower_use", member_use(&UNWRAP)),
            ("recovery_source", recovery_source()),
            ("partner_bucket", partner_bucket()),
            ("partner_key", partner_key()),
        ],
    }
}

#[cfg(test)]
mod tests;
