//! The IAM statements of the key homes: who reads, creates, replaces and unwraps which key.
//!
//! There are two homes, each with two buckets and a multi-Region KMS key of its own. Logkeeper's holds the segment keys and the
//! KEKs that wrap them. RTDB's holds every other key. Each key object lies under `keys/<domain>/` in both buckets of its home.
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
//! | `log/<log>/seg/<segment>`, in the log's home    | a segment's key                       | node: creates, retires                  |
//! | `kek/<pool>`, `kek/<pool>/g<generation>`, there | the KEKs of a pool's segment keys     | node: creates                           |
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

use rtdb_value::object::path::KEY_HOME_PREFIX;
use rtdb_keys::{PoolKeyPurpose, due_signing::DUE_SIGNING, names::{DOMAIN_CONTEXT, directory}, session_state::SESSION_STATE};
use rtdb_value::ordered_hex::hex_bytes;
use serde_json::{Value, json};

use super::{Callers, Condition, Effect, Facts, Resource, Root, Statement};

/// The entries of the encryption context by which Logkeeper's `AwsKms` names the storage domain and what it wraps.
const SCOPE_CONTEXT: &str = "scope";
const WRAPPING_CONTEXT: &str = "keyhome-context";

const GET: &str = "s3:GetObject";
const PUT: &str = "s3:PutObject";
const LIST: &str = "s3:ListBucket";
const VERSIONING: &str = "s3:GetBucketVersioning";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Home {
    Rtdb,
    Log,
}

/// Which keys of a home a pattern covers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Keys {
    /// Every key of the home.
    All(Home),
    /// The keys of the fork families, and their custody keys below them.
    Lineages,
    Custody,
    Keyrings,
    LineageKeks,
    /// The token keys of the databases, `<database id>/<generation>`. The id is 64 hex digits, which no directory's name matches.
    Tokens,
    Recovery,
    Segments,
    LogKeks,
    /// The due signing keys of every pool of the cell.
    EveryDueSigning,
    /// The due signing keys of the pool that the statements are bound to.
    DueSigning,
    SessionState,
}

impl Keys {
    const fn home(self) -> Home {
        match self {
            Self::All(home) => home,
            Self::Segments | Self::LogKeks => Home::Log,
            Self::Lineages | Self::Custody | Self::Keyrings | Self::LineageKeks | Self::Tokens | Self::Recovery | Self::EveryDueSigning
                | Self::DueSigning | Self::SessionState => Home::Rtdb,
        }
    }

    /// The pattern below `keys/<domain>/`.
    fn pattern(self, cell: &str, pool: &str) -> String {
        let purpose = |purpose: &PoolKeyPurpose| format!("{}/*", purpose.directory(cell, pool));
        match self {
            Self::All(_) => "*".into(),
            Self::Lineages => format!("{}/*", directory::LINEAGES),
            Self::Custody => format!("{}/*/{}/*", directory::LINEAGES, directory::CUSTODY),
            Self::Keyrings => format!("{}/*", directory::KEYRINGS),
            Self::LineageKeks => format!("{}/*", directory::LINEAGE_KEKS),
            Self::Tokens => format!("{}/*", "?".repeat(64)),
            Self::Recovery => format!("{}/*", directory::RECOVERY_KEYS),
            Self::Segments => "log/*/seg/*".into(),
            Self::LogKeks => "kek/*".into(),
            Self::EveryDueSigning => DUE_SIGNING.directory(cell, "*"),
            Self::DueSigning => purpose(&DUE_SIGNING),
            Self::SessionState => purpose(&SESSION_STATE),
        }
    }
}

/// A part of a key home, in both regions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Place {
    /// The two buckets themselves.
    Buckets(Home),
    Objects(Keys),
    /// The KMS key and its replica.
    KmsKeys(Home),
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
    /// The ARNs of the log's KMS key and its replica.
    pub log_keys: Vec<String>,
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
            log_keys: arns(&["arn:aws:kms:r1:1:key/mrk-log", "arn:aws:kms:r2:1:key/mrk-log"]),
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
            Self::KmsKeys(Home::Rtdb) => homes.domain_keys.clone(),
            Self::KmsKeys(Home::Log) => homes.log_keys.clone(),
            Self::Objects(keys) => {
                let pool = match keys {
                    Keys::DueSigning | Keys::SessionState => pool.expect("pool scope was bound before rendering"),
                    _ => "",
                };
                let (domain, pattern) = (facts.domain.as_str(), keys.pattern(facts.cell.as_str(), pool));
                buckets(keys.home()).iter().map(|bucket| format!("{bucket}/{KEY_HOME_PREFIX}/{domain}/{pattern}")).collect()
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
            Self::KmsKeys(Home::Rtdb) => "domain_keys".into(),
            Self::KmsKeys(Home::Log) => "log_keys".into(),
            Self::Objects(keys) => format!(
                r#"[for bucket in {} : "${{bucket}}/{KEY_HOME_PREFIX}/${{domain}}/{}"]"#, buckets(keys.home()), keys.pattern("${cell}", "${pool}"),
            ),
        }
    }
}

/// What a KMS key wraps, told by the encryption context.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Wrapping {
    /// The token keys and the keys of the recovery buckets, which `BucketKeyService` wraps.
    Generations,
    /// The keys that Logkeeper's `AwsKms` wraps: every KEK, and the session-state and due signing keys.
    PoolKeys,
    /// The due signing keys alone.
    DueSigning,
}

impl Wrapping {
    /// The entry that names the storage domain.
    const fn domain_entry(self) -> &'static str {
        match self {
            Self::Generations => DOMAIN_CONTEXT,
            Self::PoolKeys | Self::DueSigning => SCOPE_CONTEXT,
        }
    }

    /// The pattern of the wrapping context, if only some of these keys count. Logkeeper gives KMS the context in hex.
    fn context(self) -> Option<String> {
        match self {
            Self::Generations | Self::PoolKeys => None,
            Self::DueSigning => Some(format!("{}*", hex_bytes(DUE_SIGNING.context_start()))),
        }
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
const POSTURE: [&str; 3] = [VERSIONING, "s3:GetReplicationConfiguration", "s3:GetBucketObjectLockConfiguration"];

/// S3 answers 404 for a key that nobody wrote only to a caller that may list the bucket. Otherwise it answers 403, which reads as
/// unavailable, so every create would fail. The buckets of both homes hold only this cell's domain, and S3 judges this without a
/// prefix, so the grant names none.
fn list(sid: &str, home: Home) -> Statement { allow(sid, &[LIST], &[Place::Buckets(home)], None) }

/// `BucketKeyService` also asks whether the domain's key and its replica are enabled, symmetric and multi-Region.
fn describe(sid: &str) -> Statement { allow(sid, &["kms:DescribeKey"], &[Place::KmsKeys(Home::Rtdb)], None) }

fn open_rtdb() -> Vec<Statement> {
    vec![
        allow("KeyBucketPosture", &POSTURE, &[Place::Buckets(Home::Rtdb)], None),
        list("KeyBucketList", Home::Rtdb),
        describe("DomainKeyDescribe"),
    ]
}

fn open_log() -> Vec<Statement> {
    vec![
        allow("LogKeyBucketPosture", &POSTURE, &[Place::Buckets(Home::Log)], None),
        list("LogKeyBucketList", Home::Log),
    ]
}

const WRAP: [&str; 2] = ["kms:Encrypt", "kms:Decrypt"];
const UNWRAP: [&str; 1] = ["kms:Decrypt"];

fn use_key(sid: &str, uses: &[&'static str], home: Home, wrapping: Wrapping) -> Statement {
    allow(sid, uses, &[Place::KmsKeys(home)], Some(Condition::Wraps(wrapping)))
}

/// What a node reads to serve its databases, and a follower to serve relayed reads.
const NODE_KEYS: [Keys; 7] = [Keys::Lineages, Keys::Keyrings, Keys::Segments, Keys::LogKeks, Keys::LineageKeks, Keys::Tokens, Keys::Recovery];

fn node_objects() -> Vec<Statement> {
    vec![
        read("KeyObjectsRead", &NODE_KEYS),
        // A lineage key at a database's birth, a custody group key, a publication's keyring, a segment's key at genesis, the KEKs of
        // its pool, a generation of token keys or of a recovery bucket.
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
        refuse("WorkersReadNoLogOrCustodyKeys", &[GET, "s3:GetObjectVersion"], &objects(&[Keys::All(Home::Log), Keys::Custody])),
        create("KeyringCreateOnly", &[Keys::Keyrings]),
        replace("KeyringCompareAndSwap", &[Keys::Keyrings]),
    ]
}

/// A disposal retires the keys of a database, and a node the recovery keys that are past their expiry.
fn retirement() -> Vec<Statement> {
    vec![
        replace("LineageTombstone", &[Keys::Lineages]),
        replace("SegmentKeyTombstone", &[Keys::Segments]),
        replace("GenerationTombstone", &[Keys::Tokens, Keys::Recovery]),
    ]
}

/// The first node of a pool stages its session-state key, and every node opens it.
fn stage_session_state() -> Statement { create("StagePoolSessionStateKey", &[Keys::SessionState]) }

/// Control creates and reads the due signing keys of every pool, and wraps nothing else.
fn control() -> Vec<Statement> {
    vec![
        allow("KeyBucketVersioning", &[VERSIONING], &[Place::Buckets(Home::Rtdb)], None),
        list("KeyBucketList", Home::Rtdb),
        read("ReadDueSigningKeys", &[Keys::EveryDueSigning]),
        create("CreateDueSigningKeys", &[Keys::EveryDueSigning]),
        use_key("WrapDueSigningKeys", &WRAP, Home::Rtdb, Wrapping::DueSigning),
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
fn member(homes: &[Home], grants: Vec<Statement>, pool_keys: bool) -> Vec<Statement> {
    let buckets = homes.iter().copied().map(Place::Buckets).collect::<Vec<_>>();
    let mut statements = vec![allow("KeyBucketPosture", &[POSTURE.as_slice(), &[LIST]].concat(), &buckets, None)];
    statements.extend(grants);
    if pool_keys { statements.push(read("ReadPoolKeys", &[Keys::DueSigning, Keys::SessionState])); }
    statements
}

/// How a member account's role uses the KMS keys, for the keys' own policies.
fn member_use(uses: &[&'static str]) -> Vec<Statement> {
    vec![
        describe("KeyDescribe"),
        use_key("DomainEnvelope", uses, Home::Rtdb, Wrapping::Generations),
        use_key("KeyHomeEnvelope", uses, Home::Rtdb, Wrapping::PoolKeys),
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
        use_key("DecryptSourceKeyEnvelopes", &UNWRAP, Home::Rtdb, Wrapping::Generations),
        use_key("DecryptSourceKeyHome", &UNWRAP, Home::Rtdb, Wrapping::PoolKeys),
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
            sid, &UNWRAP, &[Place::KmsKeys(Home::Rtdb)], Some(Condition::WrapsFrom(wrapping, Callers::PartnerNodes)),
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
            ("node_open", [open_rtdb(), open_log()].concat()),
            ("node", [vec![
                use_key("DomainKeyUse", &WRAP, Home::Rtdb, Wrapping::Generations),
                use_key("KeyHomeKeyUse", &WRAP, Home::Rtdb, Wrapping::PoolKeys),
                use_key("LogKeyUse", &WRAP, Home::Log, Wrapping::PoolKeys),
            ], node_objects()].concat()),
            ("node_retirement", [retirement(), vec![
                refuse("KeyHomesNeverDelete", &["s3:DeleteObject", "s3:DeleteObjectVersion"], &objects(&[Keys::All(Home::Rtdb), Keys::All(Home::Log)])),
            ]].concat()),
            // A worker unwraps the lineage KEK of a database's birth pool and the token keys, and wraps none.
            ("worker", [open_rtdb(), vec![
                use_key("LineageKekUnwrap", &UNWRAP, Home::Rtdb, Wrapping::PoolKeys),
                use_key("TokenKeyUnwrap", &UNWRAP, Home::Rtdb, Wrapping::Generations),
            ], worker_objects()].concat()),
            // A follower reads and unwraps what a node does, and writes nothing.
            ("follower", [open_rtdb(), open_log(), vec![
                use_key("DomainKeyUnwrap", &UNWRAP, Home::Rtdb, Wrapping::Generations),
                use_key("KeyHomeKeyUnwrap", &UNWRAP, Home::Rtdb, Wrapping::PoolKeys),
                use_key("LogKeyUnwrap", &UNWRAP, Home::Log, Wrapping::PoolKeys),
                read("KeyObjectsRead", &NODE_KEYS),
            ]].concat()),
            ("put_boundary", put_boundary()),
            ("member_node", [member(&[Home::Rtdb, Home::Log], [node_objects(), retirement()].concat(), true), vec![stage_session_state()]].concat()),
            ("member_worker", member(&[Home::Rtdb], worker_objects(), false)),
            ("member_follower", member(&[Home::Rtdb, Home::Log], vec![read("KeyObjectsRead", &NODE_KEYS)], true)),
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
