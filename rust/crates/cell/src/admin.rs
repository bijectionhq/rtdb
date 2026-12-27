//! The operator's admin API on the control process: its requests and their answers, as an
//! operator writes them and `rtdb.operator.v1` carries them.

use std::num::NonZeroU64;

use rtdb_store::register::{Db, NodeId, Pool};
use rtdb_cell_registers::founder_declaration::FounderAuthority;
use rtdb_domain::stale_work::StaleWorkBound;
pub use rtdb_domain::cell_account::{CellAccount, CellAccountState};
pub use rtdb_domain::revision::RevisionSet;
use rtdb_domain::tenant::TenantSelectors;
use serde::{Deserialize, Serialize};

use rtdb_cell_records::restore_points::RestorePoints;
use rtdb_cell_registers::extension::ExtensionPayload;
pub use rtdb_cell_membership::membership::{AdvertisedMember, PoolPopulation};

#[path = "admin_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admin_step;
use admin_step::Effect;

/// An operator's admin request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    /// A new, empty database named `name` in `pool`, keeping `window_secs` of history
    /// (default and cap governed by the pool's `HistoryPolicy`).
    Create {
        name: String,
        pool: Pool,
        /// 64 lowercase hexadecimal digits, not all zero, signed in the birth. RTDB never interprets it.
        statement: rtdb_history::lineage::BirthStatement,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_secs: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stale_work_bound_micros: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "TenantSelectors::deserialize_present")]
        tenant_grants: Option<TenantSelectors>,
        /// Explicit Erase and Export extensions, each `{identity, rights}` naming a capability key of the audience.
        #[serde(default, skip_serializing_if = "rtdb_domain::tenant::ExplicitCeilings::is_empty")]
        explicit_ceilings: rtdb_domain::tenant::ExplicitCeilings,
    },
    /// End the database `name` binds, a quarantined one included; disposal follows from its timer.
    /// `statement` is what the owner of the database states, with the id of the database it decided about. It is refused if
    /// `name` binds another one. It never comes from RTDB.
    /// `writer_epoch` is the writer that was suspended before the owner decided. The drop is refused if that epoch
    /// has moved. A quarantined database has no writer to suspend, and `ReadQuarantine` answers its epoch.
    /// `holds_read_after_quarantine` is the `digest` that `ReadQuarantine` answered before the holds were read. A quarantined
    /// database is dropped only by an order that names it, and an order that names one where none stands is refused.
    /// `lost_keepers` is needed only when a stamp hides the database, has its receipt, and lost the keepers of its segment. It is
    /// judged as in `DeclareLoss`. A drop that does not need it does not look at it.
    /// `owed_counters_abandoned` gives up the owner counters that the database still owes. Without it the drop is refused while
    /// one is owed.
    Drop {
        name: String,
        writer_epoch: NonZeroU64,
        statement: rtdb_cell_registers::records::DropStatement,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        holds_read_after_quarantine: Option<[u8; 32]>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lost_keepers: Option<LostKeepers>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        owed_counters_abandoned: bool,
    },
    /// A new database `child`, forked from `parent` as of `as_of_micros`, or at its head with every commit that was
    /// acknowledged before. `valid_time_micros` is refused: no fork is cut by it.
    /// `window_secs` defaults to the parent's window. One that is asked for is at least one hour and at most the pool's
    /// `HistoryPolicy::max_window`.
    Fork {
        parent: String,
        child: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        as_of_micros: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        valid_time_micros: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        window_secs: Option<u64>,
    },
    /// Resolve `as_of_micros` to a surviving cut and restore `name` in place.
    /// With `keep_undone`, the undone head is first kept as a fork bound to that name in the same pool.
    /// `statement` names the database by its id, and RTDB refuses the order for another database. A serving database takes
    /// `standalone` with the `last_commit` that `restore_points` answered. A later commit refuses the order, so a database that
    /// is written all the time is suspended first. A suspended one takes `suspension` with exactly its suspension, which the
    /// restore ends.
    ///
    /// Control checks custody from the immutable birth. An operator cannot restore managed
    /// data, even under a suspension. Its owner must order the restore under a matching freeze.
    ///
    /// The request has no retry key, so each one is a new order. After a lost answer the unchanged request can be sent again:
    /// a restore is a commit, so once it landed the old `last_commit` refuses the order. One with a newer `last_commit` undoes
    /// what was committed since.
    Restore {
        name: String,
        as_of_micros: i64,
        statement: rtdb_cell_registers::records::RestoreStatement,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        keep_undone: Option<String>,
    },
    /// Move `name` to `to_pool`, in the same storage domain: a pool in another domain is refused `rtdb.multi/move-domain`.
    /// Answers `Routed`, stamped with the route generation that names `to_pool`.
    Move { name: String, to_pool: Pool },
    /// Declare `name`'s awake database lost (its segment's keepers gone beyond a quorum). Operator only: `keepers` names
    /// the lost members of its current segment, each once and nobody else (keeper ids in hex): two or three of three, or
    /// the single local keeper. `terminated` names their instances, `statement` says how the termination was
    /// established, and `confirmed` that they are terminated for good, not merely unreachable. `retry_key` is the
    /// time it was made, in Unix milliseconds as 8 big-endian bytes, and then 24 random bytes. Any other form, such as a
    /// digest, is refused `rtdb.multi/loss-retry-key`. A key of a loss never expires.
    /// Repeat a call without an answer with the same key and statement: any operator then gets the one outcome. The key refuses any other statement, and a head that moved on needs a new key.
    /// It ends the lost log for good. A later pass records which retention pins were lost with it, and then destroys the last
    /// segment and its keys. After that an encrypted copy made before cannot be read.
    /// `replaced` names every member of the segment before, and only when those are gone for good too and no checkpoint covers
    /// that segment's end. The successor then starts at the newest checkpoint, and acknowledged commits above it are lost.
    /// When only a pending restore lost its keepers and `keepers` names them, the call gives that restore up, declares nothing
    /// and answers `rtdb.multi/loss-refuted`: the database is as it was before the restore.
    DeclareLoss {
        name: String,
        keepers: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        replaced: Vec<String>,
        terminated: Vec<String>,
        statement: String,
        confirmed: bool,
        retry_key: [u8; 32],
        #[serde(default, skip_serializing_if = "Option::is_none")]
        custody_edep: Option<u64>,
    },
    /// Point `name`'s route at `pool`, which must bind it: repairs a route a crashed create or move left. Answers `Routed`.
    Route { name: String, pool: Pool },
    /// Keep `name`'s superseded versions for `window_secs` of system time: at least one hour and at most the pool's
    /// `HistoryPolicy::max_window`. Widening applies only going forward: history the old window already let go stays gone.
    SetHistoryWindow { name: String, window_secs: u64 },
    /// `name`'s readable floor and restorable range. A parked database wakes to answer.
    RestorePoints { name: String },
    /// Read the current database bound by a name without waking it.
    Resolve { name: String },
    ReadStaleWorkBound { founder: Db },
    RaiseStaleWorkBound {
        founder: Db,
        expected_revision: NonZeroU64,
        bound_micros: u64,
        retry_key: [u8; 32],
    },
    RotateFounderTrust { expected_revision: NonZeroU64, roots_der: Vec<Vec<u8>> },
    /// Read the equivocation that quarantined the database without waking it.
    ReadQuarantine { name: String },
    /// Read what `name` never got from its dropped relatives: the erases that an operator has to repeat on it.
    ReadLostErases { name: String },
    /// Accept the verified held seal for a particular database.
    AcceptQuarantine { name: String, db: Db, seal: Vec<u8> },
    /// The pool-signer entry of `pool`'s current grant root set, which verifies the pool's signed births, restore
    /// markers and purge receipts. `name` is the database the operator binds under it; the answer echoes it.
    PoolSigner { name: String, pool: Pool },
    /// The processes advertised in `pool` with the build each states, or the Cell's pools when none is named.
    Members {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pool: Option<Pool>,
    },
    /// State that the process of exactly `instance` ended, for a data member whose lease expired. `because` says how
    /// that is known. The instance can never join again, and the statement decides no authority.
    SettleMember { pool: Pool, node: NodeId, instance: uuid::Uuid, because: String },
    /// The newest key-encryption key (KEK) generation of `pool`, and who ordered it.
    ReadPoolKek { pool: Pool },
    /// Replace KEK generation `replaces` of `pool`, the newest one, which `read_pool_kek` answers.
    /// Only segment keys created later are wrapped under the new key, and a node can seal under the old one for up to
    /// 30 seconds more. Whoever holds the old key and reads the key bucket still opens the older segments, so this alone
    /// does not answer a leaked key.
    /// After a lost answer the unchanged request can be sent again: it finishes the same rotation. A generation that is
    /// neither the newest one nor the one just replaced is refused `rtdb.cell/pool-kek-generation`.
    RotatePoolKek { pool: Pool, replaces: u32 },
    /// Open or close `account`, a twelve-digit AWS account in which the cell runs pools. Only an open one gets node
    /// certificates. A revision of zero says that it has no record yet. The same request answers the record that it made while
    /// that record stands.
    SetAccount { account: String, expected_revision: u64, state: CellAccountState },
    /// The open and the closed accounts in ascending order, after `after`: 100 of them without a `limit`, and at most 256.
    ListAccounts {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<u32>,
    },
    /// The RTDB builds that may write in the cell.
    ReadStoreAdmission {},
    /// Record the generation after `expected_generation`, which lists `revisions`: one to eight full lowercase commits.
    /// Repeating the edit moves the floor toward its generation. One that names an older generation answers
    /// `StoreAdmissionMoved` and records nothing.
    SetStoreAdmission { expected_generation: u64, revisions: RevisionSet },
    /// A critical operation interpreted by the installed operator extension.
    Extension(ExtensionPayload),
}

impl Request {
    pub(crate) fn mutates(&self) -> bool { admin_step::mutates(self.effect()) }

    fn effect(&self) -> Effect {
        match self {
            Self::RestorePoints { .. } | Self::Resolve { .. } | Self::ReadQuarantine { .. } | Self::PoolSigner { .. }
            | Self::ReadStaleWorkBound { .. } | Self::Members { .. } | Self::ReadLostErases { .. }
            | Self::ReadPoolKek { .. } | Self::ReadStoreAdmission {} | Self::ListAccounts { .. } => Effect::Observes,
            Self::Create { .. } | Self::Drop { .. } | Self::Fork { .. }
            | Self::Restore { .. } | Self::Move { .. } | Self::DeclareLoss { .. } | Self::Route { .. }
            | Self::SetHistoryWindow { .. } | Self::AcceptQuarantine { .. }
            | Self::RotateFounderTrust { .. } | Self::RaiseStaleWorkBound { .. } | Self::SettleMember { .. }
            | Self::RotatePoolKek { .. } | Self::SetStoreAdmission { .. } | Self::SetAccount { .. } => Effect::Decides,
            Self::Extension(_) => Effect::Unknown,
        }
    }
}

/// The answer to an admin request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
pub enum Reply {
    #[serde(deserialize_with = "rtdb_value::bare_variant::alone")]
    Done,
    /// A new database (create, fork, a declared loss's successor) exists and `name` binds it.
    Created { name: String, db: Db, scope: rtdb_cell_registers::records::ServingScope },
    /// The restore landed; `kept` holds the undone head when `keep_undone` was given.
    Restored {
        name: String,
        receipt: rtdb_cell_registers::records::RestoreReceipt,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        kept: Option<Db>,
    },
    /// The readable floor and restorable range of `name`.
    RestorePoints { name: String, points: RestorePoints },
    /// The name no longer binds a database.
    #[serde(deserialize_with = "rtdb_value::bare_variant::alone")]
    Gone,
    /// `name` routes to `pool` at RTDB's route generation `route_generation`: a move's or a route repair's receipt.
    /// A client's pool hint takes it and is replaced only by a higher generation.
    Routed { name: String, pool: Pool, route_generation: rtdb_cell_registers::records::RouteGeneration },
    /// The name and its database, when it has a current binding.
    Resolved { name: String, db: Option<Db> },
    StaleWorkBound {
        founder: Db,
        revision: NonZeroU64,
        #[serde(skip_serializing_if = "Option::is_none")]
        bound_micros: Option<u64>,
    },
    FounderTrustRotated { revision: NonZeroU64 },
    Quarantine {
        db: Db,
        /// The writer epoch of the head. A drop of the quarantined database names it.
        writer_epoch: u64,
        /// The quarantine that stands, which a drop names (`holds_read_after_quarantine`). It is read from the head.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        digest: Option<[u8; 32]>,
        /// Absent beside a `digest` when the evidence could not be read.
        incident: Option<rtdb_cell_registers::records::QuarantineRecord>,
    },
    LostErases { db: Db, lost: crate::lifecycle::desk::LostErases },
    /// The pool-signer entry of a pool's current grant root set, for the database `name`.
    PoolSigner { name: String, pool_signer: PublishedPoolSigner },
    /// The control pool and every data pool of the Cell that holds or has published members.
    MemberPools { cell: String, pools: Vec<Pool> },
    Members(PoolPopulation),
    /// The member as it is now settled, with the statement that stands: the first one made.
    MemberSettled { pool: Pool, member: AdvertisedMember },
    PoolKek {
        pool: Pool,
        /// The newest generation. A pool starts at 0, also before it has a key.
        generation: u32,
        /// The order that created this generation. Nobody orders generation 0.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        created_by: Option<rtdb_cell_registers::records::PoolKekOrder>,
        /// An order to replace this generation that did not take effect yet. Repeat its request to finish it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        unsettled: Option<rtdb_cell_registers::records::PoolKekOrder>,
    },
    /// The successor stands in both key buckets. The order says who asked for it first.
    PoolKekRotated { order: rtdb_cell_registers::records::PoolKekOrder },
    /// The account as this edit, or an earlier send of it, left it.
    AccountRecorded { account: String, record: CellAccount },
    /// Another edit was first. `current` is what stands, and nothing was recorded.
    AccountMoved { account: String, current: Option<CellAccount> },
    /// Each record is as it was read, without a common time. `next_after` is there while more accounts follow.
    Accounts {
        accounts: std::collections::BTreeMap<String, CellAccount>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_after: Option<String>,
    },
    /// The builds that may write in `cell`, read or as an edit left them. A cell without a record admits every build.
    StoreAdmission { cell: String, admission: Option<rtdb_cell_registers::records::StoreAdmissionRecord> },
    /// Another edit was first. `admission` is what stands, and nothing was recorded.
    StoreAdmissionMoved { cell: String, admission: Option<rtdb_cell_registers::records::StoreAdmissionRecord> },
    Extension(ExtensionPayload),
}

impl From<FounderAuthority> for Reply {
    fn from(authority: FounderAuthority) -> Self {
        Self::StaleWorkBound {
            founder: Db(uuid::Uuid::from_bytes(authority.founder())),
            revision: authority.entry_revision(),
            bound_micros: match authority.stale_work_bound() {
                StaleWorkBound::Undeclared => None,
                StaleWorkBound::Declared(micros) => Some(micros),
            },
        }
    }
}

/// The operator's statement that the keepers of a hidden stamp's segment are lost, with the fields of
/// [`Request::DeclareLoss`] that name one segment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LostKeepers {
    pub keepers: Vec<String>,
    pub terminated: Vec<String>,
    pub statement: String,
    pub confirmed: bool,
}

/// The pool-signer entry of a pool's published grant root set: its cell, pool, activation version and key
/// (base64 DER SubjectPublicKeyInfo), as a standalone installation's binding names it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PublishedPoolSigner {
    pub cell: String,
    pub pool: String,
    pub activation: u64,
    pub key: String,
}

impl PublishedPoolSigner {
    pub fn new(cell: &str, pool: &str, slot: &rtdb_trust::capability::PoolSignerSlot) -> Self {
        use base64::Engine as _;
        Self {
            cell: cell.to_owned(),
            pool: pool.to_owned(),
            activation: slot.version(),
            key: base64::engine::general_purpose::STANDARD.encode(slot.key().spki()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_the_retired_bulk_root_operation() {
        let request = serde_json::json!({ "operation": "set_grant_roots", "pool": "pool", "version": 1, "roots": {} });
        assert!(serde_json::from_value::<Request>(request).is_err());
    }

    use rtdb_cell_records::restore_points::{ReadableFloor, RestorableRange};

    #[test]
    fn a_whole_kind_with_a_restriction_beside_it_is_refused() {
        fn alone<T: serde::de::DeserializeOwned>(tag: &str, kind: &str, beside: &str) {
            assert!(serde_json::from_str::<T>(&format!(r#"{{"{tag}":"{kind}"}}"#)).is_ok(), "{kind}");
            for refused in [format!(r#"{{"{tag}":"{kind}",{beside}}}"#), format!(r#"{{{beside},"{tag}":"{kind}"}}"#)] {
                assert!(serde_json::from_str::<T>(&refused).is_err(), "{refused}");
            }
        }
        use rtdb_history::attachment::tenant_access::TenantAccess;
        alone::<TenantAccess>("state", "open", r#""identities":[]"#);
        alone::<TenantAccess>("state", "hidden", r#""identities":[]"#);
        alone::<rtdb_cell_registers::records::ForkDisposition>("state", "expired", r#""binding":null"#);
        alone::<Reply>("outcome", "done", r#""name":"orders""#);
        alone::<Reply>("outcome", "gone", r#""name":"orders""#);
    }

    #[test]
    fn admin_requests_read_as_operators_write_them() {
        let request: Request = serde_json::from_str(r#"{"operation":"restore","name":"orders","as_of_micros":5,"keep_undone":"orders-undone","statement":{"restored":"00000000-0000-0000-0000-000000000005","basis":{"standalone":{"last_commit":40}}}}"#).unwrap();
        assert_eq!(request, Request::Restore {
            name: "orders".into(), as_of_micros: 5, keep_undone: Some("orders-undone".into()),
            statement: rtdb_cell_registers::records::RestoreStatement {
                restored: Db(uuid::Uuid::from_u128(5)), basis: rtdb_cell_registers::records::RestoreBasis::Standalone { last_commit: 40 },
            },
        });
        assert!(serde_json::from_str::<Request>(r#"{"operation":"restore","name":"orders","as_of_micros":5}"#).is_err(),
            "a restore that does not say what it undoes is no order");
        assert!(serde_json::from_str::<Request>(r#"{"operation":"restore","name":"orders","as_of_micros":5,"statement":{"restored":"00000000-0000-0000-0000-000000000005","basis":"standalone"}}"#).is_err(),
            "the statement names the last commit that the operator saw");
        let key = serde_json::to_string(&[7u8; 32]).unwrap();
        let wire = format!(r#"{{"operation":"declare_loss","name":"orders","keepers":["1","2"],"terminated":["i-1"],"statement":"console","confirmed":true,"retry_key":{key}}}"#);
        let request: Request = serde_json::from_str(&wire).unwrap();
        assert!(matches!(request, Request::DeclareLoss { confirmed: true, retry_key: [7, ..], .. }));
        let keyless = wire.replace(&format!(r#","retry_key":{key}"#), "");
        assert!(serde_json::from_str::<Request>(&keyless).is_err(), "an operator can repeat only a loss with a retry key");
        for answer in ["none_known", "loss_accepted"] {
            let answered = wire.replace(r#""confirmed":true"#, &format!(r#""confirmed":true,"holds":"{answer}""#));
            assert!(serde_json::from_str::<Request>(&answered).is_err(), "a declaration says nothing about legal holds");
        }
        assert_eq!(serde_json::to_string(&request).unwrap(), wire);
        assert!(serde_json::from_str::<Request>(&wire.replace(r#""confirmed":true"#, r#""confirmed":true,"shard":2"#)).is_err());
        assert!(serde_json::from_str::<Request>(r#"{"operation":"create","name":"x"}"#).is_err(), "a create names its pool");
        for statement in [String::new(), "00".repeat(32), "5A".repeat(32), "5a".repeat(31)] {
            let wire = format!(r#"{{"operation":"create","name":"x","pool":"p","statement":"{statement}"}}"#);
            assert!(serde_json::from_str::<Request>(&wire).is_err(), "a birth statement is 64 lowercase hexadecimal digits, not all zero");
        }
        assert!(serde_json::from_str::<Request>(r#"{"operation":"create","name":"x","pool":"p"}"#).is_err(), "a create states its birth");
        let request: Request = serde_json::from_str(r#"{"operation":"set_history_window","name":"orders","window_secs":86400}"#).unwrap();
        assert_eq!(request, Request::SetHistoryWindow { name: "orders".into(), window_secs: 86_400 });
        let request: Request = serde_json::from_str(r#"{"operation":"restore_points","name":"orders"}"#).unwrap();
        assert_eq!(request, Request::RestorePoints { name: "orders".into() });
        assert!(serde_json::from_str::<Request>(r#"{"operation":"set_tier","name":"orders","tier":"free"}"#).is_err());
        let request: Request = serde_json::from_str(r#"{"operation":"create","name":"x","pool":"p","statement":"5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a"}"#).unwrap();
        assert_eq!(request, Request::Create {
            name: "x".into(), pool: Pool::new("p"), statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(), window_secs: None, stale_work_bound_micros: None, tenant_grants: None, explicit_ceilings: Default::default(),
        });
        let request: Request = serde_json::from_str(r#"{"operation":"fork","parent":"x","child":"y","window_secs":60}"#).unwrap();
        assert_eq!(request, Request::Fork { parent: "x".into(), child: "y".into(), as_of_micros: None, valid_time_micros: None, window_secs: Some(60) });
        let bitemporal: Request = serde_json::from_str(r#"{"operation":"fork","parent":"x","child":"y","as_of_micros":100,"valid_time_micros":250}"#).unwrap();
        assert_eq!(bitemporal, Request::Fork { parent: "x".into(), child: "y".into(), as_of_micros: Some(100), valid_time_micros: Some(250), window_secs: None });
        let request: Request = serde_json::from_str(r#"{"operation":"pool_signer","name":"x","pool":"p"}"#).unwrap();
        assert_eq!(request, Request::PoolSigner { name: "x".into(), pool: Pool::new("p") });
        let request: Request = serde_json::from_str(r#"{"operation":"members"}"#).unwrap();
        assert_eq!(request, Request::Members { pool: None });
        let request: Request = serde_json::from_str(r#"{"operation":"members","pool":"p"}"#).unwrap();
        assert_eq!(request, Request::Members { pool: Some(Pool::new("p")) });
        let wire = r#"{"operation":"settle_member","pool":"p","node":"n","instance":"00000000-0000-0000-0000-000000000007","because":"its task was stopped"}"#;
        let request: Request = serde_json::from_str(wire).unwrap();
        assert_eq!(request, Request::SettleMember {
            pool: Pool::new("p"), node: NodeId::new("n"), instance: uuid::Uuid::from_u128(7), because: "its task was stopped".into(),
        });
        assert!(request.mutates());
        assert!(serde_json::from_str::<Request>(r#"{"operation":"settle_member","pool":"p","node":"n","because":"gone"}"#).is_err(),
            "a statement names one instance");
        let request: Request = serde_json::from_str(r#"{"operation":"list_accounts"}"#).unwrap();
        assert_eq!(request, Request::ListAccounts { after: None, limit: None });
        assert!(!request.mutates());
        let set = |state: &str| serde_json::from_str::<Request>(&format!(
            r#"{{"operation":"set_account","account":"000011112222","expected_revision":0{state}}}"#,
        ));
        let request = set(r#","state":"Open""#).unwrap();
        assert_eq!(request, Request::SetAccount { account: "000011112222".into(), expected_revision: 0, state: CellAccountState::Open });
        assert!(request.mutates());
        for unsaid in ["", r#","state":null"#, r#","state":"""#, r#","state":"open""#] {
            assert!(set(unsaid).is_err(), "an account opens only by a request that says so: {unsaid}");
        }
        let request: Request = serde_json::from_str(r#"{"operation":"read_store_admission"}"#).unwrap();
        assert_eq!(request, Request::ReadStoreAdmission {});
        assert!(!request.mutates());
        assert!(serde_json::from_str::<Request>(r#"{"operation":"read_store_admission","pool":"p"}"#).is_err());
        let set = |revision: &str| serde_json::from_value::<Request>(serde_json::json!({
            "operation": "set_store_admission", "expected_generation": 3, "revisions": [revision],
        }));
        assert_eq!(set(&"a".repeat(40)).unwrap(), Request::SetStoreAdmission {
            expected_generation: 3, revisions: RevisionSet::new(["a".repeat(40)]).unwrap(),
        });
        assert!(set(&"a".repeat(40)).unwrap().mutates());
        assert!(set("a").is_err(), "a build is named by its full commit");
        let request: Request = serde_json::from_str(r#"{"operation":"read_pool_kek","pool":"p"}"#).unwrap();
        assert_eq!(request, Request::ReadPoolKek { pool: Pool::new("p") });
        assert!(!request.mutates());
        let request: Request = serde_json::from_str(r#"{"operation":"rotate_pool_kek","pool":"p","replaces":0}"#).unwrap();
        assert_eq!(request, Request::RotatePoolKek { pool: Pool::new("p"), replaces: 0 });
        assert!(request.mutates());
        assert!(serde_json::from_str::<Request>(r#"{"operation":"rotate_pool_kek","pool":"p"}"#).is_err(),
            "a rotation names the generation that it replaces");
    }

    #[test]
    fn operator_create_spells_explicit_ceilings_as_exact_rights_of_one_capability_key() {
        let key = "07".repeat(32);
        let wire = format!(r#"{{"operation":"create","name":"orders","pool":"p","statement":"{key}","tenant_grants":[{{"kind":"capability_key","cell":"cell","key_digest":"{key}"}}],"explicit_ceilings":[{{"identity":{{"kind":"capability_key","cell":"cell","key_digest":"{key}"}},"rights":["erase","export"]}}]}}"#);
        let request: Request = serde_json::from_str(&wire).unwrap();
        let Request::Create { explicit_ceilings, .. } = &request else { panic!("a create") };
        let [ceiling] = explicit_ceilings.entries() else { panic!("one extension") };
        assert!(ceiling.rights.erase && ceiling.rights.export);
        assert_eq!(serde_json::to_string(&request).unwrap(), wire);
        for refused in [r#"["all"]"#, r#"["read"]"#, r#"["erase","erase"]"#, "[]"] {
            let wire = wire.replace(r#"["erase","export"]"#, refused);
            assert!(serde_json::from_str::<Request>(&wire).is_err(), "{refused}");
        }
        let local = wire.replace(&format!(r#"{{"identity":{{"kind":"capability_key","cell":"cell","key_digest":"{key}"}}"#),
            r#"{"identity":{"kind":"local","realm":"cell","subject":"alice","incarnation":"01010101-0101-0101-0101-010101010101"}"#);
        assert!(serde_json::from_str::<Request>(&local).is_err(), "an account takes Erase and Export from configured grants");
    }

    #[test]
    fn operator_create_accepts_an_initial_stale_work_bound() {
        let wire = r#"{"operation":"create","name":"orders","pool":"p","statement":"5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a","stale_work_bound_micros":2592000000000}"#;
        let request: Request = serde_json::from_str(wire).unwrap();
        assert!(matches!(request, Request::Create { stale_work_bound_micros: Some(2_592_000_000_000), .. }));
        assert_eq!(serde_json::to_string(&request).unwrap(), wire);
    }

    #[test]
    fn founder_raise_requires_the_exact_revision_and_stamped_key_shape() {
        let founder = Db(uuid::Uuid::from_u128(5));
        let retry_key = [1u8; 32];
        let mut wire = serde_json::json!({
            "operation": "raise_stale_work_bound",
            "founder": founder,
            "expected_revision": 1,
            "bound_micros": 40,
            "retry_key": retry_key,
        });
        assert_eq!(serde_json::from_value::<Request>(wire.clone()).unwrap(), Request::RaiseStaleWorkBound {
            founder, expected_revision: NonZeroU64::MIN, bound_micros: 40, retry_key,
        });
        wire["expected_revision"] = 0.into();
        assert!(serde_json::from_value::<Request>(wire.clone()).is_err());
        wire["expected_revision"] = 1.into();
        wire["retry_key"].as_array_mut().unwrap().pop();
        assert!(serde_json::from_value::<Request>(wire).is_err());
    }

    #[test]
    fn founder_trust_rotation_names_the_predecessor_and_the_exact_anchors() {
        let wire = r#"{"operation":"rotate_founder_trust","expected_revision":1,"roots_der":[[1,2,3]]}"#;
        let request = Request::RotateFounderTrust { expected_revision: NonZeroU64::MIN, roots_der: vec![vec![1, 2, 3]] };
        assert_eq!(serde_json::from_str::<Request>(wire).unwrap(), request);
        assert_eq!(serde_json::to_string(&request).unwrap(), wire);
        let absent = r#"{"operation":"rotate_founder_trust","expected_revision":0,"roots_der":[[1,2,3]]}"#;
        assert!(serde_json::from_str::<Request>(absent).is_err());
    }

    #[test]
    fn extension_envelopes_preserve_opaque_bytes_and_refuse_retired_operations() {
        let payload = ExtensionPayload::new("example/v1", vec![0, 255]);
        let request = r#"{"operation":"extension","family":"example/v1","payload":"AP8="}"#;
        let reply = r#"{"outcome":"extension","family":"example/v1","payload":"AP8="}"#;
        assert_eq!(serde_json::to_string(&Request::Extension(payload.clone())).unwrap(), request);
        assert_eq!(serde_json::from_str::<Request>(request).unwrap(), Request::Extension(payload.clone()));
        assert_eq!(serde_json::to_string(&Reply::Extension(payload.clone())).unwrap(), reply);
        assert_eq!(serde_json::from_str::<Reply>(reply).unwrap(), Reply::Extension(payload));

        for retired in [
            r#"{"operation":"split","name":"orders","receiver":1,"ranges":[]}"#,
            r#"{"operation":"merge","name":"orders","shard":1}"#,
        ] {
            assert!(serde_json::from_str::<Request>(retired).is_err());
        }
    }

    #[test]
    fn a_move_receipt_names_the_pool_and_its_route_generation() {
        let reply = Reply::Routed { name: "orders".into(), pool: Pool::new("p2"), route_generation: rtdb_cell_registers::records::RouteGeneration(3) };
        assert_eq!(serde_json::to_value(&reply).unwrap(), serde_json::json!({
            "outcome": "routed", "name": "orders", "pool": "p2", "route_generation": 3,
        }));
    }

    #[test]
    fn pool_signer_answers_the_published_entry() {
        let slot = rtdb_trust::capability::PoolSigner::new(3, &[7; 32]).slot();
        let signer = PublishedPoolSigner::new("cell", "local", &slot);
        let wire = serde_json::to_value(Reply::PoolSigner { name: "x".into(), pool_signer: signer.clone() }).unwrap();
        assert_eq!(wire["outcome"], "pool_signer");
        assert_eq!(wire["name"], "x");
        assert_eq!(wire["pool_signer"]["activation"], 3);
        assert_eq!(wire["pool_signer"]["pool"], "local");
        use base64::Engine as _;
        let der = base64::engine::general_purpose::STANDARD.decode(&signer.key).unwrap();
        assert_eq!(der, slot.key().spki());
    }

    #[test]
    fn restore_points_answer_the_floor_and_range_apart() {
        let points = RestorePoints {
            last_commit: rtdb_value::coord::Version(40),
            readable_floor: ReadableFloor { system_time_micros: 1, history_window_secs: 604_800 },
            restorable: RestorableRange { from_micros: 2, through_micros: 3 },
        };
        let wire = serde_json::to_value(Reply::RestorePoints { name: "orders".into(), points }).unwrap();
        assert_eq!(wire, serde_json::json!({
            "outcome": "restore_points", "name": "orders",
            "points": {"last_commit": 40, "readable_floor": {"system_time_micros": 1, "history_window_secs": 604_800},
                       "restorable": {"from_micros": 2, "through_micros": 3}},
        }));
    }
    #[test]
    fn declare_loss_accepts_present_zero_and_rejects_the_retired_object() {
        let key = serde_json::to_string(&[7u8; 32]).unwrap();
        let request = format!(r#"{{"operation":"declare_loss","name":"orders","keepers":[],"terminated":[],"statement":"","confirmed":true,"retry_key":{key}"#);
        let decode = |field| serde_json::from_str::<Request>(&format!("{request}{field}}}"));
        assert!(matches!(decode(r#","custody_edep":0"#).unwrap(), Request::DeclareLoss { custody_edep: Some(0), .. }));
        assert!(matches!(decode("").unwrap(), Request::DeclareLoss { custody_edep: None, .. }));
        assert!(decode(r#","edep_stamp":{"c":0,"entries":[]}"#).is_err());
        assert!(decode(r#","custody_edep":-1"#).is_err());
    }

    #[test]
    fn refuses_the_retired_online_index_operations() {
        for retired in [
            serde_json::json!({ "operation": "create_online_index", "name": "orders", "index_id": "idx_orders_sku", "table": "sales.orders" }),
            serde_json::json!({ "operation": "online_index_status", "name": "orders", "index_id": "idx_orders_sku" }),
            serde_json::json!({ "operation": "resume_online_index", "name": "orders", "index_id": "idx_orders_sku" }),
            serde_json::json!({ "operation": "abort_online_index", "name": "orders", "index_id": "idx_orders_sku", "reason": "operator cancelled" }),
        ] {
            assert!(serde_json::from_value::<Request>(retired).is_err(), "an index is built by its stage and the define that activates it");
        }
        let reply = serde_json::json!({ "outcome": "online_index", "name": "orders", "status": {} });
        assert!(serde_json::from_value::<Reply>(reply).is_err());
    }
}
