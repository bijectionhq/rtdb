//! Passive request admission (`LifecycleDesk`) for the control process
//! (Pass C §1.3, §2, §3.2, §3.5, T6, T7, T37, I05-04, I05-09, I09-48).
//!
//! [`LifecycleDesk`] owns:
//! - typed caller scope ([`CallerScope`], no synthetic control pool or control armed-by string),
//! - [`DatabaseName`] validation,
//! - [`HistoryPolicy`] checks,
//! - pass M access authorization via [`AccessAuthorizer`],
//! - durable idempotent typed receipts ([`LifecycleOutcome`]) keyed by [`ReceiptKey`] with skew
//!   bound and per-pool `expired_through` watermark,
//! - dispatching typed [`LifecycleAct`] to the holding node via [`ActDispatcher`], and answering
//!   typed [`LifecycleRead`]s there with no receipt.
//!
//! It NEVER reads or seals a database head.

use super::shard_topology::ShardSplit;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_identity::accounts::{
    AccountEdit, AccountId, AccountRecords, MemberAccount, MemberAccountPage, MemberAccountSource, MemberState,
};
use rtdb_store::register::CasOutcome;
use rtdb_value::coord::TerminalCut;
use rtdb_store::register::{Cell, Db, Millis, Pool, UpdateOutcome};
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};

use crate::lifecycle::source_declaration::SourceDeclaration;
use crate::name::DatabaseName;

mod genesis;
pub use genesis::GenesisDatabase;
use crate::records::{
    ControlRecords, DatabaseClass, DropRecord, ForkDiscard, ForkDiscardTarget, ForkDisposition, ForkPublication, ForkSource,
    HistoryPolicy, LifecycleOutcome, ReceiptKey, ReceiptRecord, Relocation, RouteGeneration,
    TerminalSealEvidenceRecord,
};
use rtdb_format::census::CensusRegister;
use rtdb_history::fork_filter::ForkFilter;
use rtdb_source_state::Cursor;
use crate::decide::{LossEvidence, check_loss_evidence};
use crate::standing::{ExpectedHead, SuspensionId};
pub use super::receipt_step::{
    ExistingReceipt, FinishReceiptStep, ReceiptAdmissionStep, admit_receipt_step, finish_receipt_step,
};

/// Typed caller scope admitted by [`LifecycleDesk`] (replaces synthetic control pool, I05-09).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallerScope {
    /// A caller authorized to act within one data pool.
    Pool { principal: String, pool: Pool },
    /// An operator / control-plane caller authorized across pools in the cell.
    Control { principal: String },
}

impl CallerScope {
    pub fn principal(&self) -> &str {
        match self {
            Self::Pool { principal, .. } | Self::Control { principal } => principal,
        }
    }

    pub fn admits_pool(&self, pool: &Pool) -> bool {
        match self {
            Self::Control { .. } => true,
            Self::Pool { pool: allowed, .. } => allowed == pool,
        }
    }
}

/// Lifecycle verb passed to Pass M's access authorizer (`admits(principal, name, verb)`, T7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LifecycleVerb {
    Create,
    Fork,
    Attach,
    DiscardFork,
    Drop,
    Restore,
    Suspend,
    Resume,
    MovePool,
    EditHistoryWindow,
    ClearQuarantine,
    SealTerminal,
    DeclareLost,
    EditCensusRegister,
    BindSource,
    UnbindSource,
    SplitShard,
    MergeShard,
    /// Any [`LifecycleRead`]: it changes nothing, so it carries no receipt.
    Read,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LifecycleTarget<'a> {
    Name(&'a DatabaseName),
    Database(Db),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PoolRetirement {
    RetireIfEmpty,
    BeginDrain,
}

/// Passive authorization port answered by Pass M (no control-plane copy of tenant access, T7).
#[async_trait]
pub trait AccessAuthorizer: Send + Sync {
    async fn admits(&self, principal: &str, target: LifecycleTarget<'_>, verb: LifecycleVerb) -> Result<bool>;
}

/// Authorizer for surfaces whose callers are already authenticated and authorized at their own
/// boundary (mTLS control-plane admin API, and pool-hosted Flight lifecycle after capability checks).
#[derive(Clone, Copy, Debug, Default)]
pub struct AllowAuthorized;

#[async_trait]
impl AccessAuthorizer for AllowAuthorized {
    async fn admits(&self, _principal: &str, _target: LifecycleTarget<'_>, _verb: LifecycleVerb) -> Result<bool> {
        Ok(true)
    }
}

/// Whether a drop may end a quarantined database: an ordinary drop is refused while the writer's
/// equivocation stands unresolved, and only an operator's explicit drop of the quarantined database ends it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum DropScope {
    Ordinary,
    EvenQuarantined,
}

/// Typed request admitted by [`LifecycleDesk`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LifecycleRequest {
    Create {
        name: DatabaseName,
        pool: Pool,
        history_window: Option<Duration>,
        planned: Db,
        /// The class the database is born with, fixed for its life.
        class: DatabaseClass,
        census: CensusRegister,
        /// The source the database is born bound to.
        source: Option<SourceDeclaration>,
    },
    Fork {
        parent: DatabaseName,
        parent_db: Db,
        cut_position: u64,
        filter: Option<ForkFilter>,
        child: DatabaseName,
        pool: Pool,
        history_window: Option<Duration>,
        planned: Db,
    },
    /// First phase of a two-phase fork (`PrepareFork` / `PrepareFilteredFork`): verifies parent cut evidence
    /// and cut time, arms reservation expiry, and prepares the unborn child without binding a pool name yet.
    PrepareFork {
        parent: DatabaseName,
        parent_db: Db,
        child: Db,
        pool: Pool,
        cut: TerminalCut,
        evidence: Vec<u8>,
        filter: Option<ForkFilter>,
        feed_key: Vec<u8>,
        history_window: Option<Duration>,
        expires_at: Millis,
    },
    /// Second phase of a two-phase fork: binds `name` to a prepared `child` once its `reservation_receipt`
    /// admits attaching it, claiming `ForkDisposition::Attaching -> Attached`.
    Attach {
        child: Db,
        name: Option<DatabaseName>,
        pool: Pool,
        placement: Pool,
        reservation_receipt: ReceiptKey,
        principals: BTreeSet<String>,
    },
    DiscardFork {
        child: DatabaseName,
        pool: Pool,
        db: Db,
        order: ForkDiscard,
        target: ForkDiscardTarget,
    },
    Drop {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        record: DropRecord,
        scope: DropScope,
    },
    Restore {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        target_position: u64,
        keep_as: Option<(DatabaseName, Db)>,
        history_window: Option<Duration>,
    },
    Suspend {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        identity: SuspensionId,
    },
    Resume {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        expected_head: ExpectedHead,
    },
    MovePool {
        name: Option<DatabaseName>,
        from_pool: Pool,
        to_pool: Pool,
        db: Db,
        route_generation: crate::records::RouteGeneration,
    },
    EditHistoryWindow {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        window: Duration,
    },
    /// Accepts the bounded history of a quarantined database: `seal` is the held batch's seal the
    /// quarantine evidence records, which the operator names to accept.
    ClearQuarantine {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        seal: Vec<u8>,
    },
    SealTerminal {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        evidence: TerminalSealEvidenceRecord,
    },
    DeclareLost {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        successor: (DatabaseName, Db),
        history_window: Option<Duration>,
        /// The operator's evidence that the lost keepers' instances are terminated.
        evidence: LossEvidence,
    },
    EditCensusRegister {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        declaration: CensusRegister,
    },
    /// Bind the database's external source at `cursor`, or from upstream's start.
    BindSource {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        source: SourceDeclaration,
        cursor: Option<Cursor>,
    },
    UnbindSource {
        name: DatabaseName,
        pool: Pool,
        db: Db,
    },
    /// An operator's split of the database's shards (SHARD-v2 R4).
    SplitShard {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        split: ShardSplit,
    },
    /// An operator's merge of the shard `shard` back into home.
    MergeShard {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        shard: u32,
    },
    /// The operator's declared loss of an owner of a database of more than one shard while home survives (SHARD-v2 R60 S4): the
    /// shard database that holds `shard`'s stream lost its keepers, and `successor` is the shard database it continues in. The
    /// whole database restores in place to the loss's cut; its receipt is a restore's.
    DeclareOwnerLost {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        shard: u32,
        successor: Db,
        /// The operator's evidence that the lost keepers' instances are terminated.
        evidence: LossEvidence,
    },
}

impl LifecycleRequest {
    pub fn target(&self) -> LifecycleTarget<'_> {
        match self {
            Self::Create { name, .. }
            | Self::Drop { name, .. }
            | Self::Restore { name, .. }
            | Self::Suspend { name, .. }
            | Self::Resume { name, .. }
            | Self::EditHistoryWindow { name, .. }
            | Self::ClearQuarantine { name, .. }
            | Self::SealTerminal { name, .. }
            | Self::DeclareLost { name, .. }
            | Self::EditCensusRegister { name, .. }
            | Self::BindSource { name, .. }
            | Self::UnbindSource { name, .. }
            | Self::SplitShard { name, .. }
            | Self::MergeShard { name, .. }
            | Self::DeclareOwnerLost { name, .. } => LifecycleTarget::Name(name),
            Self::PrepareFork { parent, .. } => LifecycleTarget::Name(parent),
            Self::Fork { child, .. } | Self::DiscardFork { child, .. } => LifecycleTarget::Name(child),
            Self::Attach { name, child, .. } => match name {
                Some(name) => LifecycleTarget::Name(name),
                None => LifecycleTarget::Database(*child),
            },
            Self::MovePool { name, db, .. } => match name {
                Some(name) => LifecycleTarget::Name(name),
                None => LifecycleTarget::Database(*db),
            },
        }
    }

    pub fn pool(&self) -> &Pool {
        match self {
            Self::Create { pool, .. }
            | Self::Fork { pool, .. }
            | Self::PrepareFork { pool, .. }
            | Self::Attach { pool, .. }
            | Self::DiscardFork { pool, .. }
            | Self::Drop { pool, .. }
            | Self::Restore { pool, .. }
            | Self::Suspend { pool, .. }
            | Self::Resume { pool, .. }
            | Self::EditHistoryWindow { pool, .. }
            | Self::ClearQuarantine { pool, .. }
            | Self::SealTerminal { pool, .. }
            | Self::DeclareLost { pool, .. }
            | Self::EditCensusRegister { pool, .. }
            | Self::BindSource { pool, .. }
            | Self::UnbindSource { pool, .. }
            | Self::SplitShard { pool, .. }
            | Self::MergeShard { pool, .. }
            | Self::DeclareOwnerLost { pool, .. } => pool,
            Self::MovePool { from_pool, .. } => from_pool,
        }
    }

    pub const fn verb(&self) -> LifecycleVerb {
        match self {
            Self::Create { .. } => LifecycleVerb::Create,
            Self::Fork { .. } | Self::PrepareFork { .. } => LifecycleVerb::Fork,
            Self::Attach { .. } => LifecycleVerb::Attach,
            Self::DiscardFork { .. } => LifecycleVerb::DiscardFork,
            Self::Drop { .. } => LifecycleVerb::Drop,
            Self::Restore { .. } => LifecycleVerb::Restore,
            Self::Suspend { .. } => LifecycleVerb::Suspend,
            Self::Resume { .. } => LifecycleVerb::Resume,
            Self::MovePool { .. } => LifecycleVerb::MovePool,
            Self::EditHistoryWindow { .. } => LifecycleVerb::EditHistoryWindow,
            Self::ClearQuarantine { .. } => LifecycleVerb::ClearQuarantine,
            Self::SealTerminal { .. } => LifecycleVerb::SealTerminal,
            // An owner's loss is the operator's declared loss of the same database (SHARD-v2 R60 S4): one verb, a shard target.
            Self::DeclareLost { .. } | Self::DeclareOwnerLost { .. } => LifecycleVerb::DeclareLost,
            Self::EditCensusRegister { .. } => LifecycleVerb::EditCensusRegister,
            Self::BindSource { .. } => LifecycleVerb::BindSource,
            Self::UnbindSource { .. } => LifecycleVerb::UnbindSource,
            Self::SplitShard { .. } => LifecycleVerb::SplitShard,
            Self::MergeShard { .. } => LifecycleVerb::MergeShard,
        }
    }

    /// The database whose state the request would re-create from an earlier cut: a fork's parent,
    /// a restore's subject, or the database a declared loss would be succeeded from.
    pub fn rebuilds(&self) -> Option<Db> {
        match self {
            Self::Fork { parent_db, .. } | Self::PrepareFork { parent_db, .. } => Some(*parent_db),
            Self::Restore { db, .. } | Self::DeclareLost { db, .. } | Self::DeclareOwnerLost { db, .. } => Some(*db),
            _ => None,
        }
    }

    pub fn planned(&self) -> Option<Db> {
        match self {
            Self::Create { planned, .. } | Self::Fork { planned, .. } => Some(*planned),
            Self::PrepareFork { child, .. } | Self::Attach { child, .. } => Some(*child),
            Self::Restore { keep_as: Some((_, kept)), .. } => Some(*kept),
            Self::DeclareLost { successor: (_, successor), .. } => Some(*successor),
            _ => None,
        }
    }

    /// Deterministic SHA-256 fingerprint of the typed request for receipt idempotence.
    pub fn fingerprint(&self) -> Result<[u8; 32]> {
        fn json<T: serde::Serialize>(h: &mut Sha256, value: &T) -> Result<()> {
            let bytes = serde_json::to_vec(value)
                .map_err(|error| Anomaly::from_code(crate::errors::REQUEST_FINGERPRINT, error.to_string()))?;
            h.update((bytes.len() as u64).to_be_bytes());
            h.update(bytes);
            Ok(())
        }
        fn window(h: &mut Sha256, window: Option<Duration>) {
            h.update(window.map_or(0u64, |d| d.as_secs()).to_be_bytes());
        }
        let mut h = Sha256::new();
        h.update(b"rtdb/lifecycle-request/v2\0");
        let tag: u8 = match self {
            Self::Create { .. } => 1,
            Self::Fork { .. } => 2,
            Self::Drop { .. } => 3,
            Self::Restore { .. } => 4,
            Self::Suspend { .. } => 5,
            Self::Resume { .. } => 6,
            Self::MovePool { .. } => 7,
            Self::EditHistoryWindow { .. } => 8,
            Self::ClearQuarantine { .. } => 9,
            Self::DiscardFork { .. } => 10,
            Self::SealTerminal { .. } => 11,
            Self::DeclareLost { .. } => 12,
            Self::EditCensusRegister { .. } => 13,
            Self::BindSource { .. } => 14,
            Self::UnbindSource { .. } => 15,
            Self::SplitShard { .. } => 18,
            Self::MergeShard { .. } => 19,
            Self::PrepareFork { .. } => 16,
            Self::Attach { .. } => 17,
            Self::DeclareOwnerLost { .. } => 21,
            // 20 is retired: it named the operator's switch-over to the scoped erase, which SHARD-v2 §5.1 deleted (R56), and
            // no request reuses it.
        };
        h.update([tag]);
        if let LifecycleTarget::Name(name) = self.target() {
            h.update(name.as_str().as_bytes());
        }
        h.update([0]);
        h.update(self.pool().as_str().as_bytes());
        h.update([0]);
        match self {
            Self::Create { history_window, planned, class, census, source, .. } => {
                h.update(planned.0.as_bytes());
                window(&mut h, *history_window);
                h.update([match class {
                    DatabaseClass::Data => 0,
                    DatabaseClass::Ledger => 1,
                }]);
                json(&mut h, census)?;
                json(&mut h, source)?;
            }
            Self::Fork { parent, parent_db, cut_position, filter, history_window, planned, .. } => {
                h.update(parent.as_str().as_bytes());
                h.update([0]);
                h.update(parent_db.0.as_bytes());
                h.update(cut_position.to_be_bytes());
                json(&mut h, filter)?;
                h.update(planned.0.as_bytes());
                window(&mut h, *history_window);
            }
            Self::DiscardFork { db, order, target, .. } => {
                h.update(db.0.as_bytes());
                json(&mut h, order)?;
                json(&mut h, target)?;
            }
            Self::Drop { db, record, scope, .. } => {
                h.update(db.0.as_bytes());
                json(&mut h, record)?;
                json(&mut h, scope)?;
            }
            Self::ClearQuarantine { db, seal, .. } => {
                h.update(db.0.as_bytes());
                h.update((seal.len() as u64).to_be_bytes());
                h.update(seal);
            }
            Self::Restore { db, target_position, keep_as, history_window, .. } => {
                h.update(db.0.as_bytes());
                h.update(target_position.to_be_bytes());
                if let Some((keep_name, kept)) = keep_as {
                    h.update([1]);
                    h.update(keep_name.as_str().as_bytes());
                    h.update([0]);
                    h.update(kept.0.as_bytes());
                } else {
                    h.update([0]);
                }
                window(&mut h, *history_window);
            }
            Self::Suspend { db, identity, .. } => {
                h.update(db.0.as_bytes());
                h.update(identity.writer_epoch.to_be_bytes());
                h.update(&identity.retry_key);
            }
            Self::Resume { db, expected_head, .. } => {
                h.update(db.0.as_bytes());
                h.update(expected_head.position.to_be_bytes());
                h.update(expected_head.version.to_be_bytes());
            }
            Self::MovePool { to_pool, db, route_generation, .. } => {
                h.update(to_pool.as_str().as_bytes());
                h.update([0]);
                h.update(db.0.as_bytes());
                h.update(route_generation.0.to_be_bytes());
            }
            Self::EditHistoryWindow { db, window: edited, .. } => {
                h.update(db.0.as_bytes());
                h.update(edited.as_secs().to_be_bytes());
            }
            Self::SealTerminal { db, evidence, .. } => {
                h.update(db.0.as_bytes());
                h.update(evidence.digest());
            }
            Self::DeclareLost { db, successor: (successor_name, successor), history_window, evidence, .. } => {
                h.update(db.0.as_bytes());
                h.update(successor_name.as_str().as_bytes());
                h.update([0]);
                h.update(successor.0.as_bytes());
                window(&mut h, *history_window);
                h.update((evidence.keepers.len() as u64).to_be_bytes());
                for keeper in &evidence.keepers {
                    h.update(keeper.to_be_bytes());
                }
                h.update((evidence.terminated.len() as u64).to_be_bytes());
                for instance in &evidence.terminated {
                    h.update((instance.len() as u64).to_be_bytes());
                    h.update(instance.as_bytes());
                }
                h.update((evidence.statement.len() as u64).to_be_bytes());
                h.update(evidence.statement.as_bytes());
                h.update([u8::from(evidence.confirmed)]);
            }
            Self::EditCensusRegister { db, declaration, .. } => {
                h.update(db.0.as_bytes());
                json(&mut h, declaration)?;
            }
            Self::BindSource { db, source, cursor, .. } => {
                h.update(db.0.as_bytes());
                json(&mut h, source)?;
                json(&mut h, cursor)?;
            }
            Self::UnbindSource { db, .. } => {
                h.update(db.0.as_bytes());
            }
            Self::SplitShard { db, split, .. } => {
                h.update(db.0.as_bytes());
                json(&mut h, split)?;
            }
            Self::MergeShard { db, shard, .. } => {
                h.update(db.0.as_bytes());
                h.update(shard.to_be_bytes());
            }
            Self::DeclareOwnerLost { db, shard, successor, evidence, .. } => {
                h.update(db.0.as_bytes());
                h.update(shard.to_be_bytes());
                h.update(successor.0.as_bytes());
                h.update((evidence.keepers.len() as u64).to_be_bytes());
                for keeper in &evidence.keepers {
                    h.update(keeper.to_be_bytes());
                }
                h.update((evidence.terminated.len() as u64).to_be_bytes());
                for instance in &evidence.terminated {
                    h.update((instance.len() as u64).to_be_bytes());
                    h.update(instance.as_bytes());
                }
                h.update((evidence.statement.len() as u64).to_be_bytes());
                h.update(evidence.statement.as_bytes());
                h.update([u8::from(evidence.confirmed)]);
            }
            Self::PrepareFork { parent_db, child, cut, evidence, filter, feed_key, history_window, expires_at, .. } => {
                h.update(parent_db.0.as_bytes());
                h.update(child.0.as_bytes());
                json(&mut h, cut)?;
                h.update((evidence.len() as u64).to_be_bytes());
                h.update(evidence);
                json(&mut h, filter)?;
                h.update((feed_key.len() as u64).to_be_bytes());
                h.update(feed_key);
                window(&mut h, *history_window);
                h.update(expires_at.to_be_bytes());
            }
            Self::Attach { child, reservation_receipt, principals, .. } => {
                h.update(child.0.as_bytes());
                json(&mut h, reservation_receipt)?;
                json(&mut h, principals)?;
            }
        }
        Ok(h.finalize().into())
    }
}

/// Whether a create's planned id is claimed by this dispatch: the first dispatch of a receipt claims it, and is
/// born only where nothing ever used it; a retry of the receipt finds what its earlier attempt made and finishes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum IdClaim {
    First,
    Again,
    /// A control-only create driven by the permanent genesis declaration.
    Genesis,
}

/// Typed `Act` dispatched from [`LifecycleDesk`] to the holding node's `LifecycleActs`, over the peer channel.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum LifecycleAct {
    /// A cell register act executed locally by the control process's desk.
    RetirePool { pool: Pool, mode: PoolRetirement },
    Create {
        name: DatabaseName,
        db: Db,
        window: Duration,
        class: DatabaseClass,
        census: CensusRegister,
        source: Option<SourceDeclaration>,
        claim: IdClaim,
    },
    Fork { child: DatabaseName, db: Db, parent: Db, cut_position: u64, filter: Option<ForkFilter>, window: Duration },
    PrepareFork {
        parent: Db,
        child: Db,
        cut: TerminalCut,
        evidence: Vec<u8>,
        filter: Option<ForkFilter>,
        feed_key: Vec<u8>,
        window: Duration,
        expires_at: Millis,
    },
    Attach { name: Option<DatabaseName>, db: Db },
    DiscardFork { child: Db, order: ForkDiscard, target: ForkDiscardTarget },
    Drop { name: DatabaseName, db: Db, record: DropRecord, scope: DropScope },
    Restore {
        name: DatabaseName,
        db: Db,
        target_position: u64,
        keep_as: Option<(DatabaseName, Db)>,
        window: Duration,
        retry_digest: [u8; 32],
    },
    Suspend { name: DatabaseName, db: Db, identity: SuspensionId },
    Resume { name: DatabaseName, db: Db, expected_head: ExpectedHead },
    /// The source pool's half of a pool move: `End{Moved{to_pool}}`.
    MovePool { db: Db, to_pool: Pool },
    /// The destination pool's half of a pool move: adopt what `from_pool` ended and bind `name` there.
    Adopt { name: Option<DatabaseName>, db: Db, from_pool: Pool },
    /// The source pool's last step of a pool move, once the route names `to_pool`: its name says `Moved{to_pool}`.
    MarkMoved { name: Option<DatabaseName>, db: Db, to_pool: Pool },
    EditHistoryWindow { name: DatabaseName, db: Db, window: Duration },
    /// Accepts the history bounded by the held batch's `seal` and clears the quarantine.
    ClearQuarantine { name: DatabaseName, db: Db, seal: Vec<u8> },
    SealTerminal { name: DatabaseName, db: Db, evidence: TerminalSealEvidenceRecord },
    DeclareLost { name: DatabaseName, db: Db, successor: (DatabaseName, Db), window: Duration, evidence: LossEvidence },
    EditCensusRegister { name: DatabaseName, db: Db, declaration: CensusRegister },
    /// `retry_key` is the request's fingerprint: the writer's own `BindSource` is idempotent under it.
    BindSource { name: DatabaseName, db: Db, retry_key: Vec<u8>, source: SourceDeclaration, cursor: Option<Cursor> },
    /// `retry_key` is the request's fingerprint: the writer's own `UnbindSource` is idempotent under it.
    UnbindSource { name: DatabaseName, db: Db, retry_key: Vec<u8> },
    /// Splits the database's shards on the node that writes it (SHARD-v2 R4): the `Place` that gives the receiver its ranges
    /// seats its writer in the same record.
    SplitShard { name: DatabaseName, db: Db, split: ShardSplit },
    /// Merges the shard `shard` back into home.
    MergeShard { name: DatabaseName, db: Db, shard: u32 },
    /// An owner declared lost while home survives (SHARD-v2 R60 S4), on home's writer: the whole database restores in place.
    DeclareOwnerLost { name: DatabaseName, db: Db, shard: u32, successor: Db, evidence: LossEvidence },
}

impl LifecycleAct {
    /// This act as a retry of its receipt dispatches it: a create no longer claims its id.
    fn retried(self) -> Self {
        match self {
            Self::Create { name, db, window, class, census, source, .. } => {
                Self::Create { name, db, window, class, census, source, claim: IdClaim::Again }
            }
            other => other,
        }
    }

    /// The database the act seals, by whose id the dispatcher ranks the pool's nodes: the writer usually first.
    pub const fn db(&self) -> Option<Db> {
        match self {
            Self::Create { db, .. } | Self::Fork { db, .. } | Self::Attach { db, .. } | Self::Drop { db, .. }
            | Self::Restore { db, .. } | Self::Suspend { db, .. } | Self::Resume { db, .. }
            | Self::MovePool { db, .. } | Self::Adopt { db, .. } | Self::MarkMoved { db, .. }
            | Self::EditHistoryWindow { db, .. } | Self::ClearQuarantine { db, .. } | Self::SealTerminal { db, .. }
            | Self::DeclareLost { db, .. } | Self::EditCensusRegister { db, .. } | Self::BindSource { db, .. }
            | Self::UnbindSource { db, .. } | Self::SplitShard { db, .. } | Self::MergeShard { db, .. }
            | Self::DeclareOwnerLost { db, .. } => Some(*db),
            Self::PrepareFork { child, .. } | Self::DiscardFork { child, .. } => Some(*child),
            Self::RetirePool { .. } => None,
        }
    }

    /// Whether a pool node hosting the pool's lifecycle desk may forward this act to another node
    /// of the same pool that holds the writer. Control-only operator acts (quarantine clearing,
    /// quarantined drops, declared loss, and pool moves) are never forwarded by a pool node.
    pub const fn follows_pool_writer(&self) -> bool {
        !matches!(
            self,
            Self::RetirePool { .. }
                | Self::Create { claim: IdClaim::Genesis, .. }
                | Self::ClearQuarantine { .. }
                | Self::DeclareLost { .. }
                | Self::Drop { scope: DropScope::EvenQuarantined, .. }
                | Self::MovePool { .. }
                | Self::Adopt { .. }
                | Self::MarkMoved { .. }
        )
    }
}

/// A lifecycle read the holding node answers from the committed head or its writer (Pass C §3.2:
/// the desk keeps receipts only for acts, so a read changes nothing and is answered fresh).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum LifecycleRead {
    /// The committed head's version, position and writer epoch, and the `Standing` it carries: a
    /// suspension's state, and the scope a client serves under.
    Head { db: Db },
    /// The readable floor and restorable range.
    RestorePoints { db: Db },
    /// The signed birth a fork child's head carries, once it has one.
    ForkBirth { child: Db },
    /// The keepers' witnessed time, which a fork's evidence expires by.
    ForkTime,
    /// The exact cut `db` restores to as of `as_of_micros`, and the writer epoch of the head it read.
    RestoreTime { db: Db, as_of_micros: i64 },
    /// Replays whatever terminal decision stands for `db` without mutating state or writing a receipt.
    ReplayTerminal { db: Db },
}

/// What [`LifecycleRead::ReplayTerminal`] answers for a database.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TerminalReplay {
    /// The database is still live (no terminal decision stands).
    NoDecision,
    /// A single-successor terminal seal stands with its verified evidence record.
    Sealed { decision: crate::standing::TerminalDecision, evidence: TerminalSealEvidenceRecord },
    /// A multi-child split terminal seal stands with its verified evidence record.
    Split { decision: crate::standing::TerminalDecision, evidence: TerminalSealEvidenceRecord },
    /// The database ended otherwise (dropped, moved, or declared lost).
    Ended(crate::standing::TerminalDecision),
    /// No head exists for the database.
    Gone,
}

impl LifecycleRead {
    /// The database the read is of; `None` for a pool-wide read.
    pub fn db(&self) -> Option<&Db> {
        match self {
            Self::Head { db } | Self::RestorePoints { db } | Self::RestoreTime { db, .. }
            | Self::ReplayTerminal { db } => Some(db),
            Self::ForkBirth { child } => Some(child),
            Self::ForkTime => None,
        }
    }
}

/// The committed head of a database as a [`LifecycleRead::Head`] answers it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct HeadView {
    pub version: u64,
    pub position: u64,
    pub writer_epoch: u64,
    pub standing: crate::standing::Standing,
}

/// What a [`LifecycleRead`] answers, variant for variant.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum LifecycleReadAnswer {
    /// `None` before the database's birth.
    Head(Option<HeadView>),
    RestorePoints(super::restore_points::RestorePoints),
    /// `None` until the child's head carries a signed birth.
    ForkBirth(Option<Vec<u8>>),
    ForkTime { lo_micros: i64, hi_micros: i64 },
    RestoreTime { writer_epoch: u64, cut: rtdb_value::coord::TerminalCut },
    Terminal(TerminalReplay),
}

/// A read admitted by [`LifecycleDesk::read`]: `read` of the database `name` names in `pool`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LifecycleReadRequest {
    pub name: DatabaseName,
    pub pool: Pool,
    pub read: LifecycleRead,
}

/// Passive dispatch port to the pool node hosting `LifecycleActs`.
#[async_trait]
pub trait ActDispatcher: Send + Sync {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome>;
    /// Answers `read` on the node holding `pool`.
    async fn read(&self, pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer>;
}

/// Passive lifecycle admission desk hosted by the control process (Pass C §3.2).
/// Never reads or seals a head.
pub struct LifecycleDesk {
    cell: Cell,
    records: ControlRecords,
    policy: HistoryPolicy,
    max_future_skew_millis: i64,
    authorizer: Arc<dyn AccessAuthorizer>,
    dispatcher: Arc<dyn ActDispatcher>,
    /// `domainStorage.legalErasureBound` as configured where this desk admits drops; the one bound every drop it
    /// admits is stamped with ([`DropRecord::stamp`]).
    legal_erasure_bound: Duration,
}

impl LifecycleDesk {
    pub(crate) async fn may_balance(&self, pool: &Pool, db: Db) -> Result<bool> {
        match self.dispatcher.read(pool, LifecycleRead::Head { db }).await? {
            LifecycleReadAnswer::Head(head) => Ok(head.is_some_and(|head| !head.standing.is_ended() && !head.standing.is_quarantined())),
            _ => Err(Anomaly::from_code(crate::errors::READ_ANSWER, "A pool balance probe did not answer with a head")),
        }
    }

    pub(crate) async fn move_source_ended_without_moving(&self, pool: &Pool, db: Db) -> Result<bool> {
        use crate::standing::{Standing, TerminalDecision};
        match self.dispatcher.read(pool, LifecycleRead::Head { db }).await? {
            LifecycleReadAnswer::Head(head) => Ok(head.is_some_and(|head| {
                matches!(head.standing, Standing::Ended(decision) if !matches!(decision, TerminalDecision::Moved { .. }))
            })),
            _ => Err(Anomaly::from_code(crate::errors::READ_ANSWER, "A pool balance probe did not answer with a head")),
        }
    }

    pub fn new(
        cell: Cell,
        records: ControlRecords,
        policy: HistoryPolicy,
        max_future_skew_millis: i64,
        authorizer: Arc<dyn AccessAuthorizer>,
        dispatcher: Arc<dyn ActDispatcher>,
        legal_erasure_bound: Duration,
    ) -> Self {
        Self { cell, records, policy, max_future_skew_millis, authorizer, dispatcher, legal_erasure_bound }
    }

    /// The record of a drop this desk admits now, its deadline `fork_time_lo_micros` plus the configured legal erasure
    /// bound (K11: stamped per drop, never recomputed).
    pub fn drop_record(&self, fork_time_lo_micros: i64, origin: crate::records::DropOrigin) -> crate::records::DropRecord {
        crate::records::DropRecord::stamp(fork_time_lo_micros, self.legal_erasure_bound, origin)
    }

    pub fn cell(&self) -> &Cell { &self.cell }
    pub fn records(&self) -> &ControlRecords { &self.records }

    /// Sets the absolute policy of a routed database on the cell's operator connection.
    pub async fn set_reservation_limits(
        &self, db: Db, expected: u64, limits: Option<rtdb_typed::reservation::ChargingLimits>,
    ) -> Result<crate::records::ReservationLimitEdit> {
        if self.records.read_route(&self.cell, db).await?.is_none() {
            return Err(Anomaly::gone("The database has no route in this cell"));
        }
        self.records.set_reservation_limits(&self.cell, db, expected, limits).await
    }
    pub fn policy(&self) -> HistoryPolicy { self.policy }

    /// Records account admission after the same-cell control listener admitted the operator.
    pub async fn set_member_account(
        &self, home: &AccountId, account: &AccountId, expected: u64, state: MemberState,
    ) -> Result<AccountEdit> {
        self.member_account_records(home, account)?.set(account, expected, state).await
    }

    pub async fn get_member_account(&self, home: &AccountId, account: &AccountId) -> Result<Option<MemberAccount>> {
        self.member_account_records(home, account)?.current(account).await
    }

    pub async fn list_member_accounts(&self, home: &AccountId, after: Option<&AccountId>, limit: u32) -> Result<MemberAccountPage> {
        self.account_records().list(home, after, limit).await
    }

    fn member_account_records(&self, home: &AccountId, account: &AccountId) -> Result<AccountRecords> {
        if account == home {
            return Err(Anomaly::from_code(rtdb_identity::errors::ACCOUNT_ID, "The cell's home account cannot be a member"));
        }
        Ok(self.account_records())
    }

    fn account_records(&self) -> AccountRecords {
        AccountRecords::new(self.cell.clone(), self.records.store().clone())
    }

    /// The rotation's own signatures authorize this control-only register transition.
    pub(crate) async fn rotate_grant_root(
        &self, rotation: rtdb_trust::rotation::Rotation,
    ) -> Result<u64> {
        crate::grant_roots::GrantRoots::new(self.records.store().space().clone(), self.cell.clone())
            .rotate(rotation).await
    }

    /// Admits `request` under `caller` and `receipt_key`, returning its idempotent
    /// [`LifecycleOutcome`].
    pub async fn admit(
        &self,
        caller: &CallerScope,
        receipt_key: &ReceiptKey,
        now_millis: i64,
        request: LifecycleRequest,
    ) -> Result<LifecycleOutcome> {
        let pool = request.pool().clone();
        if !caller.admits_pool(&pool) {
            return Err(Anomaly::from_code(crate::errors::POOL_SCOPE, format!("Caller is not authorized to act on pool {pool}")));
        }
        if !self.authorizer.admits(caller.principal(), request.target(), request.verb()).await? {
            return Err(Anomaly::from_code(crate::errors::ACCESS_DENIED, "Caller is not authorized for this lifecycle verb"));
        }

        // A ledger is never re-created from an earlier cut: refused before any receipt or act.
        if let Some(rebuilt) = request.rebuilds() {
            self.records.require_rebuildable(&self.cell, rebuilt).await?;
        }

        let fingerprint = request.fingerprint()?;

        // Check HistoryPolicy at admission before writing a receipt or dispatching an act (T6).
        let act = match &request {
            LifecycleRequest::Create { name, history_window, planned, class, census, source, .. } => {
                let window = self.policy.resolve(*history_window)?;
                LifecycleAct::Create {
                    name: name.clone(),
                    db: *planned,
                    window,
                    class: *class,
                    census: census.clone(),
                    source: source.clone(),
                    claim: IdClaim::First,
                }
            }
            LifecycleRequest::Fork { parent_db, cut_position, filter, child, history_window, planned, .. } => {
                if let Some(filter) = filter {
                    rtdb_history::fork_filter::admit_fork_filter(filter)?;
                }
                let window = self.policy.resolve(*history_window)?;
                LifecycleAct::Fork {
                    child: child.clone(),
                    db: *planned,
                    parent: *parent_db,
                    cut_position: *cut_position,
                    filter: filter.clone(),
                    window,
                }
            }
            LifecycleRequest::PrepareFork {
                parent_db, child, cut, evidence, filter, feed_key, history_window, expires_at, ..
            } => {
                if parent_db == child {
                    return Err(Anomaly::from_code(crate::errors::FORK, "A fork requires a distinct child database"));
                }
                if let Some(filter) = filter {
                    rtdb_history::fork_filter::admit_fork_filter(filter)?;
                    if cut.time_micros.is_none() {
                        return Err(Anomaly::from_code(crate::errors::FORK_EVIDENCE, "A filtered fork requires an exact cut time"));
                    }
                }
                let window = self.policy.resolve(*history_window)?;
                if self.records.fork_disposition(&pool, *child).await?.is_some_and(|state| {
                    matches!(state.value, ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. })
                }) {
                    return Err(Anomaly::from_code(crate::errors::FORK_DISCARD_SELECTED, "Discard owns the reserved fork"));
                }
                LifecycleAct::PrepareFork {
                    parent: *parent_db,
                    child: *child,
                    cut: *cut,
                    evidence: evidence.clone(),
                    filter: filter.clone(),
                    feed_key: feed_key.clone(),
                    window,
                    expires_at: *expires_at,
                }
            }
            LifecycleRequest::Attach { child, name, .. } => LifecycleAct::Attach { name: name.clone(), db: *child },
            LifecycleRequest::DiscardFork { db, order, target, .. } => {
                if target.parent == *db {
                    return Err(Anomaly::from_code(crate::errors::FORK, "A fork requires a distinct child database"));
                }
                if let Some(filter) = &target.filter {
                    rtdb_history::fork_filter::admit_fork_filter(filter)?;
                    if target.cut.time_micros.is_none() {
                        return Err(Anomaly::from_code(crate::errors::FORK_EVIDENCE, "A filtered fork requires an exact cut time"));
                    }
                }
                let expected_feed_key = rtdb_log::feed_key::at_birth(&target.feed_key, db.0);
                let expected_source = ForkSource { parent: target.parent, cut: target.cut };
                if let Some(named) = self.records.named(&self.cell, *db).await?.map(|tagged| tagged.value)
                    && (named.feed_key != expected_feed_key || named.fork_source != Some(expected_source))
                {
                    return Err(Anomaly::from_code(rtdb_log::errors::FORK_DISPOSITION, "The disposal names another fork reservation"));
                }
                LifecycleAct::DiscardFork { child: *db, order: *order, target: target.clone() }
            }
            LifecycleRequest::EditHistoryWindow { name, db, window, .. } => {
                self.policy.check(*window)?;
                LifecycleAct::EditHistoryWindow { name: name.clone(), db: *db, window: *window }
            }
            LifecycleRequest::Drop { name, db, record, scope, .. } => {
                LifecycleAct::Drop { name: name.clone(), db: *db, record: record.clone(), scope: *scope }
            }
            LifecycleRequest::Restore { name, db, target_position, keep_as, history_window, .. } => {
                let window = self.policy.resolve(*history_window)?;
                LifecycleAct::Restore {
                    name: name.clone(),
                    db: *db,
                    target_position: *target_position,
                    keep_as: keep_as.clone(),
                    window,
                    retry_digest: fingerprint,
                }
            }
            LifecycleRequest::Suspend { name, db, identity, .. } => {
                LifecycleAct::Suspend { name: name.clone(), db: *db, identity: identity.clone() }
            }
            LifecycleRequest::Resume { name, db, expected_head, .. } => {
                LifecycleAct::Resume { name: name.clone(), db: *db, expected_head: *expected_head }
            }
            LifecycleRequest::MovePool { to_pool, db, .. } => {
                LifecycleAct::MovePool { db: *db, to_pool: to_pool.clone() }
            }
            LifecycleRequest::ClearQuarantine { name, db, seal, .. } => {
                LifecycleAct::ClearQuarantine { name: name.clone(), db: *db, seal: seal.clone() }
            }
            LifecycleRequest::SealTerminal { name, db, evidence, .. } => {
                if evidence.database != *db {
                    return Err(Anomaly::from_code(crate::errors::TERMINAL_EVIDENCE, "Terminal-seal evidence names another database"));
                }
                evidence.validate_split()?;
                if evidence.retain_for > self.policy.max_window.as_secs() {
                    return Err(Anomaly::from_code(crate::errors::TERMINAL_RETENTION, format!(
                            "This history policy allows a terminal retention hold of at most {} seconds",
                            self.policy.max_window.as_secs()
                        )));
                }
                LifecycleAct::SealTerminal { name: name.clone(), db: *db, evidence: evidence.clone() }
            }
            LifecycleRequest::DeclareLost { name, db, successor, history_window, evidence, .. } => {
                check_loss_evidence(evidence)?;
                let window = self.policy.resolve(*history_window)?;
                LifecycleAct::DeclareLost {
                    name: name.clone(),
                    db: *db,
                    successor: successor.clone(),
                    window,
                    evidence: evidence.clone(),
                }
            }
            LifecycleRequest::EditCensusRegister { name, db, declaration, .. } => {
                LifecycleAct::EditCensusRegister { name: name.clone(), db: *db, declaration: declaration.clone() }
            }
            LifecycleRequest::BindSource { name, db, source, cursor, .. } => LifecycleAct::BindSource {
                name: name.clone(),
                db: *db,
                retry_key: fingerprint.to_vec(),
                source: source.clone(),
                cursor: cursor.clone(),
            },
            LifecycleRequest::UnbindSource { name, db, .. } => {
                LifecycleAct::UnbindSource { name: name.clone(), db: *db, retry_key: fingerprint.to_vec() }
            }
            LifecycleRequest::SplitShard { name, db, split, .. } => {
                split.place_ranges()?;
                LifecycleAct::SplitShard { name: name.clone(), db: *db, split: split.clone() }
            }
            LifecycleRequest::MergeShard { name, db, shard, .. } => {
                if *shard == 0 {
                    return Err(Anomaly::from_code(crate::errors::SHARD_TOPOLOGY, "Home never merges into another shard"));
                }
                LifecycleAct::MergeShard { name: name.clone(), db: *db, shard: *shard }
            }
            LifecycleRequest::DeclareOwnerLost { name, db, shard, successor, evidence, .. } => {
                check_loss_evidence(evidence)?;
                if *shard == 0 {
                    return Err(Anomaly::from_code(crate::errors::SHARD_TOPOLOGY,
                        "Home's loss is declared on its database; an owner's loss names a shard other than home"));
                }
                LifecycleAct::DeclareOwnerLost { name: name.clone(), db: *db, shard: *shard, successor: *successor, evidence: evidence.clone() }
            }
        };

        let planned = request.planned();
        let pool_ref = &pool;
        let request_ref = &request;
        let outcome = self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, planned, move |created_fresh, watermark| async move {
            if matches!(request_ref, LifecycleRequest::Create { .. } | LifecycleRequest::Fork { .. }) {
                self.records.require_open_route_pool(&self.cell, pool_ref).await?;
            }

            let act = if created_fresh { act } else { act.retried() };
            if let LifecycleRequest::Attach { child, name, placement, reservation_receipt, principals, .. } = request_ref {
                self.claim_attach(caller, pool_ref, *child, name.as_ref(), reservation_receipt, principals, watermark).await?;
                return self.complete_attach(pool_ref, placement, name.clone(), *child).await;
            }
            if let LifecycleRequest::MovePool { name, db, to_pool, route_generation, .. } = request_ref {
                self.prepare_pool_move(pool_ref, name.clone(), *db, to_pool.clone(), *route_generation, receipt_key).await
            } else {
                self.dispatch(pool_ref, act).await
            }
        }).await?;

        // The keeper result is durable before publication. A receipt replay also finishes publication
        // and the source marker, including when control stopped between these steps.
        if let (LifecycleRequest::MovePool { name, db, to_pool, .. }, LifecycleOutcome::PoolMoved { .. }) = (request, &outcome)
        {
            self.finish_pool_move(&pool, name, db, to_pool, &Relocation::Lifecycle(receipt_key.clone())).await?;
        }
        Ok(outcome)
    }

    /// The caller presented a pool-lifecycle grant at the control process.
    pub(crate) async fn retire_pool(
        &self, pool: Pool, mode: PoolRetirement, receipt_key: &ReceiptKey, now_millis: i64,
    ) -> Result<LifecycleOutcome> {
        let mut hash = Sha256::new();
        hash.update(match mode {
            PoolRetirement::RetireIfEmpty => b"rtdb/retire-pool/v1\0".as_slice(),
            PoolRetirement::BeginDrain => b"rtdb/begin-pool-drain/v1\0".as_slice(),
        });
        hash.update(pool.as_str().as_bytes());
        let fingerprint = hash.finalize().into();
        let pool_ref = &pool;
        self.with_receipt(pool_ref, receipt_key, now_millis, fingerprint, None, move |_, _| async move {
            self.dispatch(pool_ref, LifecycleAct::RetirePool { pool: pool_ref.clone(), mode }).await
        }).await
    }

    async fn with_receipt<F, Fut>(
        &self,
        pool: &Pool,
        receipt_key: &ReceiptKey,
        now_millis: i64,
        fingerprint: [u8; 32],
        planned: Option<Db>,
        work: F,
    ) -> Result<LifecycleOutcome>
    where
        F: FnOnce(bool, i64) -> Fut,
        Fut: std::future::Future<Output = Result<LifecycleOutcome>> + Send,
    {
        // Check receipt key against the single per-pool `expired_through` watermark and skew (T37).
        let watermark = self
            .records
            .receipt_watermarks()
            .read(&self.records.receipt_watermark_key(pool)?)
            .await?
            .map_or(i64::MIN, |t| t.value);
        receipt_key.check_admission(now_millis, self.max_future_skew_millis, watermark)?;

        let initial = ReceiptRecord {
            request_fingerprint: fingerprint,
            planned,
            outcome: None,
            issued_at_millis: receipt_key.issued_at_millis,
        };

        let (created_fresh, existing) = match self.records.begin_receipt(pool, receipt_key, &initial).await? {
            Ok(_) => (true, None),
            Err(existing) => (false, Some(existing.value)),
        };

        // Re-read the pool watermark after receipt creation/lookup so an admission that observed a
        // stale watermark cannot recreate a deleted receipt and dispatch after the watermark passed
        // the key.
        let confirmed_watermark = self
            .records
            .receipt_watermarks()
            .read(&self.records.receipt_watermark_key(pool)?)
            .await?
            .map_or(i64::MIN, |t| t.value);
        let existing_view = existing.as_ref().map(|record| ExistingReceipt {
            fingerprint_matches: record.request_fingerprint == fingerprint,
            outcome: record.outcome.clone(),
        });
        match admit_receipt_step(
            receipt_key.issued_at_millis,
            now_millis,
            self.max_future_skew_millis,
            confirmed_watermark,
            existing_view.as_ref(),
        ) {
            ReceiptAdmissionStep::Expired => {
                if created_fresh {
                    let _ = self.records.delete_unfinished_receipt(pool, receipt_key, fingerprint).await;
                }
                return Err(Anomaly::from_code(crate::errors::RECEIPT_EXPIRED, "Retry key issued_at is at or below the pool's expired_through watermark"));
            }
            ReceiptAdmissionStep::FutureSkew => {
                if created_fresh {
                    let _ = self.records.delete_unfinished_receipt(pool, receipt_key, fingerprint).await;
                }
                return Err(Anomaly::from_code(crate::errors::RECEIPT_SKEW, "Retry key issued_at exceeds allowed clock skew"));
            }
            ReceiptAdmissionStep::Conflict => {
                return Err(Anomaly::from_code(crate::errors::RETRY_CONFLICT, "Retry key was already used for a different lifecycle request"));
            }
            ReceiptAdmissionStep::Replay(outcome) => return Ok(outcome),
            ReceiptAdmissionStep::Dispatch => {}
        }
        // A concurrent retry may win completion, in which case return the recorded outcome.
        let outcome = work(created_fresh, confirmed_watermark).await?;
        let finish = self
            .records
            .finish_receipt(pool, receipt_key, fingerprint, outcome.clone())
            .await?;
        let (applied, recorded) = match finish {
            UpdateOutcome::Applied(tagged) => (true, Some(tagged.value)),
            UpdateOutcome::Unchanged(existing) => (false, existing.map(|t| t.value)),
            UpdateOutcome::Contended => {
                let latest = self
                    .records
                    .receipts()
                    .read(&self.records.receipt_key(pool, receipt_key)?)
                    .await?
                    .map(|t| t.value);
                (false, latest)
            }
        };
        let recorded_view = recorded.as_ref().map(|record| ExistingReceipt {
            fingerprint_matches: record.request_fingerprint == fingerprint,
            outcome: record.outcome.clone(),
        });
        match finish_receipt_step(outcome, applied, recorded_view.as_ref()) {
            FinishReceiptStep::Recorded(recorded) | FinishReceiptStep::ReplayWinner(recorded) => {
                Ok(recorded)
            }
            FinishReceiptStep::Conflict => Err(Anomaly::from_code(crate::errors::RETRY_CONFLICT, "Retry key was already used for a different lifecycle request")),
            FinishReceiptStep::Unavailable => {
                let latest_watermark = self
                    .records
                    .receipt_watermarks()
                    .read(&self.records.receipt_watermark_key(pool)?)
                    .await?
                    .map_or(i64::MIN, |t| t.value);
                receipt_key.check_admission(now_millis, self.max_future_skew_millis, latest_watermark)?;
                Err(Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Lifecycle receipt could not be finalized or read back"))
            }
        }
    }
}

impl LifecycleDesk {
    /// Answers `request` under `caller`: the same pool scope and access question as an act, with
    /// no receipt, since a read changes nothing.
    pub async fn read(&self, caller: &CallerScope, request: LifecycleReadRequest) -> Result<LifecycleReadAnswer> {
        let LifecycleReadRequest { name, pool, read } = request;
        if !caller.admits_pool(&pool) {
            return Err(Anomaly::from_code(crate::errors::POOL_SCOPE, format!("Caller is not authorized to read pool {pool}")));
        }
        if !self.authorizer.admits(caller.principal(), LifecycleTarget::Name(&name), LifecycleVerb::Read).await? {
            return Err(Anomaly::from_code(crate::errors::ACCESS_DENIED, "Caller is not authorized to read this database's lifecycle"));
        }
        self.dispatcher.read(&pool, read).await
    }

    async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
        match act {
            LifecycleAct::RetirePool { pool, mode: PoolRetirement::RetireIfEmpty } => {
                let position = self.records.retire_route_pool(&self.cell, &pool).await?;
                Ok(LifecycleOutcome::PoolRetired { pool, position })
            }
            LifecycleAct::RetirePool { pool, mode: PoolRetirement::BeginDrain } => {
                use crate::records::JournalReply;
                match self.records.drain_route_pool(&self.cell, &pool).await? {
                    JournalReply::Draining(position) => Ok(LifecycleOutcome::PoolDraining { pool, position }),
                    JournalReply::Retired(position) => Ok(LifecycleOutcome::PoolRetired { pool, position }),
                    JournalReply::Settled => Err(Anomaly::from_code(crate::errors::ACT_ANSWER, "The appender did not answer the drain request")),
                }
            }
            other => self.dispatcher.dispatch(pool, other).await,
        }
    }

    async fn prepare_pool_move(
        &self, pool: &Pool, name: Option<DatabaseName>, db: Db, to_pool: Pool,
        route_generation: crate::records::RouteGeneration, retry: &ReceiptKey,
    ) -> Result<LifecycleOutcome> {
        let reservation = self.records.reserve_route_move(
            &self.cell, pool, &to_pool, db, route_generation, &Relocation::Lifecycle(retry.clone()),
        ).await;
        // Another caller can complete the receipt while this one is preparing the same retry.
        let key = self.records.receipt_key(pool, retry)?;
        if let Some(recorded) = self.records.receipts().read(&key).await?.and_then(|record| record.value.outcome) {
            return Ok(recorded);
        }
        let route_generation = reservation?;
        self.execute_admitted_pool_move(pool, name, db, to_pool, route_generation).await
    }

    pub(crate) async fn execute_admitted_pool_move(
        &self, pool: &Pool, name: Option<DatabaseName>, db: Db, to_pool: Pool, route_generation: RouteGeneration,
    ) -> Result<LifecycleOutcome> {
        let moved = self.dispatcher.dispatch(
            pool, LifecycleAct::MovePool { db, to_pool: to_pool.clone() },
        ).await?;
        if !matches!(&moved, LifecycleOutcome::Moved { to_pool: moved_to, .. } if *moved_to == to_pool) {
            return Ok(moved);
        }
        let adopted = self.dispatcher.dispatch(&to_pool, LifecycleAct::Adopt { name, db, from_pool: pool.clone() }).await?;
        let end_position = match adopted {
            LifecycleOutcome::Moved { to_pool: adopted_in, end_position, .. } if adopted_in == to_pool => end_position,
            other => return Ok(other),
        };
        Ok(LifecycleOutcome::PoolMoved { database: db, to_pool, end_position, route_generation })
    }

    pub(crate) async fn finish_pool_move(
        &self, pool: &Pool, name: Option<DatabaseName>, db: Db, to_pool: Pool, relocation: &Relocation,
    ) -> Result<()> {
        if self.records.publish_route_move(&self.cell, pool, db, relocation).await? {
            self.dispatcher.dispatch(pool, LifecycleAct::MarkMoved { name, db, to_pool }).await?;
            self.records.release_route_move(&self.cell, pool, db, relocation).await?;
        }
        Ok(())
    }

    /// Claims `ForkDisposition::Attaching { binding }` for `child` after verifying that the
    /// `reservation_receipt` belongs to `caller`, has not expired past `watermark`, and admits
    /// attaching `child`.
    #[allow(clippy::too_many_arguments)]
    async fn claim_attach(
        &self,
        caller: &CallerScope,
        pool: &Pool,
        child: Db,
        name: Option<&DatabaseName>,
        reservation_receipt: &ReceiptKey,
        principals: &BTreeSet<String>,
        watermark: i64,
    ) -> Result<()> {
        if reservation_receipt.principal != caller.principal() {
            return Err(Anomaly::from_code(crate::errors::ACCESS_DENIED, "Caller does not own this fork reservation"));
        }
        let name = name.map(DatabaseName::as_str);
        let state = match self.records.fork_disposition(pool, child).await? {
            Some(existing) => existing.value,
            None => {
                if reservation_receipt.issued_at_millis <= watermark {
                    return Err(Anomaly::from_code(crate::errors::FORK_NEVER_ADMITTED, "Fork reservation receipt has expired"));
                }
                let receipt = self
                    .records
                    .receipts()
                    .read(&self.records.receipt_key(pool, reservation_receipt)?)
                    .await?
                    .map(|tagged| tagged.value);
                let Some(LifecycleOutcome::Forked { birth_bytes, .. }) = receipt
                    .filter(|record| record.planned == Some(child)
                        && record.outcome.as_ref().is_some_and(|outcome| outcome.admits_fork(child)))
                    .and_then(|record| record.outcome)
                else {
                    return Err(Anomaly::from_code(crate::errors::FORK_NEVER_ADMITTED, "Fork reservation has no admitted fork receipt for this child"));
                };
                let binding = ForkPublication {
                    name: name.map(str::to_owned),
                    principals: principals.clone(),
                    owner: reservation_receipt.clone(),
                    birth_bytes,
                };
                let claim = ForkDisposition::Attaching { binding: binding.clone() };
                match self.records.put_fork_disposition(pool, child, None, &claim).await? {
                    CasOutcome::Applied(_) => claim,
                    CasOutcome::Conflict => self
                        .records
                        .fork_disposition(pool, child)
                        .await?
                        .map(|existing| existing.value)
                        .ok_or_else(|| {
                            Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Fork disposition moved under attach; retry")
                        })?,
                }
            }
        };
        match state {
            ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. } => Err(Anomaly::from_code(crate::errors::FORK_DISCARD_SELECTED, "Discard owns the reserved fork")),
            ForkDisposition::Attaching { binding: prior } | ForkDisposition::Attached { binding: prior, .. }
                if prior.owner == *reservation_receipt && prior.name.as_deref() == name && prior.principals == *principals =>
            {
                Ok(())
            }
            ForkDisposition::Attaching { .. } | ForkDisposition::Attached { .. } => Err(Anomaly::from_code(crate::errors::RETRY_CONFLICT, "Fork reservation is already attached under another binding")),
        }
    }

    /// Dispatches `LifecycleAct::Attach` when `ForkDisposition::Attaching` stands, then advances it to
    /// `ForkDisposition::Attached`; an exact retry replays the original publication.
    async fn complete_attach(&self, pool: &Pool, placement: &Pool, name: Option<DatabaseName>, child: Db) -> Result<LifecycleOutcome> {
        let prior = self.records.fork_disposition(pool, child).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Fork disposition vanished before attach dispatch; retry")
        })?;
        let name_ref = name.as_ref().map(DatabaseName::as_str);
        let binding = match prior.value {
            ForkDisposition::Attached { binding, pool, writer_epoch } if binding.name.as_deref() == name_ref => {
                return Ok(LifecycleOutcome::Created {
                    database: child,
                    writer_epoch,
                    pool,
                    birth_bytes: binding.birth_bytes,
                });
            }
            ForkDisposition::Attaching { binding } if binding.name.as_deref() == name_ref => binding,
            ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. } => {
                return Err(Anomaly::from_code(crate::errors::FORK_DISCARD_SELECTED, "Discard owns the reserved fork"));
            }
            _ => {
                return Err(Anomaly::from_code(crate::errors::RETRY_CONFLICT, "Fork disposition changed under attach"));
            }
        };
        if *placement != *pool {
            let domain = self.records.pool_domain(pool).await?;
            let class = self.records.pool_class(pool).await?;
            if domain.is_none() || class.is_none() || self.records.pool_domain(placement).await? != domain
                || self.records.pool_class(placement).await? != class
            {
                return Err(Anomaly::from_code(crate::errors::MOVE_CONFLICT, "Fork placement must stay in the preparation pool's storage domain and class"));
            }
        }
        let destination = self.records.reserve_birth_pool(&self.cell, placement, child).await?;
        if let Some(name) = name.as_ref() {
            self.records.reserve_create_name(&self.cell, &destination, name.as_str(), child).await?;
        }
        if destination != *pool && self.records.read_route(&self.cell, child).await?.is_none() {
            let moved = self.execute_admitted_pool_move(pool, None, child, destination.clone(), RouteGeneration::FIRST).await?;
            if !matches!(moved, LifecycleOutcome::PoolMoved { .. }) {
                return Err(Anomaly::from_code(crate::errors::ACT_ANSWER, "The prepared fork was not adopted"));
            }
        }
        let outcome = self.dispatcher.dispatch(&destination, LifecycleAct::Attach { name, db: child }).await?;
        let LifecycleOutcome::Created { database, mut writer_epoch, pool: created_pool, .. } = outcome else {
            return Ok(outcome);
        };
        if database != child || created_pool != destination {
            return Err(Anomaly::from_code(crate::errors::ACT_ANSWER, "Fork attachment answered a different placement"));
        }
        if destination != *pool {
            self.dispatcher.dispatch(pool, LifecycleAct::MarkMoved { name: None, db: child, to_pool: destination }).await?;
        }
        let birth_bytes = binding.birth_bytes.clone();
        let current = self.records.fork_disposition(pool, child).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Fork disposition vanished during attach; retry")
        })?;
        match current.value {
            ForkDisposition::Attaching { binding: held } if held == binding => {
                let next = ForkDisposition::Attached { binding, pool: created_pool.clone(), writer_epoch };
                if self.records.put_fork_disposition(pool, child, Some(&current.tag), &next).await? == CasOutcome::Conflict {
                    return Err(Anomaly::from_code(rtdb_store::errors::OUTCOME_UNKNOWN, "Fork disposition moved while finalizing attach; retry"));
                }
            }
            ForkDisposition::Attached { binding: held, pool: recorded_pool, writer_epoch: recorded_epoch }
                if held == binding && recorded_pool == created_pool =>
            {
                writer_epoch = recorded_epoch;
            }
            _ => {
                return Err(Anomaly::from_code(crate::errors::RETRY_CONFLICT, "Fork disposition changed under attach"));
            }
        }
        Ok(LifecycleOutcome::Created { database, writer_epoch, pool: created_pool, birth_bytes })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use uuid::Uuid;
    const UNAVAILABLE: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.test/unavailable", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));

    struct AllowAll;
    #[async_trait]
    impl AccessAuthorizer for AllowAll {
        async fn admits(&self, _p: &str, _target: LifecycleTarget<'_>, _v: LifecycleVerb) -> Result<bool> { Ok(true) }
    }

    #[tokio::test]
    async fn a_prepared_fork_is_adopted_before_its_first_route_is_published() {
        struct ForkDispatcher {
            records: ControlRecords,
            cell: Cell,
            source: Pool,
            destination: Pool,
            calls: parking_lot::Mutex<Vec<&'static str>>,
        }

        #[async_trait]
        impl ActDispatcher for ForkDispatcher {
            async fn read(&self, _: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
                panic!("unexpected read {read:?}");
            }

            async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
                let db = act.db().unwrap();
                if !matches!(&act, LifecycleAct::MarkMoved { .. }) {
                    assert!(self.records.read_route(&self.cell, db).await?.is_none());
                    assert_eq!(self.records.birth_pool(&self.cell, db).await?.as_ref(), Some(&self.destination));
                }
                match act {
                    LifecycleAct::MovePool { to_pool, .. } => {
                        assert_eq!(pool, &self.source);
                        assert_eq!(to_pool, self.destination);
                        self.calls.lock().push("seal source");
                        Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: 8 })
                    }
                    LifecycleAct::Adopt { name: None, from_pool, .. } => {
                        assert_eq!(from_pool, self.source);
                        assert_eq!(pool, &self.destination);
                        self.calls.lock().push("adopt destination");
                        Ok(LifecycleOutcome::Moved { database: db, to_pool: pool.clone(), end_position: 8 })
                    }
                    LifecycleAct::Attach { name: None, .. } => {
                        assert_eq!(pool, &self.destination);
                        self.calls.lock().push("publish");
                        self.records.publish_unnamed_route(&self.cell, pool, db).await?;
                        Ok(LifecycleOutcome::Created {
                            database: db, writer_epoch: 2, pool: pool.clone(), birth_bytes: Vec::new(),
                        })
                    }
                    LifecycleAct::MarkMoved { name: None, to_pool, .. } => {
                        assert_eq!(pool, &self.source);
                        assert_eq!(to_pool, self.destination);
                        assert_eq!(self.records.read_route(&self.cell, db).await?.unwrap().value.pool, self.destination);
                        self.calls.lock().push("retire source dues");
                        Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: 8 })
                    }
                    other => panic!("unexpected act {other:?}"),
                }
            }
        }

        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let (source, destination) = (Pool::new("source"), Pool::new("destination"));
        let class = crate::pool_envelope::PoolClass::parse("data").unwrap();
        let domain = rtdb_store::register::Domain::new("one");
        for pool in [&source, &destination] {
            records.bind_pool_domain(pool, &domain).await.unwrap();
            records.bind_pool_class(pool, &class).await.unwrap();
        }
        let child = Db(Uuid::from_u128(2));
        let birth_bytes = vec![2, 4, 6];
        let owner = ReceiptKey { issued_at_millis: 1_000, principal: "admin".into(), key: "prepare".into() };
        records.begin_receipt(&source, &owner, &ReceiptRecord {
            request_fingerprint: [0; 32],
            planned: Some(child),
            outcome: Some(LifecycleOutcome::Forked {
                child, parent: Db(Uuid::from_u128(1)), writer_epoch: 1, pool: source.clone(), birth_bytes: birth_bytes.clone(),
            }),
            issued_at_millis: owner.issued_at_millis,
        }).await.unwrap().unwrap();
        let dispatcher = Arc::new(ForkDispatcher {
            records: records.clone(), cell: cell.clone(), source: source.clone(), destination: destination.clone(),
            calls: parking_lot::Mutex::default(),
        });
        let desk = LifecycleDesk::new(cell.clone(), records.clone(), HistoryPolicy::default(), 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
        let caller = CallerScope::Control { principal: owner.principal.clone() };
        let request = LifecycleRequest::Attach {
            child, name: None, pool: source, placement: destination.clone(), reservation_receipt: owner.clone(),
            principals: BTreeSet::new(),
        };
        let retry = ReceiptKey { key: "attach".into(), ..owner };
        let outcome = desk.admit(&caller, &retry, 1_001, request.clone()).await.unwrap();
        assert_eq!(outcome, LifecycleOutcome::Created { database: child, writer_epoch: 2, pool: destination.clone(), birth_bytes });
        assert_eq!(desk.admit(&caller, &retry, 1_002, request).await.unwrap(), outcome);
        assert_eq!(*dispatcher.calls.lock(), ["seal source", "adopt destination", "publish", "retire source dues"]);
        let route = records.read_route(&cell, child).await.unwrap().unwrap().value;
        assert_eq!((route.pool, route.generation), (destination, RouteGeneration::FIRST));
    }

    struct DenyAll;
    #[async_trait]
    impl AccessAuthorizer for DenyAll {
        async fn admits(&self, _p: &str, _target: LifecycleTarget<'_>, _v: LifecycleVerb) -> Result<bool> { Ok(false) }
    }

    struct CountingDispatcher(AtomicUsize);
    #[async_trait]
    impl ActDispatcher for CountingDispatcher {
        async fn read(&self, _pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
            panic!("unexpected read {read:?}")
        }
        async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
            self.0.fetch_add(1, Ordering::SeqCst);
            match act {
                LifecycleAct::Create { db, .. } => Ok(LifecycleOutcome::Created {
                    database: db,
                    writer_epoch: 1,
                    pool: pool.clone(),
                    birth_bytes: vec![1, 2, 3],
                }),
                other => panic!("unexpected act {other:?}"),
            }
        }
    }

    struct FlakyDispatcher(parking_lot::Mutex<Vec<IdClaim>>);
    #[async_trait]
    impl ActDispatcher for FlakyDispatcher {
        async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
            let LifecycleAct::Create { db, claim, .. } = act else { panic!("unexpected act {act:?}") };
            let mut claims = self.0.lock();
            claims.push(claim);
            if claims.len() == 1 {
                return Err(Anomaly::from_code(UNAVAILABLE, "the first attempt's answer was lost"));
            }
            Ok(LifecycleOutcome::Created { database: db, writer_epoch: 1, pool: pool.clone(), birth_bytes: Vec::new() })
        }
        async fn read(&self, _pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
            panic!("unexpected read {read:?}")
        }
    }

    #[tokio::test]
    async fn pool_retirement_retries_share_one_receipt_and_event() {
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
        let desk = LifecycleDesk::new(cell.clone(), records.clone(), HistoryPolicy::default(), 30_000,
            Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "retire-pool:caller".into(), key: "one".into() };

        let expected = LifecycleOutcome::PoolRetired { pool: pool.clone(), position: crate::records::RoutePosition(1) };
        let (first, retry) = tokio::join!(
            desk.retire_pool(pool.clone(), PoolRetirement::RetireIfEmpty, &key, 1_000),
            desk.retire_pool(pool.clone(), PoolRetirement::RetireIfEmpty, &key, 1_001),
        );
        assert_eq!(first.unwrap(), expected);
        assert_eq!(retry.unwrap(), expected);
        assert_eq!(records.route_tip(&cell, &pool).await.unwrap(), crate::records::RoutePosition(1));
        assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn genesis_finishes_a_lost_reply_and_never_recreates_a_disposed_name() {
        let cell = Cell::new("c1");
        let pool = Pool::new("p1");
        let name = DatabaseName::parse("genesis.cell.indexer").unwrap();
        let db = Db(Uuid::from_u128(12));
        let database = GenesisDatabase { name: name.clone(), database_id: db, pool: pool.clone() };
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
        let desk = LifecycleDesk::new(cell.clone(), records.clone(), HistoryPolicy::default(), 30_000,
            Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
        assert_eq!(desk.genesis_database(&database).await.unwrap_err().code, UNAVAILABLE);
        records.bind_name(&cell, &pool, name.as_str(), db, crate::records::RouteClaim::Claim).await.unwrap();
        desk.genesis_database(&database).await.unwrap();
        let route = records.read_named_route(&cell, name.as_str()).await.unwrap().unwrap();
        records.drop_name(&pool, name.as_str(), db).await.unwrap();
        let dropped = records.name(&pool, name.as_str()).await.unwrap().unwrap();
        records.forget_name(&pool, name.as_str(), &dropped).await.unwrap();
        records.forget_route(&cell, &pool, route.value.database, route.value.stamp()).await.unwrap();

        desk.genesis_database(&database).await.unwrap();
        assert_eq!(*dispatcher.0.lock(), vec![IdClaim::Genesis]);
        assert!(records.read_named_route(&cell, name.as_str()).await.unwrap().is_none());
        assert!(records.name(&pool, name.as_str()).await.unwrap().is_none());
        let replacement = GenesisDatabase { database_id: Db(Uuid::from_u128(13)), ..database };
        assert_eq!(desk.genesis_database(&replacement).await.unwrap_err().code, crate::errors::GENESIS_DATABASE_CONFLICT);
    }

    /// K11: a drop's deadline is the keepers' lower bound plus the bound the desk was configured with, not a default.
    #[tokio::test]
    async fn a_drop_carries_the_configured_legal_erasure_bound() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
        let bound = Duration::from_secs(90 * 86_400 + 7);
        let desk = LifecycleDesk::new(
            Cell::new("c1"), records, HistoryPolicy::default(), 30_000, Arc::new(AllowAll), dispatcher, bound,
        );
        let record = desk.drop_record(1_000, crate::records::DropOrigin::default());
        assert_eq!(record.unreadable_by_micros, 1_000 + 90 * 86_400 * 1_000_000 + 7_000_000);
        let default = i64::try_from(rtdb_history::erasure_time::LEGAL_ERASURE_BOUND.as_micros()).unwrap();
        assert_ne!(record.unreadable_by_micros, 1_000 + default, "not the default bound");
    }

    /// K11: the drop record is create-only, so a later change of the configured bound never moves a promised deadline.
    #[tokio::test]
    async fn changing_the_configured_bound_after_a_drop_keeps_that_drops_deadline() {
        let pool = Pool::new("p1");
        let db = Db(Uuid::from_u128(21));
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
        let before = LifecycleDesk::new(
            Cell::new("c1"), records.clone(), HistoryPolicy::default(), 30_000, Arc::new(AllowAll), dispatcher.clone(),
            Duration::from_secs(10 * 86_400),
        );
        let promised = before.drop_record(5_000, crate::records::DropOrigin::default());
        assert_eq!(records.record_drop(&pool, db, &promised).await.unwrap(), promised);

        let after = LifecycleDesk::new(
            Cell::new("c1"), records.clone(), HistoryPolicy::default(), 30_000, Arc::new(AllowAll), dispatcher,
            Duration::from_secs(400 * 86_400),
        );
        let retried = after.drop_record(9_000, crate::records::DropOrigin::default());
        assert_ne!(retried.unreadable_by_micros, promised.unreadable_by_micros);
        assert_eq!(records.record_drop(&pool, db, &retried).await.unwrap(), promised, "the first record answers a retry");
        assert_eq!(records.dropped(&pool, db).await.unwrap(), Some(promised));
    }

    #[tokio::test]
    async fn a_create_claims_its_id_on_its_receipts_first_dispatch_only() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(FlakyDispatcher(parking_lot::Mutex::new(Vec::new())));
        let desk = LifecycleDesk::new(Cell::new("c1"), records, policy, 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
        let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "claim-1".into() };
        let request = LifecycleRequest::Create {
            name: DatabaseName::parse("orders").unwrap(),
            pool: Pool::new("p1"),
            history_window: None,
            planned: Db(Uuid::from_u128(12)),
            class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(),
            source: None,
        };
        desk.admit(&caller, &key, 1_000, request.clone()).await.unwrap_err();
        desk.admit(&caller, &key, 1_001, request).await.unwrap();
        assert_eq!(*dispatcher.0.lock(), vec![IdClaim::First, IdClaim::Again]);
    }

    #[tokio::test]
    async fn desk_checks_policy_access_idempotence_and_key_conflicts() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
        let desk = LifecycleDesk::new(
            Cell::new("c1"),
            records.clone(),
            policy,
            30_000,
            Arc::new(AllowAll),
            dispatcher.clone(),
            rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
        );

        let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "req-1".into() };
        let db = Db(Uuid::from_u128(10));
        let req = LifecycleRequest::Create {
            name: DatabaseName::parse("orders").unwrap(),
            pool: Pool::new("p1"),
            history_window: Some(Duration::from_secs(7200)),
            planned: db,
            class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(),
            source: None,
        };

        // First call dispatches once and persists the typed receipt.
        let first = desk.admit(&caller, &key, 1_000, req.clone()).await.unwrap();
        assert_eq!(dispatcher.0.load(Ordering::SeqCst), 1);

        // Retry replays the persisted typed outcome without dispatching again.
        let second = desk.admit(&caller, &key, 1_001, req).await.unwrap();
        assert_eq!(first, second);
        assert_eq!(dispatcher.0.load(Ordering::SeqCst), 1);

        // Different request under the same key conflicts.
        let conflict = LifecycleRequest::Create {
            name: DatabaseName::parse("billing").unwrap(),
            pool: Pool::new("p1"),
            history_window: None,
            planned: Db(Uuid::from_u128(11)),
            class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(),
            source: None,
        };
        assert_eq!(desk.admit(&caller, &key, 1_002, conflict).await.unwrap_err().code.name, "rtdb.multi/retry-conflict");

        // Window exceeding policy is refused before dispatch.
        let bad_window = LifecycleRequest::Create {
            name: DatabaseName::parse("big").unwrap(),
            pool: Pool::new("p1"),
            history_window: Some(Duration::from_secs(90_000)),
            planned: Db(Uuid::from_u128(12)),
            class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(),
            source: None,
        };
        let key2 = ReceiptKey { issued_at_millis: 1_002, principal: "alice".into(), key: "req-2".into() };
        assert_eq!(desk.admit(&caller, &key2, 1_002, bad_window).await.unwrap_err().code.name, "rtdb.multi/history-window");

        // Unauthorized caller is refused.
        let denied_desk = LifecycleDesk::new(
            Cell::new("c1"),
            records,
            policy,
            30_000,
            Arc::new(DenyAll),
            dispatcher,
            rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
        );
        let req3 = LifecycleRequest::Create {
            name: DatabaseName::parse("secret").unwrap(),
            pool: Pool::new("p1"),
            history_window: None,
            planned: Db(Uuid::from_u128(13)),
            class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(),
            source: None,
        };
        assert_eq!(denied_desk.admit(&caller, &key2, 1_002, req3).await.unwrap_err().code.name, "rtdb.auth/access-denied");
    }

    #[tokio::test]
    async fn concurrent_retry_race_returns_the_recorded_outcome_to_both_callers() {
        use tokio::sync::Barrier;

        struct RacingDispatcher {
            calls: AtomicUsize,
            barrier: Arc<Barrier>,
        }

        #[async_trait]
        impl ActDispatcher for RacingDispatcher {
            async fn read(&self, _pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
                panic!("unexpected read {read:?}")
            }
            async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
                let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
                // Wait so both concurrent retries dispatch before either finishes the receipt.
                self.barrier.wait().await;
                match act {
                    LifecycleAct::Create { db, .. } => Ok(LifecycleOutcome::Created {
                        database: db,
                        writer_epoch: n as u64,
                        pool: pool.clone(),
                        birth_bytes: vec![n as u8],
                    }),
                    other => panic!("unexpected act {other:?}"),
                }
            }
        }

        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(RacingDispatcher {
            calls: AtomicUsize::new(0),
            barrier: Arc::new(Barrier::new(2)),
        });
        let desk = Arc::new(LifecycleDesk::new(
            Cell::new("c1"),
            records.clone(),
            policy,
            30_000,
            Arc::new(AllowAll),
            dispatcher.clone(),
            rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
        ));

        let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
        let key = ReceiptKey { issued_at_millis: 2_000, principal: "alice".into(), key: "race-1".into() };
        let db = Db(Uuid::from_u128(42));
        let req = LifecycleRequest::Create {
            name: DatabaseName::parse("orders").unwrap(),
            pool: Pool::new("p1"),
            history_window: None,
            planned: db,
            class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(),
            source: None,
        };

        let (a, b) = tokio::join!(
            desk.admit(&caller, &key, 2_000, req.clone()),
            desk.admit(&caller, &key, 2_000, req),
        );
        let a = a.unwrap();
        let b = b.unwrap();
        assert_eq!(a, b);
        let stored = records
            .receipts()
            .read(&records.receipt_key(&Pool::new("p1"), &key).unwrap())
            .await
            .unwrap()
            .unwrap()
            .value
            .outcome
            .unwrap();
        assert_eq!(a, stored);
    }

    #[tokio::test]
    async fn expired_key_retry_is_refused_and_not_redispatched_even_across_stale_watermark_race() {
        use bytes::Bytes;
        use rtdb_blob::{
            BlobMeta, BlobStore, CreateOutcome, ListContinuation, ListPage, NamespaceId, ReadContext, ReplaceOutcome,
            StagePayload, StorageRoot, Tag, UploadToken, error::Result as BlobResult, key::ObjectKey, memory::MemoryBlobStore,
        };
        use std::sync::atomic::AtomicBool;

        /// A provider leaf that, once armed, moves the receipt watermark right after the first receipt write lands.
        struct WatermarkRacingStore {
            inner: Arc<dyn BlobStore>,
            watermark_key: ObjectKey,
            watermark_bytes: Bytes,
            armed: AtomicBool,
        }

        impl WatermarkRacingStore {
            async fn race(&self, key: &ObjectKey) -> BlobResult<()> {
                if key.as_str().contains("/receipt/") && self.armed.swap(false, Ordering::SeqCst)
                    && let CreateOutcome::Occupied = self.inner.create(&self.watermark_key, self.watermark_bytes.clone()).await?
                {
                    let existing = self.inner.get_tagged(&self.watermark_key, &ReadContext::foreground()).await?.map(|(bytes, _)| bytes);
                    assert_eq!(existing, Some(self.watermark_bytes.clone()), "the watermark is absent or already moved");
                }
                Ok(())
            }
        }

        #[async_trait]
        impl BlobStore for WatermarkRacingStore {
            fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
            async fn create(&self, key: &ObjectKey, bytes: Bytes) -> BlobResult<CreateOutcome> {
                let outcome = self.inner.create(key, bytes).await?;
                self.race(key).await?;
                Ok(outcome)
            }
            async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> BlobResult<ReplaceOutcome> {
                let outcome = self.inner.replace(key, tag, bytes).await?;
                self.race(key).await?;
                Ok(outcome)
            }
            async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> BlobResult<bool> { self.inner.delete_tagged(key, tag).await }
            async fn read(&self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> { self.inner.read(key, range, ctx).await }
            async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> { self.inner.head(key, ctx).await }
            async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, Tag)>> { self.inner.get_tagged(key, ctx).await }
            async fn list_page(&self, prefix: Option<&ObjectKey>, continuation: Option<&ListContinuation>, limit: usize, ctx: &ReadContext) -> BlobResult<ListPage> {
                self.inner.list_page(prefix, continuation, limit, ctx).await
            }
            async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> BlobResult<UploadToken> { self.inner.stage(key, payload).await }
            async fn complete(&self, token: &UploadToken) -> BlobResult<CreateOutcome> { self.inner.complete(token).await }
            async fn abort(&self, token: &UploadToken) -> BlobResult<()> { self.inner.abort(token).await }
            async fn completed(&self, token: &UploadToken) -> BlobResult<Option<BlobMeta>> { self.inner.completed(token).await }
        }

        let blob = MemoryBlobStore::new("ns-desk");
        let (plain, _) = blob.open_with_retirement(&StorageRoot::root()).unwrap();
        let seed_records = ControlRecords::new(plain.registers.clone());
        let pool = Pool::new("p1");
        let wm_key = seed_records.receipt_watermark_key(&pool).unwrap();
        let wm_bytes = Bytes::from(rtdb_store::register::encode_envelope(1, &5_000i64).unwrap());

        let (racing, _) = blob.open_decorated(&StorageRoot::root(), |inner| Arc::new(WatermarkRacingStore {
            inner,
            watermark_key: plain.registers.qualify(&ObjectKey::new(wm_key.as_str()).unwrap()).unwrap(),
            watermark_bytes: wm_bytes,
            armed: AtomicBool::new(true),
        })).unwrap();
        let records = ControlRecords::new(racing.registers);
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
        let desk = LifecycleDesk::new(
            Cell::new("c1"),
            records.clone(),
            policy,
            30_000,
            Arc::new(AllowAll),
            dispatcher.clone(),
            rtdb_history::erasure_time::LEGAL_ERASURE_BOUND,
        );

        let caller = CallerScope::Pool { principal: "alice".into(), pool: pool.clone() };
        let expired_key = ReceiptKey { issued_at_millis: 4_000, principal: "alice".into(), key: "old-1".into() };
        let req = LifecycleRequest::Create {
            name: DatabaseName::parse("orders").unwrap(),
            pool: pool.clone(),
            history_window: None,
            planned: Db(Uuid::from_u128(99)),
            class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(),
            source: None,
        };

        // Watermark races past 4_000 after initial read and receipt create; post-create re-read
        // refuses with rtdb.multi/receipt-expired without dispatching and cleans up the receipt.
        let err = desk.admit(&caller, &expired_key, 6_000, req.clone()).await.unwrap_err();
        assert_eq!(err.code.name, "rtdb.multi/receipt-expired");
        assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
        assert!(records.receipts().read(&records.receipt_key(&pool, &expired_key).unwrap()).await.unwrap().is_none());

        // Subsequent retry after watermark already moved past key is refused immediately.
        let err2 = desk.admit(&caller, &expired_key, 6_001, req).await.unwrap_err();
        assert_eq!(err2.code.name, "rtdb.multi/receipt-expired");
        assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_pool_move_replays_its_receipt_to_finish_the_source_marker_without_resealing() {
        struct MoveDispatcher(parking_lot::Mutex<Vec<(Pool, LifecycleAct)>>, ControlRecords);
        #[async_trait]
        impl ActDispatcher for MoveDispatcher {
            async fn read(&self, _pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
                panic!("unexpected read {read:?}")
            }
            async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
                self.0.lock().push((pool.clone(), act.clone()));
                match act {
                    LifecycleAct::MovePool { db, to_pool, .. } => {
                        Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: 10 })
                    }
                    LifecycleAct::Adopt { name, db, .. } => {
                        if let Some(name) = name {
                            self.1.bind_name(&Cell::new("c1"), pool, name.as_str(), db, crate::records::RouteClaim::Keep).await?;
                        }
                        Ok(LifecycleOutcome::Moved { database: db, to_pool: pool.clone(), end_position: 10 })
                    }
                    LifecycleAct::MarkMoved { name, db, to_pool } => {
                        let route = self.1.read_route(&Cell::new("c1"), db).await?.unwrap();
                        assert_eq!(route.value.pool, to_pool, "the source's name says Moved only once the route moved");
                        let mark_attempts = self.0.lock().iter()
                            .filter(|(_, act)| matches!(act, LifecycleAct::MarkMoved { .. })).count();
                        if mark_attempts == 1 {
                            return Err(Anomaly::from_code(UNAVAILABLE, "Control stopped before marking the source"));
                        }
                        if let Some(name) = name {
                            self.1.mark_name_moved(pool, name.as_str(), db, &to_pool).await?;
                        }
                        Ok(LifecycleOutcome::Moved { database: db, to_pool, end_position: 10 })
                    }
                    other => panic!("unexpected act {other:?}"),
                }
            }
        }

        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(MoveDispatcher(parking_lot::Mutex::new(Vec::new()), records.clone()));
        let desk = LifecycleDesk::new(Cell::new("c1"), records.clone(), policy, 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
        let db = Db(Uuid::from_u128(5));
        records.bind_name(&Cell::new("c1"), &Pool::new("p1"), "orders", db, crate::records::RouteClaim::Claim).await.unwrap();
        let request = LifecycleRequest::MovePool {
            name: Some(DatabaseName::parse("orders").unwrap()),
            from_pool: Pool::new("p1"),
            to_pool: Pool::new("p2"),
            db,
            route_generation: crate::records::RouteGeneration::FIRST,
        };
        let key = ReceiptKey { issued_at_millis: 3_000, principal: "op".into(), key: "move-1".into() };
        let caller = CallerScope::Control { principal: "op".into() };
        assert_eq!(desk.admit(&caller, &key, 3_000, request.clone()).await.unwrap_err().code, UNAVAILABLE);
        let outcome = desk.admit(&caller, &key, 3_001, request.clone()).await.unwrap();
        assert_eq!(desk.admit(&caller, &key, 3_002, request).await.unwrap(), outcome);

        assert_eq!(outcome, LifecycleOutcome::PoolMoved {
            database: db, to_pool: Pool::new("p2"), end_position: 10, route_generation: crate::records::RouteGeneration(2),
        }, "the move's receipt stamps the route generation that names the destination");
        let sent = dispatcher.0.lock().clone();
        assert_eq!(sent.len(), 4);
        assert_eq!(sent[0].0, Pool::new("p1"));
        assert!(matches!(&sent[0].1, LifecycleAct::MovePool { to_pool, .. } if *to_pool == Pool::new("p2")));
        assert_eq!(sent[1].0, Pool::new("p2"));
        assert!(matches!(&sent[1].1, LifecycleAct::Adopt { from_pool, .. } if *from_pool == Pool::new("p1")));
        assert_eq!(sent[2].0, Pool::new("p1"));
        assert!(matches!(&sent[2].1, LifecycleAct::MarkMoved { to_pool, .. } if *to_pool == Pool::new("p2")));
        assert!(matches!(&sent[3].1, LifecycleAct::MarkMoved { to_pool, .. } if *to_pool == Pool::new("p2")));
        assert_eq!(records.read_named_route(&Cell::new("c1"), "orders").await.unwrap().unwrap().value.pool, Pool::new("p2"));
        assert_eq!(
            records.name(&Pool::new("p1"), "orders").await.unwrap().unwrap().value,
            crate::records::NameRecord::Moved { db, pool: Pool::new("p2") }
        );
    }

    #[test]
    fn the_request_fingerprint_binds_every_field_that_changes_the_act() {
        let base = LifecycleRequest::Fork {
            parent: DatabaseName::parse("orders").unwrap(),
            parent_db: Db(Uuid::from_u128(1)),
            cut_position: 10,
            filter: None,
            child: DatabaseName::parse("orders-copy").unwrap(),
            pool: Pool::new("p1"),
            history_window: None,
            planned: Db(Uuid::from_u128(2)),
        };
        let LifecycleRequest::Fork { parent, parent_db, filter, child, pool, history_window, planned, .. } = base.clone() else {
            unreachable!()
        };
        let moved_cut = LifecycleRequest::Fork { parent, parent_db, cut_position: 11, filter, child, pool, history_window, planned };
        assert_ne!(base.fingerprint().unwrap(), moved_cut.fingerprint().unwrap());
        assert_eq!(base.fingerprint().unwrap(), base.clone().fingerprint().unwrap());
    }

    #[test]
    fn a_quarantine_acceptance_fingerprint_binds_the_held_seal_it_accepts() {
        let accept = |seal: &[u8]| LifecycleRequest::ClearQuarantine {
            name: DatabaseName::parse("orders").unwrap(),
            pool: Pool::new("p1"),
            db: Db(Uuid::from_u128(1)),
            seal: seal.to_vec(),
        };
        assert_ne!(accept(b"held-a").fingerprint().unwrap(), accept(b"held-b").fingerprint().unwrap());
        assert_eq!(accept(b"held-a").fingerprint().unwrap(), accept(b"held-a").fingerprint().unwrap());
    }

    #[test]
    fn a_create_fingerprint_binds_its_database_class_and_source() {
        let data = LifecycleRequest::Create {
            name: DatabaseName::parse("orders").unwrap(),
            pool: Pool::new("p1"),
            history_window: None,
            planned: Db(Uuid::from_u128(1)),
            class: DatabaseClass::Data,
            census: CensusRegister::ungrouped(),
            source: None,
        };
        let LifecycleRequest::Create { name, pool, history_window, planned, census, .. } = data.clone() else {
            unreachable!()
        };
        let ledger = LifecycleRequest::Create {
            name: name.clone(),
            pool: pool.clone(),
            history_window,
            planned,
            class: DatabaseClass::Ledger,
            census: census.clone(),
            source: None,
        };
        assert_ne!(data.fingerprint().unwrap(), ledger.fingerprint().unwrap());
        let sourced = LifecycleRequest::Create {
            name,
            pool,
            history_window,
            planned,
            class: DatabaseClass::Data,
            census,
            source: Some(SourceDeclaration {
                kind: rtdb_source_state::SourceKindId::Kafka,
                settings: b"{}".to_vec(),
                credential: rtdb_source_state::CredentialRef::new("orders-kafka").unwrap(),
                decode_env: Default::default(),
                mapper: rtdb_source_state::MapperSpec::mirror(Vec::new()),
                refusal_policy: Default::default(),
            }),
        };
        assert_ne!(data.fingerprint().unwrap(), sourced.fingerprint().unwrap());
    }

    #[tokio::test]
    async fn a_desk_refuses_a_fork_restore_or_declared_loss_of_a_ledger_before_any_receipt_or_dispatch() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let cell = Cell::new("c1");
        let ledger = Db(Uuid::from_u128(80));
        let named = crate::records::NamedRecord { class: DatabaseClass::Ledger, ..crate::records::NamedRecord::new("journal") };
        records.create_named(&cell, ledger, &named).await.unwrap();
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
        let desk = LifecycleDesk::new(cell, records.clone(), policy, 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
        let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
        let journal = DatabaseName::parse("journal").unwrap();

        let fork = LifecycleRequest::Fork {
            parent: journal.clone(),
            parent_db: ledger,
            cut_position: 10,
            filter: None,
            child: DatabaseName::parse("journal-copy").unwrap(),
            pool: Pool::new("p1"),
            history_window: None,
            planned: Db(Uuid::from_u128(81)),
        };
        let restore = LifecycleRequest::Restore {
            name: journal.clone(),
            pool: Pool::new("p1"),
            db: ledger,
            target_position: 4,
            keep_as: None,
            history_window: None,
        };
        let LifecycleRequest::DeclareLost { pool, successor, history_window, evidence, .. } = declared_loss(complete_evidence()) else {
            unreachable!()
        };
        let lost = LifecycleRequest::DeclareLost { name: journal, pool, db: ledger, successor, history_window, evidence };
        for (index, request) in [fork, restore, lost].into_iter().enumerate() {
            let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: format!("ledger-{index}") };
            let refused = desk.admit(&caller, &key, 1_000, request).await.unwrap_err();
            assert_eq!(refused.code, crate::errors::LEDGER_CLASS);
            assert!(records.receipts().read(&records.receipt_key(&Pool::new("p1"), &key).unwrap()).await.unwrap().is_none());
        }
        assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
    }

    struct ReadDispatcher(parking_lot::Mutex<Vec<(Pool, LifecycleRead)>>);
    #[async_trait]
    impl ActDispatcher for ReadDispatcher {
        async fn dispatch(&self, _pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
            panic!("a read dispatches no act {act:?}")
        }
        async fn read(&self, pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
            self.0.lock().push((pool.clone(), read));
            Ok(LifecycleReadAnswer::ForkTime { lo_micros: 1, hi_micros: 2 })
        }
    }

    #[tokio::test]
    async fn a_read_is_scoped_and_authorized_like_an_act_and_dispatched_without_a_receipt() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(ReadDispatcher(parking_lot::Mutex::new(Vec::new())));
        let request = LifecycleReadRequest {
            name: DatabaseName::parse("orders").unwrap(),
            pool: Pool::new("p1"),
            read: LifecycleRead::ForkTime,
        };
        let desk = LifecycleDesk::new(Cell::new("c1"), records.clone(), policy, 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);

        let elsewhere = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p2") };
        assert_eq!(desk.read(&elsewhere, request.clone()).await.unwrap_err().code.name, "rtdb.auth/pool-scope");
        let denied = LifecycleDesk::new(Cell::new("c1"), records.clone(), policy, 30_000, Arc::new(DenyAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
        let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
        assert_eq!(denied.read(&caller, request.clone()).await.unwrap_err().code.name, "rtdb.auth/access-denied");
        assert!(dispatcher.0.lock().is_empty(), "a refused read reaches no node");

        let answer = desk.read(&caller, request).await.unwrap();
        assert_eq!(answer, LifecycleReadAnswer::ForkTime { lo_micros: 1, hi_micros: 2 });
        assert_eq!(*dispatcher.0.lock(), vec![(Pool::new("p1"), LifecycleRead::ForkTime)]);
    }

    struct ShardDispatcher(parking_lot::Mutex<Vec<LifecycleAct>>);
    #[async_trait]
    impl ActDispatcher for ShardDispatcher {
        async fn read(&self, _pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
            panic!("unexpected read {read:?}")
        }
        async fn dispatch(&self, _pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
            self.0.lock().push(act.clone());
            match act {
                LifecycleAct::SplitShard { db, split, .. } => {
                    Ok(LifecycleOutcome::ShardSplit { database: db, receiver: split.receiver, place: 7, epoch: 1 })
                }
                LifecycleAct::MergeShard { db, shard, .. } => Ok(LifecycleOutcome::ShardMerged { database: db, shard, place: 12 }),
                LifecycleAct::DeclareOwnerLost { db, .. } => Ok(LifecycleOutcome::Restored {
                    database: db, writer_epoch: 3, kept: None, marker_position: 41, receipt: None,
                }),
                other => panic!("unexpected act {other:?}"),
            }
        }
    }

    fn split_of(receiver: u32) -> ShardSplit {
        ShardSplit {
            giver: 0, receiver, places: vec![super::super::shard_topology::PrefixRange { start: 0x4000_0000, end: Some(0x8000_0000) }],
            node: Some("node-b".into()), shards: receiver + 1,
        }
    }

    #[tokio::test]
    async fn an_operator_split_and_merge_reach_the_writer_as_acts_and_a_repeat_under_the_same_key_is_answered_not_redone() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(ShardDispatcher(parking_lot::Mutex::new(Vec::new())));
        let desk = LifecycleDesk::new(Cell::new("c1"), records, policy, 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
        let caller = CallerScope::Control { principal: "operator".into() };
        let db = Db(Uuid::from_u128(90));
        let name = DatabaseName::parse("orders").unwrap();
        let split = LifecycleRequest::SplitShard { name: name.clone(), pool: Pool::new("p1"), db, split: split_of(1) };
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "operator".into(), key: "split-1".into() };
        let placed = desk.admit(&caller, &key, 1_000, split.clone()).await.unwrap();
        assert_eq!(placed, LifecycleOutcome::ShardSplit { database: db, receiver: 1, place: 7, epoch: 1 });
        assert_eq!(desk.admit(&caller, &key, 1_001, split.clone()).await.unwrap(), placed);
        assert_eq!(dispatcher.0.lock().len(), 1, "a repeated key is answered from its receipt, not dispatched again");
        let other = LifecycleRequest::SplitShard { name: name.clone(), pool: Pool::new("p1"), db, split: split_of(2) };
        assert_eq!(desk.admit(&caller, &key, 1_002, other).await.unwrap_err().code.name, "rtdb.multi/retry-conflict",
            "a key names one request");

        let merge = LifecycleRequest::MergeShard { name: name.clone(), pool: Pool::new("p1"), db, shard: 1 };
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "operator".into(), key: "merge-1".into() };
        assert_eq!(desk.admit(&caller, &key, 1_003, merge.clone()).await.unwrap(), LifecycleOutcome::ShardMerged { database: db, shard: 1, place: 12 });
        desk.admit(&caller, &key, 1_004, merge).await.unwrap();
        assert_eq!(dispatcher.0.lock().len(), 2);
        assert!(matches!(dispatcher.0.lock()[0], LifecycleAct::SplitShard { .. }));

        let empty = LifecycleRequest::SplitShard { name: name.clone(), pool: Pool::new("p1"), db, split: ShardSplit { places: Vec::new(), ..split_of(1) } };
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "operator".into(), key: "split-2".into() };
        assert_eq!(desk.admit(&caller, &key, 1_005, empty).await.unwrap_err().code, crate::errors::SHARD_TOPOLOGY);
        let home = LifecycleRequest::MergeShard { name, pool: Pool::new("p1"), db, shard: 0 };
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "operator".into(), key: "merge-2".into() };
        assert_eq!(desk.admit(&caller, &key, 1_006, home).await.unwrap_err().code, crate::errors::SHARD_TOPOLOGY);
        assert_eq!(dispatcher.0.lock().len(), 2, "a refused request reaches no node");
    }

    struct BindingDispatcher(parking_lot::Mutex<Vec<LifecycleAct>>);
    #[async_trait]
    impl ActDispatcher for BindingDispatcher {
        async fn read(&self, _pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
            panic!("unexpected read {read:?}")
        }
        async fn dispatch(&self, _pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
            self.0.lock().push(act.clone());
            match act {
                LifecycleAct::BindSource { db, .. } => Ok(LifecycleOutcome::SourceBound { database: db, bound_at: 4 }),
                LifecycleAct::UnbindSource { db, .. } => Ok(LifecycleOutcome::SourceUnbound { database: db }),
                other => panic!("unexpected act {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn a_source_binding_reaches_the_writer_under_its_request_fingerprint_and_a_retry_replays_its_receipt() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(BindingDispatcher(parking_lot::Mutex::new(Vec::new())));
        let desk = LifecycleDesk::new(Cell::new("c1"), records, policy, 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
        let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
        let db = Db(Uuid::from_u128(90));
        let request = LifecycleRequest::BindSource {
            name: DatabaseName::parse("orders").unwrap(),
            pool: Pool::new("p1"),
            db,
            source: SourceDeclaration {
                kind: rtdb_source_state::SourceKindId::Kafka,
                settings: b"{}".to_vec(),
                credential: rtdb_source_state::CredentialRef::new("orders-kafka").unwrap(),
                decode_env: Default::default(),
                mapper: rtdb_source_state::MapperSpec::mirror(Vec::new()),
                refusal_policy: Default::default(),
            },
            cursor: None,
        };
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "bind-1".into() };
        let bound = desk.admit(&caller, &key, 1_000, request.clone()).await.unwrap();
        assert_eq!(bound, LifecycleOutcome::SourceBound { database: db, bound_at: 4 });
        assert_eq!(desk.admit(&caller, &key, 1_001, request.clone()).await.unwrap(), bound);
        let sent = dispatcher.0.lock().clone();
        assert_eq!(sent.len(), 1, "a retry replays the receipt and sends nothing");
        let LifecycleAct::BindSource { retry_key, .. } = &sent[0] else { panic!("a binding sends BindSource") };
        assert_eq!(retry_key.as_slice(), request.fingerprint().unwrap().as_slice());

        let unbind = LifecycleRequest::UnbindSource { name: DatabaseName::parse("orders").unwrap(), pool: Pool::new("p1"), db };
        let key = ReceiptKey { issued_at_millis: 1_002, principal: "alice".into(), key: "unbind-1".into() };
        desk.admit(&caller, &key, 1_002, unbind.clone()).await.unwrap();
        let LifecycleAct::UnbindSource { retry_key, .. } = dispatcher.0.lock()[1].clone() else { panic!("an unbinding sends UnbindSource") };
        assert_eq!(retry_key, unbind.fingerprint().unwrap().to_vec());
        assert_ne!(unbind.fingerprint().unwrap(), request.fingerprint().unwrap());
    }

    fn declared_loss(evidence: LossEvidence) -> LifecycleRequest {
        LifecycleRequest::DeclareLost {
            name: DatabaseName::parse("orders").unwrap(),
            pool: Pool::new("p1"),
            db: Db(Uuid::from_u128(1)),
            successor: (DatabaseName::parse("orders").unwrap(), Db(Uuid::from_u128(2))),
            history_window: None,
            evidence,
        }
    }

    fn complete_evidence() -> LossEvidence {
        LossEvidence {
            keepers: vec![1, 2],
            terminated: vec!["i-1".into(), "i-2".into()],
            statement: "terminated by the operator".into(),
            confirmed: true,
        }
    }

    /// SHARD-v2 R60 S4: the desk's declared loss takes a shard target. An owner's loss reaches home's writer as its act under the
    /// one `DeclareLost` verb; home's own shard, and incomplete evidence, are refused before any node is asked.
    #[tokio::test]
    async fn an_owner_s_declared_loss_reaches_home_s_writer_and_home_s_own_shard_is_refused() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(ShardDispatcher(parking_lot::Mutex::new(Vec::new())));
        let desk = LifecycleDesk::new(Cell::new("c1"), records, policy, 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
        let caller = CallerScope::Control { principal: "operator".into() };
        let db = Db(Uuid::from_u128(90));
        let name = DatabaseName::parse("orders").unwrap();
        let owner = |shard: u32, evidence: LossEvidence| LifecycleRequest::DeclareOwnerLost {
            name: name.clone(), pool: Pool::new("p1"), db, shard, successor: Db(Uuid::from_u128(91)), evidence,
        };
        assert_eq!(owner(1, complete_evidence()).verb(), LifecycleVerb::DeclareLost);
        assert_eq!(owner(1, complete_evidence()).rebuilds(), Some(db), "an owner's loss restores the database in place");
        assert_ne!(owner(1, complete_evidence()).fingerprint().unwrap(), owner(2, complete_evidence()).fingerprint().unwrap());

        let key = ReceiptKey { issued_at_millis: 1_000, principal: "operator".into(), key: "owner-lost-1".into() };
        let lost = desk.admit(&caller, &key, 1_000, owner(1, complete_evidence())).await.unwrap();
        assert!(matches!(lost, LifecycleOutcome::Restored { database, .. } if database == db));
        assert!(matches!(&dispatcher.0.lock()[0], LifecycleAct::DeclareOwnerLost { shard: 1, .. }));

        let key = ReceiptKey { issued_at_millis: 1_000, principal: "operator".into(), key: "owner-lost-2".into() };
        assert_eq!(desk.admit(&caller, &key, 1_001, owner(0, complete_evidence())).await.unwrap_err().code, crate::errors::SHARD_TOPOLOGY);
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "operator".into(), key: "owner-lost-3".into() };
        let unconfirmed = LossEvidence { confirmed: false, ..complete_evidence() };
        assert_eq!(desk.admit(&caller, &key, 1_002, owner(1, unconfirmed)).await.unwrap_err().code, crate::errors::LOSS_UNCONFIRMED);
        assert_eq!(dispatcher.0.lock().len(), 1, "a refused request reaches no node");
    }

    #[test]
    fn a_declared_loss_fingerprint_binds_its_operator_evidence() {
        let base = declared_loss(complete_evidence());
        let other = declared_loss(LossEvidence { statement: "another statement".into(), ..complete_evidence() });
        assert_ne!(base.fingerprint().unwrap(), other.fingerprint().unwrap());
        assert_eq!(base.fingerprint().unwrap(), base.clone().fingerprint().unwrap());
    }

    #[tokio::test]
    async fn a_declared_loss_without_complete_evidence_is_refused_before_any_dispatch() {
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let policy = HistoryPolicy::new(Duration::from_secs(3600), Duration::from_secs(86_400)).unwrap();
        let dispatcher = Arc::new(CountingDispatcher(AtomicUsize::new(0)));
        let desk = LifecycleDesk::new(Cell::new("c1"), records, policy, 30_000, Arc::new(AllowAll), dispatcher.clone(), rtdb_history::erasure_time::LEGAL_ERASURE_BOUND);
        let caller = CallerScope::Pool { principal: "alice".into(), pool: Pool::new("p1") };
        let key = ReceiptKey { issued_at_millis: 1_000, principal: "alice".into(), key: "lost-1".into() };

        let unconfirmed = declared_loss(LossEvidence { confirmed: false, ..complete_evidence() });
        let refused = desk.admit(&caller, &key, 1_000, unconfirmed).await.unwrap_err();
        assert_eq!(refused.code.name, "rtdb.multi/loss-unconfirmed");
        assert_eq!(dispatcher.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn pure_receipt_step_functions_enforce_watermark_conflict_replay_and_race_winner() {
        let winner = LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 5 };
        let loser = LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 6 };
        let pending = ExistingReceipt { fingerprint_matches: true, outcome: None };
        let finished = ExistingReceipt { fingerprint_matches: true, outcome: Some(winner.clone()) };
        let other = ExistingReceipt { fingerprint_matches: false, outcome: None };

        assert_eq!(admit_receipt_step::<LifecycleOutcome>(100, 200, 10, 100, None), ReceiptAdmissionStep::Expired);
        assert_eq!(admit_receipt_step::<LifecycleOutcome>(250, 200, 10, 50, None), ReceiptAdmissionStep::FutureSkew);
        assert_eq!(admit_receipt_step(100, 200, 10, 50, Some(&other)), ReceiptAdmissionStep::Conflict);
        assert_eq!(admit_receipt_step(100, 200, 10, 50, Some(&finished)), ReceiptAdmissionStep::Replay(winner.clone()));
        assert_eq!(admit_receipt_step(100, 200, 10, 50, Some(&pending)), ReceiptAdmissionStep::Dispatch);

        assert_eq!(finish_receipt_step(winner.clone(), true, Some(&finished)), FinishReceiptStep::Recorded(winner.clone()));
        assert_eq!(finish_receipt_step(loser, false, Some(&finished)), FinishReceiptStep::ReplayWinner(winner));
        assert_eq!(finish_receipt_step(LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 7 }, false, Some(&other)), FinishReceiptStep::Conflict);
        assert_eq!(finish_receipt_step(LifecycleOutcome::Dropped { database: Db(Uuid::from_u128(1)), end_position: 7 }, false, Some(&pending)), FinishReceiptStep::Unavailable);
    }
}
