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
use rtdb_identity::accounts::{AccountRecords, CellAccountSource};
use rtdb_value::cell_account::{AccountEdit, AccountId, CellAccount, CellAccountPage, CellAccountState};
use rtdb_store::register::CasOutcome;
use rtdb_value::coord::TerminalCut;
use rtdb_store::register::{Cell, Db, Millis, Pool, UpdateOutcome};
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};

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
        edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
        name: DatabaseName,
        pool: Pool,
        history_window: Option<Duration>,
        planned: Db,
        /// The class the database is born with, fixed for its life.
        class: DatabaseClass,
        census: CensusRegister,
    },
    Fork {
        edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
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
        edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
        parent: DatabaseName,
        parent_db: Db,
        child: Db,
        pool: Pool,
        cut: TerminalCut,
        evidence: super::acts::ForkParentEvidence,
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
        edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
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
        edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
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
            Self::Create { history_window, planned, class, census, .. } => {
                h.update(planned.0.as_bytes());
                window(&mut h, *history_window);
                h.update([match class {
                    DatabaseClass::Data => 0,
                    DatabaseClass::Ledger => 1,
                }]);
                json(&mut h, census)?;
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
                match evidence {
                    super::acts::ForkParentEvidence::LogSeal(seal) => {
                        h.update((seal.len() as u64).to_be_bytes());
                        h.update(seal);
                    }
                    super::acts::ForkParentEvidence::Certified(cut) => {
                        h.update(u64::MAX.to_be_bytes());
                        json(&mut h, cut)?;
                    }
                }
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
        let edep_cover = match self {
            Self::Create { edep_cover, .. } | Self::Fork { edep_cover, .. } |
            Self::PrepareFork { edep_cover, .. } | Self::Restore { edep_cover, .. } |
            Self::DeclareLost { edep_cover, .. } => edep_cover,
            _ => &None,
        };
        if let Some(cover) = edep_cover {
            h.update(b"rtdb.lifecycle/edep-cover/v1\0");
            h.update(cover.commitment());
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
        #[serde(default, skip_serializing_if = "Option::is_none", with = "crate::lifecycle::cover")]
        edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
        name: DatabaseName,
        db: Db,
        window: Duration,
        class: DatabaseClass,
        census: CensusRegister,
        claim: IdClaim,
    },
    Fork {
        #[serde(default, skip_serializing_if = "Option::is_none", with = "crate::lifecycle::cover")]
        edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
        child: DatabaseName, db: Db, parent: Db, cut_position: u64, filter: Option<ForkFilter>, window: Duration },
    PrepareFork {
        #[serde(default, skip_serializing_if = "Option::is_none", with = "crate::lifecycle::cover")]
        edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
        parent: Db,
        child: Db,
        cut: TerminalCut,
        evidence: super::acts::ForkParentEvidence,
        filter: Option<ForkFilter>,
        feed_key: Vec<u8>,
        window: Duration,
        expires_at: Millis,
    },
    Attach { name: Option<DatabaseName>, db: Db },
    DiscardFork { child: Db, order: ForkDiscard, target: ForkDiscardTarget },
    Drop { name: DatabaseName, db: Db, record: DropRecord, scope: DropScope },
    Restore {
        #[serde(default, skip_serializing_if = "Option::is_none", with = "crate::lifecycle::cover")]
        edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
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
    DeclareLost {
        #[serde(default, skip_serializing_if = "Option::is_none", with = "crate::lifecycle::cover")]
        edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
        name: DatabaseName, db: Db, successor: (DatabaseName, Db), window: Duration, evidence: LossEvidence },
    EditCensusRegister { name: DatabaseName, db: Db, declaration: CensusRegister },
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
            Self::Create { name, db, window, class, census, edep_cover, .. } => {
                Self::Create { name, db, window, class, census, edep_cover, claim: IdClaim::Again }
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
            | Self::DeclareLost { db, .. } | Self::EditCensusRegister { db, .. }
            | Self::SplitShard { db, .. } | Self::MergeShard { db, .. }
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
    ForkBirth {
        child: Db,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        log_cut: Option<(Db, TerminalCut, Vec<u8>)>,
    },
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
            Self::ForkBirth { child, .. } => Some(child),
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
    pub async fn set_cell_account(
        &self, home: &AccountId, account: &AccountId, expected: u64, state: CellAccountState,
    ) -> Result<AccountEdit> {
        self.cell_account_records(home, account)?.set(account, expected, state).await
    }

    pub async fn get_cell_account(&self, home: &AccountId, account: &AccountId) -> Result<Option<CellAccount>> {
        self.cell_account_records(home, account)?.current(account).await
    }

    pub async fn list_cell_accounts(&self, home: &AccountId, after: Option<&AccountId>, limit: u32) -> Result<CellAccountPage> {
        self.account_records().list(home, after, limit).await
    }

    fn cell_account_records(&self, home: &AccountId, account: &AccountId) -> Result<AccountRecords> {
        if account == home {
            return Err(Anomaly::from_code(rtdb_value::errors::ACCOUNT_ID, "The cell's home account cannot be a member"));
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
}

mod admission;
mod operations;

#[cfg(test)]
mod tests;
