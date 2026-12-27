//! Passive request admission (`LifecycleDesk`) for the control process
//! (Pass C §1.3, §2, §3.2, §3.5, T6, T7, T37, I05-04, I05-09, I09-48).
//!
//! The boundary that takes a call decides whether its caller may make it: the operator's permit at the control process, the
//! grant and the audience at a pool's host. The desk judges the pool scope and the receipt of the caller, and nothing else.
//!
//! [`LifecycleDesk`] owns:
//! - typed caller scope ([`CallerScope`], no synthetic control pool or control armed-by string),
//! - [`DatabaseName`] validation,
//! - [`HistoryPolicy`] checks,
//! - durable idempotent typed receipts ([`LifecycleOutcome`]) keyed by [`ReceiptKey`] with skew
//!   bound and per-pool `expired_through` watermark,
//! - dispatching typed [`LifecycleAct`] to the holding node via [`ActDispatcher`], and answering
//!   typed [`LifecycleRead`]s there with no receipt.
//!
//! It NEVER reads or seals a database head.

use rtdb_cell_records::extension::ExtensionPayload;
use rtdb_history::lineage::LineagePolicy;
use rtdb_cell_membership::dispatch::DispatchBudget;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_database::attached::TenantAccess;
use rtdb_identity::issuer_records::accounts::{AccountRecords, CellAccountSource};
use rtdb_domain::cell_account::{AccountEdit, AccountId, CellAccount, CellAccountPage, CellAccountState};
use rtdb_store::register::CasOutcome;
use rtdb_value::coord::{Lsn, TerminalCut, Version};
use rtdb_store::register::{Cell, Db, Millis, Pool, UpdateOutcome};
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};

use rtdb_cell_records::name::DatabaseName;

use super::caller_step::{CallerStep, Stand, caller_step};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod desk_step;
mod genesis;

use desk_step::{self as step, Order, Plan};
pub use genesis::{GenesisCreator, GenesisDatabase};
use rtdb_cell_records::standing::{KeptSeal, ReceiptKey};
use rtdb_cell_records::records::{
    ControlRecords, DropRecord, ForkDiscard, ForkDiscardTarget, ForkDisposition, ForkPublication, ForkSource,
    HistoryPolicy, LifecycleOutcome, MoveAuthority, ReceiptRecord, Relocation, RestoreStatement, RouteGeneration,
    TerminalSealEvidenceRecord,
};
use rtdb_value::census::CensusRegister;
use rtdb_history::fork_scope::ForkScopeFilter;
use crate::decide::LossEvidence;
use super::drop_park_step::{OrderedScope, ordered_scope};
use rtdb_cell_records::standing::{ResumeTarget, SuspensionId, SuspensionParty};
pub use super::receipt_step::{
    AttachClaim, AttachReceipt, ExistingReceipt, FinishReceiptStep, ForkReceipt, OutsiderStep, ReceiptAdmissionStep, ReceiptRoute,
    UnseenOrder, admit_receipt_step, finish_receipt_step, freed_receipt, keeps_every_receipt, no_fork_step, nothing_recorded, outsider_step, unseen_order_step,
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

    /// Whether this caller may give an order that acts in `pool`, under `receipt` if the order has a retry key.
    fn in_pool(&self, pool: &Pool, receipt: Option<&ReceiptKey>) -> CallerStep {
        self.stands(receipt, Stand::Pool { in_pool: step::in_own_pool(self.pool().map(|own| own == pool)) })
    }

    /// The one pool that this caller may act in. An operator is held to none.
    fn pool(&self) -> Option<&Pool> {
        match self {
            Self::Pool { pool, .. } => Some(pool),
            Self::Control { .. } => None,
        }
    }

    fn as_control(&self, receipt: Option<&ReceiptKey>) -> CallerStep { self.stands(receipt, Stand::Control) }

    fn stands(&self, receipt: Option<&ReceiptKey>, stand: Stand) -> CallerStep {
        let own_receipt = step::own_receipt(receipt.map(|receipt| receipt.principal == self.principal()));
        caller_step(matches!(self, Self::Control { .. }), own_receipt, stand)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PoolRetirement {
    RetireIfEmpty,
    BeginDrain,
}

/// Whether a drop may end a quarantined database: an ordinary drop is refused while the writer's
/// equivocation stands unresolved, and only an operator's explicit drop of the quarantined database ends it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub enum DropScope {
    Ordinary,
    Quarantined { version: u64, evidence_digest: [u8; 32] },
}

impl DropScope {
    pub(crate) fn observed(version: u64, standing: &rtdb_cell_records::standing::Standing) -> Self {
        match standing {
            rtdb_cell_records::standing::Standing::Live { quarantine: Some(mark), .. } =>
                Self::Quarantined { version, evidence_digest: mark.evidence_digest },
            _ => Self::Ordinary,
        }
    }

    /// The scope of an operator's drop of `db` over the head in `view`. `holds_read_after` is the digest of the quarantine after
    /// which the operator says that the holds were read. Nothing can suspend a quarantined database, so the digest stands in
    /// for the fence that another order carries: whoever names it wrote the order after the quarantine. That the holds were
    /// read after it too is the operator's word.
    ///
    /// Over a head that ended, the order is taken for a repetition whose first answer was lost. It ends nothing more, and
    /// the act answers what the first one recorded.
    pub(crate) fn ordered(db: Db, view: &HeadView, holds_read_after: Option<[u8; 32]>) -> Result<Self> {
        let read = Self::observed(view.version, &view.standing);
        let (quarantined, names_it) = match read {
            Self::Quarantined { evidence_digest, .. } => (true, holds_read_after == Some(evidence_digest)),
            Self::Ordinary => (false, false),
        };
        match ordered_scope(view.standing.is_ended(), quarantined, holds_read_after.is_some(), names_it) {
            OrderedScope::Repetition => Ok(Self::Ordinary),
            OrderedScope::AsRead => Ok(read),
            OrderedScope::Unnamed => Err(Anomaly::from_code(rtdb_cell_records::errors::DROP_QUARANTINE, format!(
                "The drop of {db} does not name the quarantine that stands. This database is quarantined: send `read_quarantine`, \
                    then read its legal holds, and then name its `digest` as `holds_read_after_quarantine`",
            ))),
            OrderedScope::NoneStands => Err(Self::no_quarantine(db)),
        }
    }

    /// The refusal of an order that names a quarantine where none stands.
    pub(crate) fn no_quarantine(db: Db) -> Anomaly {
        Anomaly::from_code(rtdb_cell_records::errors::DROP_QUARANTINE, format!(
            "The drop of {db} names a quarantine, and none stands. Suspend the database, then read its legal holds, and then order \
                the drop with the suspended epoch and its fence, without `holds_read_after_quarantine`",
        ))
    }
}

/// Typed request admitted by [`LifecycleDesk`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LifecycleRequest {
    Create {
        founder: FounderProvision,
        custody_edep: Option<u64>,
        name: DatabaseName,
        pool: Pool,
        history_window: Option<Duration>,
        planned: Db,
        /// The lineage policy the database is born with, fixed for its life.
        custody: rtdb_history::disposal::Custody,
        lineage_policy: LineagePolicy,
        /// Signed in the birth and kept for the database's life. RTDB never interprets it.
        statement: rtdb_history::lineage::BirthStatement,
        census: CensusRegister,
        audience: rtdb_domain::tenant::TenantSelectors,
        /// Explicit Erase and Export extensions, each naming a stable assigned key of `audience`.
        ceilings: rtdb_domain::tenant::ExplicitCeilings,
    },
    Fork {
        custody_edep: Option<u64>,
        parent: DatabaseName,
        parent_db: Db,
        /// The last version of the parent that the child takes over.
        cut_position: Version,
        filter: Option<ForkScopeFilter>,
        child: DatabaseName,
        pool: Pool,
        history_window: Option<Duration>,
        planned: Db,
    },
    /// First phase of a two-phase fork (`PrepareFork` / `PrepareFilteredFork`): verifies parent cut evidence
    /// and cut time, arms reservation expiry, and prepares the unborn child without binding a pool name yet.
    PrepareFork {
        /// The discard reservation derived from the fork's original wire key, independent of the issuing principal.
        reservation: [u8; 32],
        custody_edep: Option<u64>,
        parent: Option<DatabaseName>,
        parent_db: Db,
        child: Db,
        pool: Pool,
        cut: TerminalCut,
        evidence: Vec<u8>,
        filter: Option<ForkScopeFilter>,
        feed_key: Vec<u8>,
        history_window: Option<Duration>,
        /// What the child's birth states. `None` repeats the parent's.
        statement: Option<rtdb_history::lineage::BirthStatement>,
        /// The digest of the audience and explicit ceilings Attach will bind. `None` is for the parent's.
        audience: Option<rtdb_history::lineage::AdmittedDigest>,
        purpose: rtdb_history::lineage::ForkPurpose,
    },
    /// Second phase of a two-phase fork: binds `name` to a prepared `child` once its `reservation_receipt`
    /// admits attaching it, claiming `ForkDisposition::Claimed -> Attaching -> Attached`.
    Attach {
        child: Db,
        source: ForkSource,
        /// The effective child key, including the default to its database id.
        feed_key: Vec<u8>,
        name: Option<DatabaseName>,
        pool: Pool,
        placement: Pool,
        reservation_receipt: ReceiptKey,
        audience: rtdb_domain::tenant::TenantSelectors,
        /// The extensions this Attach declares: a fresh audience carries only these; inherited history keeps its
        /// source's, which a declaration never widens.
        ceilings: rtdb_domain::tenant::ExplicitCeilings,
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
        /// The operator's evidence of lost keepers. Only a database that a stamp hides needs it, and only an operator gives it.
        lost: Option<LossEvidence>,
    },
    Restore {
        custody_edep: Option<u64>,
        name: Option<DatabaseName>,
        pool: Pool,
        db: Db,
        target: TerminalCut,
        /// What was decided about the legal holds, and the suspension it was decided under.
        statement: RestoreStatement,
        /// Who sends the order. The receipt key names the same caller, so a repeat needs no comparison of its own.
        sender: SuspensionParty,
        keep_as: Option<DatabaseName>,
        history_window: Option<Duration>,
    },
    Suspend {
        pool: Pool,
        db: Db,
        identity: SuspensionId,
    },
    Resume {
        pool: Pool,
        db: Db,
        suspension: ResumeTarget,
        expected_cut: TerminalCut,
        retry_key: Vec<u8>,
    },
    MovePool {
        name: Option<DatabaseName>,
        from_pool: Pool,
        to_pool: Pool,
        db: Db,
        route_generation: rtdb_cell_records::records::RouteGeneration,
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
        pool: Pool,
        db: Db,
        evidence: TerminalSealEvidenceRecord,
    },
    EditCensusRegister {
        name: DatabaseName,
        pool: Pool,
        db: Db,
        declaration: CensusRegister,
    },
    /// A retired order refused before receipt lookup.
    Extension { name: DatabaseName, pool: Pool, db: Db, order: ExtensionPayload },
}

impl LifecycleRequest {
    /// The name that the fingerprint covers: the one the request binds or addresses, if it states one.
    fn stated_name(&self) -> Option<&DatabaseName> {
        match self {
            Self::Create { name, .. }
            | Self::Drop { name, .. }
            | Self::EditHistoryWindow { name, .. }
            | Self::ClearQuarantine { name, .. }
            | Self::EditCensusRegister { name, .. }
            | Self::Extension { name, .. } => Some(name),
            Self::Suspend { .. } | Self::Resume { .. } | Self::SealTerminal { .. } => None,
            Self::PrepareFork { parent, .. } => parent.as_ref(),
            Self::Fork { child, .. } | Self::DiscardFork { child, .. } => Some(child),
            Self::Attach { name, .. } | Self::Restore { name, .. } | Self::MovePool { name, .. } => name.as_ref(),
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
            | Self::EditCensusRegister { pool, .. }
            | Self::Extension { pool, .. } => pool,
            Self::MovePool { from_pool, .. } => from_pool,
        }
    }

    fn order(&self) -> Order {
        match self {
            Self::Create { .. } => Order::Create,
            Self::Fork { .. } => Order::Fork,
            Self::PrepareFork { .. } => Order::PrepareFork,
            Self::Attach { .. } => Order::Attach,
            Self::Restore { .. } => Order::Restore,
            Self::DiscardFork { .. } | Self::Drop { .. } | Self::Suspend { .. } | Self::Resume { .. } | Self::MovePool { .. }
            | Self::EditHistoryWindow { .. } | Self::ClearQuarantine { .. } | Self::SealTerminal { .. }
            | Self::EditCensusRegister { .. } | Self::Extension { .. } => Order::Other,
        }
    }

    /// The database that the order starts from: the parent of a fork, and otherwise the one that it makes or acts on.
    fn subject(&self) -> Db {
        match self {
            Self::Create { planned, .. } => *planned,
            Self::Attach { child, .. } => *child,
            Self::Fork { parent_db, .. } | Self::PrepareFork { parent_db, .. } => *parent_db,
            Self::DiscardFork { target, .. } => target.parent,
            Self::Drop { db, .. } | Self::Restore { db, .. } | Self::Suspend { db, .. } | Self::Resume { db, .. }
            | Self::MovePool { db, .. } | Self::EditHistoryWindow { db, .. } | Self::ClearQuarantine { db, .. }
            | Self::SealTerminal { db, .. } | Self::EditCensusRegister { db, .. } | Self::Extension { db, .. } => *db,
        }
    }

    /// The id that the order names for the database it makes.
    fn named_child(&self) -> Option<Db> {
        match self {
            Self::Create { planned, .. } | Self::Fork { planned, .. } => Some(*planned),
            Self::PrepareFork { child, .. } | Self::Attach { child, .. } => Some(*child),
            _ => None,
        }
    }

    /// Where a receipt of this order can lie.
    fn receipt_home(&self) -> ReceiptHome {
        if step::receipt_at_birth(self.order()) { ReceiptHome::Birth(self.subject()) } else { ReceiptHome::Routed(self.subject()) }
    }

    /// The database whose state the request would re-create from an earlier cut: a fork's parent or a restore's subject.
    fn base_rebuilds(&self) -> Option<Db> { step::rebuilds_base(self.order()).then(|| self.subject()) }

    fn plan_receipt(&self, entropy: &dyn bijection_effects::Entropy) -> Result<Option<Db>> {
        let keeps = matches!(self, Self::Restore { keep_as: Some(_), .. });
        Ok(match step::plan(self.order(), keeps) {
            Plan::Named => self.named_child(),
            Plan::Fresh => Some(Db(crate::fresh_uuid(entropy)?)),
            Plan::Nothing => None,
        })
    }

    /// Deterministic SHA-256 fingerprint of the typed request for receipt idempotence.
    fn fingerprint(&self) -> Result<[u8; 32]> {
        fn json<T: serde::Serialize>(h: &mut Sha256, value: &T) -> Result<()> {
            let bytes = serde_json::to_vec(value)
                .map_err(|error| Anomaly::from_code(rtdb_cell_records::errors::REQUEST_FINGERPRINT, error.to_string()))?;
            h.update((bytes.len() as u64).to_be_bytes());
            h.update(bytes);
            Ok(())
        }
        fn window(h: &mut Sha256, window: Option<Duration>) {
            h.update(step::window_seconds(window.map(|window| window.as_secs())).to_be_bytes());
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
            // 12 was retired with the operator's retry key for a declared loss, whose statement has its own digest.
            Self::EditCensusRegister { .. } => 13,
            Self::PrepareFork { .. } => 16,
            Self::Attach { .. } => 17,
            // Retired placed orders: 18 (split), 19 (merge), 21 (owner loss).
            // 20 was retired with the operator switch to scoped erasure.
            Self::Extension { .. } => 22,
        };
        h.update([tag]);
        if let Some(name) = self.stated_name() {
            h.update(name.as_str().as_bytes());
        }
        h.update([0]);
        h.update(self.pool().as_str().as_bytes());
        h.update([0]);
        match self {
            Self::Create { founder, history_window, planned, custody, lineage_policy, statement, census, audience, ceilings, .. } => {
                h.update(planned.0.as_bytes());
                h.update(statement.bytes());
                window(&mut h, *history_window);
                h.update([step::lineage_policy_tag(matches!(lineage_policy, LineagePolicy::Immutable)), u8::from(*custody == rtdb_history::disposal::Custody::Standalone)]);
                json(&mut h, census)?;
                json(&mut h, audience)?;
                // A birth without extensions keeps its original fingerprint.
                if !ceilings.is_empty() {
                    json(&mut h, ceilings)?;
                }
                match founder {
                    FounderProvision::Declare { stale_work_bound_micros, id_chosen } => {
                        h.update([step::founder_tag(Some(*id_chosen))]);
                        json(&mut h, stale_work_bound_micros)?;
                    }
                    FounderProvision::Reserved(provision) => {
                        h.update([step::founder_tag(None)]);
                        json(&mut h, provision)?;
                    }
                }
            }
            Self::Fork { parent, parent_db, cut_position, filter, history_window, planned, .. } => {
                h.update(parent.as_str().as_bytes());
                h.update([0]);
                h.update(parent_db.0.as_bytes());
                h.update(cut_position.0.to_be_bytes());
                json(&mut h, filter)?;
                h.update(planned.0.as_bytes());
                window(&mut h, *history_window);
            }
            Self::DiscardFork { db, order, target, .. } => {
                h.update(db.0.as_bytes());
                json(&mut h, order)?;
                json(&mut h, target)?;
            }
            // The statement stays out: a retry may carry a later one, and the receipt keeps the first.
            Self::Drop { db, record, scope, lost, .. } => {
                h.update(db.0.as_bytes());
                json(&mut h, &record.origin.caller_label)?;
                json(&mut h, &record.origin.scope_epoch)?;
                json(&mut h, &record.origin.cascade_forks)?;
                json(&mut h, &record.counters.abandoned)?;
                json(&mut h, scope)?;
                json(&mut h, lost)?;
            }
            Self::ClearQuarantine { db, seal, .. } => {
                h.update(db.0.as_bytes());
                h.update((seal.len() as u64).to_be_bytes());
                h.update(seal);
            }
            Self::Restore { db, target, statement, keep_as, history_window, .. } => {
                h.update(db.0.as_bytes());
                json(&mut h, target)?;
                json(&mut h, statement)?;
                if let Some(keep_name) = keep_as {
                    h.update([1]);
                    h.update(keep_name.as_str().as_bytes());
                    h.update([0]);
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
            Self::Resume { db, suspension, expected_cut, .. } => {
                h.update(db.0.as_bytes());
                h.update(suspension.writer_epoch.to_be_bytes());
                h.update(expected_cut.position.to_be_bytes());
                match expected_cut.time_micros {
                    None => h.update([0]),
                    Some(time) => {
                        h.update([1]);
                        h.update(time.to_be_bytes());
                    }
                }
                h.update(&suspension.retry_key);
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
            Self::EditCensusRegister { db, declaration, .. } => {
                h.update(db.0.as_bytes());
                json(&mut h, declaration)?;
            }
            Self::Extension { db, order, .. } => {
                h.update(db.0.as_bytes());
                let (family, payload) = order.parts();
                for bytes in [family.as_bytes(), payload] {
                    h.update((bytes.len() as u64).to_be_bytes());
                    h.update(bytes);
                }
            }
            Self::PrepareFork { reservation, parent_db, child, cut, evidence, filter, feed_key, history_window, statement, audience, purpose, .. } => {
                h.update(reservation);
                h.update(parent_db.0.as_bytes());
                h.update(child.0.as_bytes());
                json(&mut h, cut)?;
                let seal = evidence;
                h.update((seal.len() as u64).to_be_bytes());
                h.update(seal);
                json(&mut h, filter)?;
                h.update((feed_key.len() as u64).to_be_bytes());
                h.update(feed_key);
                window(&mut h, *history_window);
                json(&mut h, statement)?;
                json(&mut h, audience)?;
                json(&mut h, purpose)?;
            }
            Self::Attach { child, source, feed_key, reservation_receipt, audience, ceilings, .. } => {
                h.update(child.0.as_bytes());
                json(&mut h, source)?;
                h.update((feed_key.len() as u64).to_be_bytes());
                h.update(feed_key);
                json(&mut h, reservation_receipt)?;
                json(&mut h, audience)?;
                if !ceilings.is_empty() {
                    json(&mut h, ceilings)?;
                }
            }
        }
        let custody_edep = match self {
            Self::Create { custody_edep, .. } | Self::Fork { custody_edep, .. } |
            Self::PrepareFork { custody_edep, .. } | Self::Restore { custody_edep, .. } => custody_edep,
            _ => &None,
        };
        if let Some(cover) = custody_edep {
            h.update(b"rtdb.lifecycle/custody-edep/v1\0");
            h.update(cover.to_be_bytes());
        }
        Ok(h.finalize().into())
    }

    /// What the database's own log and records know this restore order by. It covers the retry key, since two orders can ask
    /// for the same cut and each is a restore of its own. It leaves the pool out, so a repeat after a pool move finds its
    /// record. Refused for any other request.
    pub(super) fn restore_digest(&self, key: &ReceiptKey) -> Result<[u8; 32]> {
        let Self::Restore { db, target, statement, keep_as, history_window, custody_edep, name: _, pool: _, sender: _ } = self else {
            return Err(rtdb_cell_records::extension::unsupported());
        };
        let order = serde_json::to_vec(&(key, db, target, statement, keep_as, history_window, custody_edep))
            .map_err(|error| Anomaly::from_code(rtdb_cell_records::errors::REQUEST_FINGERPRINT, error.to_string()))?;
        Ok(Sha256::new_with_prefix(b"rtdb.restore-order/v1\0").chain_update(order).finalize().into())
    }
}

/// The ordinary Create either declares its founder bound at receipt admission or presents its exact existing reservation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FounderProvision {
    Declare {
        stale_work_bound_micros: Option<u64>,
        /// The caller chose the planned id, so a later order can come again for the same birth.
        id_chosen: bool,
    },
    Reserved(rtdb_cell_records::records::Provisioned),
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
#[serde(deny_unknown_fields)]
pub enum LifecycleAct {
    /// A cell register act executed locally by the control process's desk.
    RetirePool { pool: Pool, mode: PoolRetirement },
    Create {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        custody_edep: Option<u64>,
        name: DatabaseName,
        db: Db,
        window: Duration,
        custody: rtdb_history::disposal::Custody,
        lineage_policy: LineagePolicy,
        census: CensusRegister,
        access: TenantAccess,
        statement: rtdb_history::lineage::BirthStatement,
        claim: IdClaim,
    },
    Fork {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        custody_edep: Option<u64>,
        child: DatabaseName, db: Db, parent: Db, cut_position: u64, filter: Option<ForkScopeFilter>,
        /// `None` keeps the parent's window, which the act reads with the image.
        window: Option<Duration> },
    PrepareFork {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        custody_edep: Option<u64>,
        parent: Db,
        child: Db,
        cut: TerminalCut,
        evidence: Vec<u8>,
        filter: Option<ForkScopeFilter>,
        feed_key: Vec<u8>,
        /// `None` keeps the parent's window.
        window: Option<Duration>,
        expires_at: Millis,
        retry_digest: [u8; 32],
        reservation: [u8; 32],
        /// As the request sent them. The act reads the parent's, so that a parent whose birth record is gone is refused
        /// where the refusal can be made final.
        statement: Option<rtdb_history::lineage::BirthStatement>,
        audience: Option<rtdb_history::lineage::AdmittedDigest>,
        purpose: rtdb_history::lineage::ForkPurpose,
    },
    Attach { name: Option<DatabaseName>, db: Db },
    DiscardFork { child: Db, order: ForkDiscard, target: ForkDiscardTarget },
    Drop {
        name: DatabaseName,
        db: Db,
        record: DropRecord,
        scope: DropScope,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lost: Option<LossEvidence>,
    },
    Restore {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        custody_edep: Option<u64>,
        db: Db,
        target: TerminalCut,
        statement: RestoreStatement,
        sender: SuspensionParty,
        keep_as: Option<(DatabaseName, Db)>,
        /// The kept fork's. `None` keeps the window of the restored database.
        window: Option<Duration>,
        retry_digest: [u8; 32],
    },
    Suspend { db: Db, identity: SuspensionId },
    Resume { db: Db, suspension: ResumeTarget, expected_cut: TerminalCut, order: rtdb_cell_records::standing::ResumeOrder },
    /// The source pool's half of a pool move: `End{Moved{to_pool}}`.
    MovePool { db: Db, to_pool: Pool, authority: MoveAuthority },
    /// The destination pool's half of a pool move: adopt what `from_pool` ended and bind `name` there.
    Adopt { name: Option<DatabaseName>, db: Db, from_pool: Pool, authority: MoveAuthority },
    /// The source pool's last step of a pool move, once the route names `to_pool`: its name says `Moved{to_pool}`.
    MarkMoved { name: Option<DatabaseName>, db: Db, to_pool: Pool, authority: MoveAuthority },
    /// Refuses an admitted move at its source, so that no desk can make it any more.
    RefuseMove { db: Db, to_pool: Pool, authority: MoveAuthority },
    EditHistoryWindow { name: DatabaseName, db: Db, window: Duration },
    /// Accepts the history bounded by the held batch's `seal` and clears the quarantine.
    ClearQuarantine { name: DatabaseName, db: Db, seal: Vec<u8> },
    SealTerminal { db: Db, evidence: TerminalSealEvidenceRecord },
    DeclareLost {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        custody_edep: Option<u64>,
        name: DatabaseName, db: Db, successor: (DatabaseName, Db),
        /// The version of the lost head that the loss seal replaces.
        expected_version: u64,
        window: Duration, evidence: LossEvidence,
        /// Who declared the loss, and when. The End records it.
        stated: rtdb_cell_records::records::LossStated },
    EditCensusRegister { name: DatabaseName, db: Db, declaration: CensusRegister },
    Extension { name: DatabaseName, db: Db, order: ExtensionPayload },
}

impl LifecycleAct {
    /// This act as a retry of its receipt dispatches it: a create no longer claims its id.
    fn retried(self) -> Self {
        match self {
            Self::Create { name, db, window, custody, lineage_policy, census, custody_edep, access, statement, .. } => {
                Self::Create { name, db, window, custody, lineage_policy, census, custody_edep, access, statement, claim: IdClaim::Again }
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
            | Self::RefuseMove { db, .. }
            | Self::EditHistoryWindow { db, .. } | Self::ClearQuarantine { db, .. } | Self::SealTerminal { db, .. }
            | Self::DeclareLost { db, .. } | Self::EditCensusRegister { db, .. }
            | Self::Extension { db, .. } => Some(*db),
            Self::PrepareFork { child, .. } | Self::DiscardFork { child, .. } => Some(*child),
            Self::RetirePool { .. } => None,
        }
    }

    /// Whether a pool node hosting the pool's lifecycle desk may forward this act to another node
    /// of the same pool that holds the writer. Control owns Create, quarantine clearing,
    /// quarantined drops, declared loss, and pool moves. A node takes a forwarded act from any member of its pool, so each act
    /// is listed, and a new one does not compile before somebody decides it.
    pub const fn follows_pool_writer(&self) -> bool {
        match self {
            Self::RetirePool { .. } | Self::Create { .. } | Self::ClearQuarantine { .. } | Self::DeclareLost { .. }
            | Self::Drop { scope: DropScope::Quarantined { .. }, .. } | Self::MovePool { .. }
            | Self::Adopt { .. } | Self::MarkMoved { .. } | Self::RefuseMove { .. } => false,
            Self::Fork { .. } | Self::PrepareFork { .. } | Self::Attach { .. } | Self::DiscardFork { .. }
            | Self::Drop { scope: DropScope::Ordinary, .. } | Self::Restore { .. } | Self::Suspend { .. } | Self::Resume { .. }
            | Self::EditHistoryWindow { .. } | Self::SealTerminal { .. } | Self::EditCensusRegister { .. }
            | Self::Extension { .. } => true,
        }
    }
}

/// A lifecycle read the holding node answers from the committed head or its writer (Pass C §3.2:
/// the desk keeps receipts only for acts, and a read is answered fresh). A read never carries out an order of its caller.
/// `Suspension`, `Forks` and `ReplayRestore` may end a restore that was left pending.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub enum LifecycleRead {
    /// The committed head's version, position and writer epoch, and the `Standing` it carries: a
    /// suspension's state, and the scope a client serves under.
    Head { db: Db },
    /// The same for the head that an act on the database starts from, answered as a [`LifecycleReadAnswer::Head`]. A
    /// pending restore hides the head, and this answers the parked head under it. The act ends that restore.
    Basis { db: Db },
    /// The readable floor and restorable range.
    RestorePoints { db: Db },
    /// The signed birth a fork child's head carries, once it has one, or how the child ended.
    ForkBirth {
        child: Db,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        log_cut: Option<(Db, TerminalCut, Vec<u8>)>,
    },
    /// The keepers' witnessed time, which a fork's evidence expires by.
    ForkTime { minimum: rtdb_cell_records::timing::ValidatedClockBounds },
    /// The exact cut `db` restores to as of `as_of_micros`, and the writer epoch of the head it read.
    RestoreTime { db: Db, as_of_micros: i64 },
    /// The version that a fork of `db` at its head is cut at: that of a reader at the latest head, so it holds every commit that
    /// was acknowledged before the question. It wakes nothing.
    ForkPoint { db: Db },
    /// Replays whatever terminal decision stands for `db` without mutating state or writing a receipt.
    ReplayTerminal { db: Db },
    /// What became of the restore order `retry_digest`. A restore whose record is committed is finished first. This starts
    /// none.
    ReplayRestore { db: Db, retry_digest: [u8; 32] },
    /// The committed head of `db` with the seal of its suspension fence, once a restore that hides it is settled.
    Suspension { db: Db },
    /// The erases of dropped relatives that `db` never got.
    LostErases { db: Db },
    /// The databases born of `db` with an id above `after`, once a restore that hides its head is settled. A suspended or an
    /// ended database answers too, and nothing is woken.
    Forks { db: Db, after: Option<Db> },
}

/// What [`LifecycleRead::ReplayTerminal`] answers for a database.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub enum TerminalReplay {
    /// The database is still live (no terminal decision stands).
    NoDecision,
    /// A single-successor terminal seal stands with its verified evidence record.
    Sealed { decision: rtdb_cell_records::standing::TerminalDecision, evidence: TerminalSealEvidenceRecord },
    /// A multi-child split terminal seal stands with its verified evidence record.
    Split { decision: rtdb_cell_records::standing::TerminalDecision, evidence: TerminalSealEvidenceRecord },
    /// The database ended otherwise (dropped, moved, or declared lost).
    Ended(rtdb_cell_records::standing::TerminalDecision),
    /// No head exists for the database.
    Gone,
}

impl LifecycleRead {
    pub fn fork_time() -> Self {
        Self::ForkTime { minimum: rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT }
    }

    /// The database the read is of; `None` for a pool-wide read.
    pub fn db(&self) -> Option<&Db> {
        match self {
            Self::Head { db } | Self::Basis { db } | Self::RestorePoints { db } | Self::RestoreTime { db, .. } | Self::ForkPoint { db }
            | Self::ReplayTerminal { db } | Self::ReplayRestore { db, .. } | Self::Suspension { db } | Self::LostErases { db }
            | Self::Forks { db, .. } => Some(db),
            Self::ForkBirth { child, .. } => Some(child),
            Self::ForkTime { .. } => None,
        }
    }
}

/// The records that disposed relatives left on a living database. An operator repeats what they name, on that database.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LostErases {
    /// Relatives that committed an erase and could never publish it.
    pub owed: Vec<rtdb_lineage::lineage::owed_erase::OwedErase>,
    /// Relatives destroyed with a part of their log proven lost. An erase may have stood there.
    pub unread: Vec<rtdb_lineage::lineage::unread::DisposedUnread>,
}

/// What a [`LifecycleRead::Forks`] answers.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForksView {
    /// The parent as it stood before its register was read.
    pub head: SealedView,
    pub growth: crate::lifecycle::fork_list_step::ForkGrowth,
    /// By id.
    pub forks: Vec<ForkEntry>,
    /// The last id of this page, when others follow.
    pub next: Option<Db>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ForkEntry {
    pub child: Db,
    /// How it was born, or `None` while only an attempt stands.
    pub birth: Option<rtdb_lineage::lineage::Parent>,
    pub state: ForkState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub enum ForkState {
    /// It has no head yet. It may get one, or its attempt ends without it.
    BirthUnderWay,
    Living,
    /// A Drop, a terminal seal or a split ended it. Its disposal takes it off the list.
    Ended,
    /// It was declared lost, and `successor` continues it, or will once it is born.
    Lost { successor: Db },
    /// The pool that was asked cannot tell.
    Unread,
}

/// The committed head of a database as a [`LifecycleRead::Head`] answers it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeadView {
    pub version: u64,
    /// Where the register stands in the log. Of a database that is awake this is the end before its current segment, and never the
    /// version of its last commit.
    pub position: Lsn,
    pub time_micros: Option<i64>,
    pub writer_epoch: u64,
    pub standing: rtdb_cell_records::standing::Standing,
}

/// A committed head with the seal of the suspension fence that its standing names. The node that answers a client holds no log
/// of the pool, so the seal travels in the answer of the pool's node.
///
/// `fence_seal` is `None` only where the standing names none. One that crosses a wire is checked again where it arrives.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "SealedParts", into = "SealedParts")]
pub struct SealedView {
    view: HeadView,
    fence_seal: Option<KeptSeal>,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SealedParts {
    view: HeadView,
    #[serde(deserialize_with = "serde::Deserialize::deserialize")]
    fence_seal: Option<KeptSeal>,
}

impl SealedView {
    /// Refuses a seal that is not exactly the one that the standing in `view` names, and a named one that is not given.
    pub fn of(view: HeadView, fence_seal: Option<KeptSeal>) -> Result<Self> {
        let refused = |detail: &str| Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, detail.to_owned());
        match (view.standing.fence_sealed(), &fence_seal) {
            (None, None) => {}
            (Some(_), None) => return Err(refused("The standing names the seal of its suspension fence, and none was given")),
            (None, Some(_)) => return Err(refused("A seal of a suspension fence was given, and the standing names none")),
            (Some(named), Some(seal)) => {
                if seal.digest()? != named {
                    return Err(refused("The seal is not the one that the standing names for its suspension fence"));
                }
            }
        }
        Ok(Self { view, fence_seal })
    }

    pub fn view(&self) -> &HeadView { &self.view }

    pub fn fence_seal(&self) -> Option<&KeptSeal> { self.fence_seal.as_ref() }
}

impl TryFrom<SealedParts> for SealedView {
    type Error = Anomaly;

    fn try_from(SealedParts { view, fence_seal }: SealedParts) -> Result<Self> { Self::of(view, fence_seal) }
}

impl From<SealedView> for SealedParts {
    fn from(SealedView { view, fence_seal }: SealedView) -> Self { Self { view, fence_seal } }
}

/// A read-only answer about one complete preparation order. Only the two
/// final cases exclude an earlier publication by Attach.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ForkResolution {
    Replay(LifecycleReadAnswer),
    NeverAdmitted,
    NeverAttached,
}

/// What a [`LifecycleRead`] answers, variant for variant.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub enum LifecycleReadAnswer {
    /// `None` before the database's birth.
    Head(Option<HeadView>),
    /// `None` before the database's birth.
    Suspension(Option<SealedView>),
    RestorePoints(rtdb_cell_records::restore_points::RestorePoints),
    /// The signed birth of the child. For a read that names the parent, `None` says that nothing tells of such a fork. For
    /// any other it says only that no head of this pool carries the birth.
    ForkBirth(Option<Vec<u8>>),
    /// Something tells of the fork, and this pool has no signed birth of it: it is under way, or another pool holds it.
    ForkUnsettled,
    /// The child was born and ended. `birth` is its signed birth while that can still be read, and `unread` says that the
    /// attempt to read it failed, so its absence proves nothing.
    ForkEnded { end: rtdb_cell_records::records::DatabaseEnd, birth: Option<Vec<u8>>, unread: bool },
    ForkTime {
        lo_micros: i64,
        hi_micros: i64,
        policy_floor: rtdb_cell_records::timing::ValidatedClockBounds,
        effective_bounds: rtdb_cell_records::timing::ValidatedClockBounds,
    },
    RestoreTime { writer_epoch: u64, cut: rtdb_value::coord::TerminalCut },
    /// `None` before the database's birth.
    ForkPoint(Option<Version>),
    Terminal(TerminalReplay),
    /// `None` when no head shows a restore by that order.
    Restore(Option<Box<LifecycleOutcome>>),
    LostErases(LostErases),
    /// `None` before the database's birth.
    Forks(Option<ForksView>),
}

impl LifecycleReadAnswer {
    /// Extracts a validated [`rtdb_cell_records::timing::ForkTimeWitness`] from a `ForkTime` answer.
    pub fn fork_time_witness(&self) -> Result<rtdb_cell_records::timing::ForkTimeWitness> {
        match *self {
            Self::ForkTime { lo_micros, hi_micros, policy_floor, effective_bounds } => {
                rtdb_cell_records::timing::ForkTimeWitness::from_validated(
                    lo_micros,
                    hi_micros,
                    policy_floor,
                    effective_bounds,
                )
            }
            _ => Err(Anomaly::from_code(
                rtdb_cell_records::errors::ACT_ANSWER,
                "The pool did not answer with a ForkTime witness",
            )),
        }
    }
}

/// A read admitted by [`LifecycleDesk::read`]: `read` on a node of `pool`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LifecycleReadRequest {
    pub pool: Pool,
    pub read: LifecycleRead,
}

/// Passive dispatch port to the pool node hosting `LifecycleActs`.
#[async_trait]
pub trait ActDispatcher: Send + Sync {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, budget: &DispatchBudget) -> Result<LifecycleOutcome>;
    /// Answers `read` on the node holding `pool`.
    async fn read(&self, pool: &Pool, read: LifecycleRead, budget: &DispatchBudget) -> Result<LifecycleReadAnswer>;
    /// Arms the timer in `pool` that ends the birth of `db` if no attempt finishes it, and refuses an id that a database was
    /// born under or that ended unborn. Before the birth is reserved, so that no reservation is left without an end. Only the
    /// control process reserves births.
    async fn arm_birth(&self, pool: &Pool, db: Db, budget: &DispatchBudget) -> Result<()>;
    /// Whether the id `db` was fenced in `pool` before a database was born under it. Only the control process asks.
    async fn ended_unborn(&self, pool: &Pool, db: Db) -> Result<bool>;
}

/// Passive lifecycle admission desk hosted by the control process (Pass C §3.2).
/// Never reads or seals a head.
pub struct LifecycleDesk {
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    entropy: Arc<dyn bijection_effects::Entropy>,
    cell: Cell,
    records: ControlRecords,
    policy: HistoryPolicy,
    max_future_skew_millis: i64,
    dispatcher: Arc<dyn ActDispatcher>,
    /// `domainStorage.legalErasureBound` as configured where this desk admits drops; the one bound every drop it
    /// admits is stamped with ([`DropRecord::stamp`]).
    legal_erasure_bound: Duration,
}

impl LifecycleDesk {
    /// A pending restore does not keep a database from its move, which ends the restore first.
    pub(crate) async fn may_balance(&self, pool: &Pool, db: Db) -> Result<bool> {
        let budget = &DispatchBudget::standard(&self.monotonic);
        match self.dispatcher.read(pool, LifecycleRead::Basis { db }, budget).await? {
            LifecycleReadAnswer::Head(head) => Ok(step::may_move(head.map(|head| (head.standing.is_ended(), head.standing.is_quarantined())))),
            _ => Err(Anomaly::from_code(rtdb_cell_records::errors::READ_ANSWER, "A pool balance probe did not answer with a head")),
        }
    }

    pub fn new(
        effects: &rtdb_effects::Effects,
        cell: Cell,
        records: ControlRecords,
        policy: HistoryPolicy,
        max_future_skew_millis: i64,
        dispatcher: Arc<dyn ActDispatcher>,
        legal_erasure_bound: Duration,
    ) -> Self {
        Self {
            monotonic: effects.monotonic().clone(), entropy: effects.entropy().clone(),
            cell, records, policy, max_future_skew_millis, dispatcher, legal_erasure_bound,
        }
    }

    /// The record of a drop this desk admits now, its deadline `fork_time_lo_micros` plus the configured legal erasure
    /// bound (K11: stamped per drop, never recomputed).
    pub fn drop_record(
        &self, fork_time_lo_micros: i64, origin: rtdb_cell_records::records::DropOrigin, basis: rtdb_cell_records::records::DropBasis,
        counters: rtdb_cell_records::records::DropCounters,
    ) -> Result<rtdb_cell_records::records::DropRecord> {
        let stamped = rtdb_cell_records::records::DropRecord::stamp(fork_time_lo_micros, self.legal_erasure_bound, origin, basis)?;
        Ok(rtdb_cell_records::records::DropRecord { counters, ..stamped })
    }

    pub(crate) fn entropy(&self) -> &dyn bijection_effects::Entropy { self.entropy.as_ref() }
    pub(super) fn monotonic(&self) -> &Arc<dyn bijection_effects::Monotonic> { &self.monotonic }
    pub(super) fn dispatcher(&self) -> &dyn ActDispatcher { self.dispatcher.as_ref() }

    pub fn cell(&self) -> &Cell { &self.cell }
    pub fn records(&self) -> &ControlRecords { &self.records }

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
        rtdb_cell_records::grant_roots::GrantRoots::new(self.records.store().space().clone(), self.cell.clone())
            .rotate(rotation).await
    }
}

mod admission;
mod attach_run;
mod loss;
pub(crate) mod move_order;
mod operations;
mod reads;
mod refused;
pub use admission::OwnOrder;
pub(super) use admission::another_reservation;
pub use reads::DeskReads;
pub(crate) use operations::AttachEnd;
pub use refused::OrderRefused;
use refused::ReceiptHome;
pub(crate) use loss::LossDeclaration;

#[cfg(test)]
mod tests;
