//! `rtdb control`: the cell's control process (Pass C §1.3, §3.2).
//!
//! Hosts [`LifecycleDesk`] over [`ControlDispatcher`] (implementing [`ActDispatcher`] over the
//! cell peer protocol).

mod accounts;
mod act_sends;
mod balancer;
pub(crate) mod administration;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_w34_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kek_rotation;
mod partner_node;
mod pool_kek;
mod reclamation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod repeat_ask;
mod revocation_carry;
mod store_admission;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::{StreamExt, stream};
use logkeeper_effects::{WallClock, WallTime};
use rtdb_identity::{Certified, network_caps::CellChannel};
use rtdb_identity::issuer_records::PoolDomainRecord;
use rtdb_store::register::{Cell, Db, NodeId, Pool};
use rtdb_trust::capability::PoolCeiling;
use rtdb_cell_registers::founder_declaration::FounderAuthority;
use rtdb_domain::stale_work::StaleWorkBound;
use {rtdb_value::error::{AfterApply, Anomaly, Kind, MayStand, NotFoundKind, Result, Retry, behind_what_stands}, rtdb_domain::retry_identity::BoundedIdentity};
use rtdb_domain::{names::CellName, tenant::{TenantSelector, TenantSelectors}};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use act_sends::{ActSends, Next};
use repeat_ask::{AskNext, Heard, next_ask};

use crate::admin::{Reply, Request};
use crate::decide::LossEvidence;
use rtdb_cell_registers::extension::unsupported;
use rtdb_history::lineage::LineagePolicy;
use rtdb_cell_membership::dispatch::DispatchBudget;
use crate::lifecycle::dispatch_unavailable;
use crate::lifecycle::key_holder::KeyCaller;
use crate::lifecycle::placed_caller::{CallerProof, ChainJudge, Placed, PlacedOrder, covers_only, covers_pool, uncovered};
use crate::lifecycle::placed_step::{Room, goes_on, may_bear};
use crate::lifecycle::placement::{DatabaseCreate, PlacedAttach, PlacedAttachAudience, PlacedCreate};
use crate::lifecycle::desk::{
    ActDispatcher, CallerScope, DropScope, FounderProvision, GenesisDatabase, IdClaim, LifecycleAct, LifecycleDesk,
    LifecycleRead, LifecycleReadAnswer, LifecycleReadRequest, LifecycleRequest, LossDeclaration, OrderRefused, PoolRetirement,
};
use rtdb_cell_membership::membership::{ControlQuery, ControlRank, DispatchResolution, Membership, WriterPeer};
use rtdb_cell_registers::name::DatabaseName;
use crate::peer::{self, Answer, CANDIDATES, Dialer, Handler};
use rtdb_cell_membership::pool_envelope::{PlacementCapacity, placement_pool};
use rtdb_cell_registers::pool_class::PoolClass;
use rtdb_cell_registers::standing::ReceiptKey;
use rtdb_cell_registers::records::{
    ControlRecords, DropOrigin, EndEvidence, FounderRaise, HistoryPolicy,
    JournalReply, JournalRequest, LifecycleOutcome, NamedRecord, Provisioned, QuarantineBound, QuarantineRecord, QuarantineStatus,
    ReceiptBirth, RetryId, RouteAppender, RouteAppends,
    ScopeRef, ServingScope, unknown_birth,
};
use rtdb_cell_due::{due_queue::{DueKind, DueMarker}, due_store::DueStore};
use rtdb_cell_registers::registers::Registers;
use rtdb_cell_registers::timing::{ACT_TIMEOUT, ForkTimeWitness, TargetClockPolicy, ValidatedClockBounds};
use rtdb_cell_membership::routing::{CellRouter, RouteControl};
use rtdb_cell_registers::standing::Standing;
use rtdb_value::coord::Version;

/// How far Control's clock may lie behind true time at least before the keeper time that a node states is disbelieved.
const WITNESS_CLOCK_LAG: Duration = Duration::from_secs(60);

const ROOT_NOTIFIERS: usize = 32;
const ROOT_NOTIFY_TIMEOUT: Duration = Duration::from_secs(1);
/// How long the control process caches routes and rings.
const EDGE_TTL: Duration = Duration::from_secs(5);
/// Maximum clock skew tolerated on receipt timestamps.
const MAX_FUTURE_SKEW_MILLIS: i64 = 60_000;



/// One Admin request admitted by [`rtdb_trust::operator::authorize`] for the operator its channel proved.
/// The desk caller, generated receipts and the audit all use the permit's stable actor.
struct AdminCall {
    permit: rtdb_trust::operator::Permit,
    caller: CallerScope,
}

impl AdminCall {
    fn admit(permit: rtdb_trust::operator::Permit) -> Self {
        let caller = CallerScope::Control { principal: permit.actor().principal() };
        Self { permit, caller }
    }

    fn receipt_key(&self, now: WallTime, entropy: &dyn logkeeper_effects::Entropy) -> Result<(i64, ReceiptKey)> {
        self.permit.require_live(now)?;
        let now = now.as_millis();
        Ok((now, ReceiptKey {
            issued_at_millis: now, principal: self.caller.principal().to_owned(), key: crate::fresh_uuid(entropy)?.to_string(),
        }))
    }

    fn audience(&self, additional: Option<TenantSelectors>) -> Result<TenantSelectors> {
        let actor = self.permit.actor();
        let creator = TenantSelector::CapabilityKey { cell: actor.cell().clone(), key_digest: actor.proved_key() };
        TenantSelectors::provision(creator, additional)
    }
}

/// Peer-protocol [`ActDispatcher`] sending `LifecycleAct` and `LifecycleRead` to pool nodes.
struct ControlDispatcher {
    edge: Arc<CellRouter>,
    dialer: Dialer,
    registers: DueStore,
    heads: Arc<rtdb_log::scoped_head::HeadCensus>,
}

impl ControlDispatcher {
    /// The head of `db`, which `pool` addresses.
    async fn head(&self, pool: &Pool, db: Db) -> Result<logkeeper_contract::ReadResult<rtdb_log::scoped_head::HeadObservation>> {
        let cell = Cell::new(self.dialer.identity().scope().cell.as_str());
        Ok(self.heads.read(&self.registers.control_records().placed(&cell, pool, db).await?).await)
    }
}

#[async_trait]
impl ActDispatcher for ControlDispatcher {
    async fn arm_birth(&self, pool: &Pool, db: Db, budget: &DispatchBudget) -> Result<()> {
        // Before a record stands under the id: the record of a refused birth would let its writer reach the id, and learn that
        // somebody used it.
        match self.head(pool, db).await? {
            Err(logkeeper_contract::Refusal::NotFound) => {}
            Err(refusal) if rtdb_log::refusal::is_retired_unborn(&refusal) => return Err(Anomaly::from_code(
                rtdb_cell_registers::errors::PLANNED_ENDED, format!("{db} ended unborn; no database is born under it"))),
            Ok(_) => return Err(Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_TAKEN, format!("{db} has a head"))),
            Err(error) => return Err(rtdb_log::log_error(error)),
        }
        // The timer fires by the time of the pool's keepers, so it is armed by that time too. It stands for a birth that no node
        // ever attempts, and leaves room for the dispatch. Each attempt arms a timer of its own beside it.
        let now = self.read(pool, LifecycleRead::fork_time(), budget).await?.fork_time_witness()?.hi_micros();
        let bound = i64::try_from(crate::lifecycle::RESERVED_BIRTH_BOUND.as_micros()).unwrap_or(i64::MAX);
        let expires_at = now.saturating_add(bound);
        let marker = DueMarker::of_db(pool.clone(), expires_at.div_euclid(1_000), DueKind::Unbound, db);
        self.registers.timers().arm_named(&marker, "control", Some(&expires_at.to_string())).await
    }

    async fn ended_unborn(&self, pool: &Pool, db: Db) -> Result<bool> {
        match self.head(pool, db).await? {
            Err(refusal) if rtdb_log::refusal::is_retired_unborn(&refusal) => Ok(true),
            Ok(_) | Err(logkeeper_contract::Refusal::NotFound) => Ok(false),
            Err(error) => Err(rtdb_log::log_error(error)),
        }
    }

    async fn dispatch(&self, pool: &Pool, act: LifecycleAct, budget: &DispatchBudget) -> Result<LifecycleOutcome> {
        let db = act.db().ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::CONTROL_POOL, "This act stays on the control desk"))?;
        let key = db.to_string();
        let targets = self.targets(pool, &key, budget).await;
        if targets.is_empty() {
            return Err(dispatch_unavailable());
        }
        if let LifecycleAct::Create { name, access, statement, claim, .. } = &act {
            self.commission(pool, db, FounderBirth { name, access, statement, claim: *claim }).await?;
        }
        self.send_act(targets, act, budget).await
    }

    async fn read(&self, pool: &Pool, read: LifecycleRead, budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
        let key = read.db().map(ToString::to_string).unwrap_or_default();
        let request = peer::Request::Read(read);
        let mut failure = None;
        for target in self.targets(pool, &key, budget).await.into_iter().take(CANDIDATES) {
            if budget.expired() { return Err(dispatch_unavailable()); }
            match self.request_target(&target, &request, budget).await {
                Ok(Answer::Read(answer)) => return Ok(answer),
                other => match unanswered(other, unexpected_peer_read) {
                    (AskNext::End, error) => return Err(error),
                    (AskNext::Another, error) => failure = Some(error),
                },
            }
        }
        Err(none_answered(failure, budget))
    }
}

/// Why none of the asked nodes answered: what the last one said, unless the time ran out. Then a node may be unasked or cut
/// off, so its error says nothing of the pool.
fn none_answered(failure: Option<Anomaly>, budget: &DispatchBudget) -> Anomaly {
    if control_step::none_answered_use_failure(failure.is_some(), budget.expired()) {
        failure.unwrap_or_else(dispatch_unavailable)
    } else {
        dispatch_unavailable()
    }
}

/// Whether `refusal` speaks for the node that gave it alone. A node keeps its replication policy, and another one of the pool
/// can run the policy that wrote the log.
fn of_one_node(refusal: &Anomaly) -> bool { refusal.is(&rtdb_frame_evidence::errors::REPLICATION_DIFFERS.kind) }

fn genesis_retry_wait(error: &Anomaly) -> Option<Duration> {
    // The reason says whether another try can help. That an earlier write may stand does not.
    (error.kind.retry() != Retry::Never || of_one_node(error))
        .then(|| error.retry_after().unwrap_or(Duration::from_secs(2)).min(ACT_TIMEOUT))
}

/// Reads what a node said instead of the answer that was asked for. `unexpected` is the error of an answer to another
/// request.
fn unanswered(reply: Result<Answer>, unexpected: impl FnOnce() -> Anomaly) -> (AskNext, Anomaly) {
    let (heard, error) = match reply {
        Ok(Answer::Refused(refusal)) => (Heard::Refused { for_good: refusal.retry() == Retry::Never && !of_one_node(&refusal) }, refusal),
        Ok(_) => (Heard::Other, unexpected()),
        Err(error) => (Heard::Nothing, error),
    };
    (next_ask(heard), error)
}

fn unexpected_peer_read() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::READ_ANSWER, "A node answered a lifecycle read with something else")
}

/// The birth that a create asks for, as far as its founder authority depends on it.
struct FounderBirth<'a> {
    name: &'a DatabaseName,
    access: &'a rtdb_attachment::tenant_access::TenantAccess,
    statement: &'a rtdb_history::lineage::BirthStatement,
    claim: IdClaim,
}

impl ControlDispatcher {
    /// The bound on stale work that was declared for `birth`, by its genesis declaration or by the reservation of its pool.
    async fn declared_bound(&self, pool: &Pool, db: Db, birth: FounderBirth<'_>) -> Result<Option<u64>> {
        let FounderBirth { name, access, statement, claim } = birth;
        let cell = Cell::new(self.dialer.identity().scope().cell.as_str());
        let records = self.registers.control_records();
        let named = records.named(&cell, db).await?.map(|record| record.value);
        if control_w34_step::is_family_member(named.as_ref().map(NamedRecord::inherits_founder)) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_TAKEN, "A family member cannot be commissioned as a founder"));
        }
        let bound_micros = match claim {
            IdClaim::Genesis => {
                let declaration = GenesisDatabase::require_pending(&records, &cell, pool, name, db, access, *statement).await?;
                let matches = named.as_ref().map(|birth| GenesisDatabase::matches_birth(name, access, *statement, birth));
                if control_w34_step::conflicts_with_birth(matches) { return Err(declaration.conflict()); }
                declaration.stale_work_bound_micros
            }
            IdClaim::First | IdClaim::Again => {
                let provision = named.and_then(|birth| birth.provisioned).filter(|birth| &birth.pool == pool)
                    .ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_TAKEN,
                        "Create requires the founder's exact birth reservation in its commissioning pool"))?;
                provision.stale_work_bound_micros
            }
        };
        Ok(bound_micros)
    }

    /// Opens the founder authority of `birth`, or creates it for an id that no database was ever born under. The act of the
    /// birth is sent after it.
    async fn commission(&self, pool: &Pool, db: Db, birth: FounderBirth<'_>) -> Result<()> {
        let bound_micros = self.declared_bound(pool, db, birth).await?;
        let initial_bound = match bound_micros {
            Some(micros) => StaleWorkBound::Declared(micros),
            None => StaleWorkBound::Undeclared,
        };
        let cell = Cell::new(self.dialer.identity().scope().cell.as_str());
        let records = self.registers.control_records();
        match records.open_founder_birth(&cell, db, pool).await {
            Ok(_) => Ok(()),
            Err(error) if error.is(&Kind::NotFound(NotFoundKind::FounderUndeclared)) => self.found(pool, db, initial_bound).await,
            Err(error) => Err(error),
        }
    }

    /// Creates the founder authority of an id without a route and without a head. Where either stands, another dispatch can have
    /// created the authority since, so it is opened again.
    async fn found(&self, pool: &Pool, db: Db, initial_bound: StaleWorkBound) -> Result<()> {
        let control = self.dialer.identity();
        let cell = Cell::new(control.scope().cell.as_str());
        let records = self.registers.control_records();
        if records.read_route(&cell, db).await?.is_some() {
            records.open_founder_birth(&cell, db, pool).await?;
            return Ok(());
        }
        let reference = self.head_reference(&cell, pool, db).await?;
        match self.heads.read(&reference).await {
            Err(logkeeper_contract::Refusal::NotFound) => {
                records.create_founder_authority(&cell, db, pool, initial_bound, control).await?;
            }
            Ok(_) => {
                records.open_founder_birth(&cell, db, pool).await?;
            }
            Err(error) => return Err(rtdb_log::log_error(error)),
        }
        Ok(())
    }

    async fn send_act(&self, targets: Vec<WriterPeer>, act: LifecycleAct, budget: &DispatchBudget) -> Result<LifecycleOutcome> {
        let request = peer::Request::Act(act);
        self.dispatch_to_targets(targets, &request, budget).await
    }

    async fn wait_act_delay(sends: &ActSends, budget: &DispatchBudget) -> bool {
        // A node that names another candidate asks for no wait.
        if let Some(error) = sends.last().filter(|error| error.kind.retry() == Retry::Later)
            && let Some(delay) = error.retry_after()
            && !budget.retry_after(delay).await
        {
            return false;
        }
        true
    }

    async fn dispatch_to_targets(&self, targets: Vec<WriterPeer>, request: &peer::Request, budget: &DispatchBudget) -> Result<LifecycleOutcome> {
        let mut sends = ActSends::new();
        for target in targets.into_iter().take(CANDIDATES) {
            if budget.expired() { return Err(sends.expired()); }
            match sends.answered(self.request_target(&target, request, budget).await) {
                Next::Acted(outcome) => return Ok(outcome),
                Next::End(error) => return Err(error),
                Next::Ask => {}
            }
            if !Self::wait_act_delay(&sends, budget).await { return Err(sends.expired()); }
        }
        Err(if budget.expired() { sends.expired() } else { sends.exhausted() })
    }

    async fn request_target(&self, target: &WriterPeer, request: &peer::Request, budget: &DispatchBudget) -> Result<Answer> {
        match self.dialer.request_writer_peer(target, request, budget).await {
            Err(error) if control_step::dial_retry_changed_address(
                error.code == rtdb_net::errors::DIAL_FAILED,
                error.prior_use_unknown(),
            ) && error.code == rtdb_net::errors::DIAL_FAILED && !error.prior_use_unknown() => {
                // The exchange has not started. A running member can have republished its address
                // since the ranked view was read, so try its new authenticated address once.
                match self.edge.changed_dispatch_address(target, budget).await? {
                    Some(current) => self.dialer.request_writer_peer(&current, request, budget).await,
                    None => Err(error),
                }
            },
            settled => settled,
        }
    }

    /// Whom to ask in `pool`, best first. Empty also while the membership of the pool is unknown: both callers then answer
    /// that no node answered, which a retry follows, and neither takes it for a pool without members.
    async fn targets(&self, pool: &Pool, key: &str, budget: &DispatchBudget) -> Vec<WriterPeer> {
        match self.edge.resolve_dispatch(pool, key, budget).await {
            DispatchResolution::Live(targets) => targets,
            DispatchResolution::NoEligibleMember | DispatchResolution::Unknown => Vec::new(),
        }
    }
}

/// What the pool for a birth, an attach or a move has to be.
struct PoolWanted<'a> {
    class: &'a PoolClass,
    domain: Option<&'a PoolDomainRecord>,
    /// The pools that the caller's chain covers.
    cover: &'a PoolCeiling,
    exclude: Option<&'a Pool>,
    /// The pool that holds the data already, because the database is a range that was forked there. It takes the attach without
    /// headroom: its parent can be closed to writes, and nobody can write the range before the fork serves.
    holds_range: Option<&'a Pool>,
}

/// The refusal where no covered pool can take `db`. It names no pool and no cause.
fn no_birth_pool(db: Db) -> Anomaly {
    tracing::info!(database = %db, "No pool that the caller's chain covers can take the database now");
    Anomaly::from_code(rtdb_cell_registers::errors::NO_BIRTH_POOL, "No pool that the capability covers can take the database now")
}

/// Control process hosting [`LifecycleDesk`] and routing admin acts to pool nodes.
pub struct ControlPlane {
    control: RouteControl,
    registers: DueStore,
    heads: Arc<rtdb_log::scoped_head::HeadCensus>,
    grant_roots: rtdb_cell_registers::grant_roots::GrantRoots,
    proof_clock: Arc<rtdb_trust::trust_roots::CapabilityProofClock>,
    wall: Arc<dyn WallClock>,
    edge: Arc<CellRouter>,
    dialer: Dialer,
    dispatcher: Arc<dyn ActDispatcher>,
    desk: LifecycleDesk,
    route_appender: Arc<RouteAppends>,
    instance: Uuid,
    configured_clock_policy: ValidatedClockBounds,
    /// Serializes Control's background reclamation loop and incoming `ReclaimReceiptBirths` RPCs
    /// so one Control replica never self-fences its own durable sweep tenure.
    reclamation_turn: tokio::sync::Mutex<()>,
    /// The balance moves that their sources took back, by database and destination. A restarted process begins without them.
    given_back: parking_lot::Mutex<std::collections::BTreeMap<(Db, Pool), balancer::GivenBack>>,
    /// The AWS account that owns the cell, where the cell manages accounts beside it.
    home_account: Option<rtdb_domain::cell_account::AccountId>,
}

impl ControlPlane {
    /// The open pool that takes the database `db`, or `None` where no pool of `wanted` can. The answer does not say why.
    async fn choose_pool(&self, wanted: &PoolWanted<'_>, db: Db) -> Result<Option<Pool>> {
        let records = self.desk.records();
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        let mut open = Vec::new();
        for (pool, _) in self.membership().pool_views() {
            if wanted.exclude == Some(&pool) { continue; }
            if self.placement_weight(wanted, &pool, now).is_none() { continue; }
            if records.pool_class(&pool).await?.as_ref() != Some(wanted.class) {
                continue;
            }
            if let Some(domain) = wanted.domain
                && records.pool_domain(&pool).await?.as_ref() != Some(domain)
            {
                continue;
            }
            self.push_if_open_pool(pool, &mut open).await?;
        }
        Ok(self.pick_weighted_pool(wanted, db, open))
    }

    async fn push_if_open_pool(&self, pool: Pool, open: &mut Vec<Pool>) -> Result<()> {
        let records = self.desk.records();
        match records.require_open_route_pool(self.desk.cell(), &pool).await {
            Ok(()) => open.push(pool),
            Err(error) if error.code == rtdb_cell_registers::errors::POOL_CLOSED => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    fn pick_weighted_pool(&self, wanted: &PoolWanted<'_>, db: Db, open: Vec<Pool>) -> Option<Pool> {
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        let candidates = open.into_iter().filter_map(|pool| {
            let weight = self.placement_weight(wanted, &pool, now)?;
            Some((pool, weight))
        }).collect();
        placement_pool(db, candidates)
    }

    /// The weight of `pool` for a database of `wanted`, by the membership that is known now. `None` where the pool may not
    /// take it ([`may_bear`]).
    fn placement_weight(&self, wanted: &PoolWanted<'_>, pool: &Pool, now: i64) -> Option<f64> {
        let (room, weight) = match self.membership().placement_capacity(pool, now) {
            PlacementCapacity::Available(free) => (Room::Free, free),
            PlacementCapacity::Insufficient | PlacementCapacity::Unknown => {
                (if self.membership().has_placeable_node(pool, now) { Room::Full } else { Room::NoNode }, 1.0)
            }
        };
        may_bear(covers_pool(wanted.cover, pool), room, wanted.holds_range == Some(pool)).then_some(weight)
    }

    /// Whether the prepared fork `child` is a range of its parent, by the signed birth in the receipt of its reservation.
    async fn is_range_fork(&self, pool: &Pool, child: Db, reservation: &ReceiptKey) -> Result<bool> {
        let records = self.desk.records();
        let forked = records.receipts().read(&records.receipt_key(pool, reservation)?).await?.and_then(|receipt| receipt.value.outcome);
        Ok(match forked {
            Some(LifecycleOutcome::Forked { child: recorded, birth_bytes, .. }) if recorded == child =>
                rtdb_log::sealed_frame::SealedBirth::births_range(
                    &birth_bytes, child.0.into_bytes(), &rtdb_frame_evidence::frame_facts::AlignedFacts,
                ).unwrap_or(false),
            _ => false,
        })
    }

    /// The pool for the attach of `child`, which was prepared in `prepared` and is claimed by no attach yet. The fork stays in
    /// `prepared` where its placement closes before the attach has ended, so the chain has to cover that pool too.
    async fn choose_attach_pool(
        &self, prepared: &Pool, child: Db, reservation: &ReceiptKey, cover: &PoolCeiling,
    ) -> std::result::Result<Pool, OrderRefused> {
        // No attach has claimed the child yet, so nothing was recorded under the key.
        let refused = || OrderRefused::unrecorded(no_birth_pool(child));
        if !covers_pool(cover, prepared) { return Err(refused()); }
        let records = self.desk.records();
        let class = records.pool_class(prepared).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::CONFIGURATION, "The fork's preparation pool has no class")
        })?;
        let domain = records.pool_domain(prepared).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::MOVE_CONFLICT, "The fork's preparation pool has no storage domain")
        })?;
        let holds_range = covers_only(cover, prepared) && self.is_range_fork(prepared, child, reservation).await?;
        let wanted = PoolWanted {
            class: &class, domain: Some(&domain), cover, exclude: None, holds_range: holds_range.then_some(prepared),
        };
        self.choose_pool(&wanted, child).await?.ok_or_else(refused)
    }

    async fn create_placed(
        &self, order: ReceiptKey, request: PlacedCreate, proof: &CallerProof, (pool, node): (&Pool, NodeId),
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        self.desk.policy().resolve(request.history_window)?;
        let db = request.database;
        let (hi, lo) = db.0.as_u64_pair();
        if !control_step::database_id_nonzero(hi, lo) {
            return Err(Anomaly::from_code(rtdb_head_look::errors::DATABASE_ID, "A placed database needs a nonzero id").into());
        }
        request.ceilings.require_within(&request.audience)?;
        let placed = PlacedOrder::Create { database: db, feed_key: &request.feed_key, name: &request.name };
        let cover = self.desk.require_placed_caller(placed, &order, &request.audience, proof, self.chain_judge(pool)).await?;
        let canonical = serde_json::to_vec(&request)
            .map_err(|error| Anomaly::from_code(rtdb_cell_registers::errors::REQUEST_FINGERPRINT, error.to_string()))?;
        let fingerprint = rtdb_value::ordered_hex::hex_bytes(&Sha256::digest(canonical));
        let owner = RetryId::new(&order.principal, order.key.as_bytes());
        self.desk.refuse_ended_unborn(db, &owner, &fingerprint).await?;
        let unborn = self.desk.records().named(self.desk.cell(), db).await?.is_none();
        if unborn {
            self.reserve_unborn_placed(&order, &request, &cover, &owner, &fingerprint, now).await?;
        }
        let reserved = self.load_reserved_placed(&request, owner, fingerprint).await?;
        let pool = self.prepare_placed_pool(&order, &request, cover, &reserved, now).await?;
        self.dispatch_placed_create(&order, request, reserved, pool, node, now, unborn).await
    }

    async fn reserve_unborn_placed(
        &self, order: &ReceiptKey, request: &PlacedCreate, cover: &PoolCeiling,
        owner: &RetryId, fingerprint: &String, now: i64,
    ) -> std::result::Result<(), OrderRefused> {
        let records = self.desk.records();
        let cell = self.desk.cell();
        let db = request.database;
        let wanted = PoolWanted { class: &request.pool_class, domain: None, cover, exclude: None, holds_range: None };
        let Some(pool) = self.choose_pool(&wanted, db).await? else {
            // Disposal keeps the end of a database whose birth record is gone. Its birth did take effect.
            return Err(match records.ended(cell, db).await? {
                Some(_) => Anomaly::from_code(rtdb_cell_registers::errors::PLANNED_ENDED, "The database id belongs to an ended database").into(),
                None => OrderRefused::unrecorded(no_birth_pool(db)),
            });
        };
        let watermark = records.receipt_watermarks().read(&records.receipt_watermark_key(&pool)?).await?
            .map_or(i64::MIN, |record| record.value);
        rtdb_cell_registers::records::check_receipt_admission(order, now, MAX_FUTURE_SKEW_MILLIS, watermark)?;
        // A taken name is refused here, before a birth record. One taken after this read leaves a record that the timer ends.
        if let Err(refused) = records.require_create_name(cell, &pool, request.name.as_str(), db).await {
            return Err(match records.ended(cell, db).await? {
                Some(_) => refused.into(),
                None => OrderRefused::unrecorded(refused),
            });
        }
        let record = NamedRecord {
            ordering: request.ordering,
            custody: request.custody, lineage_policy: request.lineage_policy,
            feed_key: request.feed_key.clone(),
            provisioned: Some(Provisioned {
                owner: owner.clone(), request: fingerprint.clone(), pool: pool.clone(),
                stale_work_bound_micros: request.stale_work_bound_micros,
                held_until_micros: Some(Provisioned::held_from(now)),
            }),
            birth_access: Some(rtdb_attachment::tenant_access::TenantAccess::restricted(request.audience.clone(), request.ceilings.clone())),
            ..NamedRecord::new(request.name.as_str(), request.statement)
        };
        self.desk.reserve_birth(&pool, db, &record).await?;
        Ok(())
    }

    async fn load_reserved_placed(
        &self, request: &PlacedCreate, owner: RetryId, fingerprint: String,
    ) -> std::result::Result<Provisioned, OrderRefused> {
        let held = self.desk.records().named(self.desk.cell(), request.database).await?.and_then(|record| record.value.provisioned);
        // An attempt under this key would have reserved the id for this caller.
        let by_another = held.as_ref().is_some_and(|reserved| !reserved.owned_by(&owner));
        held.filter(|reserved| reserved.owned_by(&owner) && reserved.request == fingerprint
            && reserved.stale_work_bound_micros == request.stale_work_bound_micros)
            .ok_or_else(|| {
                let taken = Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_TAKEN, "The database id belongs to a different birth");
                if by_another { OrderRefused::unrecorded(taken) } else { taken.into() }
            })
    }

    async fn prepare_placed_pool(
        &self, order: &ReceiptKey, request: &PlacedCreate, cover: PoolCeiling, reserved: &Provisioned, now: i64,
    ) -> std::result::Result<Pool, OrderRefused> {
        let records = self.desk.records();
        let cell = self.desk.cell();
        let db = request.database;
        let pool = reserved.pool.clone();
        let watermark = records.receipt_watermarks().read(&records.receipt_watermark_key(&pool)?).await?
            .map_or(i64::MIN, |record| record.value);
        rtdb_cell_registers::records::check_receipt_admission(order, now, MAX_FUTURE_SKEW_MILLIS, watermark)?;
        if !records.receipts().read(&records.receipt_key(&pool, order)?).await?.is_some_and(|receipt| receipt.value.outcome.is_some()) {
            let route = records.read_route(cell, db).await?;
            if !goes_on(route.is_some(), covers_pool(&cover, &pool)) { return Err(uncovered().into()); }
            // The birth finished under an earlier key and the database has moved since. Its old pool has nothing to finish.
            if let Some(route) = route && route.value.pool != pool {
                return Err(Anomaly::moved(route.value.pool.as_str(), route.value.generation.0).into());
            }
            records.require_open_route_pool(cell, &pool).await?;
            records.reserve_create_name(cell, &pool, request.name.as_str(), db).await?;
        }
        Ok(pool)
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_placed_create(
        &self, order: &ReceiptKey, request: PlacedCreate, reserved: Provisioned, pool: Pool, node: NodeId, now: i64, unborn: bool,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let db = request.database;
        let caller = CallerScope::Control { principal: order.principal.clone() };
        tracing::info!(node = node.as_str(), database = %db, principal = %order.principal, "A node brought a birth for its caller");
        // A birth record that stood before can be the work of an earlier attempt, whose receipt can lie under another key.
        self.desk.admit_placed(&caller, order, now, LifecycleRequest::Create {
            founder: FounderProvision::Reserved(reserved),
            name: request.name, pool, history_window: request.history_window, planned: db,
            custody: request.custody, lineage_policy: request.lineage_policy, statement: request.statement, custody_edep: request.custody_edep, audience: request.audience,
            ceilings: request.ceilings,
        }, node).await.map_err(|refused| if unborn { refused } else { refused.open() })
    }

    /// Judges a chain that a node of `pool` relays.
    fn chain_judge<'a>(&'a self, pool: &'a Pool) -> ChainJudge<'a> {
        ChainJudge {
            pool, wall: self.wall.as_ref(), monotonic: self.dialer.monotonic(), grant_roots: &self.grant_roots,
            proof_clock: &self.proof_clock,
        }
    }

    async fn resolve_attach_placement(
        &self, pool: &Pool, child: Db, reservation: &ReceiptKey, cover: &PoolCeiling,
    ) -> std::result::Result<Pool, OrderRefused> {
        use rtdb_cell_registers::records::ForkDisposition;
        let records = self.desk.records();
        let cell = self.desk.cell();
        match records.fork_disposition(pool, child).await?.map(|record| record.value) {
            Some(ForkDisposition::Attached { binding, .. }) => Ok(binding.placement),
            Some(ForkDisposition::Claimed { binding } | ForkDisposition::Attaching { binding }) => {
                // Told to the caller of that attach alone. The claim refuses every other one.
                let published = records.read_route(cell, child).await?.is_some();
                if binding.owner == *reservation
                    && !goes_on(published, covers_pool(cover, &binding.placement) && covers_pool(cover, pool))
                {
                    return Err(uncovered().into());
                }
                Ok(binding.placement)
            }
            // The claim answers how the reservation ended.
            Some(ForkDisposition::Ended { .. } | ForkDisposition::Expired | ForkDisposition::Discarding { .. }
                | ForkDisposition::Discarded { .. }) => Ok(pool.clone()),
            None => self.choose_attach_pool(pool, child, reservation, cover).await,
        }
    }

    async fn attach_placed(&self, request: PlacedAttach, (origin, node): (&Pool, NodeId)) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let budget = &DispatchBudget::standard(self.dialer.monotonic());
        let records = self.desk.records();
        let cell = self.desk.cell();
        let (audience, copy, cover) = match request.audience {
            PlacedAttachAudience::Inherited { audience, proof } => {
                let placed = PlacedOrder::Attach { child: request.child, name: request.name.as_ref() };
                // A child that the reservation did not fork leaves the effect open, also where the child is unknown. Another effect
                // would tell that somebody else's child exists.
                let cover = self.desk.require_placed_caller(placed, &request.reservation, &audience, &proof, self.chain_judge(origin)).await?;
                (audience, None, cover)
            }
            PlacedAttachAudience::Fresh { audience, proof } => {
                let permit = self.desk.copy_export(
                    request.child, request.name.as_ref(), &request.reservation, &audience, &request.ceilings, proof,
                    &self.wall, self.dialer.monotonic(), &self.grant_roots, &self.proof_clock,
                ).await?;
                let cover = permit.pools().clone();
                (audience, Some(permit), cover)
            }
        };
        let pool = records.named(cell, request.child).await?
            .filter(|birth| birth.value.fork_source == Some(request.source) && birth.value.feed_key == request.feed_key)
            .and_then(|birth| birth.value.fork_reservation_pool)
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::FORK_RESERVATION_MISSING, "The child has no fork reservation"))?;
        let placement = self.resolve_attach_placement(&pool, request.child, &request.reservation, &cover).await?;
        let order = ReceiptKey {
            issued_at_millis: request.reservation.issued_at_millis,
            principal: request.reservation.principal.clone(),
            key: format!("attach-{}", request.reservation.key),
        };
        let caller = CallerScope::Control { principal: order.principal.clone() };
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        tracing::info!(node = node.as_str(), database = %request.child, principal = %order.principal, "A node brought an attach for its caller");
        self.desk.admit_publication(&caller, &order, now, LifecycleRequest::Attach {
            child: request.child, name: request.name, pool, placement,
            source: request.source, feed_key: request.feed_key,
            reservation_receipt: request.reservation, audience, ceilings: request.ceilings,
        }, Some(Placed { node, copy }), budget).await
    }

    /// `dialer` presents the process's control pool certificate; nodes refuse control-only acts
    /// from any other pool.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        registers: rtdb_blob::RegisterSpace,
        heads: rtdb_log::scoped_head::HeadCensus,
        cell: Cell,
        dialer: Dialer,
        instance: Uuid,
        effects: &rtdb_effects::Effects,
        legal_erasure_bound: Duration,
        clock_bounds: logkeeper_contract::ClockBounds,
        home_account: Option<rtdb_domain::cell_account::AccountId>,
    ) -> Result<(Arc<Self>, RouteAppender)> {
        let wall = effects.wall().clone();
        let clock_policy_floor = ValidatedClockBounds::new(clock_bounds)?;
        let grant_roots = rtdb_cell_registers::grant_roots::GrantRoots::new(registers.clone(), cell.clone());
        let proof_clock = Arc::new(rtdb_trust::trust_roots::CapabilityProofClock::new(Arc::clone(dialer.monotonic())));
        let registers = Registers::new(registers);
        let (route_appender, appender_driver) = RouteAppends::new(
            registers.control_records(), cell.clone(), instance, Arc::new(ControlAppendAuthority {
                records: registers.control_records(), dialer: dialer.clone(), instance, wall: Arc::clone(&wall),
            }),
        );
        let registers = DueStore::on(registers.with_route_appender(Arc::clone(&route_appender)), effects.entropy().clone(), None);
        let edge = Arc::new(CellRouter::new(registers.directory().clone(), cell.clone(), EDGE_TTL, None, Arc::clone(&wall)));
        let heads = Arc::new(heads);
        let dispatcher: Arc<dyn ActDispatcher> = Arc::new(ControlDispatcher {
            edge: Arc::clone(&edge), dialer: dialer.clone(), registers: registers.clone(),
            heads: Arc::clone(&heads),
        });
        let desk = LifecycleDesk::new(
            effects,
            cell.clone(),
            registers.control_records(),
            HistoryPolicy::default(),
            MAX_FUTURE_SKEW_MILLIS,
            Arc::clone(&dispatcher),
            legal_erasure_bound,
        );
        Ok((Arc::new(Self {
            grant_roots,
            proof_clock,
            edge,
            wall,
            control: RouteControl { registers: registers.directory().clone(), cell },
            registers,
            heads,
            dialer,
            dispatcher,
            desk,
            route_appender,
            instance,
            configured_clock_policy: clock_policy_floor,
            reclamation_turn: tokio::sync::Mutex::new(()),
            given_back: parking_lot::Mutex::default(),
            home_account,
        }), appender_driver))
    }

    /// Constructs a [`ControlPlane`] using a caller-supplied [`ActDispatcher`] (e.g., to exercise
    /// `reclaim_cell_step` directly across real `LifecycleActs` / `Seats::fork_time` in tests).
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub fn with_dispatcher(
        registers: rtdb_blob::RegisterSpace,
        heads: rtdb_log::scoped_head::HeadCensus,
        cell: Cell,
        dialer: Dialer,
        instance: Uuid,
        effects: &rtdb_effects::Effects,
        legal_erasure_bound: Duration,
        clock_bounds: logkeeper_contract::ClockBounds,
        dispatcher: Arc<dyn ActDispatcher>,
    ) -> Result<(Arc<Self>, RouteAppender)> {
        let wall = effects.wall().clone();
        let clock_policy_floor = ValidatedClockBounds::new(clock_bounds)?;
        let grant_roots = rtdb_cell_registers::grant_roots::GrantRoots::new(registers.clone(), cell.clone());
        let proof_clock = Arc::new(rtdb_trust::trust_roots::CapabilityProofClock::new(Arc::clone(dialer.monotonic())));
        let registers = Registers::new(registers);
        let (route_appender, appender_driver) = RouteAppends::new(
            registers.control_records(), cell.clone(), instance, Arc::new(ControlAppendAuthority {
                records: registers.control_records(), dialer: dialer.clone(), instance, wall: Arc::clone(&wall),
            }),
        );
        let registers = DueStore::on(registers.with_route_appender(Arc::clone(&route_appender)), effects.entropy().clone(), None);
        let edge = Arc::new(CellRouter::new(registers.directory().clone(), cell.clone(), EDGE_TTL, None, Arc::clone(&wall)));
        let heads = Arc::new(heads);
        let desk = LifecycleDesk::new(
            effects,
            cell.clone(),
            registers.control_records(),
            HistoryPolicy::default(),
            MAX_FUTURE_SKEW_MILLIS,
            Arc::clone(&dispatcher),
            legal_erasure_bound,
        );
        Ok((Arc::new(Self {
            grant_roots,
            proof_clock,
            edge,
            wall,
            control: RouteControl { registers: registers.directory().clone(), cell },
            registers,
            heads,
            dialer,
            dispatcher,
            desk,
            route_appender,
            instance,
            configured_clock_policy: clock_policy_floor,
            reclamation_turn: tokio::sync::Mutex::new(()),
            given_back: parking_lot::Mutex::default(),
            home_account: None,
        }), appender_driver))
    }

    /// `witness`, which a node states as its keeper round, unless it lies ahead of true time by this process's clock. The floors
    /// that a witness raises never go down and hold for the whole cell, so one that is ahead would end every retry key at once.
    fn believed(&self, witness: ForkTimeWitness) -> Result<ForkTimeWitness> {
        let behind = Duration::from_micros(self.configured_clock_policy.into_inner().max_behind_us).max(WITNESS_CLOCK_LAG);
        if witness.is_ahead_of(rtdb_value::timestamp::Timestamp(self.wall.now().as_micros()), behind) {
            tracing::warn!(lo_micros = witness.lo_micros(), "A node stated a keeper time that lies ahead of Control's clock");
            return Err(Anomaly::from_code(rtdb_log::errors::UNWITNESSED, "The stated keeper time lies ahead of Control's clock"));
        }
        Ok(witness)
    }

    /// Join the deployment before serving, and reopen any stronger prior deployment on every turn.
    pub async fn acquire_clock_policy(&self) -> Result<ValidatedClockBounds> {
        self.desk.records().open_cell_policy(self.desk.cell(), self.configured_clock_policy).await
    }

    async fn register_receipt_policy(&self, peer: Certified, bounds: ValidatedClockBounds) -> Result<()> {
        let pool = rtdb_cell_registers::pool_name::data_pool(peer.scope.pool())?;
        let records = self.desk.records();
        let cell = self.desk.cell();
        records.require_active_authority_cut(cell).await?;
        let required = bounds.join(self.acquire_clock_policy().await?);
        let registered = records.acquire_pool_policy(cell, &pool, required).await?;
        // The node needs the registration alone. Without the copy its next start asks again.
        if let Err(error) = records.state_pool_clock(cell, &pool, registered).await {
            tracing::warn!(pool = pool.as_str(), code = %error.code.name, "The registered clock bounds of a pool are not copied for its nodes");
        }
        Ok(())
    }

    pub fn membership(&self) -> &Arc<rtdb_cell_membership::membership::Membership> { self.edge.membership() }
    pub fn desk(&self) -> &LifecycleDesk { &self.desk }
    fn registers(&self) -> &DueStore { &self.registers }

    /// Opens the current signed family authority for a member in the selected storage domain.
    pub async fn founder_authority(
        &self, domain: &rtdb_unit_store::unit_store::UnitStore, member: Db,
    ) -> Result<FounderAuthority> {
        rtdb_cell_bridge::family_founder::member_founder_authority(self.desk.records(), self.desk.cell(), domain, member).await
    }

    /// Raises the bound for a founder after in-process operator admission.
    pub async fn raise_stale_work_bound(
        &self, caller: &CallerScope, founder: Db, expected_revision: NonZeroU64, bound_micros: u64,
        receipt: &ReceiptKey,
    ) -> Result<FounderAuthority> {
        let request = FounderRaise { expected_revision, bound_micros };
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        self.desk.raise_stale_work_bound(caller, founder, request, receipt, now, self.dialer.identity()).await
    }

    /// The cell's published grant root set, [`rtdb_trust::capability::RootSet::genesis`] when it has published none.
    pub async fn grant_root_set(&self) -> Result<rtdb_trust::capability::RootSet> {
        Ok(self.grant_roots.current().await?.unwrap_or_else(rtdb_trust::capability::RootSet::genesis))
    }

    /// Opens the cell's root authority epoch before serving. A fresh cell activates its first cut here, before its
    /// first grant root, and a cell holding legacy authority stays closed.
    pub async fn open_authority_epoch(&self) -> Result<rtdb_cell_registers::records::AuthorityEpoch> {
        self.desk.records().open_authority_epoch(self.desk.cell()).await
    }

    /// DueStore the deployment's assignment root as the cell's first root when the cell has published no root set,
    /// under this process's own control-pool tenure, and wakes the data pools' nodes when it did.
    pub async fn genesis(&self, root: &rtdb_trust::access::AssignmentRoot) -> Result<rtdb_trust::admin::Genesis> {
        let genesis = self.grant_roots.genesis(root).await?;
        if genesis == rtdb_trust::admin::Genesis::Registered {
            self.push_grant_roots(1).await;
        }
        Ok(genesis)
    }

    /// Drives the deployment's genesis declarations while the control listener and membership run.
    /// The initial pools may be applied independently and join after the control process starts.
    pub async fn genesis_databases(&self, databases: &[GenesisDatabase]) -> Result<()> {
        GenesisDatabase::validate_all(databases)?;
        futures::future::try_join_all(databases.iter().map(|database| self.commission_genesis_database(database))).await?;
        Ok(())
    }

    async fn commission_genesis_database(&self, database: &GenesisDatabase) -> Result<()> {
        loop {
            let Err(error) = self.desk.genesis_database(database).await else { return Ok(()) };
            let Some(wait) = genesis_retry_wait(&error) else { return Err(error) };
            tracing::debug!(code = %error.code, name = %database.name, pool = %database.pool,
                "Waiting to commission a genesis database");
            self.dialer.monotonic().sleep(wait).await;
        }
    }

    /// Records a terminal revocation at Control and returns its stable register identity. It ends no chain, read or watch: see
    /// "What a revocation stops" in `dev/architecture/trust.md`.
    pub async fn revoke_principal(&self, principal: [u8; 32]) -> Result<Uuid> {
        let row = self.desk.records().revoke_principal(self.desk.cell(), principal).await?;
        // The revocation stands from here on, whatever stops the carry.
        self.carry_terminal_revocations().await.map_err(MayStand::behind)?;
        Ok(row.revocation_id())
    }

    /// Carries Control's accepted terminal revocation snapshot in the cell's grant-root stream, so that data hosts
    /// observe every accepted revocation in the snapshot they already read, and wakes the data pools' nodes when a
    /// revision was recorded. Control repeats it at its start and every minute ([`Self::run_revocation_carry`]), so a crash
    /// or a failure after the row was created only delays the carry.
    pub async fn carry_terminal_revocations(&self) -> Result<()> {
        let accepted = self.desk.records().terminal_principal_revocations(self.desk.cell()).await?;
        let before = self.grant_root_set().await?.version();
        self.grant_roots.record_revocations(&accepted).await?;
        let after = self.grant_root_set().await?.version();
        if control_step::grant_roots_version_changed(before, after) {
            self.push_grant_roots(after).await;
        }
        Ok(())
    }

    /// Records the cell's effective configured access policy as the latest grant-root revision when it differs, and
    /// wakes the data pools' nodes when a revision was recorded.
    pub async fn record_configured_policy(&self, digest: [u8; 32]) -> Result<()> {
        let before = self.grant_root_set().await?.version();
        self.grant_roots.record_policy(digest).await?;
        let after = self.grant_root_set().await?.version();
        if control_step::grant_roots_version_changed(before, after) {
            self.push_grant_roots(after).await;
        }
        Ok(())
    }

    /// Read the same two registers as a pool's trust follower, directly at Control.
    pub async fn pool_grant_roots(&self, pool: Pool) -> Result<rtdb_trust::capability::PoolRoots> {
        use rtdb_trust::capability::RootRegisterRead;
        self.grant_roots.for_pool(rtdb_cell_registers::pool_name::data_pool(pool.as_str())?).current().await
    }

    pub async fn rotate_grant_root(&self, rotation: rtdb_trust::rotation::Rotation) -> Result<u64> {
        use control_step::RotationAsk;
        let stated = rotation.statement(&self.dialer.identity().scope().cell).is_some();
        match control_step::rotation_ask(stated, rotation.has_bounded_signatures()) {
            RotationAsk::Unstated => {
                return Err(Anomaly::from_code(rtdb_cell_registers::errors::FRAME_SIZE, "Invalid grant root rotation statement"));
            }
            RotationAsk::Oversigned => return Err(Anomaly::from_code(
                rtdb_trust::errors::ROOT_ROTATION_SIGNATURES, "Invalid grant root rotation signature count or size",
            )),
            RotationAsk::Sends => {}
        }
        let version = self.desk.rotate_grant_root(rotation).await?;
        self.push_grant_roots(version).await;
        Ok(version)
    }

    /// One edit of the cell's grant root set, which every pool of the cell then admits under.
    pub async fn edit_grant_root(&self, version: u64, transition: rtdb_trust::capability::RootTransition) -> Result<()> {
        self.grant_roots.apply(version, transition).await?;
        self.push_grant_roots(version).await;
        Ok(())
    }

    async fn require_live_node(&self, peer: &Certified, pool: &Pool) -> Result<()> {
        if !Membership::admits_data_peer(self.desk.records(), self.desk.cell(), pool, self.wall.as_ref(), peer).await? {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::NOT_A_NODE, "This peer is not a live member of its pool"));
        }
        Ok(())
    }

    /// Deliver an authorized effect only to the same live node registration selected by the operator.
    pub async fn maintenance_channel(&self, permit: &rtdb_trust::operator::Permit) -> Result<CellChannel> {
        let rtdb_trust::operator::OperatorTarget::Node { pool, node } = &permit.operation().target else {
            return Err(peer::unauthenticated());
        };
        let pool = rtdb_cell_registers::pool_name::data_pool(pool)?;
        let id = rtdb_store::register::NodeId::new(node.clone());
        let records = self.desk.records();
        let now = self.wall.now().as_millis();
        let member = records.read_member(&pool, &id).await?.map(|row| row.value)
            .filter(|member| control_step::maintenance_member_live(member.is_node(), member.expires_at_millis, now))
            .ok_or_else(dispatch_unavailable)?;
        let channel = self.dialer.dial_alpn(member.addr(), peer::MAINTENANCE_ALPN).await?;
        if !control_step::maintenance_peer_admitted(channel.peer().node.to_string() == *node, permit.writes()) {
            return Err(peer::unauthenticated());
        }
        self.require_live_node(channel.peer(), &pool).await?;
        let current = records.read_member(&pool, &id).await?.ok_or_else(dispatch_unavailable)?;
        if !control_step::maintenance_member_unchanged(current.value.instance == member.instance, current.value.addr() == member.addr()) {
            return Err(dispatch_unavailable());
        }
        self.advance_operator(permit).await?;
        Ok(channel)
    }

    fn parse_retire_pool_stamp(retry_key: &[u8]) -> Result<i64> {
        let stamp_err = || Anomaly::from_code(rtdb_cell_registers::errors::RETIRE_POOL_KEY, "Pool retirement needs a stamped 16- to 64-byte retry key");
        let prefix: [u8; 8] = retry_key.get(..8).ok_or_else(stamp_err)?.try_into().map_err(|_| stamp_err())?;
        let issued = i64::from_be_bytes(prefix);
        control_step::retire_retry_key_valid(issued, retry_key.len()).then_some(issued).ok_or_else(stamp_err)
    }

    pub async fn retire_pool(
        &self, permit: &rtdb_trust::operator::Permit, pool: Pool, mode: PoolRetirement, retry_key: Vec<u8>, chain: Vec<u8>,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        use rtdb_trust::capability::Chain;
        use rtdb_domain::names::PoolName;

        let budget = &DispatchBudget::standard(self.dialer.monotonic());
        let pool = rtdb_cell_registers::pool_name::data_pool(pool.as_str())?;
        let target_pool = PoolName::try_from(pool.as_str().to_owned())?;
        let target_ok = permit.operation().target == (rtdb_trust::operator::OperatorTarget::RetirePool { pool: pool.to_string() });
        if !control_step::retire_permit_admitted(target_ok, permit.writes())
            || permit.operation().target != (rtdb_trust::operator::OperatorTarget::RetirePool { pool: pool.to_string() }) || !permit.writes()
        {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACCESS_DENIED, "Expected a pool retirement permit").into());
        }
        let proved_key = permit.actor().proved_key();
        let chain = Chain::decode_base64url(&chain)?;
        let issued_at_millis = Self::parse_retire_pool_stamp(&retry_key)?;
        let principal = rtdb_trust::actor::retirement_principal(permit.actor().revocation_principal());
        let key = ReceiptKey { issued_at_millis, principal, key: rtdb_value::ordered_hex::hex_bytes(&retry_key) };
        let (now, lists_databases) = self.admit_pool_retirement(&target_pool, &chain, proved_key).await?;
        self.advance_operator(permit).await?;
        self.desk.retire_pool(pool, mode, &key, now.as_millis(), budget).await
            .map_err(|refused| if lists_databases { refused } else { refused.without_pool_database() })
    }

    /// Admits the chain, and says whether it may also list the databases of the cell. That takes the grant that reads the
    /// route journal: every pool, the whole cell and Read.
    async fn admit_pool_retirement(
        &self, target_pool: &rtdb_domain::names::PoolName,
        chain: &rtdb_trust::capability::Chain, proved_key: rtdb_crypto::KeyDigest,
    ) -> Result<(logkeeper_effects::WallTime, bool)> {
        use rtdb_trust::{capability::{AccessTarget, PoolRoots}, rights::Right, trust_roots::TrustRootFreshness};
        use rtdb_domain::names::CellName;

        let cell = CellName::try_from(self.control.cell.as_str().to_owned())?;
        let observed_at = rtdb_effects::HeldSince::now(self.dialer.monotonic());
        let roots = PoolRoots::new(cell, target_pool.clone(), self.grant_root_set().await?, None);
        let current = Arc::new(TrustRootFreshness::with_proof_clock(Arc::clone(&self.proof_clock)));
        current.install(roots, observed_at);
        let now = self.wall.now();
        let permit = current.admit(chain, proved_key, now)?;
        if !permit.leaf().admits_pool_retirement(target_pool) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACCESS_DENIED, "A pool retirement needs its own cell grant"));
        }
        permit.check(self.wall.now())?;
        let lists_databases = matches!(permit.leaf().pool_ceiling, PoolCeiling::CellWide)
            && permit.rights_on(AccessTarget::Cell, now)?.contains(Right::Read);
        Ok((now, lists_databases))
    }

    pub async fn authorize_operator(
        &self, actor: rtdb_trust::operator::OperatorActor, operation: rtdb_trust::operator::OperatorOperation,
    ) -> Result<rtdb_trust::operator::Permit> {
        let cell = CellName::try_from(self.control.cell.as_str().to_owned())?;
        self.desk.records().claim_with_terminal_revocations(&self.control.cell, |current| {
            rtdb_trust::operator::authorize(&cell, actor, operation, current, self.wall.now())
        }).await
    }

    pub async fn advance_operator(&self, permit: &rtdb_trust::operator::Permit) -> Result<()> {
        self.desk.records().claim_with_terminal_revocations(&self.control.cell, |current| {
            permit.advance(current, self.wall.now())
        }).await
    }

    pub async fn handle_admin(&self, actor: rtdb_trust::operator::OperatorActor, request: Request) -> Result<Reply> {
        let permit = self.authorize_operator(actor, administration::operation(&request)?).await?;
        let operator = AdminCall::admit(permit);
        tracing::info!(target: "rtdb_multi::control", operator = %operator.caller.principal(), "Admin request");
        let answer = self.execute_admin(&operator, request, &DispatchBudget::standard(self.dialer.monotonic())).await;
        behind_what_stands(operator.permit.writes(), self.advance_operator(&operator.permit).await)?;
        answer
    }

    async fn require_operator(&self, operator: &AdminCall) -> Result<()> {
        self.advance_operator(&operator.permit).await
    }

    async fn receipt_key(&self, operator: &AdminCall) -> Result<(i64, ReceiptKey)> {
        self.require_operator(operator).await?;
        operator.receipt_key(self.wall.now(), self.desk.entropy())
    }

    async fn execute_admin(&self, operator: &AdminCall, request: Request, budget: &DispatchBudget) -> Result<Reply> {
        let caller = &operator.caller;
        match request {
            Request::RotateFounderTrust { .. }
            | Request::ReadStaleWorkBound { .. }
            | Request::RaiseStaleWorkBound { .. }
            | Request::Create { .. }
            | Request::Drop { .. }
            | Request::Fork { .. } => self.execute_admin_lifecycle(operator, caller, request, budget).await,
            Request::Restore { .. }
            | Request::Move { .. }
            | Request::DeclareLoss { .. }
            | Request::Route { .. }
            | Request::SetHistoryWindow { .. } => self.execute_admin_mutation(operator, caller, request, budget).await,
            other => self.execute_admin_query(operator, caller, other, budget).await,
        }
    }

    async fn execute_admin_lifecycle(&self, operator: &AdminCall, caller: &CallerScope, request: Request, budget: &DispatchBudget) -> Result<Reply> {
        match request {
            Request::RotateFounderTrust { expected_revision, roots_der } => {
                self.require_operator(operator).await?;
                let revision = self.desk.records().rotate_founder_trust(
                    self.desk.cell(), expected_revision, roots_der, self.dialer.identity(),
                ).await?;
                Ok(Reply::FounderTrustRotated { revision })
            }
            Request::ReadStaleWorkBound { founder } => {
                require_founder_id(founder)?;
                let authority = self.desk.records().founder_authority(self.desk.cell(), founder).await?;
                Ok(authority.into())
            }
            Request::RaiseStaleWorkBound { founder, expected_revision, bound_micros, retry_key } => {
                require_founder_id(founder)?;
                let [a, b, c, d, e, f, g, h, ..] = retry_key;
                let issued_at_millis = i64::from_be_bytes([a, b, c, d, e, f, g, h]);
                if issued_at_millis < 0 || !control_step::founder_retry_stamp_valid(issued_at_millis) {
                    return Err(Anomaly::from_code(rtdb_cell_registers::errors::RECEIPT_SKEW, "A founder retry key requires a nonnegative issuance time"));
                }
                let receipt = ReceiptKey {
                    issued_at_millis,
                    principal: caller.principal().to_owned(),
                    key: rtdb_value::ordered_hex::hex_bytes(&retry_key),
                };
                self.require_operator(operator).await?;
                let authority = self.raise_stale_work_bound(caller, founder, expected_revision, bound_micros, &receipt).await?;
                Ok(authority.into())
            }
            other => self.execute_admin_births(operator, caller, other, budget).await,
        }
    }

    async fn execute_admin_births(&self, operator: &AdminCall, caller: &CallerScope, request: Request, budget: &DispatchBudget) -> Result<Reply> {
        match request {
            Request::Create { name, pool, statement, window_secs, stale_work_bound_micros, tenant_grants, explicit_ceilings } => {
                rtdb_cell_registers::pool_name::data_pool(pool.as_str())?;
                let db_name = DatabaseName::parse(&name)?;
                self.desk.policy().asked(window_secs.map(Duration::from_secs))?;
                let (now, key) = self.receipt_key(operator).await?;
                let audience = operator.audience(tenant_grants)?;
                explicit_ceilings.require_within(&audience)?;
                let outcome = self.desk.admit_until(caller, &key, now, LifecycleRequest::Create {
                    // The id is new in every order, so no later order comes for it. The unbound timer ends what
                    // an interrupted one left, and the operator orders the create again.
                    founder: FounderProvision::Declare { stale_work_bound_micros, id_chosen: false },
                    custody_edep: None, name: db_name, pool, history_window: window_secs.map(Duration::from_secs),
                    planned: Db(crate::fresh_uuid(self.desk.entropy())?), custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable, statement,
                    audience, ceilings: explicit_ceilings,
                }, budget).await?;
                self.created_reply(name, outcome)
            }
            Request::Drop { name, writer_epoch, statement, holds_read_after_quarantine, lost_keepers, owed_counters_abandoned } => {
                self.admin_drop(operator, caller, name, writer_epoch, statement, holds_read_after_quarantine, lost_keepers, owed_counters_abandoned, budget).await
            }
            Request::Fork { parent, child, as_of_micros, valid_time_micros, window_secs } => {
                self.admin_fork(operator, caller, parent, child, as_of_micros, valid_time_micros, window_secs, budget).await
            }
            _ => Err(unsupported()),
        }
    }

    fn created_reply(&self, name: String, outcome: LifecycleOutcome) -> Result<Reply> {
        match outcome {
            LifecycleOutcome::Created { database, writer_epoch, pool, .. }
            | LifecycleOutcome::Forked { child: database, writer_epoch, pool, .. }
            | LifecycleOutcome::Lost { successor: database, writer_epoch, pool, .. } => Ok(Reply::Created {
                name,
                db: database,
                scope: ServingScope {
                    r#ref: ScopeRef { database_id: database, writer_epoch },
                    pool,
                    cell: self.control.cell.clone(),
                },
            }),
            other => Err(unexpected_outcome(&other)),
        }
    }

    async fn admin_drop_scope(
        &self, caller: &CallerScope, pool: &Pool, db: Db,
        holds_read_after_quarantine: Option<[u8; 32]>, budget: &DispatchBudget,
    ) -> Result<DropScope> {
        let scope = match self.desk.read_until(caller, LifecycleReadRequest {
            pool: pool.clone(), read: LifecycleRead::Head { db },
        }, budget).await {
            Ok(LifecycleReadAnswer::Head(Some(view))) => DropScope::ordered(db, &view, holds_read_after_quarantine)?,
            // An unborn database has nothing to end. The timer of its birth spends the id.
            Ok(LifecycleReadAnswer::Head(None)) => return Err(rtdb_cell_registers::records::under_way(db)),
            Ok(other) => return Err(unexpected_read(&other)),
            // A pending restore hides the head from a read, and only an act ends it. No quarantined head carries one,
            // and the act compares this scope with the head it finds under its turn.
            Err(error) if error.code == rtdb_log::errors::REFUSED_BUSY => {
                if holds_read_after_quarantine.is_some() { return Err(DropScope::no_quarantine(db)); }
                DropScope::Ordinary
            }
            Err(error) => return Err(error),
        };
        Ok(scope)
    }

    async fn admin_drop_fork_time(&self, caller: &CallerScope, pool: &Pool, budget: &DispatchBudget) -> Result<i64> {
        match self.desk.read_until(caller, LifecycleReadRequest {
            pool: pool.clone(), read: LifecycleRead::fork_time(),
        }, budget).await? {
            LifecycleReadAnswer::ForkTime { lo_micros, .. } => Ok(lo_micros),
            other => Err(unexpected_read(&other)),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn admin_drop(
        &self, operator: &AdminCall, caller: &CallerScope, name: String, writer_epoch: NonZeroU64,
        statement: rtdb_cell_registers::records::DropStatement, holds_read_after_quarantine: Option<[u8; 32]>,
        lost_keepers: Option<crate::admin::LostKeepers>, owed_counters_abandoned: bool, budget: &DispatchBudget,
    ) -> Result<Reply> {
        let lost = lost_keepers.map(|lost| LossEvidence::from_operator(
            lost.keepers, Vec::new(), lost.terminated, lost.statement, lost.confirmed,
        )).transpose()?;
        let db_name = DatabaseName::parse(&name)?;
        let records = self.registers().control_records();
        let Some((pool, db)) = records.drop_target(&self.control.cell, &name).await? else { return Ok(Reply::Done) };
        let basis = rtdb_cell_registers::records::DropBasis::ordered(statement, db)?;
        let scope = self.admin_drop_scope(caller, &pool, db, holds_read_after_quarantine, budget).await?;
        let lo_micros = self.admin_drop_fork_time(caller, &pool, budget).await?;
        let origin = DropOrigin {
            caller_label: caller.principal().as_bytes().to_vec(), retry: None, scope_epoch: Some(writer_epoch.get()), cascade_forks: false,
        };
        let record = self.desk.drop_record(lo_micros, origin, basis, rtdb_cell_registers::records::DropCounters::ordered(owed_counters_abandoned))?;
        let (now, key) = self.receipt_key(operator).await?;
        match self.desk.admit_until(caller, &key, now, LifecycleRequest::Drop { name: db_name, pool, db, record, scope, lost }, budget).await? {
            LifecycleOutcome::Dropped { .. } => Ok(Reply::Done),
            other => Err(unexpected_outcome(&other)),
        }
    }

    async fn admin_fork_cut(
        &self, caller: &CallerScope, pool: &Pool, parent_db: Db, as_of_micros: Option<i64>, budget: &DispatchBudget,
    ) -> Result<Option<Version>> {
        let cut_position = match as_of_micros {
            Some(ts) => match self.desk.read_until(caller, LifecycleReadRequest {
                pool: pool.clone(), read: LifecycleRead::RestoreTime { db: parent_db, as_of_micros: ts },
            }, budget).await? {
                LifecycleReadAnswer::RestoreTime { cut, .. } => Version(cut.position),
                other => return Err(unexpected_read(&other)),
            },
            None => match self.desk.read_until(caller, LifecycleReadRequest {
                pool: pool.clone(), read: LifecycleRead::ForkPoint { db: parent_db },
            }, budget).await? {
                LifecycleReadAnswer::ForkPoint(Some(version)) => version,
                LifecycleReadAnswer::ForkPoint(None) => return Ok(None),
                other => return Err(unexpected_read(&other)),
            },
        };
        Ok(Some(cut_position))
    }

    #[allow(clippy::too_many_arguments)]
    async fn admin_fork(
        &self, operator: &AdminCall, caller: &CallerScope, parent: String, child: String,
        as_of_micros: Option<i64>, valid_time_micros: Option<i64>, window_secs: Option<u64>, budget: &DispatchBudget,
    ) -> Result<Reply> {
        if valid_time_micros.is_some() {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::FORK, "A fork takes no `valid_time_micros`: it is cut as of a system time or at the head"));
        }
        let parent_name = DatabaseName::parse(&parent)?;
        let child_name = DatabaseName::parse(&child)?;
        self.desk.policy().asked(window_secs.map(Duration::from_secs))?;
        let Some((pool, parent_db)) = self.bound(&parent).await? else { return Ok(Reply::Gone) };
        let Some(cut_position) = self.admin_fork_cut(caller, &pool, parent_db, as_of_micros, budget).await? else {
            return Ok(Reply::Gone);
        };
        let (now, key) = self.receipt_key(operator).await?;
        let outcome = self.desk.admit_until(caller, &key, now, LifecycleRequest::Fork {
            custody_edep: None, parent: parent_name, parent_db, cut_position, filter: None,
            child: child_name, pool, history_window: window_secs.map(Duration::from_secs),
            planned: Db(crate::fresh_uuid(self.desk.entropy())?),
        }, budget).await?;
        self.created_reply(child, outcome)
    }

    async fn admin_restore(
        &self, operator: &AdminCall, caller: &CallerScope, name: String, as_of_micros: i64,
        statement: rtdb_cell_registers::records::RestoreStatement, keep_undone: Option<String>, budget: &DispatchBudget,
    ) -> Result<Reply> {
        let db_name = DatabaseName::parse(&name)?;
        let Some((pool, db)) = self.bound(&name).await? else { return Ok(Reply::Gone) };
        let to = match self.desk.read_until(caller, LifecycleReadRequest {
            pool: pool.clone(), read: LifecycleRead::RestoreTime { db, as_of_micros },
        }, budget).await? {
            LifecycleReadAnswer::RestoreTime { cut, .. } => cut,
            other => return Err(unexpected_read(&other)),
        };
        let keep_as = keep_undone.as_deref().map(DatabaseName::parse).transpose()?;
        let (now, key) = self.receipt_key(operator).await?;
        match self.desk.admit_until(caller, &key, now, LifecycleRequest::Restore {
            custody_edep: None, name: Some(db_name), pool, db, target: to, statement,
            sender: rtdb_cell_registers::standing::SuspensionParty::operator(&key.principal),
            keep_as, history_window: None,
        }, budget).await? {
            LifecycleOutcome::Restored { kept, receipt, .. } => Ok(Reply::Restored {
                name, kept,
                receipt: *receipt.ok_or_else(|| {
                    Anomaly::from_code(rtdb_cell_registers::errors::RESTORE_SCOPE, "The restore answered no scope transition")
                })?,
            }),
            other => Err(unexpected_outcome(&other)),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn admin_declare_loss(
        &self, operator: &AdminCall, caller: &CallerScope, name: String,
        keepers: Vec<String>, replaced: Vec<String>,
        terminated: Vec<String>, statement: String, confirmed: bool,
        retry_key: [u8; 32], custody_edep: Option<u64>,
        budget: &DispatchBudget,
    ) -> Result<Reply> {
        let declaration = LossDeclaration {
            name: DatabaseName::parse(&name)?,
            evidence: LossEvidence::from_operator(keepers, replaced, terminated, statement, confirmed)?,
            custody_edep,
        };
        self.require_operator(operator).await?;
        let locate = self.bound(&name);
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        match self.desk.declare_loss(caller, &retry_key, now, declaration, locate, budget).await? {
            None => Ok(Reply::Gone),
            Some(outcome) => self.created_reply(name, outcome),
        }
    }

    async fn admin_set_history_window(
        &self, operator: &AdminCall, caller: &CallerScope, name: String, window_secs: u64, budget: &DispatchBudget,
    ) -> Result<Reply> {
        let db_name = DatabaseName::parse(&name)?;
        let window = Duration::from_secs(window_secs);
        self.desk.policy().check(window)?;
        let Some((pool, db)) = self.bound(&name).await? else { return Ok(Reply::Gone) };
        let (now, key) = self.receipt_key(operator).await?;
        match self.desk.admit_until(caller, &key, now, LifecycleRequest::EditHistoryWindow { name: db_name, pool, db, window }, budget).await? {
            LifecycleOutcome::HistoryWindowEdited { .. } => Ok(Reply::Done),
            other => Err(unexpected_outcome(&other)),
        }
    }

    async fn execute_admin_mutation(&self, operator: &AdminCall, caller: &CallerScope, request: Request, budget: &DispatchBudget) -> Result<Reply> {
        match request {
            Request::Restore { name, as_of_micros, statement, keep_undone } => {
                self.admin_restore(operator, caller, name, as_of_micros, statement, keep_undone, budget).await
            }
            Request::Move { name, to_pool } => {
                let db_name = DatabaseName::parse(&name)?;
                rtdb_cell_registers::pool_name::data_pool(to_pool.as_str())?;
                self.require_operator(operator).await?;
                let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
                match self.desk.move_named(caller, db_name, to_pool, now, budget).await {
                    Ok((pool, route_generation)) => Ok(Reply::Routed { name, pool, route_generation }),
                    Err(error) if error.code == rtdb_cell_registers::errors::MOVE_UNBOUND => Ok(Reply::Gone),
                    Err(error) => Err(error),
                }
            }
            other => self.execute_admin_route_or_policy(operator, caller, other, budget).await,
        }
    }

    async fn execute_admin_route_or_policy(&self, operator: &AdminCall, caller: &CallerScope, request: Request, budget: &DispatchBudget) -> Result<Reply> {
        match request {
            Request::DeclareLoss { name, keepers, replaced, terminated, statement, confirmed, retry_key, custody_edep } => {
                self.admin_declare_loss(operator, caller, name, keepers, replaced, terminated, statement, confirmed, retry_key, custody_edep, budget).await
            }
            Request::Route { name, pool } => {
                self.require_operator(operator).await?;
                let route = self.control.route_to(&name, &pool).await?;
                Ok(Reply::Routed { name, pool: route.pool, route_generation: route.generation })
            }
            Request::SetHistoryWindow { name, window_secs } => {
                self.admin_set_history_window(operator, caller, name, window_secs, budget).await
            }
            _ => Err(unsupported()),
        }
    }

    async fn admin_read_quarantine(&self, caller: &CallerScope, name: String, budget: &DispatchBudget) -> Result<Reply> {
        DatabaseName::parse(&name)?;
        let Some((pool, db)) = self.bound(&name).await? else { return Ok(Reply::Gone) };
        let records = self.registers().control_records();
        let view = self.desk.read_until(caller, LifecycleReadRequest { pool, read: LifecycleRead::Head { db } }, budget).await?;
        let LifecycleReadAnswer::Head(Some(view)) = view else { return Err(rtdb_cell_registers::standing::quarantined(db)) };
        let (digest, incident) = match view.standing {
            Standing::Live { quarantine: Some(mark), .. } => {
                let evidence = records.read_quarantine_evidence(&self.control.cell, db, &mark.evidence_digest).await;
                let incident = evidence.and_then(|evidence| recorded_incident(db, evidence, mark.verified_through));
                if let Err(error) = &incident {
                    tracing::warn!(target: "rtdb::incident", %db, code = %error.code.name, "The evidence of a quarantine could not be read");
                }
                (Some(mark.evidence_digest), incident.ok())
            }
            _ => (None, records.quarantine(&self.control.cell, db).await?),
        };
        Ok(Reply::Quarantine { db, writer_epoch: view.writer_epoch, digest, incident })
    }

    async fn admin_read_lost_erases(&self, caller: &CallerScope, name: String, budget: &DispatchBudget) -> Result<Reply> {
        DatabaseName::parse(&name)?;
        let Some((pool, db)) = self.bound(&name).await? else { return Ok(Reply::Gone) };
        match self.desk.read_until(caller, LifecycleReadRequest { pool, read: LifecycleRead::LostErases { db } }, budget).await? {
            LifecycleReadAnswer::LostErases(lost) => Ok(Reply::LostErases { db, lost }),
            other => Err(unexpected_read(&other)),
        }
    }

    async fn admin_accept_quarantine(
        &self, operator: &AdminCall, caller: &CallerScope, name: String, db: Db,
        seal: Vec<u8>, budget: &DispatchBudget,
    ) -> Result<Reply> {
        let db_name = DatabaseName::parse(&name)?;
        let pool = self.control.route_record(&name).await?.value.pool;
        let (now, key) = self.receipt_key(operator).await?;
        match self.desk.admit_until(caller, &key, now, LifecycleRequest::ClearQuarantine { name: db_name, pool, db, seal }, budget).await? {
            LifecycleOutcome::QuarantineCleared { .. } => Ok(Reply::Done),
            other => Err(unexpected_outcome(&other)),
        }
    }

    async fn admin_restore_points(&self, caller: &CallerScope, name: String, budget: &DispatchBudget) -> Result<Reply> {
        DatabaseName::parse(&name)?;
        let Some((pool, db)) = self.bound(&name).await? else { return Ok(Reply::Gone) };
        match self.desk.read_until(caller, LifecycleReadRequest { pool, read: LifecycleRead::RestorePoints { db } }, budget).await? {
            LifecycleReadAnswer::RestorePoints(points) => Ok(Reply::RestorePoints { name, points }),
            other => Err(unexpected_read(&other)),
        }
    }

    async fn admin_resolve(&self, name: String) -> Result<Reply> {
        DatabaseName::parse(&name)?;
        let db = match self.bound(&name).await {
            Err(error) if error.code == rtdb_cell_registers::errors::UNKNOWN_NAME => None,
            found => found?.map(|(_, db)| db),
        };
        Ok(Reply::Resolved { name, db })
    }

    async fn admin_pool_signer(&self, name: String, pool: Pool) -> Result<Reply> {
        let pool = rtdb_cell_registers::pool_name::data_pool(pool.as_str())?;
        let slot = self.grant_roots.signer(&pool).await?.ok_or_else(|| {
            Anomaly::from_code(rtdb_cell_registers::errors::POOL_SIGNER, "The pool has published no pool signer")
        })?;
        let pool_signer = crate::admin::PublishedPoolSigner::new(self.control.cell.as_str(), pool.as_str(), &slot);
        Ok(Reply::PoolSigner { name, pool_signer })
    }

    async fn admin_settle_member(
        &self, operator: &AdminCall, caller: &CallerScope, pool: Pool, node: NodeId, instance: Uuid, because: String,
    ) -> Result<Reply> {
        let pool = rtdb_cell_registers::pool_name::data_pool(pool.as_str())?;
        let evidence = EndEvidence::stated(because, caller.principal().to_owned(), self.wall.now().as_millis())?;
        self.require_operator(operator).await?;
        let member = Membership::settle_ended(self.desk.records(), &pool, &node, instance, evidence, self.wall.as_ref()).await?;
        Ok(Reply::MemberSettled { pool, member })
    }

    async fn execute_admin_query(&self, operator: &AdminCall, caller: &CallerScope, request: Request, budget: &DispatchBudget) -> Result<Reply> {
        match request {
            Request::Resolve { name } => self.admin_resolve(name).await,
            Request::ReadQuarantine { name } => self.admin_read_quarantine(caller, name, budget).await,
            Request::ReadLostErases { name } => self.admin_read_lost_erases(caller, name, budget).await,
            Request::AcceptQuarantine { name, db, seal } => self.admin_accept_quarantine(operator, caller, name, db, seal, budget).await,
            Request::Extension(_) => Err(unsupported()),
            Request::RestorePoints { name } => self.admin_restore_points(caller, name, budget).await,
            other => self.execute_admin_pool_query(operator, caller, other, budget).await,
        }
    }

    async fn execute_admin_pool_query(&self, operator: &AdminCall, caller: &CallerScope, request: Request, budget: &DispatchBudget) -> Result<Reply> {
        match request {
            Request::PoolSigner { name, pool } => self.admin_pool_signer(name, pool).await,
            Request::Members { pool: None } => {
                let mut pools = vec![Pool::new(rtdb_identity::CONTROL_POOL)];
                pools.extend(self.desk.records().member_pools().await?);
                Ok(Reply::MemberPools { cell: self.control.cell.as_str().to_owned(), pools })
            }
            Request::Members { pool: Some(pool) } => Ok(Reply::Members(
                Membership::population(self.desk.records(), &pool, self.wall.as_ref(), self.dialer.monotonic().as_ref()).await?,
            )),
            Request::SettleMember { pool, node, instance, because } => {
                self.admin_settle_member(operator, caller, pool, node, instance, because).await
            }
            Request::ReadPoolKek { pool } => self.read_pool_kek(&pool, budget).await,
            Request::RotatePoolKek { pool, replaces } => self.rotate_pool_kek(operator, &pool, replaces, budget).await,
            other => self.execute_admin_cell_query(operator, other).await,
        }
    }

    /// The requests about the whole cell: the builds that may write in it, and the AWS accounts in which it runs pools.
    async fn execute_admin_cell_query(&self, operator: &AdminCall, request: Request) -> Result<Reply> {
        match request {
            Request::ReadStoreAdmission {} => Ok(Reply::StoreAdmission {
                cell: self.control.cell.as_str().to_owned(), admission: self.store_admission().await?,
            }),
            Request::SetAccount { account, expected_revision, state } => {
                self.admin_set_account(operator, account, expected_revision, state).await
            }
            Request::ListAccounts { after, limit } => self.admin_list_accounts(after, limit.unwrap_or_default()).await,
            Request::SetStoreAdmission { expected_generation, revisions } => {
                use rtdb_cell_registers::records::StoreAdmissionEdit;
                self.require_operator(operator).await?;
                let cell = self.control.cell.as_str().to_owned();
                Ok(match self.set_store_admission(expected_generation, revisions).await? {
                    StoreAdmissionEdit::Recorded(record) => Reply::StoreAdmission { cell, admission: Some(record) },
                    StoreAdmissionEdit::Conflict(admission) => Reply::StoreAdmissionMoved { cell, admission },
                })
            }
            _ => Err(unsupported()),
        }
    }

    /// Wakes every live node of every pool of the cell: each admits chains under the cell's grant roots.
    async fn push_grant_roots(&self, version: u64) {
        let now = rtdb_cell_registers::timing::wall_millis(self.wall.as_ref());
        let request = peer::Request::RootsRotated { version };
        let addresses: Vec<_> = self
            .edge
            .membership()
            .pools()
            .iter()
            .flat_map(|view| view.live_nodes(now).map(|node| node.record.addr().to_owned()).collect::<Vec<_>>())
            .collect();
        let request = &request;
        stream::iter(addresses)
            .map(|address| async move {
                logkeeper_effects::within(self.dialer.monotonic().as_ref(), ROOT_NOTIFY_TIMEOUT, self.dialer.request(&address, request)).await
            })
            .buffer_unordered(ROOT_NOTIFIERS)
            .for_each(|_| async {})
            .await;
    }

    async fn bound(&self, name: &str) -> Result<Option<(Pool, Db)>> {
        self.registers().control_records().bound_database(&self.control.cell, name).await
    }
}

fn require_founder_id(founder: Db) -> Result<()> {
    let (hi, lo) = founder.0.as_u64_pair();
    if !control_step::database_id_nonzero(hi, lo) {
        return Err(Anomaly::from_code(rtdb_head_look::errors::DATABASE_ID, "A founder must have a nonzero database ID"));
    }
    Ok(())
}

/// The incident that `evidence` records, with what an operator verified of it so far.
fn recorded_incident(
    db: Db, evidence: rtdb_cell_registers::records::QuarantineEvidenceRecord, verified_through: Option<u64>,
) -> Result<QuarantineRecord> {
    let status = match verified_through {
        Some(through) => QuarantineStatus::Verified(QuarantineBound {
            through, seal: evidence.held.clone().ok_or_else(|| rtdb_cell_registers::standing::quarantined(db))?,
        }),
        None => QuarantineStatus::Pending,
    };
    Ok(QuarantineRecord { genesis: evidence.genesis, held: evidence.held, sent: evidence.sent, status })
}

fn unexpected_outcome(outcome: &LifecycleOutcome) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::ACT_OUTCOME, format!("The pool answered {outcome:?}; retry"))
}

fn unexpected_read(answer: &LifecycleReadAnswer) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::READ_ANSWER, format!("Unexpected lifecycle read answer: {answer:?}"))
}

/// The control process answers the operator API.
pub struct ControlHandler {
    pub plane: Arc<ControlPlane>,
}

impl ControlHandler {
    async fn create_database(&self, peer: Certified, order: ReceiptKey, request: DatabaseCreate) -> Result<LifecycleOutcome> {
        let pool = rtdb_cell_registers::pool_name::data_pool(peer.scope.pool())?;
        self.plane.require_live_node(&peer, &pool).await?;
        let now = rtdb_cell_registers::timing::wall_millis(self.plane.wall.as_ref());
        request.admit(&self.plane.desk, pool, NodeId::new(peer.node.to_string()), &order, now).await
    }

    async fn receipt_birth(&self, peer: Certified, caller: KeyCaller, key: BoundedIdentity) -> Result<Option<ReceiptBirth>> {
        let pool = rtdb_cell_registers::pool_name::data_pool(peer.scope.pool())?;
        self.plane.require_live_node(&peer, &pool).await?;
        let cell = self.plane.desk.cell();
        let records = self.plane.desk.records();
        records.require_active_authority_cut(cell).await.map_err(Anomaly::with_prior_use_unknown)?;
        let desk = &self.plane.desk;
        let holder = desk.key_holder(caller, key, self.plane.chain_judge(&pool)).await.map_err(Anomaly::with_prior_use_unknown)?;
        let birth = records.receipt_birth(cell, holder.owner()).await?;
        desk.told_birth(&holder, &pool, birth).await.map_err(Anomaly::with_prior_use_unknown)
    }

    async fn bind_receipt_birth(&self, peer: Certified, caller: KeyCaller, key: BoundedIdentity, birth: ReceiptBirth) -> Result<ReceiptBirth> {
        let pool = rtdb_cell_registers::pool_name::data_pool(peer.scope.pool())?;
        self.plane.require_live_node(&peer, &pool).await?;
        let cell = self.plane.desk.cell();
        let records = self.plane.desk.records();
        records.require_active_authority_cut(cell).await.map_err(Anomaly::with_prior_use_unknown)?;
        let desk = &self.plane.desk;
        let holder = desk.key_holder(caller, key, self.plane.chain_judge(&pool)).await.map_err(Anomaly::with_prior_use_unknown)?;
        holder.require_covered(&birth)?;
        let now = rtdb_value::timestamp::Timestamp(self.plane.wall.now().as_micros());
        let bound = records.bind_receipt_birth(cell, holder.owner().clone(), birth, &pool, now).await?;
        desk.told_birth(&holder, &pool, Some(bound)).await.map_err(Anomaly::with_prior_use_unknown)?.ok_or_else(unknown_birth)
    }

    /// The bindings deleted by this step, and the bound through which every expired one is gone.
    async fn reclaim_receipt_births(&self, peer: Certified, witness: ForkTimeWitness, limit: u32) -> Result<(u64, Option<i64>)> {
        let pool = rtdb_cell_registers::pool_name::data_pool(peer.scope.pool())?;
        self.plane.require_live_node(&peer, &pool).await?;
        let cell = self.plane.desk.cell();
        let records = self.plane.desk.records();
        let authority = records.active_authority_incarnation(cell).await?;
        let witness = self.plane.believed(witness)?;
        let bound = control_step::reclaim_births_bound(limit, rtdb_cell_registers::records::MAX_RECEIPT_BIRTH_SWEEP_PAGE);
        let target_policy = TargetClockPolicy::CellWide(self.plane.acquire_clock_policy().await?);
        let _turn = self.plane.reclamation_turn.lock().await;
        let is_leader = bound > 0 && self.plane.reclamation_leader_authority().await? == Some(authority);
        if control_step::reclaim_births_can_run(bound, is_leader) {
            let outcome = records
                .reclaim_expired_receipt_births_owned(
                    cell,
                    self.plane.as_ref(),
                    Some(authority),
                    rtdb_cell_registers::records::BirthFloorAdvanceEvidence::Witness { witness, target_policy },
                    bound,
                    bound,
                    true,
                )
                .await?;
            let swept = records.receipt_birth_snapshot(cell).await?.and_then(|sample| sample.swept_through);
            return Ok((outcome.deleted as u64, swept.map(|bound| bound.as_micros())));
        }
        Err(crate::lifecycle::dispatch_unavailable())
    }

    async fn create_placed(
        &self, peer: Certified, order: ReceiptKey, request: PlacedCreate, proof: CallerProof,
    ) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let pool = rtdb_cell_registers::pool_name::data_pool(peer.scope.pool())?;
        self.plane.require_live_node(&peer, &pool).await?;
        self.plane.create_placed(order, request, &proof, (&pool, NodeId::new(peer.node.to_string()))).await
    }

    async fn attach_placed(&self, peer: Certified, request: PlacedAttach) -> std::result::Result<LifecycleOutcome, OrderRefused> {
        let pool = rtdb_cell_registers::pool_name::data_pool(peer.scope.pool())?;
        self.plane.require_live_node(&peer, &pool).await?;
        self.plane.attach_placed(request, (&pool, NodeId::new(peer.node.to_string()))).await
    }

    async fn append_routes(&self, peer: Certified, pool: Pool, request: JournalRequest) -> Result<JournalReply> {
        let refused = || Anomaly::from_code(rtdb_cell_registers::errors::CONTROL_CERTIFICATE, "The route appender caller is not a live control member");
        let is_control = peer.scope.is_control();
        if !is_control {
            return Err(refused());
        }
        rtdb_cell_registers::pool_name::data_pool(pool.as_str())?;
        let desk = &self.plane.desk;
        let admitted = Membership::admits_control(desk.records(), desk.cell(), self.plane.wall.as_ref(), &peer).await?;
        if !control_step::append_routes_peer_admitted(is_control, admitted) {
            return Err(refused());
        }
        self.plane.route_appender.local(pool, request).await
    }

    async fn dispose_registers(&self, peer: Certified, key: String) -> Result<()> {
        let (pool, node) = (Pool::new(peer.scope.pool()), NodeId::new(peer.node.to_string()));
        let requester = crate::disposal::DisposalRequester { pool: &pool, node: &node };
        let now = rtdb_cell_registers::timing::wall_millis(self.plane.wall.as_ref());
        let registers = self.plane.registers();
        let heads = crate::disposal::HeadRegisters::new(self.plane.control.cell.clone(), Arc::clone(&self.plane.heads), registers.control_records());
        let membership = self.plane.membership();
        crate::disposal::RegisterDisposer(registers)
            .fire_register_disposal(&self.plane.control.cell, &requester, membership.as_ref(), &heads, now, &key)
            .await
    }

    async fn verify_fork_claim_reservation(&self, pool: Pool, db: Db, name: Option<String>, reservation: Pool) -> Result<()> {
        use rtdb_cell_registers::records::ForkDisposition;
        let records = self.plane.desk.records();
        let cell = self.plane.desk.cell();
        let disposition = records.fork_disposition(&reservation, db).await?;
        if !disposition.is_some_and(|disposition| match disposition.value {
            ForkDisposition::Attaching { binding } | ForkDisposition::Attached { binding, .. } => binding.name == name,
            ForkDisposition::Claimed { .. } | ForkDisposition::Ended { .. } | ForkDisposition::Expired | ForkDisposition::Discarding { .. } | ForkDisposition::Discarded { .. } => false,
        }) || records.birth_pool(cell, db).await?.as_ref() != Some(&pool) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACCESS_DENIED, "No matching fork publication belongs to this pool and database"));
        }
        Ok(())
    }

    async fn claim_route(&self, peer: Certified, name: Option<String>, db: Db, vacant: bool) -> Result<()> {
        let pool = Pool::new(peer.scope.pool());
        let records = self.plane.desk.records();
        let cell = self.plane.desk.cell();
        self.plane.require_live_node(&peer, &pool).await?;
        if let Some(reservation) = records.named(cell, db).await?.and_then(|birth| birth.value.fork_reservation_pool) {
            self.verify_fork_claim_reservation(pool.clone(), db, name.clone(), reservation).await?;
        } else if name.is_none() {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACCESS_DENIED, "No unnamed fork reservation belongs to this database"));
        }
        let Some(name) = name else {
            return records.publish_unnamed_route(cell, &pool, db).await;
        };
        DatabaseName::parse(&name)?;
        let binding = records.name(&pool, &name).await?;
        if binding.as_ref().and_then(|bound| bound.value.serving()).is_some_and(|bound| bound != db) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::MOVE_CONFLICT, "The pool name binds another database"));
        }
        let effective_vacant = control_step::claim_route_vacant(vacant, binding.is_none());
        records.claim_route(self.plane.desk.cell(), &name, &pool, db, effective_vacant).await
    }

    async fn succeed_route(&self, peer: Certified, name: String, lost: Db, successor: Db) -> Result<()> {
        let pool = Pool::new(peer.scope.pool());
        let records = self.plane.desk.records();
        self.plane.require_live_node(&peer, &pool).await?;
        DatabaseName::parse(&name)?;
        if records.name(&pool, &name).await?.and_then(|bound| bound.value.serving()) != Some(successor) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::MOVE_CONFLICT, "The pool name does not bind the successor"));
        }
        records.succeed_route(self.plane.desk.cell(), &pool, &name, lost, successor).await
    }

}

fn boxed_send<'a, T>(
    future: impl std::future::Future<Output = T> + Send + 'a,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>> {
    Box::pin(future)
}

impl ControlHandler {
    fn answer_or_refused<T>(result: Result<T>, map: impl FnOnce(T) -> Answer) -> Answer {
        match result {
            Ok(value) => map(value),
            Err(error) => Answer::refused(&error),
        }
    }

    async fn handle_birth_or_policy(&self, peer: Certified, request: peer::Request) -> Answer {
        match request {
            peer::Request::CreateDatabase { order, request } => Self::answer_or_refused(boxed_send(self.create_database(peer, order, request)).await, Answer::Acted),
            peer::Request::ReadReceiptBirth { caller, key } => Self::answer_or_refused(self.receipt_birth(peer, caller, key).await, Answer::ReceiptBirth),
            peer::Request::BindReceiptBirth { caller, key, birth } => Self::answer_or_refused(self.bind_receipt_birth(peer, caller, key, birth).await, |b| Answer::ReceiptBirth(Some(b))),
            peer::Request::RegisterReceiptPolicy(bounds) => Self::answer_or_refused(self.plane.register_receipt_policy(peer, bounds).await, |()| Answer::Done),
            peer::Request::ReclaimReceiptBirths { witness, limit } => Self::answer_or_refused(self.reclaim_receipt_births(peer, witness, limit).await, |(deleted, swept_through_micros)| Answer::ReceiptBirthsReclaimed { deleted, swept_through_micros }),
            peer::Request::CreatePlaced { order, request, proof } => match boxed_send(self.create_placed(peer, order, request, proof)).await {
                Ok(outcome) => Answer::Acted(outcome),
                Err(refused) => Answer::order_refused(refused),
            },
            _ => Answer::refused(&Anomaly::from_code(rtdb_cell_registers::errors::NOT_A_NODE, "Control expects a process request")),
        }
    }

    async fn handle_route_or_disposal(&self, peer: Certified, request: peer::Request) -> Answer {
        match request {
            peer::Request::AttachPlaced(request) => match boxed_send(self.attach_placed(peer, request)).await {
                Ok(outcome) => Answer::Acted(outcome),
                Err(refused) => Answer::order_refused(refused),
            },
            peer::Request::AppendRoutes { pool, request } => Self::answer_or_refused(boxed_send(self.append_routes(peer, pool, request)).await, Answer::RoutesAppended),
            peer::Request::DisposeRegisters { key } => match boxed_send(self.dispose_registers(peer, key)).await {
                Ok(()) => Answer::Done,
                Err(error) => Answer::refused(&error),
            },
            other => self.handle_route_claim_or_rotate(peer, other).await,
        }
    }

    async fn handle_route_claim_or_rotate(&self, peer: Certified, request: peer::Request) -> Answer {
        match request {
            peer::Request::ClaimRoute { name, db, vacant } => Self::answer_or_refused(boxed_send(self.claim_route(peer, name, db, vacant)).await, |()| Answer::Done),
            peer::Request::SucceedRoute { name, lost, successor } => Self::answer_or_refused(boxed_send(self.succeed_route(peer, name, lost, successor)).await, |()| Answer::Done),
            _ => Answer::refused(&Anomaly::from_code(rtdb_cell_registers::errors::NOT_A_NODE, "Control expects a process request")),
        }
    }
}

#[async_trait]
impl Handler for ControlHandler {
    async fn handle(&self, request: peer::Request, mut channel: CellChannel) {
        let peer = channel.peer().clone();
        let answer = match request {
            peer::Request::CreateDatabase { .. }
            | peer::Request::ReadReceiptBirth { .. }
            | peer::Request::BindReceiptBirth { .. }
            | peer::Request::RegisterReceiptPolicy(_)
            | peer::Request::ReclaimReceiptBirths { .. }
            | peer::Request::CreatePlaced { .. } => self.handle_birth_or_policy(peer, request).await,
            other => self.handle_route_or_disposal(peer, other).await,
        };
        let _ = peer::write_frame(&mut channel, &answer).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_whose_time_ran_out_does_not_blame_the_node_that_was_asked_last() {
        let clock = rtdb_effects::system::monotonic();
        let failure = || Some(unexpected_peer_read());
        let open = DispatchBudget::within(&clock, Duration::from_secs(3_600));
        assert_eq!(none_answered(failure(), &open).code, unexpected_peer_read().code);
        assert_eq!(none_answered(None, &open).code, dispatch_unavailable().code);
        let over = DispatchBudget::within(&clock, Duration::ZERO);
        assert_eq!(none_answered(failure(), &over).code, dispatch_unavailable().code);
    }

    fn admitted(node: u8, key: u8) -> AdminCall {
        let cell = CellName::try_from("cell-one".to_owned()).unwrap();
        let actor = rtdb_trust::operator::OperatorActor::fixture(cell.clone(), format!("ops-{node}"), [key; 32], WallTime::from_micros(2_000_000));
        let request = Request::Move { name: "orders".into(), to_pool: Pool::new("blue") };
        let accepted = rtdb_domain::principal_revocation::PrincipalRevocations::empty(cell.to_string());
        let permit = rtdb_trust::operator::authorize(
            &cell, actor, administration::operation(&request).unwrap(), &accepted, WallTime::from_micros(1_000_000),
        ).unwrap();
        AdminCall::admit(permit)
    }

    #[test]
    fn admin_uses_one_certified_caller_for_the_move_and_its_receipt() {
        use rtdb_domain::tenant::TenantMember;

        let now = WallTime::from_micros(1_000_000);
        let (operator, other) = (admitted(0x81, 0x51), admitted(0x82, 0x51));
        use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
        let runtime = || DeterministicEffects::new(Seed(33), FaultPlan::empty()).unwrap();
        let ports = runtime().effects();
        let (_, receipt) = operator.receipt_key(now, ports.entropy().as_ref()).unwrap();
        let (_, replay) = operator.receipt_key(now, runtime().effects().entropy().as_ref()).unwrap();
        assert_eq!(receipt.key, replay.key);
        assert_ne!(receipt.key, operator.receipt_key(now, ports.entropy().as_ref()).unwrap().1.key);
        assert_eq!(receipt.principal, operator.caller.principal());
        assert_ne!(receipt.principal, other.caller.principal());
        rtdb_register_schema::register::check_component(&receipt.principal).unwrap();
        let cell = CellName::try_from("cell-one".to_owned()).unwrap();
        let audience = operator.audience(None).unwrap();
        assert!(audience.admits(&cell, TenantMember::CapabilityKey { cell: &cell, key_digest: [0x51; 32] }));
        assert!(!audience.admits(&cell, TenantMember::Local { subject: "operator", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }));
        assert_eq!(admitted(0x81, 0x52).caller, operator.caller);
        assert!(operator.receipt_key(WallTime::from_micros(2_000_000), ports.entropy().as_ref()).is_err());
    }

    #[test]
    fn missing_terminal_evidence_is_retryable_through_the_lifecycle() {
        use rtdb_value::error::{Code, Kind, Retry, TERMINAL_UNSEALED, UnavailableKind};

        let missing = Anomaly::from_code(Code::new(TERMINAL_UNSEALED, Kind::Unavailable(UnavailableKind::TerminalUnsealed)), "");
        assert_eq!(missing.retry(), Retry::Now);
    }

    #[tokio::test]
    async fn a_move_between_pools_of_different_storage_domains_is_refused() {
        let registers = DueStore::in_memory();
        let (blue, also_blue, green, unstarted) = (Pool::new("blue"), Pool::new("blue2"), Pool::new("green"), Pool::new("idle"));
        let records = ControlRecords::on(registers.directory().shared().clone());
        records.bind_pool_domain(&blue, &rtdb_identity::issuer_records::StorageBinding::in_memory("d1")).await.unwrap();
        records.bind_pool_domain(&also_blue, &rtdb_identity::issuer_records::StorageBinding::in_memory("d1")).await.unwrap();
        records.bind_pool_domain(&green, &rtdb_identity::issuer_records::StorageBinding::in_memory("d2")).await.unwrap();
        records.require_same_move_domain(&blue, &also_blue).await.unwrap();
        assert_eq!(records.require_same_move_domain(&blue, &green).await.unwrap_err().code.name, "rtdb.multi/move-domain");
        let unknown = records.require_same_move_domain(&blue, &unstarted).await.unwrap_err();
        assert_eq!((unknown.category(), unknown.code.name), (rtdb_value::error::AnomalyCategory::Unavailable, "rtdb.multi/pool-domain-unknown"));
    }

    #[test]
    fn default_history_policy_matches_storage() {
        let policy = HistoryPolicy::default();
        assert_eq!(policy.max_window(), rtdb_history::history_pin::MAX_HISTORY_WINDOW);
        assert_eq!(policy.resolve(None).unwrap(), rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW);
    }

    #[test]
    fn history_policy_defaults_and_caps_windows() {
        let day = Duration::from_secs(86_400);
        let one_day = HistoryPolicy::new(day, day).unwrap();
        let standard = HistoryPolicy::default();
        assert_eq!(one_day.resolve(None).unwrap(), day);
        assert_eq!(standard.resolve(None).unwrap(), 7 * day);
        assert_eq!(standard.resolve(Some(35 * day)).unwrap(), 35 * day);
        assert_eq!(one_day.resolve(Some(2 * day)).unwrap_err().code.name, "rtdb.multi/history-window");
    }
}

struct ControlAppendAuthority {
    records: ControlRecords,
    dialer: Dialer,
    instance: Uuid,
    wall: Arc<dyn WallClock>,
}

impl ControlAppendAuthority {
    async fn leader(&self, pool: &Pool) -> Result<rtdb_cell_membership::membership::ControlMember> {
        Membership::resolve_control(&self.records, self.wall.as_ref(), ControlQuery::Ranked(ControlRank::RouteAppender(pool.as_str())))
            .await?.into_iter().next().ok_or_else(|| {
                Anomaly::from_code(rtdb_cell_registers::errors::ROUTE, format!("The route journal of {pool} changed lifecycle tenure; retry"))
            })
    }

    fn is_own(&self, leader: &rtdb_cell_membership::membership::ControlMember) -> bool {
        *leader.node() == NodeId::new(self.dialer.identity().node().to_string()) && leader.instance() == self.instance
    }
}

#[async_trait::async_trait]
impl rtdb_cell_registers::records::RouteAppendAuthority for ControlAppendAuthority {
    async fn owns(&self, pool: &Pool) -> Result<bool> {
        Ok(self.is_own(&self.leader(pool).await?))
    }

    async fn dispatch(&self, pool: &Pool, request: JournalRequest) -> Result<rtdb_cell_registers::records::AppendDispatch> {
        let leader = self.leader(pool).await?;
        if self.is_own(&leader) {
            return Ok(rtdb_cell_registers::records::AppendDispatch::Local(request));
        }
        let request = peer::Request::AppendRoutes { pool: pool.clone(), request };
        match self.dialer.request_control_member(&self.records, &leader, &request).await? {
            peer::Answer::RoutesAppended(reply) => Ok(rtdb_cell_registers::records::AppendDispatch::Forwarded(reply)),
            peer::Answer::Refused(error) => Err(error),
            _ => Err(Anomaly::from_code(rtdb_cell_registers::errors::ROUTE, "The control peer did not answer the route appender request")),
        }
    }
}
