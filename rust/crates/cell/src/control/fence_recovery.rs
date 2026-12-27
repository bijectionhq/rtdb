//! Constructs the recovery census from durable home heads and dispatches pool work as control.
//! Serves the operator's lineage rebuild, census read and member disposal on the authenticated HTTP/2 operator
//! listener, each under one permit for the exact lineage it names.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fence_recovery_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fence_recovery_w33_step;

use std::collections::{BTreeMap, BTreeSet};

use logkeeper_contract::{CellId, DbId, DbRef, Head, Lsn, PoolId, Refusal};
use rtdb_log::scoped_head::{CensusHead, DamagedHead, HeadCensus, HeadObservation};
use rtdb_trust::operator::{OperatorActor, OperatorEffect, OperatorOperation, OperatorTarget, Permit};
use rtdb_typed::fence::{FenceAuthority, FenceNamespace, FenceRegister, LineageStamp};
use rtdb_value::coord::DatabaseId;
use serde::Serialize;

use rtdb_cell_records::fences::{FenceEnrollment, FenceEnrollments, FenceLineages, invalid_record, registers_unavailable};
use rtdb_cell_records::fences::set_aside::{LedgerMark, Place, Seen, place};
use rtdb_cell_records::records::HoldStatement;
use rtdb_cell_records::standing::{SuspensionId, SuspensionParty};
use rtdb_cell_records::fences::census::{
    CensusMember, CensusPage, DisposalKind, DisposalReceipt, DisposalStep, FenceCensus, FenceRebuildIdentity, MemberDisposal,
    MemberEnd, MemberStanding,
    census_unsettled,
};
use crate::fence_rebuild::{
    FenceHome, FenceHomePresence, FenceLedgerListing, FenceRebuildOutcome, FenceRebuildPools, FenceRebuilder, MarkedLedgers, SetAside,
};
use crate::fence_recovery_wire::{FenceRecoveryAnswer, FenceRecoveryRequest};
use crate::head_evidence::member_end;
use rtdb_cell_membership::membership::{HomeWriter, MemberStatus};

use super::member_step::{MemberWork, Seen as SeenMember, member_work};
use super::*;
use crate::passes::{Due, Job, Unfinished, run_job, ticks};

pub(super) const FENCE_RECOVERY_BUDGET: Duration = Duration::from_secs(30 * 60);
const RECOVERY_HEAD_READS: usize = 32;
const OPEN_REBUILDS_EVERY: Duration = Duration::from_secs(5 * 60);

/// Tells an operator of each fence rebuild that began and that no call works on any more. Only the operator can go on with
/// it, by the same rebuild identity, and another process or person may not know that identity.
struct OpenRebuilds<'a> {
    plane: &'a ControlPlane,
    ticks: tokio::time::Interval,
    since: Unfinished<Uuid>,
}

impl Job for OpenRebuilds<'_> {
    async fn due(&mut self) -> Due {
        self.ticks.tick().await;
        Due::Pass
    }

    async fn pass(&mut self) {
        let plane = self.plane;
        let lineages = FenceLineages::new(plane.registers().directory().shared().objects().clone(), plane.desk.cell().clone());
        let open = match lineages.open_rebuilds().await {
            Ok(open) => open,
            Err(error) => {
                tracing::warn!(code = %error.code, "Could not scan for unfinished fence rebuilds");
                return;
            }
        };
        for rebuild in self.since.left(&open, rtdb_cell_records::timing::wall_millis(plane.wall.as_ref())) {
            tracing::error!(target: "rtdb::incident", %rebuild,
                "A fence rebuild began and is not published. The cell refuses every use of its lineage until an operator repeats \
                 the rebuild under the same identity");
        }
    }
}

/// One operator fence rebuild request, digested into its permit's exact operation.
#[derive(Serialize)]
enum OperatorFenceRequest<'a> {
    Rebuild { identity: &'a FenceRebuildIdentity, limit: usize },
    Read { rebuild: Uuid, after: Option<DatabaseId>, limit: usize },
    Dispose { rebuild: Uuid, database: DatabaseId, caller_label: &'a [u8], order: Option<&'a CensusDrop> },
}

fn fence_operation(identity: &FenceRebuildIdentity, request: &OperatorFenceRequest<'_>) -> OperatorOperation {
    let effect = match request {
        OperatorFenceRequest::Rebuild { .. } | OperatorFenceRequest::Dispose { .. } => OperatorEffect::Write,
        OperatorFenceRequest::Read { .. } => OperatorEffect::Read,
    };
    #[allow(clippy::expect_used, reason = "The variants of a request are strings, numbers and lists, which JSON always takes. A digest of nothing would let one permit pass for another request.")]
    let canonical = serde_json::to_vec(request).expect("an operator fence request always encodes");
    OperatorOperation {
        target: OperatorTarget::FenceLineage { actor: identity.actor.digest(), lineage: identity.lineage.as_str().to_owned() },
        effect,
        request: Sha256::new_with_prefix(b"rtdb.authz/operator-fence-rebuild/v1\0").chain_update(canonical).finalize().into(),
    }
}

/// The order that drops a frozen census member. `writer_epoch` is the epoch at which the census reports it frozen, so the
/// owner of the legal holds looked at them after the freeze.
#[derive(Clone, Debug, Serialize)]
pub struct CensusDrop {
    pub writer_epoch: std::num::NonZeroU64,
    pub holds: HoldStatement,
}

/// An expired reservation is still open until its pool fences the slot. Once disposal forgets the pool, only
/// the permanent record of that fence can settle the member.
#[derive(Debug, PartialEq, Eq)]
enum ReservationHome {
    Pool(Pool),
    RetiredFork,
}

async fn reservation_home(records: &ControlRecords, cell: &Cell, db: Db) -> Result<ReservationHome> {
    use rtdb_cell_records::records::UnbornBirth;
    if let Some(route) = records.read_route(cell, db).await? {
        return Ok(ReservationHome::Pool(route.value.pool));
    }
    if let Some(pool) = records.named(cell, db).await?.and_then(|named| named.value.fork_reservation_pool) {
        return Ok(ReservationHome::Pool(pool));
    }
    if records.unborn_birth(cell, db).await? == Some(UnbornBirth::retired_fork(db)) {
        return Ok(ReservationHome::RetiredFork);
    }
    Err(census_unsettled("The unborn member names no routed or reserved pool yet"))
}

/// How a census member has settled since the cut.
enum UnbornSettlement {
    Born { writer_epoch: u64 },
    /// With how it ended, where its head says that.
    Ended(Option<MemberEnd>),
    Retired,
}

impl UnbornSettlement {
    fn seen(&self) -> SeenMember {
        match self {
            Self::Born { .. } => SeenMember::Born,
            Self::Ended(_) => SeenMember::Ended,
            Self::Retired => SeenMember::Retired,
        }
    }
}

/// Whether a Drop was issued for a member that is recorded frozen. `None` for any other member.
fn drop_issued(disposal: &MemberDisposal) -> Option<bool> {
    let MemberDisposal::Frozen(frozen) = disposal else { return None };
    Some(frozen.drop_issued_at_millis.is_some())
}

/// The disposal that a call works on.
struct Disposing<'a> {
    census: &'a FenceCensus,
    rebuild: Uuid,
    database: DatabaseId,
    caller_label: &'a [u8],
    now: i64,
}

/// What the disposal of a member found or did, before it is recorded.
enum MemberOutcome {
    Dropped { unreadable_by_micros: i64 },
    AlreadyEnded(Option<MemberEnd>),
    RetiredUnborn,
}

impl MemberOutcome {
    fn receipt(self, caller_label: &[u8], disposed_at_millis: i64) -> DisposalReceipt {
        let (kind, unreadable_by_micros, end) = match self {
            Self::Dropped { unreadable_by_micros } => (DisposalKind::Dropped, Some(unreadable_by_micros), None),
            Self::AlreadyEnded(end) => (DisposalKind::AlreadyEnded, None, end),
            Self::RetiredUnborn => (DisposalKind::RetiredUnborn, None, None),
        };
        DisposalReceipt { kind, unreadable_by_micros, caller_label: caller_label.to_vec(), disposed_at_millis, end }
    }
}

impl ControlPlane {
    fn fence_census(&self) -> FenceCensus {
        FenceCensus::new(self.registers().directory().shared().objects().clone(), self.desk.cell().clone())
    }

    /// Admits one operator fence operation under the cell's accepted terminal revocations.
    async fn admit_fence_operator(&self, operator: OperatorActor, operation: OperatorOperation) -> Result<Permit> {
        let cell = CellName::try_from(self.control.cell.as_str().to_owned())?;
        self.desk.records().claim_with_terminal_revocations(&self.control.cell, |current| {
            rtdb_trust::operator::authorize(&cell, operator, operation, current, self.wall.now())
        }).await
    }

    /// Advances the same permit against a fresh observation before releasing a successful answer.
    async fn release_fence_operator<T>(&self, permit: &Permit, answer: Result<T>) -> Result<T> {
        let answer = answer?;
        behind_what_stands(permit.writes(), self.advance_operator(permit).await)?;
        Ok(answer)
    }

    /// Rebuilds one declared-lost fence lineage for the operator and answers the first page of its frozen census.
    /// A retry under the same rebuild identity observes or resumes the same rebuild; an identity bound to another
    /// lineage is refused.
    pub async fn rebuild_fence_lineage(
        &self, operator: OperatorActor, identity: FenceRebuildIdentity, limit: usize,
    ) -> Result<(FenceRebuildOutcome, CensusPage)> {
        let request = OperatorFenceRequest::Rebuild { identity: &identity, limit };
        let permit = self.admit_fence_operator(operator, fence_operation(&identity, &request)).await?;
        let budget = &DispatchBudget::within(self.dialer.monotonic(), FENCE_RECOVERY_BUDGET);
        let answer = async {
            let outcome = self.rebuild_fence_registers(&identity, budget).await?;
            let page = self.fence_census().page(identity.rebuild, None, limit).await?;
            Ok::<_, Anomaly>((outcome, page))
        }.await;
        self.release_fence_operator(&permit, answer).await
    }

    /// Reports the fence rebuilds that their call left. Every control process does this.
    pub(super) async fn report_open_rebuilds(&self) {
        let job = OpenRebuilds { plane: self, ticks: ticks(OPEN_REBUILDS_EVERY), since: Unfinished::told_after(FENCE_RECOVERY_BUDGET) };
        run_job(job, std::future::pending()).await;
    }

    /// Reads one page of a rebuild's census and receipts by rebuild identity. It changes nothing.
    pub async fn read_fence_rebuild(
        &self, operator: OperatorActor, rebuild: Uuid, after: Option<DatabaseId>, limit: usize,
    ) -> Result<CensusPage> {
        let census = self.fence_census();
        let identity = census.identity(rebuild).await?;
        let request = OperatorFenceRequest::Read { rebuild, after, limit };
        let permit = self.admit_fence_operator(operator, fence_operation(&identity, &request)).await?;
        let answer = census.page(rebuild, after, limit).await;
        self.release_fence_operator(&permit, answer).await
    }

    /// Disposes one member of a frozen census in two calls and records its first receipt.
    /// The call without an `order` suspends a born member as it is now and records it frozen. The lost ledger may have been
    /// the only place that recorded a hold, so the owner of the holds reads them again then. The call with an `order` drops
    /// the member at that epoch and records what the owner decided. The census reports a member that waits for the decision,
    /// and no other member waits for it.
    /// An identical retry under the same rebuild, database and caller label returns the first receipt; another label is
    /// refused.
    pub async fn dispose_fence_rebuild_member(
        &self, operator: OperatorActor, rebuild: Uuid, database: DatabaseId, caller_label: Vec<u8>, order: Option<CensusDrop>,
    ) -> Result<(FenceRebuildIdentity, CensusMember)> {
        if let Some(order) = &order { order.holds.require_dropped(Db(database.uuid()))?; }
        let census = self.fence_census();
        let identity = census.identity(rebuild).await?;
        let request = OperatorFenceRequest::Dispose { rebuild, database, caller_label: &caller_label, order: order.as_ref() };
        let permit = self.admit_fence_operator(operator, fence_operation(&identity, &request)).await?;
        let answer = self.dispose_member(&census, rebuild, database, &caller_label, order.as_ref()).await;
        self.release_fence_operator(&permit, answer.map(|member| (identity, member))).await
    }

    async fn rebuild_fence_registers(&self, identity: &FenceRebuildIdentity, budget: &DispatchBudget) -> Result<FenceRebuildOutcome> {
        if budget.expired() { return Err(registers_unavailable()); }
        let store = self.registers().directory().shared().objects();
        let cell = self.desk.cell();
        let lineages = FenceLineages::new(store.clone(), cell.clone());
        let directory = FenceEnrollments::new(store.clone(), cell.clone());
        let census = self.fence_census();
        let pools = PoolRecovery { plane: self, budget };
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        FenceRebuilder { lineages: &lineages, directory: &directory, census: &census, pools: &pools }
            .rebuild_declared_loss(identity, now).await
    }

    async fn dispose_member(
        &self, census: &FenceCensus, rebuild: Uuid, database: DatabaseId, caller_label: &[u8], order: Option<&CensusDrop>,
    ) -> Result<CensusMember> {
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        let member = match census.begin_disposal(rebuild, database, caller_label).await? {
            DisposalStep::Settled(member) => return Ok(member),
            DisposalStep::Run(member) => member,
        };
        let frozen = drop_issued(&member.disposal);
        let disposing = Disposing { census, rebuild, database, caller_label, now };
        match self.settle_standing(database, member.standing, frozen).await? {
            Some(place) => self.dispose_settled(&disposing, order, frozen, place).await,
            None => census.settle_disposal(rebuild, database, MemberOutcome::RetiredUnborn.receipt(caller_label, now)).await,
        }
    }

    /// The pool of a member and how it has settled since the cut, or `None` for a retired reservation, which has neither.
    async fn settle_standing(
        &self, database: DatabaseId, standing: MemberStanding, frozen: Option<bool>,
    ) -> Result<Option<(Pool, UnbornSettlement)>> {
        let (records, cell, db) = (self.desk.records(), self.desk.cell(), Db(database.uuid()));
        let pool = match standing {
            MemberStanding::Ended { pool } => {
                let end = self.end_since_cut(database, &pool).await?;
                return Ok(Some((pool, UnbornSettlement::Ended(end))));
            }
            MemberStanding::Routed { pool, .. } | MemberStanding::Unrouted { pool, .. } => {
                let routed = records.read_route(cell, db).await?.map(|route| route.value.pool);
                fence_recovery_w33_step::pool_now(routed, pool)
            }
            MemberStanding::Unborn => match reservation_home(records, cell, db).await? {
                ReservationHome::Pool(pool) => pool,
                ReservationHome::RetiredFork if fence_recovery_w33_step::may_be_unborn(frozen) => return Ok(None),
                ReservationHome::RetiredFork => return Err(invalid_record()),
            },
            // `begin_disposal` refused it.
            MemberStanding::Damaged { .. } => return Err(invalid_record()),
        };
        let settled = self.member_settlement(database, pool.clone()).await?;
        Ok(Some((pool, settled)))
    }

    async fn dispose_settled(
        &self, disposing: &Disposing<'_>, order: Option<&CensusDrop>, frozen: Option<bool>,
        (pool, settled): (Pool, UnbornSettlement),
    ) -> Result<CensusMember> {
        let &Disposing { census, rebuild, database, caller_label, now } = disposing;
        let (ordered, seen) = (fence_recovery_w33_step::drop_ordered(frozen), settled.seen());
        let outcome = match (member_work(ordered, order.is_some(), seen), order, settled) {
            (MemberWork::Drop, Some(order), _) => {
                // An ended head may be this disposal's own Drop, whose answer was lost. The Drop's receipt says so.
                let issued = census.order_drop(rebuild, database, caller_label, order.writer_epoch.get(), now).await?;
                self.drop_census_member(rebuild, database, pool, order, caller_label, issued).await?
            }
            (MemberWork::Freeze, _, UnbornSettlement::Born { writer_epoch }) => {
                let (frozen, fence) = self.freeze_census_member(rebuild, database, pool, writer_epoch, now).await?;
                return census.record_frozen(rebuild, database, caller_label, frozen, fence, now).await;
            }
            (MemberWork::AskOrder, ..) => {
                return Err(census_unsettled("The member's Drop was ordered. Repeat it with its order"));
            }
            (MemberWork::AlreadyEnded, _, UnbornSettlement::Ended(end)) => MemberOutcome::AlreadyEnded(end),
            (MemberWork::RetiredUnborn, ..) => MemberOutcome::RetiredUnborn,
            // The contract of the step leaves none of these.
            (MemberWork::Drop | MemberWork::Freeze | MemberWork::AlreadyEnded, ..) => return Err(invalid_record()),
        };
        census.settle_disposal(rebuild, database, outcome.receipt(caller_label, now)).await
    }

    /// Suspends a born member at the writer epoch its head has now, and answers the frozen epoch and the fence. A wake that moves
    /// the head meanwhile does not matter, because a suspension freezes the head as it finds it. A repeat finds the suspension.
    async fn freeze_census_member(
        &self, rebuild: Uuid, database: DatabaseId, pool: Pool, writer_epoch: u64, now_millis: i64,
    ) -> Result<(u64, rtdb_value::coord::Version)> {
        let principal = format!("control.fence-rebuild.{}", rebuild.simple());
        let caller = CallerScope::Control { principal: principal.clone() };
        let key = ReceiptKey {
            issued_at_millis: now_millis, principal: principal.clone(), key: format!("freeze-{}-{writer_epoch}", database.hex()),
        };
        self.desk.freeze_for_drop(&caller, &key, now_millis, pool, SuspensionId {
            database_id: database.uuid(), writer_epoch, retry_key: rebuild.as_bytes().to_vec(), began_by: SuspensionParty::Control { principal },
        }).await
    }

    /// Drops a member at the writer epoch it is frozen at. The Drop is refused if a resume moved that epoch, and then the
    /// member is frozen again and its holds are read again.
    /// The lifecycle receipt key is fixed by the rebuild, database and first issuance, so any control member's retry
    /// replays the same Drop.
    async fn drop_census_member(
        &self, rebuild: Uuid, database: DatabaseId, pool: Pool, order: &CensusDrop, caller_label: &[u8], issued_at_millis: i64,
    ) -> Result<MemberOutcome> {
        let db = Db(database.uuid());
        let (writer_epoch, holds) = (order.writer_epoch.get(), &order.holds);
        let principal = format!("control.fence-rebuild.{}", rebuild.simple());
        let caller = CallerScope::Control { principal: principal.clone() };
        let key = ReceiptKey { issued_at_millis, principal, key: format!("dispose-{}", database.hex()) };
        let now = rtdb_cell_records::timing::wall_millis(self.wall.as_ref());
        match self.desk.admit_scoped_drop(&caller, &key, now, pool.clone(), db, writer_epoch, caller_label.to_vec(), holds.clone(),
            // The member is gone for good, and nobody resumes it to deliver a counter. The rebuild must not wait for one.
            true,
        ).await.map_err(Anomaly::from) {
            Ok(LifecycleOutcome::Dropped { record, .. }) => Ok(MemberOutcome::Dropped { unreadable_by_micros: record.unreadable_by_micros }),
            Ok(other) => Err(unexpected_outcome(&other)),
            // The receipt is final, so the head itself must say that the member ended.
            Err(error) if error.is_gone() => match self.member_settlement(database, pool).await? {
                UnbornSettlement::Ended(end) => Ok(MemberOutcome::AlreadyEnded(end)),
                UnbornSettlement::Retired => Ok(MemberOutcome::RetiredUnborn),
                UnbornSettlement::Born { .. } => Err(census_unsettled("The member's Drop was refused while its head is live")),
            },
            Err(error) => Err(error),
        }
    }

    /// The head of a member. `pool` only addresses the read: the head is keyed by its domain and database.
    async fn member_head(&self, database: DatabaseId, pool: &Pool) -> Result<std::result::Result<HeadObservation, Refusal>> {
        let (records, cell) = (self.desk.records(), self.desk.cell());
        let cell_id = CellId::new(cell.as_str()).ok_or_else(invalid_record)?;
        let address = DbRef { cell: cell_id, pool: records.log_pool(pool).await?, db: DbId(database.uuid().as_u128()) };
        Ok(self.heads.read(&address).await)
    }

    /// How a member that had ended at the cut ended. The cut proved the end, so a head that says nothing leaves this open and
    /// stops no disposal. The receipt is final, so a read that can succeed later is an error.
    async fn end_since_cut(&self, database: DatabaseId, pool: &Pool) -> Result<Option<MemberEnd>> {
        match self.member_head(database, pool).await {
            Ok(Ok(observed)) => Ok(member_end(&observed.head.value)),
            Ok(Err(Refusal::NotFound | Refusal::RetiredUnborn { .. })) => Ok(None),
            Ok(Err(error)) => Err(rtdb_log::log_error(error)),
            Err(error) if error.retry() == Retry::Never => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// What the head of a member says.
    async fn member_settlement(&self, database: DatabaseId, pool: Pool) -> Result<UnbornSettlement> {
        match self.member_head(database, &pool).await? {
            Ok(observed) => Ok(match &observed.head.value {
                Head::Hot { .. } | Head::Cold(_) => UnbornSettlement::Born { writer_epoch: observed.writer_epoch.0 },
                ended @ Head::End { .. } => UnbornSettlement::Ended(member_end(ended)),
            }),
            Err(Refusal::RetiredUnborn { .. }) => Ok(UnbornSettlement::Retired),
            Err(Refusal::NotFound) => Err(census_unsettled("The unborn member's birth or reservation discard has not settled")),
            Err(error) => Err(rtdb_log::log_error(error)),
        }
    }
}

struct PoolRecovery<'a> {
    plane: &'a ControlPlane,
    budget: &'a DispatchBudget,
}

struct ObservedHome {
    pool: Pool,
    database: DatabaseId,
    observed: HeadObservation,
}

/// Every head of the cell that was read. One that nobody could read is an error instead.
struct ObservedHeads {
    homes: Vec<ObservedHome>,
    /// The damaged ones. The rebuild names them and uses them for nothing.
    set_aside: Vec<DamagedHead>,
}

/// Refuses a page of a directory whose next one is not behind it, so the reading of a directory ends.
fn require_next_page(next: Option<DatabaseId>, last: Option<&DatabaseId>, after: Option<DatabaseId>) -> Result<()> {
    let number = |id: DatabaseId| id.uuid().as_u128();
    if fence_recovery_w33_step::page_leads_on(next.map(number), last.copied().map(number), after.map(number)) { return Ok(()); }
    Err(invalid_record())
}

fn database_of(damaged: &DamagedHead) -> DatabaseId { DatabaseId::from_log_number(damaged.db.db.0) }

impl PoolRecovery<'_> {
    async fn address(&self, pool: &Pool, database: DatabaseId) -> Result<DbRef> {
        let cell = CellId::new(self.plane.desk.cell().as_str()).ok_or_else(invalid_record)?;
        let pool = self.plane.desk.records().log_pool(pool).await?;
        Ok(DbRef { cell, pool, db: DbId(database.uuid().as_u128()) })
    }

    async fn observed_homes(&self) -> Result<ObservedHeads> {
        let cell = CellId::new(self.plane.desk.cell().as_str()).ok_or_else(invalid_record)?;
        let keys = self.budget.run(self.plane.heads.keys()).await
            .ok_or_else(registers_unavailable)?.map_err(rtdb_log::log_error)?;
        let mut reads = stream::iter(keys).map(|key| self.census_head(cell.clone(), key)).buffered(RECOVERY_HEAD_READS);
        let (mut homes, mut set_aside) = (Vec::new(), Vec::new());
        let mut pools = BTreeMap::new();
        while let Some(read) = reads.next().await {
            match read? {
                Some(CensusHead::Read(id, observed)) => {
                    let pool = crate::decide::pool_of(&observed.head.pool);
                    self.require_registered(&mut pools, &pool, &observed.head.pool).await?;
                    homes.push(ObservedHome { pool, database: DatabaseId::from_log_number(id.0), observed });
                }
                Some(CensusHead::Damaged(damaged)) => set_aside.push(damaged),
                None => {}
            }
        }
        Ok(ObservedHeads { homes, set_aside })
    }

    /// The head at `key`, or `None` where no database was born.
    async fn census_head(&self, cell: CellId, key: String) -> Result<Option<CensusHead>> {
        let read = self.budget.run(self.plane.heads.read_key(&cell, &key)).await.ok_or_else(registers_unavailable)?;
        let seen = match &read {
            Ok(CensusHead::Read(..)) => Seen::Head,
            Ok(CensusHead::Damaged(_)) => Seen::Damaged,
            Err(Refusal::RetiredUnborn { .. } | Refusal::NotFound) => Seen::Empty,
            Err(_) => Seen::Unread,
        };
        match (place(seen), read) {
            (Place::Home | Place::SetAside, Ok(head)) => Ok(Some(head)),
            (Place::Nothing, _) => Ok(None),
            (_, Err(error)) => Err(rtdb_log::log_error(error)),
            (Place::Open, Ok(_)) => Err(registers_unavailable()),
        }
    }

    /// Refuses a head whose pool is not the one that the cell registered under this name. `pools` has the ones read so far.
    async fn require_registered(&self, pools: &mut BTreeMap<Pool, PoolId>, pool: &Pool, named: &PoolId) -> Result<()> {
        let registered = match pools.entry(pool.clone()) {
            std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::btree_map::Entry::Vacant(entry) => {
                let pool = self.budget.run(self.plane.desk.records().log_pool(pool)).await
                    .ok_or_else(registers_unavailable)??;
                entry.insert(pool)
            }
        };
        if *registered != *named { return Err(invalid_record()); }
        Ok(())
    }

    /// Adds every ledger that the directory of `home` enrolls.
    async fn enroll_directory(&self, home: &ObservedHome, namespace: FenceNamespace, found: &mut Vec<FenceEnrollment>) -> Result<()> {
        let mut after = None;
        // No page is read below the head that named this database, nor below the page before it.
        let mut through = home.observed.head.value.recorded();
        loop {
            let request = FenceRecoveryRequest::Directory { database: home.database, namespace, through, after };
            let page = self.ask_pool(&home.pool, home.database, request).await;
            if self.budget.expired() { return Err(registers_unavailable()); }
            let (read, ledgers, next) = match page {
                Ok(FenceRecoveryAnswer::Directory { through, ledgers, next }) => (through, ledgers, next),
                Ok(_) => return Err(invalid_record()),
                Err(_) => return Err(census_unsettled("A census member's directory is unreadable")),
            };
            if read < through { return Err(census_unsettled("A census member's directory is older than its head")); }
            through = read;
            require_next_page(next, ledgers.last(), after)?;
            found.extend(ledgers.into_iter().map(|ledger| FenceEnrollment { ledger, database: home.database }));
            let Some(next) = next else { return Ok(()) };
            after = Some(next);
        }
    }

    async fn ask_member(
        &self, member: &WriterPeer, request: &peer::Request,
    ) -> Result<FenceRecoveryAnswer> {
        let answer = self.plane.dialer.request_writer_peer(member, request, self.budget).await?;
        match answer {
            Answer::FenceRecovery(answer) => Ok(answer),
            Answer::Refused(error) => Err(error),
            _ => Err(invalid_record()),
        }
    }

    async fn ask_pool(&self, pool: &Pool, database: DatabaseId, request: FenceRecoveryRequest) -> Result<FenceRecoveryAnswer> {
        let key = database.hex();
        let request = peer::Request::FenceRecovery(request);
        let mut unavailable = registers_unavailable();
        let DispatchResolution::Live(targets) = self.plane.edge.resolve_dispatch(pool, &key, self.budget).await
        else { return Err(unavailable) };
        for candidate in targets.into_iter().take(CANDIDATES) {
            if self.budget.expired() { return Err(unavailable); }
            match self.ask_member(&candidate, &request).await {
                Ok(answer) => return Ok(answer),
                Err(error) => unavailable = error,
            }
        }
        Err(unavailable)
    }

    async fn ask_writer(&self, home: &FenceHome, request: FenceRecoveryRequest) -> Result<Option<FenceRecoveryAnswer>> {
        let address = self.budget.run(self.address(&home.pool, home.database)).await.ok_or_else(registers_unavailable)??;
        let head = match self.budget.run(self.plane.heads.read(&address)).await.ok_or_else(registers_unavailable)? {
            Ok(head) => head,
            Err(Refusal::NotFound | Refusal::RetiredUnborn { .. }) => return Ok(None),
            Err(error) => return Err(rtdb_log::log_error(error)),
        };
        if head.head.pool != address.pool || head.writer_epoch != home.writer_epoch { return Ok(None); }
        let Head::Hot { genesis, .. } = &head.head.value else { return Ok(None) };
        let control_pool = Pool::new(rtdb_identity::CONTROL_POOL);
        let deadline = self.budget;
        let HomeWriter::Live(member) = Membership::resolve_home_writer(
            self.plane.desk.records(), self.plane.desk.cell(), &control_pool, &home.pool,
            genesis.writer, self.plane.wall.as_ref(), deadline,
        ).await? else { return Err(registers_unavailable()) };
        self.ask_member(&member, &peer::Request::FenceRecovery(request)).await.map(Some)
    }

    async fn ledger_page(
        &self, home: &ObservedHome, namespace: FenceNamespace, through: Lsn, after: Option<DatabaseId>,
    ) -> Result<crate::fence_recovery_wire::LedgerScan> {
        let request = FenceRecoveryRequest::Ledger { database: home.database, namespace, through, after };
        let FenceRecoveryAnswer::Ledger(page) = self.ask_pool(&home.pool, home.database, request).await? else {
            return Err(invalid_record());
        };
        if !fence_recovery_step::page_covers(page.through.0, through.0) { return Err(registers_unavailable()); }
        if page.floor.is_none() && !fence_recovery_step::empty_ledger(after.is_some(), page.stamp.is_some()) {
            return Err(invalid_record());
        }
        Ok(page)
    }

    fn extend_seals(
        seen: &mut BTreeSet<DatabaseId>, after: Option<DatabaseId>, stamp: &crate::fence_recovery_wire::StampScan,
    ) -> Result<()> {
        let cursor = after.map(|id| id.uuid().as_u128());
        for id in &stamp.sealed_ids {
            let advances = fence_recovery_step::after_cursor(id.uuid().as_u128(), cursor);
            if !fence_recovery_step::accept_seal(advances, advances && seen.insert(*id)) {
                return Err(invalid_record());
            }
        }
        if let Some(next) = stamp.next {
            let last = stamp.sealed_ids.last().map(|id| id.uuid().as_u128());
            if !fence_recovery_step::cursor_valid(next.uuid().as_u128(), last) { return Err(invalid_record()); }
        }
        Ok(())
    }

    async fn ledger(&self, home: &ObservedHome, namespace: FenceNamespace, through: Lsn) -> Result<FenceLedgerListing> {
        use fence_recovery_step::StampAction;
        let mut register = FenceRegister::default();
        let mut sealed_ids = BTreeSet::new();
        let mut basis = None;
        let mut after = None;
        loop {
            let page = self.ledger_page(home, namespace, through, after).await?;
            let Some(floor) = page.floor else {
                return Ok(FenceLedgerListing { database: home.database, through: page.through, fences: register });
            };
            let stamp = match fence_recovery_step::stamp_action(after.is_some(), page.stamp) {
                StampAction::Read(stamp) => {
                    let branch = (floor, stamp.issuer, stamp.sealed_below);
                    let first = basis.get_or_insert(branch);
                    if !fence_recovery_step::same_branch(first.0 == floor, first.1 == stamp.issuer, first.2 == stamp.sealed_below) {
                        return Err(registers_unavailable());
                    }
                    Self::extend_seals(&mut sealed_ids, after, &stamp)?;
                    if let Some(next) = stamp.next {
                        after = Some(next);
                        continue;
                    }
                    Some(LineageStamp::new(stamp.issuer, sealed_ids, stamp.sealed_below).ok_or_else(invalid_record)?)
                }
                StampAction::Unstamped => None,
                StampAction::Lost => return Err(registers_unavailable()),
            };
            let authority = FenceAuthority::new(floor, stamp).map_err(|_| invalid_record())?;
            register.restore_authority(namespace, authority).map_err(|_| invalid_record())?;
            return Ok(FenceLedgerListing { database: home.database, through: page.through, fences: register });
        }
    }

    async fn damaged_marks(&self, damaged: Vec<DamagedHead>, namespace: FenceNamespace) -> Result<Vec<SetAside>> {
        use fence_recovery_step::Mark;
        let mut set_aside = Vec::new();
        for damaged in damaged {
            let annex = self.budget.run(self.plane.heads.read_damaged_annex(&damaged)).await
                .ok_or_else(registers_unavailable)?.map_err(rtdb_log::log_error)?;
            let mark = match fence_recovery_step::annex_mark(annex.map(|annex| annex.lineage_stamps.contains(&namespace.0))) {
                Mark::Unreadable => LedgerMark::Unreadable,
                Mark::Marked => LedgerMark::Marked,
                Mark::Unmarked => LedgerMark::Unmarked,
            };
            set_aside.push(SetAside { database: database_of(&damaged), mark });
        }
        Ok(set_aside)
    }

    fn presence(status: MemberStatus) -> FenceHomePresence {
        use fence_recovery_step::Presence;
        let live = match status {
            MemberStatus::Live(_) => Some(true),
            MemberStatus::Absent => Some(false),
            MemberStatus::Unknown => None,
        };
        match fence_recovery_step::writer_presence(live) {
            Presence::Live => FenceHomePresence::Live,
            Presence::Absent => FenceHomePresence::Absent,
            Presence::Unknown => FenceHomePresence::Unknown,
        }
    }
}

/// The standing of a member by its head, which is in `pool`. While a move is under way the route still names the pool that the
/// database leaves, and the member is born all the same.
fn standing_of(observed: &HeadObservation, pool: Pool, routed: bool) -> MemberStanding {
    let writer_epoch = observed.writer_epoch.0;
    match &observed.head.value {
        Head::End { .. } => MemberStanding::Ended { pool },
        Head::Hot { .. } | Head::Cold(_) if routed => MemberStanding::Routed { pool, writer_epoch },
        Head::Hot { .. } | Head::Cold(_) => MemberStanding::Unrouted { pool, writer_epoch },
    }
}

#[cfg(test)]
async fn writer_member(
    records: &ControlRecords, pool: &Pool, writer: [u8; 32], wall: &dyn WallClock, budget: &DispatchBudget,
) -> Result<MemberStatus> {
    let view = budget.run(Membership::published(records, pool)).await.ok_or_else(registers_unavailable)??;
    Ok(view.map_or(MemberStatus::Unknown, |view| view.by_writer_key(writer, rtdb_cell_records::timing::wall_millis(wall))))
}

#[async_trait]
impl FenceRebuildPools for PoolRecovery<'_> {
    async fn homes(&self) -> Result<Vec<FenceHome>> {
        let records = self.plane.desk.records();
        let ObservedHeads { homes, set_aside } = self.observed_homes().await?;
        for damaged in &set_aside {
            tracing::error!(target: "rtdb::incident", database = %database_of(damaged).hex(), pool = %crate::decide::pool_of(&damaged.db.pool),
                "A database's head contradicts itself. A fence rebuild goes on without it. It stays refused for every use and is never dropped");
        }
        let hot: Vec<_> = homes.into_iter()
            .filter_map(|home| match &home.observed.head.value {
                Head::Hot { genesis, .. } => Some((home.pool, home.database, home.observed.writer_epoch, genesis.writer)),
                _ => None,
            })
            .collect();
        let mut views = BTreeMap::new();
        for (pool, _, _, _) in &hot {
            if !views.contains_key(pool) {
                let view = self.budget.run(Membership::published(records, pool)).await.ok_or_else(registers_unavailable)??;
                views.insert(pool.clone(), view);
            }
        }
        let now = rtdb_cell_records::timing::wall_millis(self.plane.wall.as_ref());
        // The head alone says where the writer is. A route is published after a move and after a birth.
        Ok(hot.into_iter().map(|(pool, database, writer_epoch, writer)| {
            let status = views.get(&pool).and_then(|view| view.as_ref())
                .map_or(MemberStatus::Unknown, |view| view.by_writer_key(writer, now));
            let presence = Self::presence(status);
            FenceHome { pool, database, writer_epoch, presence }
        }).collect())
    }

    async fn drain(&self, home: &FenceHome, namespace: FenceNamespace, rebuild: Uuid) -> Result<Lsn> {
        let request = FenceRecoveryRequest::Drain { database: home.database, epoch: home.writer_epoch.0, namespace, rebuild };
        match self.ask_writer(home, request).await? {
            Some(FenceRecoveryAnswer::Through(through)) => Ok(through),
            None => Err(registers_unavailable()),
            Some(_) => Err(invalid_record()),
        }
    }

    async fn fence_absent(&self, home: &FenceHome) -> Result<Lsn> {
        let request = FenceRecoveryRequest::SealAbsent { database: home.database, epoch: home.writer_epoch.0 };
        match self.ask_pool(&home.pool, home.database, request).await? {
            FenceRecoveryAnswer::Through(through) => Ok(through),
            _ => Err(invalid_record()),
        }
    }

    async fn marked_ledgers(&self, namespace: FenceNamespace, drained: &BTreeMap<DatabaseId, Lsn>) -> Result<MarkedLedgers> {
        let cell = CellId::new(self.plane.desk.cell().as_str()).ok_or_else(invalid_record)?;
        let ObservedHeads { homes, set_aside: damaged } = self.observed_homes().await?;
        let set_aside = self.damaged_marks(damaged, namespace).await?;
        let mut annexes = stream::iter(homes).map(|home| {
            let address = DbRef {
                cell: cell.clone(),
                pool: home.observed.head.pool.clone(),
                db: DbId(home.database.uuid().as_u128()),
            };
            async move {
                let annex = self.budget.run(self.plane.heads.read_annex(&address, &home.observed.head.annex)).await
                    .ok_or_else(registers_unavailable)?.map_err(rtdb_log::log_error)?;
                Ok::<_, Anomaly>(annex.lineage_stamps.contains(&namespace.0).then_some(home))
            }
        }).buffered(RECOVERY_HEAD_READS);
        let mut marked = BTreeMap::new();
        while let Some(found) = annexes.next().await {
            if let Some(home) = found? {
                marked.insert((home.pool.clone(), home.database), home);
            }
        }
        let mut reads = stream::iter(marked.into_values()).map(|home| async move {
            let through = Lsn(fence_recovery_step::drain_floor(drained.get(&home.database).map(|lsn| lsn.0)));
            self.ledger(&home, namespace, through).await
        }).buffered(RECOVERY_HEAD_READS);
        let mut listings = Vec::new();
        while let Some(listing) = reads.next().await {
            listings.push(listing?);
        }
        Ok(MarkedLedgers { listings, set_aside })
    }

    async fn census_enrollments(&self, namespace: FenceNamespace) -> Result<Vec<FenceEnrollment>> {
        let candidates: Vec<_> = self.observed_homes().await?.homes.into_iter()
            .filter(|home| !matches!(home.observed.head.value, Head::End { .. }))
            .collect();
        let mut scans = stream::iter(candidates).map(|home| async move {
            let mut found = Vec::new();
            self.enroll_directory(&home, namespace, &mut found).await?;
            Ok::<_, Anomaly>(found)
        }).buffered(RECOVERY_HEAD_READS);
        let mut entries = Vec::new();
        while let Some(found) = scans.next().await {
            entries.extend(found?);
        }
        Ok(entries)
    }

    async fn standings(&self) -> Result<BTreeMap<DatabaseId, MemberStanding>> {
        let records = self.plane.desk.records();
        let cell = self.plane.desk.cell();
        let ObservedHeads { homes, set_aside } = self.observed_homes().await?;
        let mut standings: BTreeMap<_, _> = set_aside.iter()
            .map(|damaged| (database_of(damaged), MemberStanding::Damaged { pool: crate::decide::pool_of(&damaged.db.pool) }))
            .collect();
        let mut checks = stream::iter(homes).map(|home| async move {
            let route = self.budget.run(records.read_route(cell, Db(home.database.uuid()))).await
                .ok_or_else(registers_unavailable)??;
            Ok::<_, Anomaly>((home.database, standing_of(&home.observed, home.pool, route.is_some())))
        }).buffered(RECOVERY_HEAD_READS);
        while let Some(checked) = checks.next().await {
            let (database, standing) = checked?;
            if standings.insert(database, standing).is_some() { return Err(invalid_record()); }
        }
        Ok(standings)
    }

    async fn resume(&self, home: &FenceHome, namespace: FenceNamespace, rebuild: Uuid) -> Result<()> {
        let request = FenceRecoveryRequest::Resume { database: home.database, epoch: home.writer_epoch.0, namespace, rebuild };
        match self.ask_writer(home, request).await? {
            Some(FenceRecoveryAnswer::Resumed) | None => Ok(()),
            Some(_) => Err(invalid_record()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_contract::{ColdImage, Cut, EMPTY_CHAIN, EndCause, HeadVersion, RootBasis, Versioned};
    use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
    use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};

    #[tokio::test]
    async fn a_census_requires_a_fence_after_disposal_forgets_the_fork_pool() {
        use rtdb_cell_records::records::{NamedRecord, UnbornBirth};
        let records = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let (cell, db, pool) = (Cell::new("c"), Db(Uuid::from_u128(1)), Pool::new("p"));
        assert!(reservation_home(&records, &cell, db).await.is_err());
        let birth = NamedRecord { fork_reservation_pool: Some(pool.clone()), ..NamedRecord::of_fence() };
        records.create_named(&cell, db, &birth).await.unwrap();
        records.record_unborn(&cell, db, &UnbornBirth::retired_fork(db)).await.unwrap();
        assert_eq!(reservation_home(&records, &cell, db).await.unwrap(), ReservationHome::Pool(pool));
        let current = records.named(&cell, db).await.unwrap().unwrap();
        assert!(records.forget_named_at(&cell, db, Some(&current.tag)).await.unwrap());
        assert_eq!(reservation_home(&records, &cell, db).await.unwrap(), ReservationHome::RetiredFork);
        let other = Db(Uuid::from_u128(2));
        records.record_unborn(&cell, other, &UnbornBirth::retired_fork(db)).await.unwrap();
        assert!(reservation_home(&records, &cell, other).await.is_err());
    }

    #[test]
    fn an_open_rebuild_is_reported_once_no_call_can_still_work_on_it() {
        let limit = i64::try_from(FENCE_RECOVERY_BUDGET.as_millis()).unwrap();
        let rebuild = Uuid::from_u128(7);
        let open = BTreeSet::from([rebuild]);
        let mut since = Unfinished::told_after(FENCE_RECOVERY_BUDGET);
        assert!(since.left(&open, 100).is_empty());
        assert!(since.left(&open, 100 + limit).is_empty());
        assert_eq!(since.left(&open, 101 + limit), [rebuild]);
        assert!(since.left(&open, 102 + limit).is_empty(), "one report for each such time");
        assert_eq!(since.left(&open, 102 + 2 * limit), [rebuild]);
        assert!(since.left(&BTreeSet::new(), 103 + 2 * limit).is_empty());
        assert!(since.left(&open, 104 + 4 * limit).is_empty(), "a rebuild that begins again has its whole time");
    }

    /// During a move the head names the destination and the route still names the source.
    #[test]
    fn a_member_with_a_head_is_never_unborn() {
        let head = Versioned {
            pool: logkeeper_testkit::test_pool("destination"),
            version: HeadVersion(8), annex: Default::default(),
            value: Head::Cold(ColdImage {
                cut: Cut { through: Lsn(7), chain: EMPTY_CHAIN, last_masking: Lsn(0) },
                root: Default::default(), basis: RootBasis::Empty,
            }),
        };
        let observed = HeadObservation::from_parts(head, rtdb_value::coord::WriterEpoch(6), HeadVersion(8), Default::default());
        let pool = Pool::new("destination");
        assert_eq!(standing_of(&observed, pool.clone(), true), MemberStanding::Routed { pool: pool.clone(), writer_epoch: 6 });
        assert_eq!(standing_of(&observed, pool.clone(), false), MemberStanding::Unrouted { pool, writer_epoch: 6 });
    }

    #[test]
    fn a_receipt_tells_how_a_member_had_ended_and_never_guesses() {
        let ended = |cause| Head::End {
            end: Lsn(7), root: None, chain: EMPTY_CHAIN, basis: RootBasis::Empty, cause, last_masking: Lsn(0),
        };
        let terminal = |memo: &'static [u8]| EndCause::Terminal { last: None, held: None, memo: bytes::Bytes::from_static(memo) };
        assert_eq!(member_end(&ended(terminal(b""))), Some(MemberEnd::Dropped));
        assert_eq!(member_end(&ended(terminal(b"order"))), Some(MemberEnd::TerminalSeal), "others carry its data on");
        assert_eq!(member_end(&ended(EndCause::Lost { successor: None })), None);

        let receipt = MemberOutcome::AlreadyEnded(Some(MemberEnd::Split)).receipt(b"label", 6);
        assert_eq!((receipt.kind, receipt.unreadable_by_micros, receipt.end), (DisposalKind::AlreadyEnded, None, Some(MemberEnd::Split)));
        assert_eq!(MemberOutcome::Dropped { unreadable_by_micros: 9 }.receipt(b"label", 6).end, None, "the kind says it already");
    }

    #[test]
    fn recovery_membership_reads_spend_the_same_caller_budget() {
        let (opened, _) = MemoryBlobStore::new("recovery-membership-deadline")
            .open_with_retirement(&StorageRoot::root()).unwrap();
        let delay = Duration::from_secs(2);
        let effects = DeterministicEffects::new(Seed(22), FaultPlan::empty().with_call_rule(CallRule {
            process: None, domain: "blob".into(), operation: Some("get_tagged".into()),
            detail: None, occurrence: Occurrence::Every, fault: CallFault::Delay(delay),
        })).unwrap();
        let records = ControlRecords::new(opened.registers.faulty(effects.consultation(), ProcessIdentity::new("recovery")));
        let wall = rtdb_effects::manual::FixedWall::at_micros(0);

        effects.block_on(async {
            let ports = effects.effects();
            let clock = ports.monotonic();
            let start = clock.now();
            let deadline = start + Duration::from_secs(3);
            let budget = &DispatchBudget::until(clock, deadline);
            let pool = Pool::new("membership");
            let first = writer_member(&records, &pool, [1; 32], wall.as_ref(), budget).await.unwrap();
            assert!(matches!(first, MemberStatus::Unknown));
            assert_eq!(clock.now(), start + delay);
            let error = writer_member(&records, &pool, [2; 32], wall.as_ref(), budget).await.unwrap_err();
            assert_eq!(error.code, registers_unavailable().code);
            assert_eq!(clock.now(), deadline);
        });
    }
}
