//! Cell-level bounded, restartable reclamation Active Object owned by [`ControlPlane`].
//!
//! Ensures cleanup progresses even when the last database, writer, fork, or installation has
//! disappeared and across repeated Control restarts or authority rotations:
//! - Advances `PrincipalReceiptBirthFloor` strictly from validated X-7 [`ForkTimeWitness`] rounds
//!   whose `policy_floor` covers the cell's admissible clock policy (never a host wall clock and
//!   never a narrower source policy), and drains expired bounded `PrincipalReceiptBirth` rows in
//!   bounded, durably cursor-paginated, tenure- and authority-fenced passes.
//! - Even if no data-pool node is reachable, continues draining any remaining durable cursor
//!   behind an already-persisted `PrincipalReceiptBirthFloor` or `ReceiptWatermark`.
//! - Advances per-pool `ReceiptWatermark` via the single scope-aware
//!   `rtdb_cell_records::timing::receipt_watermark_cutoff` (with no `Option<ClockBounds>` fallback)
//!   and reclaims settled, unreferenced `ControlFamily::Receipt` rows across live, draining,
//!   closed, and previously tracked (including lost) pools via durable per-pool sweep leases and
//!   the CAS-bound cell-wide `PoolBacklogCursor` in `ControlFamily::ReceiptSweep`.
//! - Separates durable scheduler navigation (`PoolBacklogCursor.probe_after_pool`, rotated by
//!   stable pool name strictly when `live_pools.len() > MAX_FORK_TIME_PROBES_PER_STEP` or to pin a
//!   covering source advancing the sampled lower bound) from expiry permission.

use tokio_util::sync::CancellationToken;

use rtdb_cell_records::records::{BirthFloorAdvanceEvidence, WatermarkAdvanceEvidence};

use super::*;
use crate::passes::{Due, Job, run_job};

#[path = "reclamation_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod reclamation_step;

const RECLAMATION_IDLE_INTERVAL: Duration = Duration::from_secs(30);
const RECLAMATION_DRAIN_INTERVAL: Duration = Duration::from_secs(1);
const RECLAMATION_ERROR_RETRY_INTERVAL: Duration = Duration::from_secs(5);
const FORK_TIME_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_FORK_TIME_PROBES_PER_STEP: usize = 4;
const RECEIPT_BIRTH_SWEEP_PAGE: usize = 128;
const RECEIPT_BIRTH_SWEEP_DELETE_LIMIT: usize = 64;
const RECEIPT_SWEEP_PAGE: usize = 128;
const RECEIPT_SWEEP_DELETE_LIMIT: usize = 64;
const MAX_RECLAIM_POOLS_PER_STEP: usize = 8;

fn next_reclamation_wait(step: &Result<bool>, was_draining: bool) -> (Duration, bool) {
    let result = match step { Ok(more) => Some(*more), Err(_) => None };
    let drain = reclamation_step::next_drain(result, was_draining);
    let retry = reclamation_step::retry_soon(result, was_draining);
    let wait = reclamation_step::wait_for(
        drain, retry, RECLAMATION_IDLE_INTERVAL, RECLAMATION_DRAIN_INTERVAL, RECLAMATION_ERROR_RETRY_INTERVAL,
    );
    (wait, drain)
}

/// The reclamation of one cell between two steps.
struct CellReclamation<'a> {
    plane: &'a ControlPlane,
    /// How long the last step lets the next one wait. The first step waits for nothing.
    rest: Option<Duration>,
    was_draining: bool,
}

impl Job for CellReclamation<'_> {
    async fn due(&mut self) -> Due {
        if let Some(rest) = self.rest { tokio::time::sleep(rest).await; }
        Due::Pass
    }

    async fn pass(&mut self) {
        let step = self.plane.reclaim_cell_step().await;
        if let Err(error) = &step {
            tracing::debug!(code = %error.code, "Cell reclamation step was deferred");
        }
        let (rest, was_draining) = next_reclamation_wait(&step, self.was_draining);
        (self.rest, self.was_draining) = (Some(rest), was_draining);
    }
}

fn best_witness_for(
    covering: Option<ForkTimeWitness>,
    partials: &[ForkTimeWitness],
    target: TargetClockPolicy,
) -> Option<ForkTimeWitness> {
    if let Some(witness) = covering {
        return Some(witness);
    }
    let required = target.clock_bounds();
    partials.iter().copied().fold(None, |best: Option<ForkTimeWitness>, witness| {
        let prefer = reclamation_step::prefer_partial(
            best.map(|held| held.lo_micros()), witness.lo_micros(), witness.covers(required),
        );
        reclamation_step::take_witness(best, witness, prefer)
    })
}

#[async_trait::async_trait]
impl rtdb_cell_records::records::ReceiptLeader for &ControlPlane {
    fn instance(self) -> Uuid { self.instance }

    async fn ranked(self, authority: Option<Uuid>) -> Result<bool> {
        let Some(expected) = authority else { return Ok(false) };
        let ranked = self.reclamation_leader_authority().await?;
        Ok(reclamation_step::holds_authority(expected.as_u128(), ranked.map(|id| id.as_u128())))
    }
}

impl ControlPlane {
    /// Returns the active `AuthorityCut` incarnation when this Control instance is currently the
    /// ranked `ControlRank::Reclamation` leader for its cell, or `Ok(None)` otherwise.
    pub(super) async fn reclamation_leader_authority(&self) -> Result<Option<Uuid>> {
        let cell = self.desk.cell();
        let records = self.desk.records();
        let Ok(authority) = records.active_authority_incarnation(cell).await else {
            return Ok(None);
        };
        let first = Membership::resolve_control(
            records,
            self.wall.as_ref(),
            ControlQuery::Ranked(ControlRank::Reclamation(cell.as_str())),
        )
        .await?
        .into_iter()
        .next();
        let own_node = self.dialer.identity().node().to_string();
        if !first.is_some_and(|member| {
            reclamation_step::ranked_member(member.instance() == self.instance, member.node().as_str() == own_node.as_str())
        }) {
            return Ok(None);
        }
        // AuthorityCut incarnations cannot recur. Bracket the roster's lease sample too.
        Ok(reclamation_step::stable_authority(authority, records.active_authority_incarnation(cell).await? == authority))
    }

    /// Active Object driving bounded, restartable cell-level reclamation on Control.
    pub async fn run_reclamation(&self, cancellation: CancellationToken) {
        run_job(CellReclamation { plane: self, rest: None, was_draining: false }, cancellation.cancelled()).await;
    }

    /// Executes one bounded, restartable cell-level reclamation step under Control ranked leadership
    /// and the active `AuthorityCut` incarnation.
    ///
    /// All sweep cursors, per-pool policy floors, pool-backlog pagination, and cross-restart
    /// `ForkTime` probe navigation (`probe_after_pool`) live durably in `PrincipalReceiptBirthFloor`
    /// and `ControlFamily::ReceiptSweep`, so restarts after any bounded step resume without
    /// rescanning from key zero or starving healthy time sources behind degraded pools.
    ///
    /// Returns `Ok(true)` when additional bounded pages, pool batches, or unprobed live pools
    /// remain and the caller should schedule a prompt follow-up step, or `Ok(false)` when idle or
    /// not currently the ranked reclamation leader.
    pub async fn reclaim_cell_step(&self) -> Result<bool> {
        let _turn = self.reclamation_turn.lock().await;
        let Some(authority) = self.reclamation_leader_authority().await? else {
            return Ok(false);
        };

        let cell = self.desk.cell();
        let records = self.desk.records();
        // Select the bounded pool batch first so both the selection-time PoolBacklogCursor version
        // (for CAS binding) and every target pool's effective clock policy (including persisted
        // policies on lost/closed pools) guide this step's bounded ForkTime probe loop.
        let batch = records
            .next_reclaim_pools_batch(cell, Some(authority), MAX_RECLAIM_POOLS_PER_STEP)
            .await?;
        let mut observed_backlog = batch.observed.clone();
        let base_cursor = &batch.base_cursor;
        let mut next_cursor = batch.next_cursor.clone();
        let backlog_more = batch.more;

        // A failed helper blocks new decisions, never previously approved cleanup.
        let policies: Result<_> = async {
            let mut birth_policy = TargetClockPolicy::CellWide(
                records.acquire_cell_policy(cell, self.configured_clock_policy).await?,
            );
            let snapshot = records.receipt_birth_snapshot(cell).await?;
            if let Some(persisted) = snapshot.and_then(|sample| sample.policy) {
                birth_policy = birth_policy.join(persisted);
            }
            let mut required_probe_policy = birth_policy.bounds();
            let mut pool_policies: Vec<(Pool, TargetClockPolicy)> = Vec::with_capacity(batch.pools.len());
            for pool in &batch.pools {
                let bounds = records.acquire_pool_policy(cell, pool, birth_policy.bounds()).await?;
                let policy = TargetClockPolicy::PoolPolicy(bounds);
                required_probe_policy = required_probe_policy.join(policy.bounds());
                pool_policies.push((pool.clone(), policy));
            }
            Ok((birth_policy, (required_probe_policy, snapshot.map(|sample| sample.lower)), pool_policies))
        }.await;
        let (birth_policy, probe, pool_policies) = match policies {
            Ok((birth, required, pools)) => (
                Some(birth), Some(required),
                pools.into_iter().map(|(pool, policy)| (pool, Some(policy))).collect::<Vec<_>>(),
            ),
            Err(error) => {
                tracing::debug!(code = %error.code, "Draining behind durable receipt floors");
                (None, None, batch.pools.iter().cloned().map(|pool| (pool, None)).collect())
            }
        };

        // Reserve before dispatch so cancellation cannot keep retrying the same four.
        let mut covering_witness: Option<ForkTimeWitness> = None;
        let mut partial_witnesses: Vec<ForkTimeWitness> = Vec::new();
        let mut probe_more = false;
        let mut next_probe_after_pool = base_cursor.probe_after_pool.clone();

        let live_pools = self.membership().receipt_probe_window(
            base_cursor.probe_after_pool.as_deref(), MAX_FORK_TIME_PROBES_PER_STEP + 1,
        );
        if let Some((required_probe_policy, prior)) = probe {
            if let Some(last_probed) = live_pools.iter().take(MAX_FORK_TIME_PROBES_PER_STEP).last() {
                let probe_count = live_pools.len().min(MAX_FORK_TIME_PROBES_PER_STEP);
                if live_pools.len() > probe_count {
                    if self.reclamation_leader_authority().await? != Some(authority) {
                        return Ok(false);
                    }
                    let Some(reserved) = records.reserve_probe_window(cell, &batch, last_probed).await?
                        else { return Ok(true); };
                    observed_backlog = Some(reserved);
                }
                let mut covered_step: Option<usize> = None;
                for (step, pool) in live_pools.iter().take(probe_count).enumerate() {
                    let probe_budget =
                        &DispatchBudget::within(self.dialer.monotonic(), FORK_TIME_PROBE_TIMEOUT);
                    let request = LifecycleRead::ForkTime { minimum: required_probe_policy };
                    if let Some(Ok(answer)) = probe_budget.run(self.dispatcher.read(pool, request, probe_budget)).await
                        && let Ok(witness) = answer.fork_time_witness().and_then(|witness| self.believed(witness))
                    {
                        if witness.covers(required_probe_policy.into_inner())
                            && prior.is_none_or(|floor| witness.safe_lower() > floor)
                        {
                            covering_witness = Some(witness);
                            covered_step = Some(step);
                            break;
                        }
                        // A stalled lower bound can still serve lagging pools. It cannot
                        // keep the next window behind this source indefinitely.
                        partial_witnesses.push(witness);
                    }
                }
                match covered_step {
                    Some(0) => {
                        // Steady state: the first probed pool already covers every target policy.
                    }
                    Some(step) => {
                        // Pin durable rotation directly before the healthy covering pool so the next
                        // step (even after restart) hits it at step 0.
                        next_probe_after_pool = live_pools.get(step - 1).map(|pool| pool.as_str().to_owned());
                    }
                    None => {
                        if live_pools.len() > MAX_FORK_TIME_PROBES_PER_STEP {
                            next_probe_after_pool = Some(last_probed.as_str().to_owned());
                            probe_more = true;
                        }
                    }
                }
            } else {
                next_probe_after_pool = None;
            }
        }

        // Re-verify leadership and active AuthorityCut incarnation after network probing so a
        // stalled former leader cannot claim tenure, advance floors/watermarks, or write scheduler state.
        if self.reclamation_leader_authority().await? != Some(authority) {
            return Ok(false);
        }

        let birth_advance = match birth_policy {
            None => BirthFloorAdvanceEvidence::DrainOnly,
            Some(birth_policy) => match best_witness_for(covering_witness, &partial_witnesses, birth_policy) {
                Some(witness) => BirthFloorAdvanceEvidence::Witness { witness, target_policy: birth_policy },
                None => BirthFloorAdvanceEvidence::DrainOnly,
            },
        };

        let mut more = birth_policy.is_none();
        match records
            .reclaim_expired_receipt_births_owned(
                cell,
                self,
                Some(authority),
                birth_advance,
                RECEIPT_BIRTH_SWEEP_PAGE,
                RECEIPT_BIRTH_SWEEP_DELETE_LIMIT,
                true,
            )
            .await
        {
            Ok(outcome) => {
                if outcome.fenced {
                    let still_leader = self.reclamation_leader_authority().await? == Some(authority);
                    return Ok(still_leader);
                }
                more |= outcome.more;
            }
            Err(error) => {
                tracing::debug!(
                    code = %error.code,
                    "Principal receipt birth reclamation step was deferred"
                );
                more = true;
            }
        }

        let mut batch_more = false;
        let mut fenced = false;
        for (pool, target_policy) in pool_policies {
            if self.reclamation_leader_authority().await? != Some(authority) {
                fenced = true;
                break;
            }
            let pool_advance = match target_policy {
                None => WatermarkAdvanceEvidence::DrainOnly,
                Some(target_policy) => match best_witness_for(covering_witness, &partial_witnesses, target_policy) {
                    Some(witness) => WatermarkAdvanceEvidence::Witness { witness, target_policy },
                    None => WatermarkAdvanceEvidence::DrainOnly,
                },
            };
            match records
                .reclaim_expired_receipts_owned(
                    cell,
                    &pool,
                    self,
                    Some(authority),
                    pool_advance,
                    rtdb_cell_records::timing::RETRY_FOR,
                    MAX_FUTURE_SKEW_MILLIS,
                    RECEIPT_SWEEP_PAGE,
                    RECEIPT_SWEEP_DELETE_LIMIT,
                    true,
                )
                .await
            {
                Ok(outcome) => {
                    if outcome.fenced {
                        fenced = true;
                        break;
                    }
                    if outcome.more {
                        batch_more = true;
                    }
                }
                Err(error) => {
                    tracing::debug!(
                        pool = pool.as_str(),
                        code = %error.code,
                        "Pool lifecycle receipt reclamation step was deferred"
                    );
                    batch_more = true;
                }
            }
        }

        if fenced {
            let still_leader = self.reclamation_leader_authority().await? == Some(authority);
            return Ok(still_leader);
        }

        if !next_cursor.is_wrapped() && (batch_more || probe_more) {
            next_cursor.cycle_more = true;
        }
        next_cursor.probe_after_pool = next_probe_after_pool;
        if self.reclamation_leader_authority().await? != Some(authority) {
            return Ok(false);
        }
        if !records
            .advance_pool_backlog_cursor(cell, observed_backlog.as_ref(), &next_cursor)
            .await?
        {
            let still_leader = self.reclamation_leader_authority().await? == Some(authority);
            return Ok(still_leader);
        }

        Ok(more || batch_more || backlog_more || probe_more)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::ops::Range;
    use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};

    use bytes::Bytes;
    use logkeeper_contract::ClockBounds;
    use parking_lot::Mutex;
    use rtdb_blob::{
        BlobMeta, BlobStore, CreateOutcome, DeleteOutcome, ListContinuation, ListPage, NamespaceId,
        ReadContext, ReplaceOutcome, StagePayload, StorageRoot, Tag, UploadToken,
        error::Result as BlobResult, key::ObjectKey, memory::MemoryBlobStore,
    };
    use rtdb_cell_membership::membership::{
        PoolView,
        agent::{MembershipAgent, MembershipConfig, PresenceState, StatelessDrain},
    };
    use rtdb_cell_records::records::{
        AuthorityEpoch, MemberRecord, MemberRole, ReceiptRecord,
    };
    use rtdb_cell_records::timing::{RETRY_FOR, millis};
    use rtdb_identity::{
        NodeIdentity, NodeSubject, PoolAddress, UrnSubjectCodec, local::LocalAuthority,
    };
    use rtdb_crypto::signed::Signed;
    use rtdb_domain::names::{PoolName, RootId};
    use rtdb_history::lineage::BirthStatement;
    use rtdb_trust::{
        access::{ASSIGNMENT_ROOT, Access, AssignmentRoot},
        capability::{Chain, Coverage, Leaf, NonemptyPools, PoolSigner, RootRef},
        rights::{Right, RightSet},
    };
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    #[test]
    fn reclamation_wait_retries_promptly_after_error_while_draining_and_backs_off_when_idle() {
        assert_eq!(next_reclamation_wait(&Ok(true), false), (RECLAMATION_DRAIN_INTERVAL, true));
        assert_eq!(next_reclamation_wait(&Ok(false), true), (RECLAMATION_IDLE_INTERVAL, false));
        let deferred = Err(Anomaly::from_code(rtdb_store::errors::STORE, "transient"));
        assert_eq!(next_reclamation_wait(&deferred, true), (RECLAMATION_ERROR_RETRY_INTERVAL, true));
        assert_eq!(next_reclamation_wait(&deferred, false), (RECLAMATION_IDLE_INTERVAL, false));
    }

    struct CountingStore {
        inner: Arc<dyn BlobStore>,
        writes: Arc<AtomicUsize>,
        block_watermark: Arc<AtomicBool>,
    }

    #[async_trait]
    impl BlobStore for CountingStore {
        fn namespace(&self) -> &NamespaceId { self.inner.namespace() }
        async fn create(&self, key: &ObjectKey, bytes: Bytes) -> BlobResult<CreateOutcome> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            self.inner.create(key, bytes).await
        }
        async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> BlobResult<ReplaceOutcome> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            if self.block_watermark.load(Ordering::SeqCst) && key.as_str().contains("/receipt-watermark/") {
                return std::future::pending().await;
            }
            self.inner.replace(key, tag, bytes).await
        }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> BlobResult<DeleteOutcome> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            self.inner.delete_tagged(key, tag).await
        }
        async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> BlobResult<Bytes> {
            self.inner.read(key, range, ctx).await
        }
        async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<BlobMeta> {
            self.inner.head(key, ctx).await
        }
        async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> BlobResult<Option<(Bytes, Tag)>> {
            self.inner.get_tagged(key, ctx).await
        }
        async fn list_page(
            &self,
            prefix: Option<&ObjectKey>,
            continuation: Option<&ListContinuation>,
            limit: usize,
            ctx: &ReadContext,
        ) -> BlobResult<ListPage> {
            self.inner.list_page(prefix, continuation, limit, ctx).await
        }
        async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> BlobResult<UploadToken> {
            self.inner.stage(key, payload).await
        }
        async fn complete(&self, token: &UploadToken) -> BlobResult<CreateOutcome> {
            self.inner.complete(token).await
        }
        async fn abort(&self, token: &UploadToken) -> BlobResult<rtdb_blob::AbortOutcome> {
            self.inner.abort(token).await
        }
        async fn completed(&self, token: &UploadToken) -> BlobResult<Option<BlobMeta>> {
            self.inner.completed(token).await
        }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    #[derive(Clone)]
    enum PoolTimeSource {
        Unreachable,
        Timeout,
        Interrupted(Arc<tokio::sync::Notify>),
        Fixed(ForkTimeWitness),
        LiveKeeper(rtdb_log::KeeperTime),
    }

    struct ScriptedForkTimeDispatcher {
        sources: Mutex<BTreeMap<Pool, PoolTimeSource>>,
        probed: Mutex<Vec<Pool>>,
        /// Whether a pool answers a Create. Otherwise the act is lost.
        births: AtomicBool,
    }

    impl ScriptedForkTimeDispatcher {
        fn new(sources: BTreeMap<Pool, PoolTimeSource>) -> Self {
            Self { sources: Mutex::new(sources), probed: Mutex::new(Vec::new()), births: AtomicBool::new(false) }
        }

        fn take_probed(&self) -> Vec<Pool> {
            std::mem::take(&mut *self.probed.lock())
        }

        fn set_source(&self, pool: Pool, source: PoolTimeSource) {
            self.sources.lock().insert(pool, source);
        }
    }

    #[async_trait]
    impl ActDispatcher for ScriptedForkTimeDispatcher {
        async fn dispatch(&self, pool: &Pool, act: LifecycleAct, _budget: &DispatchBudget) -> Result<LifecycleOutcome> {
            if let LifecycleAct::Create { db, .. } = &act && self.births.load(Ordering::SeqCst) {
                return Ok(LifecycleOutcome::Created { database: *db, writer_epoch: 1, pool: pool.clone(), birth_bytes: vec![1] });
            }
            Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, "unexpected act dispatch in reclamation test"))
        }

        async fn read(&self, pool: &Pool, read: LifecycleRead, _budget: &DispatchBudget) -> Result<LifecycleReadAnswer> {
            let LifecycleRead::ForkTime { minimum } = read else { panic!("expected ForkTime") };
            self.probed.lock().push(pool.clone());
            let source = self
                .sources
                .lock()
                .get(pool)
                .cloned()
                .unwrap_or(PoolTimeSource::Unreachable);
            match source {
                PoolTimeSource::Unreachable => Err(dispatch_unavailable()),
                PoolTimeSource::Interrupted(entered) => {
                    entered.notify_one();
                    std::future::pending().await
                }
                PoolTimeSource::Timeout => std::future::pending().await,
                PoolTimeSource::Fixed(witness) => Ok(LifecycleReadAnswer::ForkTime {
                    lo_micros: witness.lo_micros(),
                    hi_micros: witness.hi_micros(),
                    policy_floor: witness.policy_floor(),
                    effective_bounds: witness.effective_bounds(),
                }),
                PoolTimeSource::LiveKeeper(keeper_time) => {
                    let witnessed = keeper_time.witness_scope_for_policy(minimum.into_inner()).await?;
                    let witness = ForkTimeWitness::from_witnessed(witnessed)?;
                    Ok(LifecycleReadAnswer::ForkTime {
                        lo_micros: witness.lo_micros(),
                        hi_micros: witness.hi_micros(),
                        policy_floor: witness.policy_floor(),
                        effective_bounds: witness.effective_bounds(),
                    })
                }
            }
        }
        async fn arm_birth(&self, _: &Pool, _: Db, _: &rtdb_cell_membership::dispatch::DispatchBudget) -> Result<()> { Ok(()) }
        async fn ended_unborn(&self, _: &Pool, _: Db) -> Result<bool> { Ok(false) }
    }

    struct TestControlHarness {
        registers: rtdb_blob::RegisterSpace,
        writes: Arc<AtomicUsize>,
        block_watermark: Arc<AtomicBool>,
        cell: Cell,
        effects: rtdb_effects::Effects,
        authority: Arc<LocalAuthority>,
        control_id: NodeIdentity,
        network: Arc<dyn rtdb_net::Network>,
        dispatcher: Arc<ScriptedForkTimeDispatcher>,
    }

    impl TestControlHarness {
        async fn new(sources: BTreeMap<Pool, PoolTimeSource>) -> Self {
            let blob = MemoryBlobStore::new("control-reclamation");
            let writes = Arc::new(AtomicUsize::new(0));
            let block_watermark = Arc::new(AtomicBool::new(false));
            let (decorated, _) = blob
                .open_decorated(&StorageRoot::root(), |inner| {
                    Arc::new(CountingStore {
                        inner, writes: Arc::clone(&writes), block_watermark: block_watermark.clone(),
                    })
                })
                .unwrap();
            let cell = Cell::new("cell-reclaim");
            let effects = rtdb_effects::system::effects();
            let wall = effects.wall().clone();
            let authority = LocalAuthority::new(
                Arc::clone(&wall),
                Duration::from_secs(180),
                UrnSubjectCodec::logkeeper(),
            )
            .unwrap();
            let control_node = rtdb_domain::names::NodeId::new(Uuid::from_u128(1)).unwrap();
            let subject = NodeSubject::member(
                control_node,
                PoolAddress::new(cell.as_str(), rtdb_identity::CONTROL_POOL).unwrap(),
            );
            let control_id = NodeIdentity::obtain(
                &authority.caller(subject),
                authority.trust(),
                wall.now().to_system_time().unwrap(),
            )
            .await
            .unwrap();
            let network: Arc<dyn rtdb_net::Network> =
                Arc::new(rtdb_net::MemoryNetwork::new(effects.monotonic().clone()));
            let records = ControlRecords::new(decorated.registers.clone());
            let AuthorityEpoch::Active(_) = records.open_authority_epoch(&cell).await.unwrap() else {
                panic!("fresh test cell activates authority epoch");
            };
            Self {
                registers: decorated.registers,
                writes,
                block_watermark,
                cell,
                effects,
                authority,
                control_id,
                network,
                dispatcher: Arc::new(ScriptedForkTimeDispatcher::new(sources)),
            }
        }

        fn records(&self) -> ControlRecords {
            ControlRecords::new(self.registers.clone())
        }

        fn reset_writes(&self) {
            self.writes.store(0, Ordering::SeqCst);
        }

        fn writes(&self) -> usize {
            self.writes.load(Ordering::SeqCst)
        }

        fn node_member(&self, pool: &Pool, now: i64, utilization: f64, draining: bool) -> MemberRecord {
            MemberRecord {
                node: NodeId::new(format!("node-{}", pool.as_str())),
                instance: crate::fresh_uuid(self.effects.entropy().as_ref()).unwrap(),
                revision: None,
                zone: "zone-a".into(),
                role: MemberRole::Node {
                    writer_key: [1; 32],
                    addr: "[::1]:9001".into(),
                    client: None,
                    serves_cache: false,
                    cache: None,
                    schemas: Default::default(),
                    draining,
                },
                expires_at_millis: now + 60_000,
                utilization,
                writer_append_capacity: None,
                placement_load: None,
                evidence: None,
            }
        }

        /// Spawns a brand-new `ControlPlane` instance (simulating a cold process start / restart)
        /// with a fresh `MembershipAgent` UUID registered as ranked reclamation leader and `live_pools`
        /// installed into its membership view.
        async fn start_control(
            &self,
            live_pools: &[Pool],
            clock_bounds: ClockBounds,
        ) -> (Arc<ControlPlane>, MembershipAgent) {
            let _ = &self.authority;
            let records = self.records();
            let member_agent = MembershipAgent::new(
                self.effects.entropy().as_ref(),
                self.effects.monotonic().clone(),
                self.effects.wall().clone(),
                Pool::new(rtdb_identity::CONTROL_POOL),
                NodeId::new(self.control_id.node().to_string()),
                "zone-a".into(),
                MemberRole::Control { addr: "[::1]:9000".into() },
                rtdb_identity::PoolRole::Control,
                MembershipConfig::new(Duration::from_secs(60), Duration::from_secs(5)).unwrap(),
                records,
                Arc::new(StatelessDrain),
            )
            .unwrap();
            assert!(matches!(member_agent.renew_once().await, PresenceState::Active { .. }));
            let dialer = Dialer::new(
                Arc::clone(&self.network),
                self.control_id.clone(),
                Duration::from_secs(5),
                self.effects.wall().clone(),
            )
            .unwrap();
            let (plane, _appender) = ControlPlane::with_dispatcher(
                self.registers.clone(),
                rtdb_log::scoped_head::HeadCensus::new(rtdb_keys::memory::register_bucket("heads")),
                self.cell.clone(),
                dialer,
                member_agent.instance(),
                &self.effects,
                Duration::from_secs(60),
                clock_bounds,
                Arc::clone(&self.dispatcher) as Arc<dyn ActDispatcher>,
            )
            .unwrap();
            let bounds = plane.acquire_clock_policy().await.unwrap();
            let now = rtdb_cell_records::timing::wall_millis(self.effects.wall().as_ref());
            for pool in live_pools {
                self.records().acquire_pool_policy(&self.cell, pool, bounds).await.unwrap();
                let member = self.node_member(pool, now, 0.0, false);
                plane
                    .membership()
                    .install_fixture(pool, None, PoolView::published(pool, 1, now, now + 60_000, vec![member]));
            }
            (plane, member_agent)
        }
    }

    fn settled_receipt(issued_at_millis: i64, db: Db, pool: &Pool) -> ReceiptRecord {
        ReceiptRecord {
            request_fingerprint: [7; 32],
            planned: Some(db),
            fork_expires_at: None,
            drop_plan: None,
            loss_plan: None, brought_by: None, ordered_again: false,
            outcome: Some(LifecycleOutcome::Created {
                database: db,
                writer_epoch: 1,
                pool: pool.clone(),
                birth_bytes: Vec::new(),
            }),
            issued_at_millis,
        }
    }

    fn wide_120s() -> ClockBounds {
        ClockBounds::new(120_000_000, 120_000_000, 500).unwrap()
    }

    #[test]
    fn fork_time_wire_requires_a_valid_minimum() {
        let minimum = ValidatedClockBounds::new(wide_120s()).unwrap();
        let wire = serde_json::to_value(peer::Request::Read(LifecycleRead::ForkTime { minimum })).unwrap();
        let peer::Request::Read(LifecycleRead::ForkTime { minimum: decoded }) =
            serde_json::from_value(wire).unwrap() else { panic!("wrong request") };
        assert_eq!(decoded, minimum);
        assert!(serde_json::from_value::<LifecycleRead>(serde_json::json!("ForkTime")).is_err());
        assert!(serde_json::from_value::<LifecycleRead>(serde_json::json!({
            "ForkTime": { "minimum": { "max_behind_us": 2, "max_ahead_us": 1, "max_rate_ppm": 0 } }
        })).is_err());
    }

    #[tokio::test]
    async fn dispatch_path_enforces_120s_vs_60s_margin_mixed_fleet_refusal_and_no_double_widening() {
        let pool_narrow = Pool::new("pool-a-narrow");
        let pool_wide = Pool::new("pool-b-wide");
        let l_ms = millis(RETRY_FOR) + 65_000;
        let default_b = ValidatedClockBounds::DEFAULT;
        let wide_b = ValidatedClockBounds::new(wide_120s()).unwrap();

        // Pool A answers with a mixed-fleet witness (effective=120s, policy_floor=1.5s) at L = 24h + 65s.
        // Pool B answers with a true 120 s policy witness at L = 24h + 65s.
        let mixed_witness = ForkTimeWitness::from_validated(l_ms * 1_000, l_ms * 1_000 + 1_000, default_b, wide_b).unwrap();
        let wide_witness = ForkTimeWitness::from_validated(l_ms * 1_000, l_ms * 1_000 + 1_000, wide_b, wide_b).unwrap();

        let mut sources = BTreeMap::new();
        sources.insert(pool_narrow.clone(), PoolTimeSource::Fixed(mixed_witness));
        sources.insert(pool_wide.clone(), PoolTimeSource::Unreachable);
        let harness = TestControlHarness::new(sources).await;
        let records = harness.records();

        // Seed receipts at exact cutoff 5_000 and 5_001 on both pools.
        for pool in [&pool_narrow, &pool_wide] {
            let k_eq = ReceiptKey { issued_at_millis: 5_000, principal: "p".into(), key: "eq".into() };
            let k_plus1 = ReceiptKey { issued_at_millis: 5_001, principal: "p".into(), key: "plus1".into() };
            records.begin_receipt(pool, &k_eq, &settled_receipt(5_000, Db(Uuid::from_u128(10)), pool)).await.unwrap().unwrap();
            records.begin_receipt(pool, &k_plus1, &settled_receipt(5_001, Db(Uuid::from_u128(11)), pool)).await.unwrap().unwrap();
        }

        let live = vec![pool_narrow.clone(), pool_wide.clone()];
        let (plane, agent) = harness.start_control(&live, ClockBounds::DEFAULT).await;
        records.acquire_pool_policy(&harness.cell, &pool_wide, wide_b).await.unwrap();

        // Step 1: only mixed-fleet pool A answers (policy_floor=1.5s, effective=120s).
        // Pool A (1.5 s) advances to +5,000 ms (eq deleted, +1 ms retained).
        // Pool B (120 s) MUST NOT advance (refused by UncoveredPolicy despite effective_bounds=120s).
        let _ = plane.reclaim_cell_step().await.unwrap();
        assert_eq!(
            records.receipt_watermarks().read(&records.receipt_watermark_key(&pool_narrow).unwrap()).await.unwrap().unwrap().value,
            5_000,
        );
        assert!(
            records.receipt_watermarks().read(&records.receipt_watermark_key(&pool_wide).unwrap()).await.unwrap().is_none(),
            "mixed-fleet source with policy_floor=1.5s must not advance 120 s target pool",
        );

        // Step 2: Pool B comes online with a true 120 s witness at L = 24h + 65s.
        // Under 120 s policy, L - 24h - 120s = -55,000 ms => BeforeEpoch: Pool B watermark STILL stays None!
        harness.dispatcher.set_source(pool_wide.clone(), PoolTimeSource::Fixed(wide_witness));
        let _ = plane.reclaim_cell_step().await.unwrap();
        assert!(
            records.receipt_watermarks().read(&records.receipt_watermark_key(&pool_wide).unwrap()).await.unwrap().is_none(),
            "L = 24h + 65s under 120 s policy yields -55,000 ms and must not advance watermark",
        );

        // Step 3: Pool B advances to L = 24h + 125s (cutoff +5,000 ms for 120 s policy, +65,000 ms for 1.5 s policy
        // without double-widening!). Both pools advance accurately.
        let l2_ms = millis(RETRY_FOR) + 125_000;
        let wide_later = ForkTimeWitness::from_validated(l2_ms * 1_000, l2_ms * 1_000 + 1_000, wide_b, wide_b).unwrap();
        harness.dispatcher.set_source(pool_narrow.clone(), PoolTimeSource::Unreachable);
        harness.dispatcher.set_source(pool_wide.clone(), PoolTimeSource::Fixed(wide_later));
        let _ = plane.reclaim_cell_step().await.unwrap();
        assert_eq!(
            records.receipt_watermarks().read(&records.receipt_watermark_key(&pool_wide).unwrap()).await.unwrap().unwrap().value,
            5_000,
        );
        assert_eq!(
            records.receipt_watermarks().read(&records.receipt_watermark_key(&pool_narrow).unwrap()).await.unwrap().unwrap().value,
            65_000,
            "wide 120 s source must cover narrow 1.5 s target without double-widening keeper lead",
        );
        agent.withdraw().await;
    }

    #[tokio::test]
    async fn interrupted_fourth_dispatch_resumes_at_fifth_and_fences_old_cursor() {
        let pools = ["a", "b", "c", "d", "e"].map(Pool::new);
        let bounds = ValidatedClockBounds::DEFAULT;
        let witness = ForkTimeWitness::from_validated(100, 101, bounds, bounds).unwrap();
        let entered = Arc::new(tokio::sync::Notify::new());
        let harness = TestControlHarness::new(BTreeMap::from([
            (pools[3].clone(), PoolTimeSource::Interrupted(entered.clone())),
            (pools[4].clone(), PoolTimeSource::Fixed(witness)),
        ])).await;
        let (first, agent) = harness.start_control(&pools, ClockBounds::DEFAULT).await;
        let records = harness.records();
        let authority = records.active_authority_incarnation(&harness.cell).await.unwrap();
        let stale = records.next_reclaim_pools_batch(&harness.cell, Some(authority), 8).await.unwrap();
        tokio::select! {
            biased;
            result = first.reclaim_cell_step() => panic!("unexpected completed turn {result:?}"),
            _ = entered.notified() => {}
        }
        assert_eq!(harness.dispatcher.take_probed(), pools[..4].to_vec());
        assert!(records.reserve_probe_window(&harness.cell, &stale, &pools[3]).await.unwrap().is_none());
        agent.withdraw().await;
        let (next, agent) = harness.start_control(&pools, ClockBounds::DEFAULT).await;
        next.reclaim_cell_step().await.unwrap();
        assert_eq!(harness.dispatcher.take_probed(), vec![pools[4].clone()]);
        assert_eq!(records.receipt_birth_floor(&harness.cell).await.unwrap().unwrap().as_micros(), 100);
        agent.withdraw().await;
    }

    #[tokio::test]
    async fn five_pool_four_probe_restart_after_each_step_reaches_pool_e_and_repins() {
        let pools: Vec<Pool> = ["pool-a", "pool-b", "pool-c", "pool-d", "pool-e"]
            .into_iter()
            .map(Pool::new)
            .collect();
        let l_ms = millis(RETRY_FOR) + 65_000;
        let default_b = ValidatedClockBounds::DEFAULT;
        let healthy_e = ForkTimeWitness::from_validated(l_ms * 1_000, l_ms * 1_000 + 1_000, default_b, default_b).unwrap();

        let mut sources = BTreeMap::new();
        for p in &pools[..4] {
            sources.insert(p.clone(), PoolTimeSource::Unreachable);
        }
        sources.insert(pools[4].clone(), PoolTimeSource::Fixed(healthy_e));
        let harness = TestControlHarness::new(sources).await;
        let records = harness.records();

        // Seed one expired receipt on pool-e so we verify real end-to-end expiry once E is reached.
        let k_e = ReceiptKey { issued_at_millis: 1_000, principal: "p".into(), key: "e-old".into() };
        records.begin_receipt(&pools[4], &k_e, &settled_receipt(1_000, Db(Uuid::from_u128(55)), &pools[4])).await.unwrap().unwrap();

        // Step 1 (Incarnation 1): probes A..D (4 probes, all fail). Persists ONLY scheduler
        // navigation (probe_after_pool = Some("pool-d")), ZERO expiry writes!
        let (plane1, agent1) = harness.start_control(&pools, ClockBounds::DEFAULT).await;
        harness.reset_writes();
        let more1 = plane1.reclaim_cell_step().await.unwrap();
        assert!(more1, "exhausted 4 probes out of 5 pools must schedule prompt follow-up");
        assert_eq!(harness.dispatcher.take_probed(), pools[..4].to_vec());
        assert_eq!(harness.writes(), 1, "only durable PoolBacklogCursor navigation should be written on failed 4-of-5 probe");
        assert!(records.receipt_watermarks().read(&records.receipt_watermark_key(&pools[4]).unwrap()).await.unwrap().is_none());
        assert!(records.receipt_birth_floor(&harness.cell).await.unwrap().is_none());
        agent1.withdraw().await;

        // Restart Control (Incarnation 2, brand-new ControlPlane & instance UUID)!
        // Step 2 MUST probe pool-e FIRST (step 0), succeed immediately, advance floors/watermarks,
        // delete expired receipt, and keep probe_after_pool pinned before pool-e.
        let (plane2, agent2) = harness.start_control(&pools, ClockBounds::DEFAULT).await;
        let _ = plane2.reclaim_cell_step().await.unwrap();
        assert_eq!(harness.dispatcher.take_probed(), vec![pools[4].clone()]);
        assert_eq!(
            records.receipt_watermarks().read(&records.receipt_watermark_key(&pools[4]).unwrap()).await.unwrap().unwrap().value,
            5_000,
        );
        assert!(records.receipts().read(&records.receipt_key(&pools[4], &k_e).unwrap()).await.unwrap().is_none());
        agent2.withdraw().await;

        let advancing = ForkTimeWitness::from_validated(
            l_ms * 1_000 + 1, l_ms * 1_000 + 1_000, default_b, default_b,
        ).unwrap();
        harness.dispatcher.set_source(pools[4].clone(), PoolTimeSource::Fixed(advancing));
        let (plane3, agent3) = harness.start_control(&pools, ClockBounds::DEFAULT).await;
        let _ = plane3.reclaim_cell_step().await.unwrap();
        assert_eq!(harness.dispatcher.take_probed(), vec![pools[4].clone()]);
        let active_authority = records.active_authority_incarnation(&harness.cell).await.unwrap();
        let after3 = records
            .next_reclaim_pools_batch(&harness.cell, Some(active_authority), 1)
            .await
            .unwrap();
        assert_eq!(after3.base_cursor.probe_after_pool.as_deref(), Some("pool-d"));
        agent3.withdraw().await;
    }

    #[tokio::test]
    async fn repeated_lower_bound_probes_the_remaining_small_window_without_writes() {
        let pools = vec![Pool::new("pool-a"), Pool::new("pool-b"), Pool::new("pool-c")];
        let l_ms = millis(RETRY_FOR) + 65_000;
        let default_b = ValidatedClockBounds::DEFAULT;
        let healthy = ForkTimeWitness::from_validated(l_ms * 1_000, l_ms * 1_000 + 1_000, default_b, default_b).unwrap();

        let mut sources = BTreeMap::new();
        sources.insert(pools[0].clone(), PoolTimeSource::Unreachable);
        sources.insert(pools[1].clone(), PoolTimeSource::Fixed(healthy));
        sources.insert(pools[2].clone(), PoolTimeSource::Unreachable);
        let harness = TestControlHarness::new(sources).await;

        let (plane1, agent1) = harness.start_control(&pools, ClockBounds::DEFAULT).await;
        let _ = plane1.reclaim_cell_step().await.unwrap();
        assert_eq!(harness.dispatcher.take_probed(), vec![pools[0].clone(), pools[1].clone()]);
        agent1.withdraw().await;

        let (plane2, agent2) = harness.start_control(&pools, ClockBounds::DEFAULT).await;
        harness.reset_writes();
        let more2 = plane2.reclaim_cell_step().await.unwrap();
        assert!(!more2);
        assert_eq!(harness.dispatcher.take_probed(), vec![pools[1].clone(), pools[2].clone(), pools[0].clone()]);
        assert_eq!(harness.writes(), 0);
        agent2.withdraw().await;
    }

    #[tokio::test]
    async fn small_degraded_cell_with_no_prior_floor_performs_zero_writes_while_prior_floor_drains() {
        let pools = vec![Pool::new("pool-1"), Pool::new("pool-2"), Pool::new("pool-3")];
        let mut sources = BTreeMap::new();
        for p in &pools {
            sources.insert(p.clone(), PoolTimeSource::Unreachable);
        }
        let harness = TestControlHarness::new(sources).await;
        let records = harness.records();
        let (plane, agent) = harness.start_control(&pools, ClockBounds::DEFAULT).await;

        // <= 4 pools all failing with no prior floor/watermark => zero writes at all!
        harness.reset_writes();
        let more = plane.reclaim_cell_step().await.unwrap();
        assert!(!more);
        assert_eq!(harness.writes(), 0, "all <= 4 pools failing with no prior floor must perform zero writes");

        // Now install a prior durable watermark on pool-1 and seed an expired receipt behind it:
        // even with zero time quorum, bounded cleanup behind the prior durable floor STILL progresses
        // without advancing the watermark!
        let k_old = ReceiptKey { issued_at_millis: 1_000, principal: "p".into(), key: "prior".into() };
        records.begin_receipt(&pools[0], &k_old, &settled_receipt(1_000, Db(Uuid::from_u128(88)), &pools[0])).await.unwrap().unwrap();
        crate::lifecycle::seed_receipt_watermark(&records, &pools[0], 2_000).await.unwrap();
        let _ = plane.reclaim_cell_step().await.unwrap();
        assert!(records.receipts().read(&records.receipt_key(&pools[0], &k_old).unwrap()).await.unwrap().is_none());
        assert_eq!(
            records.receipt_watermarks().read(&records.receipt_watermark_key(&pools[0]).unwrap()).await.unwrap().unwrap().value,
            2_000,
            "no time quorum must never advance durable watermark",
        );
        agent.withdraw().await;
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_projection_keeps_the_old_watermark_drainable_and_the_new_decision_pending() {
        let pool = Pool::new("waiting");
        let lo = (millis(RETRY_FOR) + 65_000) * 1_000;
        let bounds = ValidatedClockBounds::DEFAULT;
        let witness = ForkTimeWitness::from_validated(lo, lo + 1_000, bounds, bounds).unwrap();
        let harness = TestControlHarness::new(BTreeMap::from([(pool.clone(), PoolTimeSource::Fixed(witness))])).await;
        let (plane, agent) = harness.start_control(std::slice::from_ref(&pool), ClockBounds::DEFAULT).await;
        let records = harness.records();
        let key = |issued| ReceiptKey { issued_at_millis: issued, principal: "p".into(), key: format!("k{issued}") };
        for issued in [1_000, 3_000] {
            let row = settled_receipt(issued, Db(Uuid::from_u128(42)), &pool);
            records.begin_receipt(&pool, &key(issued), &row).await.unwrap().unwrap();
        }
        crate::lifecycle::seed_receipt_watermark(&records, &pool, 2_000).await.unwrap();
        harness.block_watermark.store(true, Ordering::SeqCst);
        assert!(plane.reclaim_cell_step().await.unwrap());
        assert_eq!(harness.dispatcher.take_probed(), vec![pool.clone()]);
        assert!(plane.reclaim_cell_step().await.unwrap());
        assert!(harness.dispatcher.take_probed().is_empty());
        let marks = records.receipt_watermarks();
        let mark = records.receipt_watermark_key(&pool).unwrap();
        assert_eq!(marks.read(&mark).await.unwrap().unwrap().value, 2_000);
        let old = records.receipt_key(&pool, &key(1_000)).unwrap();
        let later = records.receipt_key(&pool, &key(3_000)).unwrap();
        assert!(records.receipts().read(&old).await.unwrap().is_none());
        assert!(records.receipts().read(&later).await.unwrap().is_some());

        harness.block_watermark.store(false, Ordering::SeqCst);
        harness.dispatcher.set_source(pool, PoolTimeSource::Unreachable);
        plane.reclaim_cell_step().await.unwrap();
        assert_eq!(marks.read(&mark).await.unwrap().unwrap().value, 5_000);
        assert!(records.receipts().read(&later).await.unwrap().is_none());
        agent.withdraw().await;
    }

    #[tokio::test]
    async fn stalled_cover_yields_to_an_advancing_fifth_after_restart() {
        let pools = ["a", "b", "c", "d", "e"].map(Pool::new);
        let bounds = ValidatedClockBounds::DEFAULT;
        let floor = (millis(RETRY_FOR) + 65_000) * 1_000;
        let witness = |lo| PoolTimeSource::Fixed(
            ForkTimeWitness::from_validated(lo, lo + 1_000, bounds, bounds).unwrap(),
        );
        let harness = TestControlHarness::new(BTreeMap::from([
            (pools[0].clone(), witness(floor)),
            (pools[4].clone(), witness(floor + 1_000)),
        ])).await;
        let records = harness.records();
        let (plane, agent) = harness.start_control(&pools, ClockBounds::DEFAULT).await;
        plane.reclaim_cell_step().await.unwrap();
        assert_eq!(harness.dispatcher.take_probed(), pools[..1]);
        let late = Pool::new("f");
        records.acquire_pool_policy(&harness.cell, &late, bounds).await.unwrap();
        assert!(plane.reclaim_cell_step().await.unwrap());
        assert_eq!(harness.dispatcher.take_probed(), pools[..4]);
        assert_eq!(records.receipt_birth_floor(&harness.cell).await.unwrap().unwrap().as_micros(), floor);
        let mark = records.receipt_watermark_key(&late).unwrap();
        assert_eq!(records.receipt_watermarks().read(&mark).await.unwrap().unwrap().value, 5_000);
        agent.withdraw().await;

        let changed = ["a", "b", "c", "e", "f"].map(Pool::new);
        let (resumed, agent) = harness.start_control(&changed, ClockBounds::DEFAULT).await;
        resumed.reclaim_cell_step().await.unwrap();
        assert_eq!(harness.dispatcher.take_probed(), vec![pools[4].clone()]);
        assert_eq!(records.receipt_birth_floor(&harness.cell).await.unwrap().unwrap().as_micros(), floor + 1_000);
        agent.withdraw().await;
    }

    #[tokio::test]
    async fn cancelled_useful_dispatch_revisits_after_cursor_removal_and_membership_change() {
        let pools = ["a", "b", "c", "d", "e"].map(Pool::new);
        let entered = Arc::new(tokio::sync::Notify::new());
        let harness = TestControlHarness::new(BTreeMap::from([
            (pools[4].clone(), PoolTimeSource::Interrupted(entered.clone())),
        ])).await;
        let records = harness.records();
        let (plane, agent) = harness.start_control(&pools, ClockBounds::DEFAULT).await;
        let authority = records.active_authority_incarnation(&harness.cell).await.unwrap();
        let batch = records.next_reclaim_pools_batch(&harness.cell, Some(authority), 8).await.unwrap();
        let reserved = records.reserve_probe_window(&harness.cell, &batch, &pools[3]).await.unwrap().unwrap();
        assert!(harness.dispatcher.take_probed().is_empty());
        tokio::select! {
            biased;
            result = plane.reclaim_cell_step() => panic!("unexpected completed turn {result:?}"),
            _ = entered.notified() => {}
        }
        assert_eq!(harness.dispatcher.take_probed(), vec![pools[4].clone()]);
        assert!(records.receipt_birth_floor(&harness.cell).await.unwrap().is_none());
        assert!(!records.advance_pool_backlog_cursor(&harness.cell, Some(&reserved), &batch.next_cursor).await.unwrap());
        agent.withdraw().await;

        let changed = ["a", "b", "d", "e", "f"].map(Pool::new);
        let bounds = ValidatedClockBounds::DEFAULT;
        let witness = ForkTimeWitness::from_validated(100, 101, bounds, bounds).unwrap();
        harness.dispatcher.set_source(pools[4].clone(), PoolTimeSource::Fixed(witness));
        let (next, agent) = harness.start_control(&changed, ClockBounds::DEFAULT).await;
        next.reclaim_cell_step().await.unwrap();
        assert_eq!(harness.dispatcher.take_probed(), changed[2..4].to_vec());
        assert_eq!(records.receipt_birth_floor(&harness.cell).await.unwrap().unwrap().as_micros(), 100);
        agent.withdraw().await;
    }

    #[tokio::test]
    async fn repeating_a_store_admission_moves_its_floor_only_on_later_keeper_time() {
        use rtdb_cell_records::records::{STORE_ADMISSION_TERM_MICROS, StoreAdmissionEdit};

        let pool = Pool::new("live");
        let mut harness = TestControlHarness::new(BTreeMap::new()).await;
        let clock = Arc::new(AtomicI64::new(harness.effects.wall().now().as_micros()));
        harness.effects = rtdb_effects::Effects::new(
            harness.effects.monotonic().clone(), rtdb_effects::manual::SharedWall::over(Arc::clone(&clock)),
            harness.effects.entropy().clone(), None,
        );
        let (plane, agent) = harness.start_control(std::slice::from_ref(&pool), ClockBounds::DEFAULT).await;
        let builds = rtdb_domain::revision::RevisionSet::new(["b".repeat(40)]).unwrap();
        let repeat = async || match plane.set_store_admission(0, builds.clone()).await.unwrap() {
            StoreAdmissionEdit::Recorded(record) => record,
            moved => panic!("the edit was not recorded: {moved:?}"),
        };
        let bounds = ValidatedClockBounds::DEFAULT;
        let answer = |lo| PoolTimeSource::Fixed(ForkTimeWitness::from_validated(lo, lo + 10, bounds, bounds).unwrap());

        // Without keeper time the edit stands and the floor does not.
        let recorded = repeat().await;
        assert_eq!((recorded.generation, recorded.floor, recorded.closes_after_micros), (1, 0, None));
        harness.dispatcher.set_source(pool.clone(), answer(100));
        let closes = repeat().await.closes_after_micros.unwrap();
        assert!(closes > clock.load(Ordering::SeqCst) + STORE_ADMISSION_TERM_MICROS, "a stated time of long ago opens no wait early");
        assert_eq!(repeat().await.floor, 0);
        harness.dispatcher.set_source(pool, answer(closes + 1));
        assert_eq!(repeat().await.floor, 0, "a stated time ahead of Control's clock ends no wait");
        clock.store(closes + 1, Ordering::SeqCst);
        assert_eq!(repeat().await.floor, 1);
        assert_eq!(plane.store_admission().await.unwrap().unwrap().floor, 1);
        agent.withdraw().await;
    }

    #[tokio::test]
    async fn a_keeper_time_ahead_of_controls_clock_raises_no_floor() {
        let pool = Pool::new("liar");
        let bounds = ValidatedClockBounds::DEFAULT;
        let now = rtdb_effects::system::effects().wall().now().as_micros();
        let lo = now + 3_600_000_000;
        let stated = ForkTimeWitness::from_validated(lo, lo, bounds, bounds).unwrap();
        let harness = TestControlHarness::new(BTreeMap::from([(pool.clone(), PoolTimeSource::Fixed(stated))])).await;
        let (plane, agent) = harness.start_control(std::slice::from_ref(&pool), ClockBounds::DEFAULT).await;
        plane.reclaim_cell_step().await.unwrap();
        assert_eq!(harness.dispatcher.take_probed(), std::slice::from_ref(&pool));
        assert!(harness.records().receipt_birth_floor(&harness.cell).await.unwrap().is_none());
        assert!(plane.believed(stated).is_err());
        let true_time = ForkTimeWitness::from_validated(now, now, bounds, bounds).unwrap();
        assert_eq!(plane.believed(true_time).unwrap(), true_time);
        agent.withdraw().await;
    }

    #[tokio::test]
    async fn withdrawn_leader_cannot_publish_either_clock() {
        let pool = Pool::new("gone");
        let harness = TestControlHarness::new(BTreeMap::new()).await;
        let (plane, agent) = harness.start_control(std::slice::from_ref(&pool), ClockBounds::DEFAULT).await;
        let records = harness.records();
        let authority = plane.reclamation_leader_authority().await.unwrap();
        assert!(authority.is_some());
        agent.withdraw().await;
        let bounds = ValidatedClockBounds::DEFAULT;
        let lo = (millis(RETRY_FOR) + 70_000) * 1_000;
        let witness = ForkTimeWitness::from_validated(lo, lo, bounds, bounds).unwrap();
        let target_policy = TargetClockPolicy::CellWide(bounds);
        let outcome = records.reclaim_expired_receipts_owned(
            &harness.cell, &pool, plane.as_ref(), authority,
            WatermarkAdvanceEvidence::Witness { witness, target_policy },
            RETRY_FOR, 60_000, 1, 1, true,
        ).await.unwrap();
        assert!(outcome.fenced);
        assert!(records.reclaim_expired_receipt_births_owned(
            &harness.cell, plane.as_ref(), authority,
            BirthFloorAdvanceEvidence::Witness { witness, target_policy }, 1, 1, true,
        ).await.is_err());
        assert!(records.receipt_birth_floor(&harness.cell).await.unwrap().is_none());
        assert!(records.receipt_watermarks().read(&records.receipt_watermark_key(&pool).unwrap()).await.unwrap().is_none());
    }

    #[test]
    fn live_keeper_time_dispatch_propagates_policy_floor_through_control_plane() {
        use logkeeper_contract::{CellId, NodeId as KeeperNodeId, NoRoots, Scope};
        use logkeeper_testkit::{MemoryKeepers, MemorySegmentKeys};

        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(31),
            rtdb_effects::deterministic::FaultPlan::empty(),
        )
        .unwrap();
        det.block_on(async {
            let cell_id = CellId::new("cell-reclaim").unwrap();
            let keepers = MemoryKeepers::new(3, 3, 1_000).in_cell(cell_id.clone()).unwrap();
            let lk_pool = logkeeper_testkit::test_pool("pool-live");
            let tier = rtdb_log::keeper::LogTier::new(
                rtdb_log::keeper::KeeperBoundary::standard(
                    keepers.port([1; 32], KeeperNodeId(1), cell_id.clone(), lk_pool.clone()),
                    rtdb_log::keeper::Placement::Static(keepers.members()),
                ),
                Arc::new(logkeeper::MemoryRegisters::new()),
                cell_id.clone(),
                lk_pool.clone(),
                1_000,
                logkeeper::LogConfig::new(Duration::from_millis(1_000)),
                keepers.identities(),
                Arc::new(MemorySegmentKeys::new()),
                Arc::new(NoRoots),
                rtdb_log::keeper::node_ports(&rtdb_effects::system::effects()),
            )
            .unwrap();
            let scope = Scope { cell: cell_id, pool: lk_pool };
            let db_log = rtdb_log::PoolLog::new(
                tier.log().unwrap(),
                keepers.identities(),
                rtdb_log::CellLimits::TEST_DEFAULT,
                scope,
            )
            .database(Uuid::nil());
            let kt = rtdb_log::KeeperTime::new(&db_log);

            let pool = Pool::new("pool-live");
            let mut sources = BTreeMap::new();
            sources.insert(pool.clone(), PoolTimeSource::LiveKeeper(kt));
            for name in ["a", "b", "c", "d"] {
                sources.insert(Pool::new(name), PoolTimeSource::Timeout);
            }
            let harness = TestControlHarness::new(sources).await;
            let records = harness.records();

            let (wide, first) = harness.start_control(&[], wide_120s()).await;
            wide.reclaim_cell_step().await.unwrap();
            assert!(records.receipt_birth_floor(&harness.cell).await.unwrap().is_none());
            first.withdraw().await;

            let pools = ["a", "b", "c", "d", "pool-live"].map(Pool::new);
            let (narrow, second) = harness.start_control(&pools, ClockBounds::DEFAULT).await;
            assert!(narrow.reclaim_cell_step().await.unwrap());
            assert_eq!(harness.dispatcher.take_probed(), pools[..4].to_vec());
            assert!(records.receipt_birth_floor(&harness.cell).await.unwrap().is_none());
            second.withdraw().await;

            let (restarted, agent2) = harness.start_control(&pools, ClockBounds::DEFAULT).await;
            restarted.reclaim_cell_step().await.unwrap();
            assert_eq!(harness.dispatcher.take_probed(), vec![pool]);
            assert_eq!(db_log.policy_floor(), ClockBounds::DEFAULT);
            assert!(records.receipt_birth_floor(&harness.cell).await.unwrap().is_some());
            assert_eq!(
                records.receipt_birth_snapshot(&harness.cell).await.unwrap().unwrap().policy,
                Some(ValidatedClockBounds::new(wide_120s()).unwrap()),
            );
            agent2.withdraw().await;
        });
    }

    #[tokio::test]
    async fn multi_batch_uncovered_pool_sets_cycle_more_so_earlier_batch_revisits_after_probe_discovers_wide_source() {
        // 10 live pools (> MAX_RECLAIM_POOLS_PER_STEP = 8): p01..p04 are narrow (1.5 s), p05 is
        // healthy wide (120 s), and p01 requires 120 s. Step 1 sweeps batch 1 [p01..p08] while
        // probing only [p01..p04] -> p01 is uncovered (probe_more = true) so cycle_more MUST be
        // set; Step 2 sweeps [p09, p10], discovers p05 at step 0, wraps, and STILL returns
        // Ok(true) because prev_cycle_more was preserved, promptly revisiting p01 on Step 3!
        let pools: Vec<Pool> = (1..=10).map(|i| Pool::new(format!("p{i:02}"))).collect();
        let l_ms = millis(RETRY_FOR) + 125_000;
        let default_b = ValidatedClockBounds::DEFAULT;
        let wide_b = ValidatedClockBounds::new(wide_120s()).unwrap();
        let narrow_w = ForkTimeWitness::from_validated(l_ms * 1_000, l_ms * 1_000 + 1_000, default_b, default_b).unwrap();
        let wide_w = ForkTimeWitness::from_validated(l_ms * 1_000, l_ms * 1_000 + 1_000, wide_b, wide_b).unwrap();

        let mut sources = BTreeMap::new();
        for p in &pools[..4] {
            sources.insert(p.clone(), PoolTimeSource::Fixed(narrow_w));
        }
        sources.insert(pools[4].clone(), PoolTimeSource::Fixed(wide_w));
        for p in &pools[5..] {
            sources.insert(p.clone(), PoolTimeSource::Unreachable);
        }
        let harness = TestControlHarness::new(sources).await;
        let records = harness.records();
        let k_p01 = ReceiptKey { issued_at_millis: 1_000, principal: "p".into(), key: "p01-old".into() };
        records.begin_receipt(&pools[0], &k_p01, &settled_receipt(1_000, Db(Uuid::from_u128(101)), &pools[0])).await.unwrap().unwrap();

        // Step 1: probes p01..p04 (all narrow 1.5 s), p01 target is 120 s -> uncovered, cycle_more=true.
        let (plane1, agent1) = harness.start_control(&pools, ClockBounds::DEFAULT).await;
        records.acquire_pool_policy(&harness.cell, &pools[0], wide_b).await.unwrap();
        assert!(plane1.reclaim_cell_step().await.unwrap());
        assert_eq!(harness.dispatcher.take_probed(), pools[..4].to_vec());
        assert!(records.receipt_watermarks().read(&records.receipt_watermark_key(&pools[0]).unwrap()).await.unwrap().is_none());
        agent1.withdraw().await;

        // Subsequent restarted steps drain the rest of the multi-batch cycle (retaining cycle_more
        // across the wrap!) and revisit p01 promptly with p05 (120 s) at step 0 without ever
        // falling back to the 30 s idle interval before p01 is reclaimed.
        for step_idx in 0..6 {
            let lo = l_ms * 1_000 + step_idx + 1;
            let newer = ForkTimeWitness::from_validated(lo, lo + 1_000, wide_b, wide_b).unwrap();
            harness.dispatcher.set_source(pools[4].clone(), PoolTimeSource::Fixed(newer));
            let (plane, agent) = harness.start_control(&pools, ClockBounds::DEFAULT).await;
            let more = plane.reclaim_cell_step().await.unwrap();
            assert_eq!(harness.dispatcher.take_probed(), vec![pools[4].clone()]);
            agent.withdraw().await;
            if records.receipts().read(&records.receipt_key(&pools[0], &k_p01).unwrap()).await.unwrap().is_none() {
                break;
            }
            assert!(more, "cycle_more must keep draining across wrap until p01 is revisited (step {step_idx})");
        }
        assert_eq!(
            records.receipt_watermarks().read(&records.receipt_watermark_key(&pools[0]).unwrap()).await.unwrap().unwrap().value,
            5_000,
        );
        assert!(records.receipts().read(&records.receipt_key(&pools[0], &k_p01).unwrap()).await.unwrap().is_none());
    }

    const HOLDER: [u8; 32] = [8; 32];

    fn only(pools: &[&Pool]) -> PoolCeiling {
        let names: Vec<PoolName> = pools.iter().map(|pool| PoolName::try_from(pool.as_str().to_owned()).unwrap()).collect();
        PoolCeiling::Pools { pools: NonemptyPools::try_from(names).unwrap() }
    }

    fn holder(cell: &Cell) -> TenantSelector {
        TenantSelector::CapabilityKey { cell: CellName::try_from(cell.as_str().to_owned()).unwrap(), key_digest: HOLDER }
    }

    /// A live chain of [`HOLDER`] over the whole cell, for the pools of `pool_ceiling`.
    fn proof(harness: &TestControlHarness, signer: &PoolSigner, pool_ceiling: PoolCeiling) -> CallerProof {
        let cell = CellName::try_from(harness.cell.as_str().to_owned()).unwrap();
        let leaf = Leaf {
            pool_ceiling, cell: cell.clone(), root: RootRef::Operator(RootId::try_from(ASSIGNMENT_ROOT.to_owned()).unwrap()),
            root_version: 1, parent_digest: [0; 32], subject_key: HOLDER, rights: RightSet::only(Right::Read),
            access: Some(Access::RECOVER), coverage: Coverage::Cell,
            expires_at: Timestamp(harness.effects.wall().now().as_micros() + 60_000_000),
        };
        let chain = Chain::single_leaf(cell, leaf.root.clone(), 1, Signed::sign(&leaf, signer).unwrap()).unwrap();
        CallerProof { actor: holder(&harness.cell), subject_key: HOLDER, signed_chain: chain.encode_cbor() }
    }

    fn placed_order(harness: &TestControlHarness, key: &str) -> ReceiptKey {
        ReceiptKey {
            issued_at_millis: harness.effects.wall().now().as_millis(), key: key.into(),
            principal: rtdb_trust::actor::lifecycle_principal(HOLDER, &holder(&harness.cell)),
        }
    }

    fn placed_create(harness: &TestControlHarness, database: Db, name: &str) -> PlacedCreate {
        PlacedCreate {
            statement: BirthStatement::new([0x5a; 32]).unwrap(), custody_edep: None,
            ordering: rtdb_typed::reservation::DatabaseOrdering::Shared, stale_work_bound_micros: None,
            pool_class: PoolClass::parse("hot").unwrap(), name: DatabaseName::parse(name).unwrap(), database, history_window: None,
            custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable, census: CensusRegister::ungrouped(),
            audience: TenantSelectors::provision(holder(&harness.cell), None).unwrap(), feed_key: Vec::new(), ceilings: Default::default(),
        }
    }

    async fn trusting(plane: &ControlPlane) -> PoolSigner {
        let signer = PoolSigner::new(1, &[19; 32]);
        plane.grant_roots.genesis(&AssignmentRoot::new(signer.slot().key().clone())).await.unwrap();
        signer
    }

    #[tokio::test]
    async fn control_chooses_only_among_open_covered_pools_of_the_class_and_waives_headroom_for_a_prepared_range_alone() {
        let harness = TestControlHarness::new(BTreeMap::new()).await;
        let [a, b, closed, cold, unknown] = ["pool-a", "pool-b", "pool-closed", "pool-cold", "pool-unknown"].map(Pool::new);
        let (plane, _agent) = harness.start_control(&[a.clone(), b.clone(), closed.clone(), cold.clone()], ClockBounds::DEFAULT).await;
        let records = harness.records();
        let (hot, other) = (PoolClass::parse("hot").unwrap(), PoolClass::parse("cold").unwrap());
        for (pool, class) in [(&a, &hot), (&b, &hot), (&closed, &hot), (&cold, &other)] {
            records.bind_pool_class(pool, class).await.unwrap();
        }
        records.retire_route_pool(&harness.cell, &closed).await.unwrap();
        let chosen = async |cover: PoolCeiling, holds_range: Option<&Pool>, db: u128| {
            let wanted = PoolWanted { class: &hot, domain: None, cover: &cover, exclude: None, holds_range };
            plane.choose_pool(&wanted, Db(Uuid::from_u128(db))).await.unwrap()
        };

        let mut wide = std::collections::BTreeSet::new();
        for db in 1..=64 {
            wide.extend(chosen(PoolCeiling::CellWide, None, db).await);
            assert_eq!(chosen(only(&[&b]), None, db).await.as_ref(), Some(&b));
            assert_eq!(chosen(only(&[&b, &closed, &cold, &unknown]), None, db).await.as_ref(), Some(&b));
        }
        assert_eq!(wide, std::collections::BTreeSet::from([a.clone(), b.clone()]), "without a ceiling both pools take databases");
        for pool in [&closed, &cold, &unknown] {
            assert_eq!(chosen(only(&[pool]), None, 1).await, None);
            assert_eq!(chosen(only(&[pool]), Some(pool), 1).await, None, "a prepared range waives headroom and nothing else");
        }

        let now = rtdb_cell_records::timing::wall_millis(harness.effects.wall().as_ref());
        let load = |version: u64, utilization: f64, draining: bool| {
            let held = plane.membership().pool(&b).unwrap();
            let member = harness.node_member(&b, now, utilization, draining);
            plane.membership().install_fixture(&b, Some(&*held), PoolView::published(&b, version, now, now + 60_000, vec![member]));
        };
        load(2, 1.0, false);
        assert_eq!(chosen(only(&[&b]), None, 1).await, None);
        assert_eq!(chosen(only(&[&b]), Some(&b), 1).await.as_ref(), Some(&b));
        assert_eq!(chosen(only(&[&a]), Some(&b), 1).await.as_ref(), Some(&a), "a range never leaves the cover");
        load(3, 1.0, true);
        assert_eq!(chosen(only(&[&b]), Some(&b), 1).await, None, "no live node takes the range");
    }

    /// The sealed birth of `child` as a branch of `parent`, with the digest of a filter or without one.
    fn branch_birth(parent: Db, child: Db, filter: Option<[u8; 32]>) -> Vec<u8> {
        use logkeeper_contract::{
            BatchSeal, CellId, DbId, DbRef, FeedKey, KeeperId, LOG_FORMAT, Lsn, Member, Predecessor, Replication, SegmentGenesis,
            Signer, StoreIncarnation, Zone, chain_base, plain_root,
        };
        use rtdb_history::{
            frame_header::{FrameCoordinates, FrameHeader, FrameOpening},
            lineage::{Audience, AudienceSalt, Birth, ForkOrigin, ForkPoint, ForkedBirth},
        };
        use rtdb_log::{sealed_frame::{SealedBirth, SealedFrames}, writer_seal::WriterSeal};
        use rtdb_value::coord::{Cut, DatabaseId, TimedCut};

        let signer = Signer::from_seed(&[7; 32]);
        let db = DbId(child.0.as_u128());
        let members = (1..=3).map(|id| Member {
            keeper: KeeperId(id), zone: Zone::new(format!("euw1-az{id}")).unwrap(), store: StoreIncarnation::volatile(KeeperId(id)),
        }).collect();
        let genesis = logkeeper_testkit::bind_writer(SegmentGenesis {
            writer_binding: logkeeper_testkit::unbound_writer(),
            format: LOG_FORMAT, admission: 0, quiet_ms: 0,
            db: DbRef { cell: CellId::new("c").unwrap(), pool: logkeeper_testkit::test_pool("p"), db },
            feed_key: FeedKey::for_database(db),
            writer: [1; 32], writer_node: logkeeper_contract::NodeId(1), segment_key: signer.public_key(),
            base: Lsn(1), predecessor: Predecessor::Empty, members, masking_base: Lsn(0), nonce: 1,
            last_allowed: Lsn(logkeeper_contract::MAX_SEGMENT_RECORDS),
        });
        let from = ForkPoint {
            cut: TimedCut { basis: Cut::new(parent.0.into_bytes(), 5), system_time: Timestamp(9) }, filter: filter.map(Into::into),
        };
        let terms = BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32]));
        let birth = ForkedBirth::new(DatabaseId(child.0.into_bytes()), ForkOrigin::Branch { from }, terms).unwrap();
        let opening = FrameOpening {
            header: FrameHeader::Genesis {
                segment: genesis.id(), birth: Birth::Forked(birth), coordinates: FrameCoordinates::aligned(5), digest: [3; 32],
            },
            record_leaf: [5; 32],
        };
        let root = plain_root(Lsn(1), [opening.commitment().unwrap()].into_iter()).unwrap();
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(1), Lsn(0), chain_base(genesis.id()), [8; 32], root, Lsn(1));
        let witness = WriterSeal { genesis, seal: Some(seal) };
        SealedBirth::from_batch(SealedFrames::open(witness, vec![opening], Replication::Standard).unwrap()).unwrap().encode().unwrap()
    }

    #[tokio::test]
    async fn a_full_pool_takes_the_attach_of_a_fork_only_where_the_signed_birth_shows_a_range_of_it() {
        let harness = TestControlHarness::new(BTreeMap::new()).await;
        let [full, free] = ["pool-full", "pool-free"].map(Pool::new);
        let (plane, _agent) = harness.start_control(&[full.clone(), free.clone()], ClockBounds::DEFAULT).await;
        let records = harness.records();
        let domain = rtdb_identity::issuer_records::StorageBinding::in_memory("one");
        for pool in [&full, &free] {
            records.bind_pool_domain(pool, &domain).await.unwrap();
            records.bind_pool_class(pool, &PoolClass::parse("hot").unwrap()).await.unwrap();
        }
        let now = rtdb_cell_records::timing::wall_millis(harness.effects.wall().as_ref());
        let held = plane.membership().pool(&full).unwrap();
        let member = harness.node_member(&full, now, 1.0, false);
        plane.membership().install_fixture(&full, Some(&*held), PoolView::published(&full, 2, now, now + 60_000, vec![member]));

        let [parent, range, whole, other] = [1, 2, 3, 4].map(|id| Db(Uuid::from_u128(id)));
        let chosen = async |key: &str, child: Db, birth_bytes: Vec<u8>, cover: PoolCeiling| {
            let reservation = placed_order(&harness, key);
            records.begin_receipt(&full, &reservation, &ReceiptRecord {
                request_fingerprint: [0; 32], planned: Some(child),
                fork_expires_at: None, drop_plan: None, loss_plan: None, brought_by: None, ordered_again: false,
                outcome: Some(LifecycleOutcome::Forked { child, parent, writer_epoch: 1, pool: full.clone(), birth_bytes }),
                issued_at_millis: reservation.issued_at_millis,
            }).await.unwrap().unwrap();
            plane.choose_attach_pool(&full, child, &reservation, &cover).await
        };
        let signed = branch_birth(parent, range, Some([6; 32]));
        assert_eq!(chosen("range", range, signed.clone(), only(&[&full])).await.unwrap(), full);
        assert_eq!(chosen("wide", range, signed.clone(), only(&[&full, &free])).await.unwrap(), free, "another pool has room");
        for (key, child, birth) in [
            ("whole", whole, branch_birth(parent, whole, None)),
            ("another", other, signed.clone()),
            ("broken", range, signed[..signed.len() - 1].to_vec()),
        ] {
            let refused = chosen(key, child, birth, only(&[&full])).await.unwrap_err();
            assert_eq!(refused.code, rtdb_cell_records::errors::NO_BIRTH_POOL, "{key}");
        }
    }

    #[tokio::test]
    async fn a_repeated_create_goes_on_only_in_its_reserved_pool_and_answers_a_recorded_birth_under_any_ceiling() {
        use rtdb_cell_records::errors::{BIRTH_POOL_UNCOVERED, CLAIMED_ID_TAKEN, NO_BIRTH_POOL};
        use rtdb_value::error::OutcomeEffect;

        let harness = TestControlHarness::new(BTreeMap::new()).await;
        let [a, b, relay] = ["pool-a", "pool-b", "pool-relay"].map(Pool::new);
        let (plane, _agent) = harness.start_control(&[a.clone(), b.clone(), relay.clone()], ClockBounds::DEFAULT).await;
        let records = harness.records();
        for (pool, class) in [(&a, "hot"), (&b, "hot"), (&relay, "cold")] {
            records.bind_pool_class(pool, &PoolClass::parse(class).unwrap()).await.unwrap();
        }
        let signer = trusting(&plane).await;
        let (db, order) = (Db(Uuid::from_u128(42)), placed_order(&harness, "order"));
        let ask = async |cover: PoolCeiling, order: &ReceiptKey, name: &str| {
            let node = NodeId::new("node-relay");
            plane.create_placed(order.clone(), placed_create(&harness, db, name), &proof(&harness, &signer, cover), (&relay, node)).await
        };

        let none = ask(only(&[&relay]), &order, "orders").await.unwrap_err();
        assert_eq!((none.code.clone(), none.effect()), (NO_BIRTH_POOL, OutcomeEffect::NotApplied));
        assert!(none.is_without_effect());
        assert!(!none.message.as_deref().unwrap_or_default().contains("pool-"), "the refusal names no pool");
        assert!(records.named(&harness.cell, db).await.unwrap().is_none());

        // The pool reserves the birth, and its answer is lost.
        assert!(ask(only(&[&a, &relay]), &order, "orders").await.is_err());
        let reserved = async || records.named(&harness.cell, db).await.unwrap().unwrap().value.provisioned.unwrap().pool;
        assert_eq!(reserved().await, a);
        let uncovered = ask(only(&[&b, &relay]), &order, "orders").await.unwrap_err();
        assert_eq!((uncovered.code.clone(), uncovered.effect()), (BIRTH_POOL_UNCOVERED, OutcomeEffect::MayHaveApplied));
        assert!(!uncovered.is_without_effect());
        assert!(!uncovered.message.as_deref().unwrap_or_default().contains("pool-"), "the refusal names no pool");
        assert_eq!(reserved().await, a, "a repeat chooses no other pool");
        // Another request hears of another birth, and nothing of a pool.
        let another = ask(only(&[&b, &relay]), &order, "billing").await.unwrap_err();
        assert_eq!((another.code.clone(), another.is_without_effect()), (CLAIMED_ID_TAKEN, false), "the key reserved this birth");

        harness.dispatcher.births.store(true, Ordering::SeqCst);
        let born = ask(only(&[&a, &b, &relay]), &order, "orders").await.unwrap();
        assert!(matches!(&born, LifecycleOutcome::Created { database, pool, .. } if *database == db && *pool == a));
        assert_eq!(ask(only(&[&b, &relay]), &order, "orders").await.unwrap(), born, "the caller hears of its own birth under any ceiling");
    }

    #[tokio::test]
    async fn an_attach_needs_a_chain_over_its_preparation_pool_and_over_the_placement_that_an_earlier_attempt_claimed() {
        use rtdb_cell_records::errors::{BIRTH_POOL_UNCOVERED, FORK_RESERVATION_MISSING, NO_BIRTH_POOL};
        use rtdb_cell_records::records::{DatabaseEnd, EndedAccess, EndedAt, EndedDatabase, ForkDisposition, ForkPublication, ForkSource};
        use rtdb_value::{coord::TerminalCut, error::OutcomeEffect};

        let harness = TestControlHarness::new(BTreeMap::new()).await;
        let [a, b] = ["pool-a", "pool-b"].map(Pool::new);
        let (plane, _agent) = harness.start_control(&[a.clone(), b.clone()], ClockBounds::DEFAULT).await;
        let records = harness.records();
        let signer = trusting(&plane).await;
        let (parent, child) = (Db(Uuid::from_u128(1)), Db(Uuid::from_u128(2)));
        records.create_named(&harness.cell, child, &NamedRecord {
            fork_source: Some(ForkSource { parent, cut: TerminalCut { position: 7, time_micros: None } }),
            fork_reservation_pool: Some(a.clone()),
            ..NamedRecord::at_birth(None, Some(BirthStatement::new([0x5a; 32]).unwrap()))
        }).await.unwrap();
        let reservation = placed_order(&harness, "fork");
        records.begin_receipt(&a, &reservation, &ReceiptRecord {
            request_fingerprint: [1; 32], planned: Some(child), fork_expires_at: None, drop_plan: None, loss_plan: None,
            brought_by: None, ordered_again: false, outcome: None, issued_at_millis: reservation.issued_at_millis,
        }).await.unwrap().unwrap();
        let audience = TenantSelectors::provision(holder(&harness.cell), None).unwrap();
        let attach = async |child: Db, cover: PoolCeiling, relay: &Pool| {
            let proof = proof(&harness, &signer, cover);
            plane.attach_placed(PlacedAttach {
                child, name: None, reservation: reservation.clone(), ceilings: Default::default(),
                source: ForkSource { parent, cut: TerminalCut { position: 7, time_micros: None } }, feed_key: Vec::new(),
                audience: PlacedAttachAudience::Inherited { audience: audience.clone(), proof },
            }, (relay, NodeId::new("node-relay"))).await.unwrap_err()
        };
        let ask = async |cover: PoolCeiling, relay: &Pool| attach(child, cover, relay).await;

        // An unknown child and one that ended under another reservation get one answer.
        let gone = Db(Uuid::from_u128(3));
        let never = attach(gone, only(&[&a]), &a).await;
        assert_eq!((never.code.clone(), never.is_without_effect()), (FORK_RESERVATION_MISSING, false));
        let access = EndedAccess::of(gone, &a, &Default::default());
        let kept = NamedRecord::at_birth(None, Some(BirthStatement::new([0x5a; 32]).unwrap()));
        records.record_end(&harness.cell, gone, &EndedDatabase::of(gone, &kept, DatabaseEnd::Dropped, EndedAt::default(), access)).await.unwrap();
        let ended = attach(gone, only(&[&a]), &a).await;
        assert_eq!((ended.code.clone(), ended.is_without_effect()), (FORK_RESERVATION_MISSING, false));

        let none = ask(only(&[&b]), &b).await;
        assert_eq!((none.code.clone(), none.effect()), (NO_BIRTH_POOL, OutcomeEffect::NotApplied));
        assert!(none.is_without_effect());
        assert!(records.fork_disposition(&a, child).await.unwrap().is_none());

        let claim = ForkDisposition::Claimed { binding: ForkPublication {
            name: None, audience: audience.clone(), ceilings: Default::default(), owner: reservation.clone(), placement: b.clone(),
            birth_bytes: vec![1], export: None,
        } };
        records.put_fork_disposition(&a, child, None, &claim).await.unwrap();
        for (cover, relay) in [(only(&[&a]), &a), (only(&[&b]), &b)] {
            let refused = ask(cover, relay).await;
            assert_eq!((refused.code.clone(), refused.effect()), (BIRTH_POOL_UNCOVERED, OutcomeEffect::MayHaveApplied));
        }
        assert_ne!(ask(only(&[&a, &b]), &a).await.code, BIRTH_POOL_UNCOVERED);
    }
}
