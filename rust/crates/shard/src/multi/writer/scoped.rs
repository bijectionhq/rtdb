//! A scoped erase's coordinator (SHARD-v2 §5.1 K4, K5, K6, K12, R56): an erase by unit in a database that scopes its erases,
//! and a fork member's derived erase, are each one `Xact` scoped to the owners of the units' family, never a gating global.
//!
//! 1. **Turn and freeze (E2, K4).** Home admits a versionless Turn before the coordinator freezes every unit's anchor
//!    under the erase's plan ([`AnchorCommit::Freeze`]): an attach
//!    at or above the freeze is refused, so the family's registered places (`Fam`) are exact from it on.
//! 2. **Family.** It reads each anchor at its owner after the freeze: `Fam` is the union of their places.
//! 3. **Scoped grant (K5).** It asks home a framed grant naming every owner of `Fam` and of the anchors
//!    ([`crate::multi::home::scoped_owners`]), with the owners of every cell its transaction writes, stages, guards, reads or
//!    claims; home writes `ScopedGrant` durably before any hold or the reply. A transaction may write beside its erase on any
//!    owner, each write guarded at its owner at `v − 1` (R71). An owner it only guards, reads or claims answers at the same
//!    predecessor under X22, without a hold or copy.
//! 4. **Decision and copies (K6).** It decides over every participant's reads at `v − 1`: each unit's freeze must stand there
//!    (the decision refuses otherwise, retryably) and closes at its anchor; every participant's share carries the units'
//!    closure ([`ShardWriter::close_shares`]), which its copy folds at `v` atomically with its writes.
//! 5. **Entry (K7, K8).** Home writes the erase's entry from its `Xact` in version order, and the acknowledgement waits for the
//!    mask (the writer's plane, `ledger_scoped_erase`).
//!
//! A member's derived erase (K12) is the same `Xact` with no write of its own: the member's resolution kernel, whose units the
//! family erase names, its plan its resolution key's, its scope naming the family erase it resolves. Nothing here runs at
//! N = 1, nor in a database never placed, which is not scoped yet.

use crate::HeadPlacement as _;
use std::{collections::BTreeSet, future::Future, sync::Arc, time::Duration};

use rtdb_fold_persisted::errors::UNIT_ERASING;
use rtdb_format::log_record::shard::FreezeAttempt;
use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{ScopedErase, Share};
use rtdb_tx::{anchors::{AnchorCommit, scoped_plan}, request::{FamilyResolution, Request}, transact::{OwnedBy, Receipt, TransactionRecord}};
use rtdb_value::{ coord::Version, error::{Anomaly, Result}, id::Place, unit_digest::UnitAnchorKey};

use crate::{AskEraseTurn, AwaitEraseTurn, EraseDeferred, ErasePlan, EraseTicket, EraseTurn, EraseTurnAnswer, FrozenErase, ScopedAsk, ShardPort};
use crate::multi::erase_turn::{EraseCross, EraseWork};
use crate::owner::passive::share_roles::ShareRoles;
use super::{ShardWriter, cross, entry::Ready, row_cells};
use super::hold::{HoldOpened, HoldRequest, HoldSnapshot};

pub(crate) const RENEW_EVERY: Duration = Duration::from_millis(100);

enum ScopedWork<'s, 'a> {
    Client(&'s Ready<'a>),
    Derived(&'s Request),
}

fn retry_erase(error: &Anomaly) -> bool {
    error.code == UNIT_ERASING || error.code == crate::errors::PLACE_DRAINING || crate::is_moved(error) || crate::is_stale(error)
        || hold_retry(error)
}

/// §2.10-H.2.3, H.2.6, H.19 U6, U10: a lost hold CAS, a hold of the family in the way, a capture that cannot complete yet, and an
/// ancestor's instance gating this run's own appends all end the turn as a retryable refusal; the run asks again under E.13.
fn hold_retry(error: &Anomaly) -> bool {
    use rtdb_value::error::{BusyKind, Kind};
    error.code == Kind::Busy(BusyKind::ErasureFenced).code() || error.code == rtdb_unit_store::errors::HOLD_GATED
}

fn refused(receipt: &Receipt) -> bool {
    matches!(&receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Refused { .. })
}

fn refused_retry(receipt: &Receipt) -> bool {
    matches!(&receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Refused { error } if retry_erase(error))
}

async fn renew_while<T>(port: Arc<dyn ShardPort>, watch: AwaitEraseTurn, work: impl Future<Output = T>) -> T {
    tokio::pin!(work);
    loop {
        tokio::select! {
            result = &mut work => return result,
            () = tokio::time::sleep(RENEW_EVERY) => {
                tokio::select! {
                    result = &mut work => return result,
                    _ = port.await_erase_turn(watch) => {}
                }
            }
        }
    }
}

pub(in crate) struct ScopedDecision {
    pub ask: ScopedAsk,
    pub attempt: FreezeAttempt,
    /// The run's hold instance and its captures, bound to that instance (§2.10-H.15.5): any close discards them, and the next
    /// turn captures again under a new instance, even under the same freeze attempt.
    pub hold: Option<HoldSnapshot>,
}

struct Snapshot {
    decision: ScopedDecision,
    freeze: FrozenErase,
}

/// A coordinator run suspended between Home attempts, with no writer borrow or speculative decisions.
pub(crate) struct ScopedRun {
    units: Vec<UnitAnchorKey>,
    run: ErasePlan,
    coordinator_epoch: u64,
    resolves: Option<([u8; 16], u64)>,
    ticket: Option<EraseTicket>,
    extra: BTreeSet<ShardId>,
    snapshot: Option<Snapshot>,
    /// The legal hold the run's request carries, read once at its entry (§2.10-H.2.2).
    hold: Option<HoldRequest>,
}

#[derive(Default)]
pub(super) struct CoordinatorRuns(BTreeSet<[u8; 32]>);

pub(crate) enum ParkedWrite {
    Take,
    Owner(ScopedRun),
    Waiting(BTreeSet<UnitAnchorKey>),
    WaitingForDerived,
}

pub(crate) enum WriteOutcome {
    Answered(Result<Receipt>),
    Parked(ParkedWrite),
}

impl WriteOutcome {
    pub(crate) fn from_grant_result(answer: Result<Receipt>) -> Self {
        match answer {
            Err(error) if crate::errors::is_take_deferred(&error) => Self::Parked(ParkedWrite::Take),
            answer => Self::Answered(answer),
        }
    }
}

impl ScopedRun {
    pub(crate) async fn withdraw(self, writer: &ShardWriter) {
        if let Some(ticket) = self.ticket {
            let watch = AwaitEraseTurn { run: self.run, coordinator_epoch: self.coordinator_epoch, ticket, k_seen: None };
            let _ = writer.port.withdraw_erase_turn(watch).await;
        }
    }
}

impl ShardWriter {
    /// The units `ready` erases where this writer coordinates scoped erases (SHARD-v2 §5.1 K1): a typed submission that erases
    /// by unit in a database that scopes erasure, including after a merge back to one owner.
    pub(super) fn scoped_erase_of(&self, ready: &Ready<'_>) -> Option<Result<BTreeSet<UnitAnchorKey>>> {
        if !self.head().meta.shard_placement().scopes_erasure() {
            return None;
        }
        let (_, submit) = ready.transact.adapter_submit()?;
        match submit.erased_anchor_keys() {
            Ok(units) if units.is_empty() => None,
            keys => Some(keys),
        }
    }

    /// R56: share the eligible prefix's grant and append with the scoped allocation.
    pub(super) async fn transact_scoped_after(
        &mut self, ready: &Ready<'_>, units: BTreeSet<UnitAnchorKey>, neighbours: &[Ready<'_>],
    ) -> (Vec<Result<Receipt>>, WriteOutcome) {
        let plan = scoped_plan(&ready.transact.key);
        if !self.scoped_runs.0.insert(plan) {
            let prefix = self.transact_batch(neighbours).await;
            return (prefix, WriteOutcome::Parked(ParkedWrite::Waiting(units)));
        }
        let mut run = self.scoped_run(units.into_iter().collect(), plan, None);
        run.hold = match HoldRequest::of(ready) {
            Ok(hold) => hold,
            Err(error) => {
                self.scoped_runs.0.remove(&plan);
                let prefix = self.transact_batch(neighbours).await;
                return (prefix, WriteOutcome::Answered(Err(error)));
            }
        };
        let gates = neighbours.iter().any(|write| self.shard == ShardId::HOME && super::may_gate(&write.transact));
        let mut joined = cross::Joined { writes: neighbours, replies: Vec::new() };
        if gates || self.uncertain || super::reacts(&ready.transact) {
            self.settle_erase_neighbours(&mut joined).await;
        }
        let answer = self.run_scoped(ScopedWork::Client(ready), run, &mut joined).await;
        self.settle_erase_neighbours(&mut joined).await;
        (joined.replies, answer)
    }

    pub(crate) async fn resume_scoped(&mut self, request: &super::ShardRequest, pending: ParkedWrite) -> WriteOutcome {
        let ready = self.ready(request);
        let outcome = match pending {
            ParkedWrite::Take => return self.run_queued(std::slice::from_ref(request)).await.remove(0),
            ParkedWrite::Owner(run) => {
                let mut joined = cross::Joined { writes: &[], replies: Vec::new() };
                self.run_scoped(ScopedWork::Client(&ready), run, &mut joined).await
            }
            ParkedWrite::Waiting(units) => self.transact_scoped_after(&ready, units, &[]).await.1,
            ParkedWrite::WaitingForDerived => unreachable!("a client run cannot wait for the derived slot"),
        };
        if let WriteOutcome::Answered(answer) = &outcome {
            self.finish_turns(std::slice::from_ref(request), std::slice::from_ref(answer)).await;
        }
        outcome
    }

    pub(crate) async fn abandon_scoped(&mut self, pending: ParkedWrite) {
        if let ParkedWrite::Owner(run) = pending {
            self.finish_scoped(run).await;
        }
    }

    async fn finish_scoped(&mut self, mut run: ScopedRun) {
        self.scoped_runs.0.remove(&run.run.plan);
        // A run that ends holds no instance below `Granted` (§2.10-H.2.2).
        self.release_hold(&mut run.snapshot).await;
        run.withdraw(self).await;
    }

    /// Removes the run's hold instance while it is below `Granted` and discards its captures (§2.10-H.2.2, H.15.5): every
    /// non-grant exit of a turn, so a parked run holds no fence (E5).
    async fn release_hold(&self, snapshot: &mut Option<Snapshot>) {
        if let Some(held) = snapshot.as_mut().and_then(|snapshot| snapshot.decision.hold.take()) {
            self.close_hold(&held.fence).await;
        }
    }

    fn scoped_run(&self, units: Vec<UnitAnchorKey>, plan: [u8; 32], resolves: Option<([u8; 16], u64)>) -> ScopedRun {
        ScopedRun {
            units, run: ErasePlan { coordinator: self.shard, plan }, coordinator_epoch: self.epoch, resolves,
            ticket: None, extra: BTreeSet::new(), snapshot: None, hold: None,
        }
    }

    async fn settle_erase_neighbours(&mut self, joined: &mut cross::Joined<'_, '_>) {
        let writes = std::mem::take(&mut joined.writes);
        if !writes.is_empty() {
            joined.replies = self.transact_batch(writes).await;
        }
    }

    /// The fork member's write-free scoped erase uses the same ticket lifecycle as a client request.
    pub(crate) fn derive_erase<'a>(&'a mut self, resolution: &'a FamilyResolution) -> futures::future::BoxFuture<'a, Result<Receipt>> {
        Box::pin(async move {
            let mut outcome = self.poll_derived(resolution, None).await;
            loop {
                match outcome {
                    WriteOutcome::Answered(answer) => return answer,
                    WriteOutcome::Parked(pending) => {
                        tokio::time::sleep(RENEW_EVERY).await;
                        outcome = self.poll_derived(resolution, Some(pending)).await;
                    }
                }
            }
        })
    }

    pub(crate) async fn poll_derived(&mut self, resolution: &FamilyResolution, pending: Option<ParkedWrite>) -> WriteOutcome {
        let run = match pending {
            Some(ParkedWrite::Take) => unreachable!("a derived erase retains its turn while a take parks"),
            Some(ParkedWrite::Owner(run)) => run,
            Some(ParkedWrite::WaitingForDerived) | None => match self.start_derived(resolution) {
                Ok(Some(run)) => run,
                Ok(None) => return WriteOutcome::Parked(ParkedWrite::WaitingForDerived),
                Err(error) => return WriteOutcome::Answered(Err(error)),
            },
            Some(ParkedWrite::Waiting(_)) => unreachable!("a derived erase cannot wait with a client footprint"),
        };
        let kernel = Request::Resolve(resolution.clone());
        let mut joined = cross::Joined { writes: &[], replies: Vec::new() };
        self.run_scoped(ScopedWork::Derived(&kernel), run, &mut joined).await
    }

    fn start_derived(&mut self, resolution: &FamilyResolution) -> Result<Option<ScopedRun>> {
        self.check_resolution_owner()?;
        let (key, _) = resolution.retry();
        let units = resolution.erase.anchor_keys()?.collect();
        let resolves = Some((resolution.erase.issuer, resolution.erase.position));
        let plan = scoped_plan(&key.key);
        Ok(self.scoped_runs.0.insert(plan).then(|| self.scoped_run(units, plan, resolves)))
    }

    async fn run_scoped(
        &mut self, work: ScopedWork<'_, '_>, mut run: ScopedRun, joined: &mut cross::Joined<'_, '_>,
    ) -> WriteOutcome {
        let answer = match self.scoped_turn(&work, &mut run, joined).await {
            Ok(None) => return WriteOutcome::Parked(ParkedWrite::Owner(run)),
            Ok(Some(receipt)) => Ok(receipt),
            Err(error) => Err(error),
        };
        self.finish_scoped(run).await;
        WriteOutcome::Answered(answer)
    }

    async fn scoped_turn(
        &mut self, work: &ScopedWork<'_, '_>, pending: &mut ScopedRun, joined: &mut cross::Joined<'_, '_>,
    ) -> Result<Option<Receipt>> {
        self.catch_up().await?;
        if let ScopedWork::Client(ready) = work {
            self.route(&ready.transact)?;
            // §2.10-H.2.8 (b): a retried hold erase whose `Xact` committed answers from its receipt on this coordinator's durable
            // head, the anchor's owner, with no turn, no instance and no capture.
            if pending.hold.is_some() && let Some(receipt) = self.hold_receipt(ready).await? {
                self.release_hold(&mut pending.snapshot).await;
                return Ok(Some(receipt));
            }
        }
        let ScopedRun { units, run, resolves, ticket, extra, snapshot, hold, .. } = pending;
        let turn = match self.take_erase_turn(work, units, *run, *resolves, ticket, extra, snapshot, hold.is_some()).await {
            Ok(Some(turn)) => turn,
            Ok(None) => return Ok(None),
            Err(error) if retry_erase(&error) && !self.fenced() => {
                self.release_hold(snapshot).await;
                return Ok(None);
            }
            Err(error) => {
                self.release_hold(snapshot).await;
                return Err(error);
            }
        };
        let watch = self.watch_turn(*run, turn.ticket, Some(turn.k));
        let port = Arc::clone(&self.port);
        let result = renew_while(port, watch,
            self.erase_in_turn(work, units, watch, turn, *resolves, extra, snapshot, hold.as_ref(), joined)).await;
        // §2.10-H.2.2, H.15.4, H.19 G4: a committed decision makes the hold instance its mask's publication; a new turn granted in
        // the grant's stead keeps it, to follow the ticket; every other exit closes it while it is below `Granted`.
        match &result {
            Ok(EraseCross::Done(receipt)) if !refused(receipt) => {
                if let Some(held) = snapshot.as_mut().and_then(|snapshot| snapshot.decision.hold.take()) {
                    self.publish_granted_hold(&held.fence, receipt.basis.version()).await;
                }
            }
            Ok(EraseCross::Deferred(EraseDeferred::Current(EraseTurnAnswer::Turn(_)))) => {}
            _ => self.release_hold(snapshot).await,
        }
        match result {
            Ok(EraseCross::Done(receipt)) if refused_retry(&receipt) => *snapshot = None,
            Ok(EraseCross::Done(receipt)) => return Ok(Some(receipt)),
            Ok(EraseCross::Replan(owners)) => {
                extra.extend(owners);
                *snapshot = None;
            }
            Ok(EraseCross::Deferred(deferred)) => match deferred {
                EraseDeferred::Current(EraseTurnAnswer::Turn(current)) => *ticket = Some(current.ticket),
                EraseDeferred::Current(EraseTurnAnswer::Granted(current)) => *ticket = Some(current),
                EraseDeferred::Current(EraseTurnAnswer::Parked(current)) => {
                    *ticket = Some(current);
                    *snapshot = None;
                }
                EraseDeferred::Refreeze(current) => {
                    *ticket = Some(current.ticket);
                    *snapshot = None;
                }
                EraseDeferred::Current(EraseTurnAnswer::AskAgain) => *ticket = None,
            },
            Err(error) if crate::errors::is_take_deferred(&error) => {}
            Err(error) if retry_erase(&error) && !self.fenced() => {
                if !crate::is_stale(&error) {
                    *snapshot = None;
                }
            }
            Err(error) => return Err(error),
        }
        Ok(None)
    }

    fn watch_turn(&self, run: ErasePlan, ticket: EraseTicket, k_seen: Option<u64>) -> AwaitEraseTurn {
        AwaitEraseTurn { run, coordinator_epoch: self.epoch, ticket, k_seen }
    }

    #[allow(clippy::too_many_arguments)]
    async fn take_erase_turn(
        &mut self, work: &ScopedWork<'_, '_>, units: &[UnitAnchorKey], run: ErasePlan,
        resolves: Option<([u8; 16], u64)>, ticket: &mut Option<EraseTicket>, extra: &BTreeSet<ShardId>, snapshot: &mut Option<Snapshot>,
        holds: bool,
    ) -> Result<Option<EraseTurn>> {
        let answer = match *ticket {
            Some(current) => self.port.await_erase_turn(self.watch_turn(run, current, None)).await?,
            None => {
                let before = Version(self.pipeline.durable().cut().basis.position());
                let places = self.family_of(units, before).await?;
                let scope = ScopedAsk { scope: ScopedErase { units: units.to_vec(), plan: run.plan, resolves }, places };
                // H.15.0: a later turn's ask names the copy owners its instance's capture found, so R_t orders them in the FIFO.
                let held = snapshot.as_ref().and_then(|snapshot| snapshot.decision.hold.as_ref());
                let mut parties = self.work_owners(work, &scope, held).await;
                parties.add_holders(extra.iter().copied());
                let participants = parties.named();
                self.port.ask_erase_turn(AskEraseTurn {
                    run, coordinator_epoch: self.epoch, home_epoch: self.home_epoch, units: units.to_vec(),
                    places_hint: scope.places, participants, holds,
                }).await?
            }
        };
        match answer {
            EraseTurnAnswer::Turn(turn) => {
                self.register_home(turn.ticket.home_epoch);
                *ticket = Some(turn.ticket);
                Ok(Some(turn))
            }
            EraseTurnAnswer::Parked(current) => {
                self.release_hold(snapshot).await;
                snapshot.take();
                *ticket = Some(current);
                Ok(None)
            }
            EraseTurnAnswer::Granted(current) => {
                self.release_hold(snapshot).await;
                *ticket = Some(current);
                Ok(None)
            }
            EraseTurnAnswer::AskAgain => {
                self.release_hold(snapshot).await;
                *ticket = None;
                Ok(None)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn erase_in_turn(
        &mut self, work: &ScopedWork<'_, '_>, units: &[UnitAnchorKey], watch: AwaitEraseTurn, turn: EraseTurn,
        resolves: Option<([u8; 16], u64)>, extra: &BTreeSet<ShardId>, snapshot: &mut Option<Snapshot>, hold: Option<&HoldRequest>,
        joined: &mut cross::Joined<'_, '_>,
    ) -> Result<EraseCross> {
        let run = watch.run;
        if snapshot.as_ref().is_some_and(|snapshot| snapshot.freeze.attempt.epoch != self.epoch) {
            self.release_hold(snapshot).await;
            *snapshot = None;
        }
        if let Some(current) = snapshot.as_mut() {
            // §2.10-H.15.4: the run's instance follows it onto this turn; one the due closed is opened again as a new instance and
            // captured again, under the same freeze attempt (H.15.5).
            if let (Some(hold), ScopedWork::Client(ready)) = (hold, work) {
                let follows = match &current.decision.hold {
                    Some(held) => self.follow_hold(held, turn).await?,
                    None => false,
                };
                if !follows {
                    current.decision.hold = None;
                    match self.open_hold(ready, hold, current.freeze.attempt, turn).await? {
                        HoldOpened::Captured(held) => current.decision.hold = Some(held),
                        HoldOpened::Answered(receipt) => return Ok(EraseCross::Done(receipt)),
                    }
                }
                // §2.10-H.15.7: the copies known before the allocation, and a refused round's overflow, are pre-copied first.
                let readers = self.scoped_participants(&current.decision.ask);
                if let Some(held) = current.decision.hold.as_mut() {
                    self.precopy_hold(hold, held, run.plan, &readers).await?;
                }
            }
            let held = current.decision.hold.as_ref().map(|held| &held.fence);
            return self.allocate_scoped(work, EraseWork { run, turn, units, frozen: Some(current.freeze), hold: held }, &current.decision, extra, joined).await;
        }
        let attempt = FreezeAttempt {
            coordinator: self.shard, epoch: self.epoch,
            h: self.pipeline.durable().cut().basis.position(),
        };
        let auth = EraseWork { run, turn, units, frozen: None, hold: None };
        let placement = self.head().meta.shard_placement();
        let mut anchor_owners: BTreeSet<_> = units.iter().map(|unit| placement.owner(unit.cell()).shard).collect();
        anchor_owners.insert(self.shard);
        anchor_owners.extend(extra);
        let planned = self.family.mark();
        let kernel = Request::Anchors(AnchorCommit::Freeze { plan: run.plan, attempt, units: units.to_vec() });
        let mut alone = cross::Joined { writes: &[], replies: Vec::new() };
        let frozen = match self.transact_erase_cross(
            cross::CrossWork::Router { kernel: &kernel, planned: &planned, scoped: None }, self.xact_parties(anchor_owners, BTreeSet::new()), auth, &mut alone,
        ).await? {
            EraseCross::Done(receipt) if matches!(receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then) => receipt,
            other => return Ok(other),
        };
        self.catch_up().await?;
        self.arm_folded_freeze_clears().await?;
        let places = self.family_of(units, frozen.basis.version()).await?;
        // §2.10-H.2.2 (HC1): the hold instance opens only now, inside the turn, once the attempt's freeze landed at every anchor
        // owner, and its captures are taken before the snapshot's allocation.
        let held = match (hold, work) {
            (Some(hold), ScopedWork::Client(ready)) => match self.open_hold(ready, hold, attempt, turn).await? {
                HoldOpened::Captured(held) => Some(held),
                HoldOpened::Answered(receipt) => return Ok(EraseCross::Done(receipt)),
            },
            _ => None,
        };
        let scoped = ScopedDecision {
            ask: ScopedAsk { scope: ScopedErase { units: units.to_vec(), plan: run.plan, resolves }, places },
            attempt,
            hold: held,
        };
        let freeze = FrozenErase { attempt, since: frozen.system_time };
        let snapshot = snapshot.insert(Snapshot { decision: scoped, freeze });
        // §2.10-H.15.7, H.19 U10: the instance's descendant, undone and giver copies are pre-copied inside the turn, before the
        // allocation, as the run's own writes; `Xact(v)` then carries only the inline delta.
        let readers = self.scoped_participants(&snapshot.decision.ask);
        if let (Some(hold), Some(held)) = (hold, snapshot.decision.hold.as_mut()) {
            self.precopy_hold(hold, held, run.plan, &readers).await?;
        }
        let held = snapshot.decision.hold.as_ref().map(|held| &held.fence);
        self.allocate_scoped(work, EraseWork { frozen: Some(freeze), hold: held, ..auth }, &snapshot.decision, extra, joined).await
    }

    async fn allocate_scoped(
        &mut self, work: &ScopedWork<'_, '_>, auth: EraseWork<'_>, scoped: &ScopedDecision, extra: &BTreeSet<ShardId>, joined: &mut cross::Joined<'_, '_>,
    ) -> Result<EraseCross> {
        let mut parties = self.work_owners(work, &scoped.ask, scoped.hold.as_ref()).await;
        parties.add_holders(extra.iter().copied());
        let planned = self.family.mark();
        let work = match work {
            ScopedWork::Client(ready) => cross::CrossWork::Scoped { ready, scoped },
            ScopedWork::Derived(kernel) => cross::CrossWork::Router { kernel, planned: &planned, scoped: Some(scoped) },
        };
        let result = self.transact_erase_cross(work, parties, auth, joined).await;
        if !joined.writes.is_empty() {
            if joined.replies.is_empty() {
                match &result {
                    Err(error) if !crate::is_definite(error) => {
                        joined.replies = joined.writes.iter().map(|_| Err(error.clone())).collect();
                        joined.writes = &[];
                    }
                    _ => self.settle_erase_neighbours(joined).await,
                }
            } else {
                let writes = std::mem::take(&mut joined.writes);
                self.rerun_cascaded(writes, &mut joined.replies).await;
                self.replan_bound_spends(writes, &mut joined.replies).await;
                self.replan_attaches(writes, &mut joined.replies).await;
            }
        }
        result
    }

    /// X11's exact P of the whole transaction (§2.10-H.15.0): the owners of `Fam` and the anchors, of the cells it writes, stages,
    /// guards, reads or claims, its settlements, C, and the owners of the cells its held copies are written at (`copy_owners`,
    /// bound to the instance). A hold adds no owner of its own: no custody blanket.
    async fn work_owners(&self, work: &ScopedWork<'_, '_>, scope: &ScopedAsk, held: Option<&HoldSnapshot>) -> cross::XactParties {
        let mut participants = self.scoped_participants(scope);
        let mut guards = BTreeSet::new();
        participants.extend(held.into_iter().flat_map(|held| held.copy_owners.iter().copied()));
        if let ScopedWork::Client(ready) = work {
            let placement = self.head().meta.shard_placement();
            participants.extend(row_cells(&ready.transact, self.head()).into_iter().map(|cell| placement.owner(cell).shard));
            guards.extend(self.scoped_read_owners(ready).await);
            participants.extend(ready.transact.owner_settlements().into_iter().flat_map(|settlements| settlements.keys().copied()));
            if super::reacts(&ready.transact) {
                participants.extend(super::custody_owners(placement));
            }
            if ready.transact.span_grant().is_some() {
                guards.extend(super::custody_owners(placement));
            }
        }
        self.xact_parties(participants, guards)
    }

    /// The owners of the cells `ready` guards, reads or claims (K5, R71): its typed guards' and conditions' places, and its
    /// claims' footprints.
    async fn scoped_read_owners(&self, ready: &Ready<'_>) -> BTreeSet<ShardId> {
        let placement = self.head().meta.shard_placement();
        let mut owners = ready.transact.adapter_submit()
            .map(|(_, submit)| rtdb_tx::typed::spread::reach(self.head().snapshot(), submit).read_owners(placement))
            .unwrap_or_default();
        if ready.transact.claims().next().is_some() {
            let opened = self.claims.open(ready.transact.claims().cloned().collect()).await;
            owners.extend(crate::placement::footprint::footprint_owners(&*opened, ready.transact.claims(), self.head()));
        }
        owners
    }

    /// The owners a scoped erase holds by this writer's placement map, this writer among them (K5).
    fn scoped_participants(&self, scoped: &ScopedAsk) -> BTreeSet<ShardId> {
        let mut participants = crate::multi::home::scoped_owners(self.head().meta.shard_placement(), scoped);
        participants.insert(self.shard);
        participants
    }

    /// Orders `commit`, a change of the anchors of its units (SHARD-v2 §5.1 K4), and answers its receipt: on this shard's own
    /// stream where it owns every anchor, otherwise as one `Xact` with their owners, each anchor read at its owner at `v − 1`.
    pub(crate) async fn commit_anchors(&mut self, commit: AnchorCommit) -> Result<Receipt> {
        let placement = self.head().meta.shard_placement();
        let mut owners: BTreeSet<ShardId> = commit.units().iter().map(|unit| placement.owner(unit.cell()).shard).collect();
        // A registration lands each marker at the owner of its cell, home's own for the first split's scan, a Stage's cells'
        // owners for a protected part (R37): each takes part even where it owns no anchor.
        if commit.is_first_split_scan() {
            owners.insert(self.shard);
        }
        if let AnchorCommit::Stage { attaches, .. } = &commit {
            owners.extend(attaches.iter().map(|attach| placement.owner(attach.cell).shard));
        }
        if let AnchorCommit::InstallStage(install) = &commit {
            owners.insert(install.owner());
        }
        let ordered_binding = commit.stage_bindings().is_some();
        let kernel = Request::Anchors(commit);
        let planned = self.family.mark();
        if !ordered_binding && owners.iter().all(|owner| *owner == self.shard) {
            return self.commit_router_kernel(planned, kernel).await;
        }
        owners.insert(self.shard);
        self.transact_cross_from(cross::CrossWork::Router { kernel: &kernel, planned: &planned, scoped: None }, self.xact_parties(owners, BTreeSet::new()), 0).await
    }

    /// The registered places of `units`' family, each anchor read at its owner once the freeze at
    /// `frozen` is in its state: a place can only be added below the freeze, so these are `Fam` at every later version.
    async fn family_of(&mut self, units: &[UnitAnchorKey], frozen: Version) -> Result<BTreeSet<Place>> {
        let placement = self.head().meta.shard_placement().clone();
        let memory = Arc::clone(self.pipeline.durable().memory());
        let buffers = Arc::clone(&self.buffers);
        let peers = crate::owner::actor::peers::peer_context(self.peers.as_ref(), &self.port, self.shard, Version(frozen.0.saturating_add(1)), memory, BTreeSet::from([self.shard]));
        let mut places = BTreeSet::new();
        for unit in units {
            let owner = placement.unit_anchor_owner_at(*unit, frozen.0)?.shard;
            let anchor = if owner == self.shard {
                self.head().meta.shard_placement().unit_scopes().anchor(unit).cloned()
            } else {
                let peers = peers.as_ref().ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                    "A scoped erase reads its family at another shard's anchor and has no peers to read it through"))?;
                let (state, _) = peers.state_at(owner, &buffers).await?;
                state.head().meta.shard_placement().unit_scopes().anchor(unit).cloned()
            };
            places.extend(anchor.into_iter().flat_map(|anchor| anchor.places));
        }
        Ok(places)
    }

    /// `shares` with the closure of `units` in every participant's share (SHARD-v2 §5.1 K6): a participant that writes nothing
    /// takes a share of the closure alone, derived from the coordinator's own share, so every holder of the family folds the
    /// closure at `v`. The guards are outside the participant set.
    pub(super) fn close_shares(
        &self, shares: Vec<Share>, participants: &BTreeSet<ShardId>, units: &[[u8; 32]], roles: &ShareRoles<'_>,
    ) -> Result<Vec<Share>> {
        let decode = |share: &Share| -> Result<rtdb_tx::transact::ResolvedTransact> {
            let TransactionRecord::Tx(tx) = rtdb_tx::log_entry::share_transaction(share.as_ref(), &rtdb_shard_proof::PlacedRecordFacts)?;
            Ok(tx)
        };
        let own = shares.iter().find(|share| share.shard == self.shard)
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A scoped erase's coordinator holds a share"))?;
        let base = decode(own)?;
        let placement = self.head().meta.shard_placement().clone();
        let mut closed = Vec::with_capacity(participants.len());
        for &shard in participants {
            // A participant with no share of its own settles no staged part: the coordinator's settlement is its own (R37). It keeps
            // of the coordinator's share what a share keeps, a held copy and its entries at their source row's cell (R33, R75).
            let share = match shares.iter().find(|share| share.shard == shard) {
                Some(share) => decode(share)?,
                None => base.retaining_places_and_routers(self.head(), &OwnedBy { placement: &placement, shard }, self.typed_places)?
                    .with_owner_staging(None),
            };
            let share = share.with_closure(units)?;
            closed.push(crate::write::records::transaction_share(&TransactionRecord::Tx(share), shard, roles.kind(shard)?)?);
        }
        Ok(closed)
    }
}
