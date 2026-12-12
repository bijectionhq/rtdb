//! A declared loss of owners while home survives (SHARD-v2 R60 §2 L1–L8): the whole database rolls back, in place, to one version
//! `C` of home's line, and each lost owner continues in a successor database from its durable root. One durable procedure, each step
//! a record of home's stream that a resumed home reads back:
//!
//! 1. **L1, declare.** For each lost owner `s`: its successor `s′` is born and its database's head is sealed `End{Lost{s′}}`
//!    ([`ShardDatabases::declare_lost`]); `c_s` is the line's head where `issued_s ≤ f_s` (nothing of `s` lies above its durable
//!    root), else `f_s`, the frontier of the durable root `s′` continues; `c0`, the lowest `c_s` snapped below the ties home's
//!    ledger knows (RC6), goes into `ShardLossDeclared`. Home is *Restoring* from it on.
//! 2. **L1, keyed completion (M1).** Every surviving owner, home included, settles what it was granted before the declaration: an
//!    acknowledgement above `c0` is held at admission, which is that owner's keyed answer. From here no acknowledged version is
//!    undone.
//! 3. **The cut.** Survivors flush (A2); `C` is the lowest `c0` declared (and a joined restore's time, L7), snapped below the ties
//!    of the owners' durable batch times (RC6) and below any earlier restore's undone interval, and at or above the history floor
//!    (RC5). Fixing it answers every held acknowledgement (L1): committed at or below `C`, otherwise not applied, naming `C`.
//! 4. **L2, succession.** `ShardSuccession{s, s′, e + 1, C}` for each lost owner: undone by cut, the old epoch's grants discharged,
//!    the stream moved to `s′`. It takes no `Place`, so no slot holds it.
//! 5. **L4, `s′` opens** through the writer path a failover opens with: taken over, opened from the durable root home lists, home's
//!    globals above it caught up, the inherited root re-purged before it serves (RE5(b)).
//! 5′. **L8, a receiver lost before any root of it was listed** re-adopts. Its durable state is the base its `Place` gives it and
//!    the giver's tail through the `Place`, which the giver-trim rule keeps (`Home::trim_floor`), so `f_s` is the `Place`. Its
//!    successor rebuilds that base, re-adopts the retained tail (none where the giver is itself lost: `AdoptedTail::Lost`'s rule),
//!    and makes the re-adoption durable by a root of its own above the `Place`, listed before the `Restored`, with home's
//!    `Adoption` of the `Place` ([`Sharded::readopt_successor`]).
//! 6. **L-a, a giver lost mid-merge rolls forward** (R60 P1 §3). A lost owner whose merge into home is pending (its `Place`
//!    folded, its `Stream{-> nil}` not yet) has its merge completed by its successor `s′` before `Restored`: `s′` opened from the
//!    durable root home's root of roots lists under the merge's shard entry (the giver's `R_g`, `f_s := f_g`, since an owner's
//!    own database keeps no other root), so home's `Adopted` names a listed root and its digest, and a replay finds it. The merge
//!    is never abandoned after its `Place` ([`Sharded::complete_lost_merge`]).
//! 7. **L6, restore.** `Restored{cap: t(C), position: C}` with its `RestoreCause` naming every lost owner; the losses end and
//!    *Restoring* with them.
//! 8. **S4, an owner seated on another node.** Its successor takes part in the procedure through a transient seat here, opened as
//!    every successor is, and is handed back to its seat once the `Restored` committed: the seat's node starts it from its listed
//!    root under the successor's (database, epoch), the only authority home credits ([`Sharded::release_to_seats`], L5).
//!
//! A step that fails leaves the declaration standing and home *Restoring*: a repeat of the declaration, or a restore to a time,
//! joins the procedure and finishes it (L7). At N = 1 no home runs, and nothing here exists.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::{head::HeadState, history::DbHead};
use rtdb_format::log_record::shard::{LossBatchOwner, LossDecision, LossRefutation, ShardId};
use rtdb_history::lineage::Cause;
use rtdb_tx::transact::TransactState;
use rtdb_value::{coord::Version, error::{Anomaly, ConflictKind, Kind, Result}, timestamp::Timestamp};

use super::restore::{RestoreContext, RestoredShards, line_batch_at, line_time, snap_ties, surviving};
use super::{OwnLogPort, ShardWriter, Sharded, invalid};
use crate::HomeLog as _;
use crate::multi::failover::driver::DETECTION_INTERVAL;
use crate::multi::registered_roots::{RegisteredHomeRoot, RegisteredOwnerRoot, retired as retired_root};
use crate::multi::{
    home::loss_batch::{LossPhase, LossRoster},
    loss::xacts::{check_fixed_loss_floor, preflight_owner_loss},
    xacts::held::UnsettledHold,
};
use rtdb_fold_persisted::placed_roots::retained::RegisteredRetainedRoot;

/// Where a lost owner's successor continues from (R60 L4, L8).
#[derive(Clone, Debug)]
enum Durable {
    /// The newest root of it home's durable root of roots lists: `f_s` is the root's frontier.
    Root(RegisteredOwnerRoot),
    /// No root of it was listed yet (R60 L8): it is a split's receiver, whose durable state is the base its `Place` gives it and the
    /// giver's tail through the `Place`. `f_s` is the `Place`.
    Received(crate::Handoff),
}

impl Durable {
    /// `f_s`: the frontier of the durable state the successor continues.
    fn frontier(&self) -> Version {
        match self {
            Self::Root(root) => root.root().frontier,
            Self::Received(handoff) => handoff.place,
        }
    }
}

/// One owner declared lost (R60 S4): its shard, the database its successor is born as, and the operator's evidence that the lost
/// database's keepers are gone.
#[derive(Clone, Debug)]
pub struct OwnerLoss {
    pub shard: ShardId,
    pub successor: uuid::Uuid,
    pub evidence: logkeeper_contract::LossEvidence,
}

const MAX_LOSS_STATEMENT_BYTES: usize = 4 * 1024;

impl OwnerLoss {
    fn check_evidence(&self) -> Result<()> {
        if !self.evidence.has_quorum_loss() {
            return Err(Anomaly::from_code(rtdb_log::errors::UNPROVEN_LOSS,
                "An owner loss needs evidence naming a lost quorum")
                .with_context("shard", self.shard.0.into()));
        }
        if self.evidence.statement.len() > MAX_LOSS_STATEMENT_BYTES {
            return Err(Anomaly::from_code(rtdb_log::errors::RECORD_TOO_LARGE,
                "An owner loss statement is limited to 4 KiB")
                .with_context("shard", self.shard.0.into()));
        }
        Ok(())
    }
}

/// Keeper's outcome for one physical owner in a batch.
#[derive(Debug)]
pub enum OwnerLossOutcome {
    Declared { successor: uuid::Uuid },
    Refuted { cause: LossRefutation, error: Anomaly },
    Unreachable(Anomaly),
}

impl OwnerLossOutcome {
    fn refused(shard: ShardId, error: Anomaly) -> Self {
        if error.code == rtdb_log::errors::NOT_LOST || error.code.kind == Kind::Conflict(ConflictKind::LossRefuted) {
            return Self::Refuted { cause: LossRefutation::Quorum, error };
        }
        if error.code == rtdb_log::errors::UNPROVEN_LOSS {
            return Self::Refuted { cause: LossRefutation::EvidenceStale, error };
        }
        Self::Unreachable(Anomaly::from_code(crate::errors::OWNER_UNREACHABLE,
            "The owner's Keeper loss attempt did not settle; retry its declaration")
            .with_context("shard", shard.0.into()).with_context("cause", error.code.name.into()))
    }
}

/// Per-owner loss evidence is returned even if the in-place restore still needs a retry.
#[derive(Debug)]
pub struct OwnerLossBatch {
    pub owners: BTreeMap<ShardId, OwnerLossOutcome>,
    pub restoration: Result<Option<RestoredShards>>,
}

impl OwnerLossBatch {
    /// Projects an exact single-owner request, including the successor the caller named.
    pub fn into_owner_restore(mut self, shard: ShardId, requested_successor: uuid::Uuid) -> Result<RestoredShards> {
        match self.owners.remove(&shard) {
            Some(OwnerLossOutcome::Declared { successor }) if successor == requested_successor => self.into_restore(),
            Some(OwnerLossOutcome::Declared { .. }) => Err(Anomaly::from_code(rtdb_log::errors::DATABASE_ENDED,
                "The owner's database has ended with a different loss successor").with_context("shard", shard.0.into())),
            Some(OwnerLossOutcome::Refuted { error, .. } | OwnerLossOutcome::Unreachable(error)) => Err(error),
            None => Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                "The loss receipt has no outcome for the requested owner").with_context("shard", shard.0.into())),
        }
    }

    pub fn into_restore(self) -> Result<RestoredShards> {
        if let Some(restored) = self.restoration? {
            return Ok(restored);
        }
        Err(self.owners.into_values().find_map(|outcome| match outcome {
            OwnerLossOutcome::Refuted { error, .. } | OwnerLossOutcome::Unreachable(error) => Some(error),
            OwnerLossOutcome::Declared { .. } => None,
        }).unwrap_or_else(|| Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "No owner is declared lost")))
    }
}


/// A checked irreversible Keeper decision, whether or not Home recorded its declaration yet.
pub(super) struct SealedOwnerLoss {
    pub(super) shard: ShardId,
    pub(super) lost: uuid::Uuid,
    successor: uuid::Uuid,
}

impl Sharded {
    /// Reinstalls Home's pause before opening any surviving owner or granting it a beacon.
    pub(super) async fn recover_recorded_losses(&self) -> Result<()> {
        let placement = self.home.placement();
        let Some(pause) = placement.mark_fold_state().restoring() else { return Ok(()) };
        let frames = self.log.stream_end(ShardId::HOME, Version(pause.declared_at.saturating_sub(1))).await?;
        self.home.recover_loss_declarations(&frames)
    }

    pub(super) async fn scan_undeclared_owner_losses(&self) -> Result<Vec<SealedOwnerLoss>> {
        let placement = self.home.placement();
        let declared = self.home.declared_losses();
        let mut sealed = Vec::new();
        for (shard, stream) in placement.independent_streams() {
            let lost = stream.database();
            if placement.epoch(shard).is_some_and(|epoch| self.home.loss_roster_owns(shard, epoch)) {
                continue;
            }
            if !placement.epoch(shard).is_some_and(|epoch| placement.has_fence_intent(shard, epoch))
                || declared.iter().any(|&(owner, database, ..)| owner == shard && database == lost)
            {
                continue;
            }
            if let Some(successor) = self.own.sealed_loss_successor(lost).await? {
                sealed.push(SealedOwnerLoss { shard, lost, successor });
            }
        }
        Ok(sealed)
    }

    /// Completes already sealed heads through the same preflight used by a fresh loss.
    pub(super) async fn complete_owner_loss_seals(&self, sealed: Vec<SealedOwnerLoss>) -> Result<()> {
        if sealed.is_empty() {
            return Ok(());
        }
        self.home.enter_restoring(Version(u64::MAX));
        let accounted = sealed.iter().map(|seal| seal.shard)
            .chain(self.home.declared_losses().into_iter().map(|(shard, ..)| shard)).collect();
        self.home.await_loss_registration(&accounted, DETECTION_INTERVAL).await?;
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let mut unfinished = None;
        for SealedOwnerLoss { shard, lost, successor } in sealed {
            let result = async {
                let c0 = self.preflight_owner_bound(&home_head, shard, None).await?;
                self.home.declare_owner_lost(shard, lost, successor, c0, None).await
            };
            if let Err(error) = result.await {
                unfinished.get_or_insert(error);
            }
        }
        unfinished.map_or(Ok(()), Err)
    }

    /// The durable state `shard`'s successor continues: the newest root of it that home's durable root of roots lists. An owner's
    /// own database keeps root objects only as its trim's checkpoints of that same root (`LogShardDatabases::trim`), and nothing
    /// opens a shard from them, so this root's frontier is `f_s` (R60 §1). An owner no listed root holds is a split's receiver lost
    /// before its first root reached home (R60 L8): its durable state is the `Place` that gave it its places, read from home's log.
    async fn durable_state(&self, home: &HeadState, shard: ShardId) -> Result<Durable> {
        if let Some(root) = home.catalog().shard_roots().iter().filter(|root| root.shard == shard).max_by_key(|root| root.frontier) {
            let registered = self.registered_loss_home(home).await?;
            return Ok(Durable::Root(registered.owner(root)?));
        }
        crate::multi::remote::topology::received_handoff(&self.home.placement(), self.log.as_ref(), shard).await?
            .map(Durable::Received)
            .ok_or_else(|| invalid("A lost owner with no listed root received its places by a Place home's log holds"))
    }

    async fn registered_loss_home(&self, home: &HeadState) -> Result<RegisteredHomeRoot> {
        let registered = RegisteredRetainedRoot::newest_published(self.flush.units(), self.database)
            .await?.ok_or_else(retired_root)?;
        RegisteredHomeRoot::open(home.catalog(), registered).await
    }

    /// `c_s` of a lost owner (R60 §1): `None`, the line's head, where its durable issued bound is at or below `f_s`, so nothing of
    /// it lies above its durable root; else `f_s`. An owner with no issued bound writes no database of its own and is no owner a
    /// loss names.
    fn loss_bound(&self, shard: ShardId, frontier: Version) -> Result<Option<Version>> {
        match self.home.issued(shard) {
            Some(issued) if issued <= frontier => Ok(None),
            Some(_) => Ok(Some(frontier)),
            None => Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Only an owner writing a database of its own is declared lost")
                .with_context("shard", shard.0.into())),
        }
    }

    /// Declares `losses` lost while home survives and restores the database in place to their cut (R60 §2 L1–L6), joined by a
    /// restore to `time` if one is asked (L7). A repeat, or a restore asked while a declaration stands, finishes the procedure.
    pub(crate) async fn lose_owners(
        &mut self, context: RestoreContext, losses: Vec<OwnerLoss>, time: Option<Timestamp>,
    ) -> Result<OwnerLossBatch> {
        self.invalidate_first_split_scan().await;
        let mut owners = BTreeMap::new();
        let recovered = self.home.recover_loss_roster().await?;
        let already_paused = self.home.restoring_cut().is_some();
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        check_loss_floors(&home_head, None, None, time)?;
        self.home.enter_restoring(Version(u64::MAX));
        self.resume();
        if let Some(roster) = recovered {
            if let Err(error) = self.complete_loss_roster(roster, time, &mut owners).await {
                return Ok(OwnerLossBatch { owners, restoration: Err(error) });
            }
        } else {
            // Complete any legacy, unbatched Keeper seal before starting a new roster.
            let sealed = self.scan_undeclared_owner_losses().await?;
            self.complete_owner_loss_seals(sealed).await?;
        }
        for (shard, _, successor, ..) in self.home.declared_losses() {
            owners.insert(shard, OwnerLossOutcome::Declared { successor });
        }
        let losses: Vec<_> = losses.into_iter().filter(|loss| !owners.contains_key(&loss.shard)).collect();
        if losses.is_empty() && owners.is_empty() {
            if !already_paused {
                self.home.leave_restoring();
            }
            return Err(invalid("No owner is declared lost"));
        }
        let planned = self.plan_owner_losses(&losses, &home_head, time).await;
        let planned = match planned {
            Ok(planned) => planned,
            Err(error) => {
                if !already_paused && self.home.declared_losses().is_empty() {
                    self.home.leave_restoring();
                }
                return Err(error);
            }
        };
        if !planned.is_empty() {
            let roster = match self.home.append_loss_roster(uuid::Uuid::new_v4(), planned).await {
                Ok(roster) => roster,
                Err(error) if error.code == rtdb_log::errors::WRITER_FENCED => {
                    self.home.release_loss_roster();
                    if !already_paused && self.home.declared_losses().is_empty() {
                        self.home.leave_restoring();
                    }
                    return Err(error);
                }
                Err(error) => return Err(error),
            };
            if let Err(error) = self.complete_loss_roster(roster, time, &mut owners).await {
                return Ok(OwnerLossBatch { owners, restoration: Err(error) });
            }
        }
        let restoration = if self.home.declared_losses().is_empty() {
            self.home.leave_restoring();
            Ok(None)
        } else {
            self.lose_declared(&context, time).await.map(Some)
        };
        Ok(OwnerLossBatch { owners, restoration })
    }

    async fn plan_owner_losses(
        &self, losses: &[OwnerLoss], home: &HeadState, time: Option<Timestamp>,
    ) -> Result<Vec<LossBatchOwner>> {
        let placement = self.home.placement();
        let mut owners = Vec::with_capacity(losses.len());
        let mut seen = BTreeSet::new();
        for loss in losses {
            // Home's own loss is no owner's (R60 §2 "Home lost"): it is the database's, declared on the database itself (the desk's
            // `DeclareLost`), and its successor D′ is a new database born at one shard (H1–H5), never a successor seat of home here.
            if loss.shard == ShardId::HOME {
                return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                    "Home's loss is the database's own: declare the database lost (DeclareLost), and its successor is born at one shard"));
            }
            let epoch = placement.epoch(loss.shard).filter(|_| placement.stream_of(loss.shard).is_some())
                .ok_or_else(|| Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Only an owner writing a database of its own is declared lost"))?;
            if placement.stream_of(loss.shard).is_some_and(|stream| stream.database() == loss.successor) {
                return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A loss successor must differ from the installed owner"));
            }
            if !seen.insert(loss.shard) {
                return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "The loss batch names an owner twice")
                    .with_context("shard", loss.shard.0.into()));
            }
            loss.check_evidence()?;
            // Reject an inadmissible requested bound before it can create an open roster.
            // After the bars, the same floor is checked again with the settled round.
            self.preflight_owner_bound(home, loss.shard, time).await?;
            owners.push(LossBatchOwner {
                shard: loss.shard, epoch, successor: loss.successor,
                keepers: loss.evidence.keepers.iter().map(|keeper| keeper.0).collect(),
                statement: loss.evidence.statement.to_vec(),
            });
        }
        Ok(owners)
    }

    pub(super) async fn complete_loss_roster(
        &mut self, roster: LossRoster, time: Option<Timestamp>, receipts: &mut BTreeMap<ShardId, OwnerLossOutcome>,
    ) -> Result<()> {
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let mut barred = BTreeMap::new();
        for owner in roster.owners.values() {
            let request = &owner.request;
            if owner.phase == LossPhase::Proposed {
                self.home.bar_loss_owner(request.shard, request.epoch, roster.batch).await?;
            }
            if matches!(owner.phase, LossPhase::Proposed | LossPhase::Barred) {
                barred.insert(request.shard, request.epoch);
            }
        }
        let mut lost: BTreeSet<_> = self.home.declared_losses().into_iter().map(|(shard, ..)| shard).collect();
        let excluded = roster.owners.iter().filter_map(|(&shard, owner)| {
            (!matches!(owner.phase, LossPhase::Finished(LossDecision::Refuted(_)))).then_some(shard)
        }).chain(lost.iter().copied()).collect();
        let reports = futures::future::join_all(barred.keys().filter_map(|shard| self.own_ports.get(shard))
            .map(|port| port.report_barred_loss_evidence(&self.home)));
        let wait = self.home.await_loss_roster_registration(&excluded, &barred, DETECTION_INTERVAL);
        let (ready, _) = tokio::join!(wait, tokio::time::timeout(DETECTION_INTERVAL, reports));
        ready?;
        check_loss_floors(&home_head, None, None, time)?;
        let potential_losses = lost.iter().copied().chain(roster.owners.iter().filter_map(|(&shard, owner)| {
            (!matches!(owner.phase, LossPhase::Decided(LossDecision::Refuted(_)) | LossPhase::Finished(LossDecision::Refuted(_))))
                .then_some(shard)
        })).collect();
        for shard in barred.keys().copied() {
            let recovery = self.preflight_owner_bound(&home_head, shard, time).await?;
            preflight_owner_loss(&potential_losses, recovery, time, home_head.meta.raised_floor(),
                [], self.home.loss_holder_debt())?;
        }

        let placement = self.home.placement();
        let mut sealed = Vec::new();
        let mut refuted = Vec::new();
        let mut unfinished = None;
        for owner in roster.owners.values() {
            let LossBatchOwner { shard, epoch, successor, keepers, statement } = &owner.request;
            let (shard, epoch, successor) = (*shard, *epoch, *successor);
            let decision = match owner.phase {
                LossPhase::Finished(LossDecision::Sealed) => {
                    receipts.insert(shard, OwnerLossOutcome::Declared { successor });
                    continue;
                }
                LossPhase::Finished(LossDecision::Refuted(cause)) => {
                    receipts.insert(shard, recovered_refutation(cause));
                    continue;
                }
                LossPhase::Decided(decision) => decision,
                LossPhase::Proposed | LossPhase::Barred => {
                    let database = roster_database(&placement, shard, epoch)?;
                    let evidence = logkeeper_contract::LossEvidence {
                        keepers: keepers.iter().copied().map(logkeeper_contract::KeeperId).collect(),
                        statement: statement.clone().into(),
                    };
                    let outcome = match self.own.declare_lost(database, successor, evidence).await {
                        Ok(()) => OwnerLossOutcome::Declared { successor },
                        Err(error) => OwnerLossOutcome::refused(shard, error),
                    };
                    let decision = match &outcome {
                        OwnerLossOutcome::Declared { .. } => Some(LossDecision::Sealed),
                        OwnerLossOutcome::Refuted { cause, .. } => Some(LossDecision::Refuted(*cause)),
                        OwnerLossOutcome::Unreachable(error) => {
                            unfinished.get_or_insert_with(|| error.clone());
                            None
                        }
                    };
                    receipts.insert(shard, outcome);
                    let Some(decision) = decision else { continue };
                    if let Err(error) = self.home.record_loss_decision(roster.batch, shard, decision).await {
                        unfinished.get_or_insert(error);
                        continue;
                    }
                    decision
                }
            };
            let database = roster_database(&placement, shard, epoch)?;
            match decision {
                LossDecision::Sealed => {
                    receipts.entry(shard).or_insert(OwnerLossOutcome::Declared { successor });
                    lost.insert(shard);
                    sealed.push(SealedOwnerLoss { shard, lost: database, successor });
                }
                LossDecision::Refuted(cause) => {
                    receipts.entry(shard).or_insert_with(|| recovered_refutation(cause));
                    refuted.push((shard, epoch, database));
                }
            }
        }
        if let Some(error) = unfinished {
            return Err(error);
        }

        let mut evidence = Vec::new();
        let mut fenced = Vec::new();
        for (shard, epoch, database) in refuted {
            let log = self.own.take_over(database).await.map_err(|error| {
                loss_evidence_unavailable(shard, error)
            })?;
            let held = match self.home.loss_registration_evidence(shard, epoch) {
                Some(held) => held,
                None => self.read_fenced_loss_evidence(shard, log.as_ref()).await
                    .map_err(|error| loss_evidence_unavailable(shard, error))?,
            };
            evidence.extend(held.map(|hold| (shard, hold)));
            fenced.push((shard, epoch, database, log));
        }
        if !sealed.is_empty() {
            evidence.extend(self.read_surviving_loss_evidence(&placement, &lost, &fenced).await?);
        }
        let mut declarations = Vec::new();
        for seal in sealed {
            let recovery = self.preflight_owner_bound(&home_head, seal.shard, time).await?;
            let c0 = preflight_owner_loss(
                &lost, recovery, time, home_head.meta.raised_floor(), evidence.iter().copied(), self.home.loss_holder_debt(),
            )?;
            let c0 = self.home.snap_ties(c0);
            check_loss_floors(&home_head, Some(c0), Some(c0), time)?;
            declarations.push((seal, c0));
        }
        for (seal, c0) in declarations {
            self.home.declare_owner_lost(seal.shard, seal.lost, seal.successor, c0, Some(roster.batch)).await?;
        }
        for (shard, epoch, database, log) in fenced {
            self.reseat_loss_survivor(roster.batch, shard, epoch, database, log).await?;
        }
        self.home.release_loss_roster();
        Ok(())
    }

    async fn read_fenced_loss_evidence(&self, shard: ShardId, log: &dyn crate::HomeLog) -> Result<Option<UnsettledHold>> {
        let end = log.settled_end().await?;
        let frames = log.stream_end_at(shard, Version(0), end).await?;
        UnsettledHold::recover(shard, &frames, self.home.placement().mark_fold_state().undone())
    }

    async fn read_surviving_loss_evidence(
        &self, placement: &rtdb_fold_persisted::history::ShardPlacement, lost: &BTreeSet<ShardId>,
        refuted: &[(ShardId, u64, uuid::Uuid, Arc<dyn crate::HomeLog>)],
    ) -> Result<Vec<(ShardId, UnsettledHold)>> {
        let mut held = Vec::new();
        let frames = self.log.stream_end(ShardId::HOME, Version(0)).await?;
        let undone = placement.mark_fold_state().undone();
        held.extend(UnsettledHold::recover(ShardId::HOME, &frames, undone)?.map(|hold| (ShardId::HOME, hold)));
        for shard in placement.shards().filter(|shard| *shard != ShardId::HOME) {
            if lost.contains(&shard) || refuted.iter().any(|(at, ..)| *at == shard) {
                continue;
            }
            let reader: Arc<dyn crate::HomeLog> = match placement.stream_of(shard) {
                Some(stream) => self.own.reader(stream.database()).await
                    .map_err(|error| loss_evidence_unavailable(shard, error))?,
                None => self.log.clone(),
            };
            let frames = reader.stream_end(shard, Version(0)).await
                .map_err(|error| loss_evidence_unavailable(shard, error))?;
            held.extend(UnsettledHold::recover(shard, &frames, undone)?.map(|hold| (shard, hold)));
        }
        Ok(held)
    }

    async fn reseat_loss_survivor(
        &mut self, batch: uuid::Uuid, shard: ShardId, epoch: u64, database: uuid::Uuid, log: Arc<dyn crate::HomeLog>,
    ) -> Result<()> {
        let placement = self.home.placement();
        self.home.read_own_log(shard, Arc::clone(&log));
        let seat = placement.seat_of(shard).or(self.node.as_deref()).map(str::to_owned);
        if let (Some(node), Some(intents)) = (seat.as_deref(), self.seat_intents.as_deref()) {
            let next = epoch.checked_add(1).ok_or_else(|| Anomaly::from_code(
                rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A refuted owner's epoch is exhausted",
            ))?;
            intents.record(self.database, shard, placement.ranges_of(shard), node, next, None).await?;
        }
        let next = self.home.fence_loss_survivor(shard, epoch, seat, batch).await?;
        if !self.runs_elsewhere(&self.home.placement(), shard) {
            if let Some(lane) = self.lanes.remove(&shard) {
                let (_, queue) = lane.rest().await?;
                self.queues.insert(shard, queue);
            }
            self.writers.remove(&shard);
            self.own_ports.remove(&shard);
            let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
            let since = placement.stream_of(shard).map_or(Version(0), |stream| Version(stream.since));
            self.open_independent_owner(&home_head, shard, database, next, since, log).await?;
        }
        self.home.successor_registered(shard)
    }

    async fn preflight_owner_bound(&self, home_head: &HeadState, shard: ShardId, time: Option<Timestamp>) -> Result<Version> {
        let durable = self.durable_state(home_head, shard).await?;
        let bounded = self.loss_bound(shard, durable.frontier())?;
        let c0 = bounded.map_or(Version(u64::MAX), |bound| self.home.snap_ties(bound));
        check_loss_floors(home_head, bounded, bounded.map(|_| c0), time)?;
        Ok(c0)
    }

    /// The procedure after the declarations (R60 L1 step 5 to L6), over every owner home holds declared lost.
    pub(super) async fn lose_declared(&mut self, context: &RestoreContext, time: Option<Timestamp>) -> Result<RestoredShards> {
        let declared = self.home.declared_losses();
        if declared.is_empty() {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "No owner is declared lost"));
        }
        let lost: BTreeSet<ShardId> = declared.iter().map(|(shard, ..)| *shard).collect();
        let placement = self.home.placement();
        let survivors: BTreeSet<ShardId> = placement.shards()
            .filter(|shard| !lost.contains(shard) && (*shard == ShardId::HOME || !placement.ranges_of(*shard).is_empty())).collect();
        // The lost owners' writers here hold state above their durable roots that the loss undoes: none of it survives, and L4 opens
        // each successor from its durable root. Their ports appended to a database now ended.
        for shard in &lost {
            self.writers.remove(shard);
            self.own_ports.remove(shard);
            self.lanes.remove(shard);
            self.queues.remove(shard);
            self.routes.close(*shard);
            self.trimmed.remove(shard);
            self.gates().remove(shard);
        }
        // X.31: a survivor may be waiting in admission above the declared bound.
        let c0 = self.home.restoring_cut().ok_or_else(|| invalid("A declared loss keeps Home paused"))?;
        self.resume();
        self.halt_client_intake();
        self.home.await_owners_settled_through(&survivors, c0, DETECTION_INTERVAL).await?;
        self.home.fix_cut(c0);
        self.rest().await?;

        let owners: BTreeSet<ShardId> = survivors.iter().copied().filter(|shard| *shard != ShardId::HOME).collect();
        let (home_root, mut heads) = self.flush_owners(&owners).await?;
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;

        // The cut: the lowest bound declared, joined by a restore's time (L7), and where none bounds anything the line's head.
        let mut cut = declared.iter().map(|(_, _, _, c0, _)| *c0).min().unwrap_or(Version(u64::MAX));
        let time_cut = match time {
            Some(time) => line_batch_at(&heads, &context.buffers, time).await?,
            None => None,
        };
        if let Some(at) = time_cut {
            cut = cut.min(at);
        }
        if cut == Version(u64::MAX) {
            cut = heads.iter().map(|(_, head)| head.cut().basis.version()).max().unwrap_or(Version(0));
        }
        let cut = surviving(&home_head.meta, snap_ties(&heads, &context.buffers, cut).await?);
        home_head.meta.check_retained_version(cut)?;
        // L1: every acknowledgement held at admission is answered from here on.
        self.home.fix_cut(cut);

        // L2 and L4, per lost owner: the succession at the cut, then the successor opened from its durable root.
        let mut causes = Vec::with_capacity(declared.len() + 1);
        let mut above = Vec::new();
        for (shard, lost_database, successor, _, succeeded) in &declared {
            if self.home.stream_head(*shard).is_some_and(|head| head > cut) {
                above.push(*shard);
            }
            // L-a: a lost giver whose merge an earlier attempt of this procedure completed is home's: its rows are in home's head, it
            // runs nowhere, and its root left the root of roots with the merge. Its cause names the cut, a bound below its `f_s`.
            if self.home.placement().merged_stream(*successor).is_some_and(|merged| merged.ended().is_some()) {
                causes.push(Cause::OwnerLost { shard: shard.0, lost: *lost_database, successor: *successor, frontier: cut.0 });
                continue;
            }
            let durable = self.durable_state(&home_head, *shard).await?;
            if succeeded.is_none_or(|at| at > cut) {
                // L7: a cut lowered after a succession supersedes it under a further epoch, and the successor opens again.
                let epoch = self.home.placement().epoch(*shard).and_then(|epoch| epoch.checked_add(1))
                    .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_INVALID, "A lost owner's epoch is exhausted"))?;
                self.home.succeed_owner(*shard, *successor, epoch, cut).await?;
                self.open_successor(*shard, *lost_database, *successor, epoch, durable.clone(), &lost).await?;
            }
            causes.push(Cause::OwnerLost { shard: shard.0, lost: *lost_database, successor: *successor, frontier: durable.frontier().0 });
            let opened = self.writers.get(shard).ok_or_else(|| invalid("A lost owner's successor runs here once it succeeded"))?;
            heads.push((*shard, opened.head().clone()));
        }
        // L-a (R60 P1 §3): every lost giver whose merge into home is pending has it completed by its successor before `Restored`,
        // its `Adopted` naming the successor's root, listed under the merge's shard entry. Its head leaves the restore's owners: home
        // holds what it gave back.
        for (shard, _, successor, _, _) in &declared {
            if self.home.placement().merged_stream(*successor).is_some_and(|merged| merged.ended().is_none()) {
                self.complete_lost_merge(*shard, *successor).await?;
                heads.retain(|(owner, _)| owner != shard);
            }
        }
        if let Some(time) = time {
            causes.push(Cause::Restore { to_micros: time.0 });
        }
        // L6: `Restored{cap: t(C), position: C}`, or the time asked where the cut is the restore's.
        let cap = match (time, time_cut) {
            (Some(time), Some(at)) if at == cut => time,
            _ => line_time(&heads, &context.buffers, cut).await?,
        };
        let restored = self.commit_restore(context, cut, cap, &home_root, &heads, causes, &above, None).await?;
        self.home.end_losses();
        self.release_to_seats(&lost);
        Ok(restored)
    }

    /// Hands each successor of `lost` seated on another node back to its seat once the `Restored` committed (R60 L4, L5, S4).
    ///
    /// The procedure is home's, and its successor seat for an owner seated elsewhere is a transient one here: home took the successor's
    /// database over and opened it through the writer path a failover opens a shard's own database with, so the successor took part
    /// in the restore and its root, listed in the root of roots, holds the `Restored`. The successor's authority is (database, epoch):
    /// the succession moved the shard's stream to the successor's database under epoch `e + 1`, so the lost seat, whose database is
    /// sealed `End{Lost}` and whose epoch `e` home's grants and root publications refuse as stale, is never credited. Its node's seat,
    /// which the succession left in place, starts the successor from its listed root under the new epoch ([`crate::start_seated`]),
    /// taking the database over from this transient seat, which serves nothing more here.
    fn release_to_seats(&mut self, lost: &BTreeSet<ShardId>) {
        let placement = self.home.placement();
        let seated: Vec<ShardId> = lost.iter().copied().filter(|shard| self.runs_elsewhere(&placement, *shard)).collect();
        for shard in seated {
            self.writers.remove(&shard);
            self.own_ports.remove(&shard);
            self.trimmed.remove(&shard);
            self.gates().remove(&shard);
        }
        self.serve_seated_elsewhere();
    }

    /// Completes the merge of `shard`, a giver lost between its merge's `Place` and its `Adopted`, through its successor, whose
    /// database `successor` the merge now retires (SHARD-v2 R60 P1 §3, L-a; the placement moved the merge to it at the succession).
    ///
    /// The successor runs here from the durable root home's root of roots lists for `shard` ([`Sharded::open_successor`]): `R_g`,
    /// at `f_s := f_g`, since an owner's own database keeps no root but the one home lists. That root is listed under the merge's
    /// shard entry before the `Adopted`, which names it by `from` and digest, so a replay finds it (`replay.rs`). Its frontier is
    /// at or above the giver's last adopted `Place` (M0) and the giver wrote nothing to the moved cells above the merge's `Place`,
    /// so the root answers them as at `min(f_s, v_m)`. The successor's own log is new, so the tail above the root is empty and no
    /// `SHARD_TAIL_OVER_U` arises; home adopts it, composes the root at its `Adopted`, ends the successor and appends
    /// `Stream{shard -> nil}`. Roll forward only: the `Place` is never abandoned, and a repeat after any step finishes what is left.
    pub(super) async fn complete_lost_merge(&mut self, shard: ShardId, successor: uuid::Uuid) -> Result<()> {
        let placement = self.home.placement();
        let merged = placement.merged_stream(successor)
            .ok_or_else(|| invalid("A lost giver's successor completes only the merge its placement records"))?;
        let place = Version(merged.place());
        let change = placement.changes(0, place.0).into_iter().find(|change| change.version == place.0)
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_TRIMMED,
                "The Place of a lost giver's pending merge lies below the placement trail; resume home from an older root"))?;
        let handoff = crate::Handoff {
            giver: shard, receiver: ShardId::HOME, places: change.places.iter().map(crate::multi::topology::place_range).collect(),
            epoch: self.home.home_epoch().0, place,
        };
        let root = self.roots.get(&shard).cloned()
            .ok_or_else(|| invalid("A lost giver's successor runs on the root home's root of roots lists"))?;
        crate::multi::own::own_log::merge_root(&self.home, shard, Some(&root))?;
        let giver = self.writers.remove(&shard).ok_or_else(|| invalid("A lost giver's successor runs here once it succeeded"))?;
        let port = self.own_ports.remove(&shard).ok_or_else(|| invalid("A lost giver's successor writes a database of its own"))?;
        self.roots.remove(&shard);
        self.born.remove(&shard);
        self.gates().remove(&shard);
        self.trimmed.remove(&shard);
        let unpublished = self.limits.unpublished_bytes;
        let home_writer = self.writers.get_mut(&ShardId::HOME).ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        // The giver's staged parts come back to home on the ground the writer supplied for this operation (SHARD-v2 R57 §7).
        home_writer.supply_staging(self.staging.clone());
        crate::multi::own::own_log::finish_merge_own(&self.home, &port, giver, home_writer, root, unpublished, handoff, Some(&self.flush), None).await?;
        self.publish().await?;
        Ok(())
    }

    /// Opens `shard`'s successor `successor`, which continues the owner lost in `lost`, under `epoch` from `durable` (R60 L4): its
    /// durable root ([`Sharded::open_rooted_successor`]), or, for a receiver lost before any root of it was listed, the base its
    /// `Place` gives it and the giver's retained tail ([`Sharded::readopt_successor`], L8). `declared` are the owners the procedure
    /// holds lost.
    async fn open_successor(
        &mut self, shard: ShardId, lost: uuid::Uuid, successor: uuid::Uuid, epoch: u64, durable: Durable, declared: &BTreeSet<ShardId>,
    ) -> Result<()> {
        match durable {
            Durable::Root(root) => self.open_rooted_successor(shard, lost, successor, epoch, root).await,
            Durable::Received(handoff) => self.readopt_successor(shard, successor, epoch, handoff, declared).await,
        }
    }

    /// Re-adopts, for `shard`'s successor `successor` under `epoch`, the `Place` `handoff` that gave the lost receiver its places, no
    /// root of it having been listed (SHARD-v2 R60 L8: "s′ re-adopts from the giver's retained tail, which the giver-trim rule
    /// keeps").
    ///
    /// - **The base** is the one the `Place` gives a receiver ([`crate::multi::remote::seated::adopted_base`]): the giver's newest listed root, or
    ///   home's flushed image, its files taken by reference under the shard's catalog id. Those files are a live owner's, served by
    ///   it now, so nothing of the lost database is inherited and RE5(b) has nothing to re-purge.
    /// - **The tail** is the giver's frames above the base through the `Place`, read from the log that held its stream there, which
    ///   no trim reached while the receiver's checkpoint did not cover the `Place` ([`crate::Home::trim_floor`]), with its carries
    ///   and slots, as a split stages it. A giver that is itself lost left none: the base alone, as `AdoptedTail::Lost` adopts.
    /// - **Durable before the `Restored`.** No grant is given while home is *Restoring*, so no `Adopted` is appended: the successor's
    ///   own root, above the `Place`, is flushed and listed in the root of roots (every `Place` below a root's frontier was adopted
    ///   before it, R63), and home records the `Adoption` of the `Place` where the lost receiver's never landed.
    ///
    /// The successor serves nothing before the `Restored` the procedure appends next, which caps it at the cut.
    async fn readopt_successor(
        &mut self, shard: ShardId, successor: uuid::Uuid, epoch: u64, handoff: crate::Handoff, declared: &BTreeSet<ShardId>,
    ) -> Result<()> {
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let registered = self.registered_loss_home(&home_head).await?;
        let authenticated = registered.head(&home_head)?;
        let base = crate::multi::remote::seated::adopted_base(&authenticated, &handoff, shard).await?
            .ok_or_else(|| Anomaly::from_code(crate::errors::SHARD_ROOT_UNLISTED,
                "A lost receiver's giver lists no root its base is rebuilt from; flush the giver and declare again"))?;
        let frontier = base.catalog().frontier();
        let giver_head = match self.writers.get(&handoff.giver) {
            Some(giver) => giver.head().clone(),
            None => {
                let root = home_head.catalog().shard_roots().iter().filter(|root| root.shard == handoff.giver)
                    .max_by_key(|root| root.frontier).cloned()
                    .ok_or_else(|| Anomaly::from_code(crate::errors::SHARD_ROOT_UNLISTED, "A lost receiver's giver lists no root"))?;
                registered.owner(&root)?.head(&home_head).await?
            }
        };
        let log = self.own.take_over(successor).await?;
        let globals_through = self.home.stream_head(ShardId::HOME).unwrap_or(Version(0));
        let port = Arc::new(OwnLogPort::new(shard, Arc::clone(&self.home), Arc::clone(&self.own), successor, log));
        let durable = TransactState::new(base, Arc::clone(&self.memory));
        let parts = self.own_parts(shard, epoch, durable, frontier, &port)?;
        let mut writer = ShardWriter::new(parts)?.with_scope_dues(self.scope_dues.clone());
        writer.adopt_base();
        // The moved cells' staged parts reach the successor on the ground the writer supplied (SHARD-v2 R57 §7).
        writer.supply_staging(self.staging.clone());
        let floors = self.home.named_floors();
        if declared.contains(&handoff.giver) || crate::multi::own::own_log::giver_lost(&self.home.placement(), &handoff) {
            // The giver is lost too: nothing of its log above its durable root is read (L8, the giver's side).
            crate::multi::own::own_log::stage_lost_adoption(self.log.as_ref(), &giver_head, &handoff, &mut writer, frontier, &floors).await?;
        } else {
            let giver_log: Arc<dyn crate::owner::home::log::HomeLog> = if handoff.giver == ShardId::HOME {
                Arc::clone(&self.log) as Arc<dyn crate::owner::home::log::HomeLog>
            } else {
                let database = self.home.placement().database_at(handoff.giver, handoff.place.0)
                    .ok_or_else(|| invalid("The giver's stream lives in a database of its own"))?;
                self.own.reader(database).await?
            };
            let complete = self.home.complete_through(handoff.giver, handoff.place);
            crate::multi::own::own_log::stage_adoption(
                complete, self.log.as_ref(), giver_log.as_ref(), &giver_head, &handoff, &mut writer, frontier, self.limits.unpublished_bytes,
                &floors,
            ).await?;
        }
        let globals = crate::multi::topology::global_records(self.log.as_ref(), handoff.place, globals_through).await?;
        writer.replay_stream(&[], globals, globals_through).await?;
        let successor = writer.head().clone();
        let fences = succession_fences(&successor.meta, &home_head.meta)?;
        writer.rebase(successor.with_meta(Arc::new(fences)))?;
        writer.arm_folded_scope_jobs().await?;
        self.home.raise_time(writer.head().cut().system_time);
        self.home.raise_commit_ts(writer.head().meta.census_fold().moment_time());
        self.home.resumed_own(shard, writer.stream_through());
        // The successor's database was taken over and its writer opened under the successor's epoch: it registered (SHARD-v2 §7).
        self.home.successor_registered(shard)?;
        self.writers.insert(shard, writer);
        self.own_ports.insert(shard, port);
        // The re-adoption is durable by the successor's own root above the `Place`, listed before the `Restored` (R63).
        let root = self.flush_shard(shard).await?;
        if root.frontier <= handoff.place {
            return Err(Anomaly::from_code(crate::errors::SHARD_ROOT_UNCOVERED, "A re-adopting successor's root does not lie above its Place")
                .with_context("shard", shard.0.into()));
        }
        self.publish().await?;
        self.home.record_adoption(shard, handoff.place).await?;
        Ok(())
    }

    /// Opens `shard`'s successor `successor`, which continues the owner lost in `lost`, under `epoch` from `root`, its durable root
    /// (R60 L4): through the writer path a failover opens a shard's own database with ([`Sharded::fail_over`]), taken over so no
    /// earlier seat of it appends, its state the root's, home's global records above the root caught up. Before it serves anything
    /// the inherited root is re-purged of every erase whose rewrite it may predate (RE5(b)); while that fails the successor does
    /// not open. The successor serves nothing before the `Restored` the procedure appends next.
    async fn open_rooted_successor(&mut self, shard: ShardId, lost: uuid::Uuid, successor: uuid::Uuid, epoch: u64, registered: RegisteredOwnerRoot) -> Result<()> {
        let root = registered.root().clone();
        let home_head = self.home_head().ok_or_else(|| invalid("Home's writer runs while shards do"))?;
        let head = registered.head(&home_head).await?;
        // RE5(b): the inherited files are re-purged before the successor serves. A shard's catalog is keyed by home's lineage keys,
        // and home's erase ledger is the one every erase that reaches it is issued from.
        let time = rtdb_log::KeeperTime::new(&self.own.database_log(successor).await?.ok_or_else(rtdb_log::no_writer)?);
        let inherited = rtdb_writer::reclaim::InheritedRoot {
            predecessor: lost, successor, root: root.root.clone(), root_lsn: root.through, keys: self.database, chain: vec![self.database], placed: true,
        };
        self.reclaim.repurge_inherited(&time, &inherited).await?;
        let image = Arc::clone(head.catalog());
        let log = self.own.take_over(successor).await?;
        let globals_through = self.home.stream_head(ShardId::HOME).unwrap_or(Version(0));
        let globals = crate::multi::topology::global_records(self.log.as_ref(), root.frontier, globals_through).await?;
        let port = Arc::new(OwnLogPort::new(shard, Arc::clone(&self.home), Arc::clone(&self.own), successor, log));
        let durable = TransactState::new(head, Arc::clone(&self.memory));
        let parts = self.own_parts(shard, epoch, durable, root.frontier, &port)?;
        let mut writer = ShardWriter::new(parts)?.with_scope_dues(self.scope_dues.clone());
        // Every `Place` below the root's frontier was adopted before the root was written (SHARD-v2 R63). The root's `through` is a
        // position of the lost database's log, never the successor's, so no frame of the successor's own log is noted from it.
        writer.note_rooted(root.frontier);
        writer.replay_stream(&[], globals, globals_through).await?;
        let successor = writer.head().clone();
        let fences = succession_fences(&successor.meta, &home_head.meta)?;
        writer.rebase(successor.with_meta(Arc::new(fences)))?;
        writer.arm_folded_scope_jobs().await?;
        self.home.raise_time(writer.head().cut().system_time);
        self.home.raise_commit_ts(writer.head().meta.census_fold().moment_time());
        self.home.resumed_own(shard, writer.stream_through());
        // The root's own image, exactly: the base its next root's page delta is written against.
        self.flush.rooted(shard, root.root.clone(), image);
        self.roots.insert(shard, root);
        // The successor's database was taken over and its writer opened under the successor's epoch: it registered (SHARD-v2 §7).
        self.home.successor_registered(shard)?;
        self.writers.insert(shard, writer);
        self.own_ports.insert(shard, port);
        Ok(())
    }
}

fn roster_database(
    placement: &rtdb_fold_persisted::history::ShardPlacement, shard: ShardId, epoch: u64,
) -> Result<uuid::Uuid> {
    placement.stream_of(shard).filter(|_| placement.epoch(shard) == Some(epoch)).map(|stream| stream.database())
        .ok_or_else(|| Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
            "An unfinished loss roster must name the current independent owner epoch"))
}

fn loss_evidence_unavailable(shard: ShardId, error: Anomaly) -> Anomaly {
    if error.code == rtdb_log::errors::LOG_CORRUPTED {
        return error;
    }
    Anomaly::from_code(crate::errors::OWNER_UNREACHABLE, "The loss is waiting for the owner's fenced evidence")
        .with_context("shard", shard.0.into()).with_context("cause", error.code.name.into())
}

fn recovered_refutation(cause: LossRefutation) -> OwnerLossOutcome {
    let error = match cause {
        LossRefutation::Quorum => Anomaly::from_code(rtdb_log::errors::NOT_LOST, "A quorum refuted the owner loss"),
        LossRefutation::EvidenceStale => Anomaly::from_code(rtdb_log::errors::UNPROVEN_LOSS,
            "The roster evidence did not cover the current owner head"),
    };
    OwnerLossOutcome::Refuted { cause, error }
}

fn check_loss_floors(home: &HeadState, bound: Option<Version>, snapped: Option<Version>, joined_time: Option<Timestamp>) -> Result<()> {
    if let Some((marker, _)) = home.meta.shard_placement().xact_cutover() {
        let floor = home.meta.raised_floor().filter(|floor| floor.position >= marker.0)
            .ok_or_else(|| crate::multi::xacts::cutover::in_flight("The Xact cutover history floor is still being published"))?;
        return check_fixed_loss_floor(floor, bound.unwrap_or(Version(u64::MAX)), joined_time);
    }
    if let Some(bound) = snapped {
        home.meta.check_retained_version(bound)?;
    }
    let floor = home.catalog().fold().read_floor();
    if joined_time.is_some_and(|time| time < floor) {
        return Err(rtdb_fold_persisted::persisted::history::before_history(floor));
    }
    Ok(())
}

/// RC7: the surviving home supplies the logical database's enrollment map and the cut-independent register.
/// The owner's durable head can contribute higher floor evidence, including evidence from above the row cut.
fn succession_fences(owner: &DbHead, home: &DbHead) -> Result<DbHead> {
    let mut floors = home.fence_floors().clone();
    floors.join(owner.fence_floors()).map_err(|_| Anomaly::from_code(
        rtdb_fold_persisted::errors::FOLD_INVALID_SNAPSHOT, "Home and the succeeding shard disagree on fence authority",
    ))?;
    floors.reset_confirmations();
    Ok(owner.with_fence_floors(floors))
}

#[cfg(test)]
mod tenure_fences {
    use std::num::NonZeroU64;

    use rtdb_typed::fence::{FenceId, FenceKey, FenceLineage, FenceNamespace, FenceRegister, FenceValue};
    use rtdb_value::coord::DatabaseId;

    use super::*;

    #[test]
    fn a_loss_batch_receipt_keeps_the_seal_and_refusal_when_restoration_is_pending() {
        let successor = uuid::Uuid::from_u128(11);
        let loss_refuted = Kind::Conflict(ConflictKind::LossRefuted).code();
        let refuted = ShardId(2);
        let unreachable = ShardId(3);
        let batch = OwnerLossBatch {
            owners: BTreeMap::from([
                (ShardId(1), OwnerLossOutcome::Declared { successor }),
                (refuted, OwnerLossOutcome::refused(refuted, Anomaly::from_code(loss_refuted.clone(), "Keeper found quorum"))),
                (unreachable, OwnerLossOutcome::refused(unreachable,
                    Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE, "Keeper head unavailable"))),
            ]),
            restoration: Err(Anomaly::from_code(crate::errors::OWNER_UNREACHABLE, "A surviving owner has not settled")),
        };
        assert!(matches!(batch.owners[&ShardId(1)], OwnerLossOutcome::Declared { successor: at } if at == successor));
        assert!(matches!(&batch.owners[&refuted], OwnerLossOutcome::Refuted { error, .. } if error.code == loss_refuted));
        assert!(matches!(&batch.owners[&unreachable], OwnerLossOutcome::Unreachable(error) if error.code == crate::errors::OWNER_UNREACHABLE));
        assert_eq!(batch.restoration.unwrap_err().code, crate::errors::OWNER_UNREACHABLE);
    }

    #[test]
    fn keeper_quorum_refutes_an_owner_loss_receipt() {
        let shard = ShardId(2);
        let refusal = rtdb_log::write_anomaly(logkeeper_contract::WriteError::Definite(logkeeper_contract::Refusal::NotLost));
        assert!(matches!(OwnerLossOutcome::refused(shard, refusal),
            OwnerLossOutcome::Refuted { error, .. } if error.code == rtdb_log::errors::NOT_LOST));
        let wrong_members = Anomaly::from_code(rtdb_log::errors::UNPROVEN_LOSS, "The evidence names other keepers");
        assert!(matches!(OwnerLossOutcome::refused(shard, wrong_members),
            OwnerLossOutcome::Refuted { cause: LossRefutation::EvidenceStale, .. }));
    }

    #[tokio::test]
    async fn loss_roster_fenced_read_keeps_a_held_before_a_later_terminal() -> Result<()> {
        use crate::{LoggedFrame, MemoryHomeLog, HomeLog};
        use logkeeper_contract::Lsn;
        use rtdb_format::log_record::{Record, shard::{CopyKind, ShardRecord}};
        use rtdb_history::frame_header::{FrameCoordinates, FrameStream};

        let holder = ShardId(2);
        let coordinator = ShardId(1);
        let stream = FrameStream::Shard { shard: std::num::NonZeroU32::new(holder.0).unwrap(), epoch: 1, home_epoch: 2 };
        let log = MemoryHomeLog::starting_at(Lsn(10));
        log.append(vec![
            LoggedFrame::record(FrameCoordinates { stream, offset: 1, ordinal: 0 }, Record::Shard(ShardRecord::Held {
                v: 12, coordinator, coordinator_epoch: 1, transaction: [6; 32], terminal_at: 14, terminal_time: Timestamp(20),
            })),
            LoggedFrame::record(FrameCoordinates { stream, offset: 3, ordinal: 0 }, Record::Shard(ShardRecord::Copy {
                v: 12, kind: CopyKind::Refuse,
            })),
        ]).await?;
        let fenced = log.stream_end_at(holder, Version(0), Lsn(10)).await?;
        let all = log.stream_end(holder, Version(0)).await?;
        let held = UnsettledHold::recover(holder, &fenced, &[])?.unwrap();
        assert_eq!(UnsettledHold::recover(holder, &all, &[])?, None);
        let lost = BTreeSet::from([coordinator]);
        let c0 = preflight_owner_loss(&lost, Version(15), None, None, [(holder, held)], [])?;
        assert_eq!(c0, Version(11));
        let restored = rtdb_history::mark_fold::UndoneLeaf { cap_version: c0.0, marker_version: 16 };
        assert_eq!(UnsettledHold::recover(holder, &fenced, &[restored])?, None);
        Ok(())
    }

    #[tokio::test]
    async fn loss_roster_failed_seat_intent_leaves_the_refuted_epoch_barred() -> Result<()> {
        use crate::{MemoryHomeLog, SeatCandidate, SeatIntents, ShardedCore, test_support::{Cell, DATABASE}};
        use logkeeper_contract::Lsn;
        use rtdb_fold_persisted::history::PlacedRange;
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_store::register::Pool;
        use rtdb_writer::plane::Plane;
        use uuid::Uuid;

        struct UnavailableSeatJournal;
        #[async_trait::async_trait]
        impl SeatIntents for UnavailableSeatJournal {
            async fn split_receiver(&self, _: Uuid, _: ShardId) -> Result<Option<SeatCandidate>> {
                Ok(None)
            }

            async fn record(&self, db: Uuid, shard: ShardId, _: Vec<PlacedRange>, node: &str, epoch: u64, _: Option<&Pool>) -> Result<()> {
                assert_eq!((db, shard, node, epoch), (DATABASE, ShardId(1), "node-a", 2));
                Err(Anomaly::from_code(crate::errors::OWNER_UNREACHABLE, "The fixture cannot write the seat journal"))
            }
        }

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut core = cell.writer(DATABASE, 1).await;
        crate::ShardPlane::default().start(&mut core, std::num::NonZeroU32::new(2).unwrap()).await?;
        let shard = ShardId(1);
        core.split_shard(ShardId::HOME, shard, vec![PlaceRange::of_cells(1, 5)], None).await?;
        let sharded = core.sharded_or_refuse()?;
        let database = sharded.home.placement().stream_of(shard).unwrap().database();
        let batch = Uuid::from_u128(10);
        let successor = Uuid::from_u128(11);
        sharded.node = Some("node-a".into());
        sharded.seat_intents = Some(Arc::new(UnavailableSeatJournal));
        sharded.home.enter_restoring(Version(u64::MAX));
        sharded.home.append_loss_roster(batch, vec![LossBatchOwner {
            shard, epoch: 1, successor, keepers: vec![1, 2], statement: Vec::new(),
        }]).await?;
        sharded.home.bar_loss_owner(shard, 1, batch).await?;
        sharded.home.record_loss_decision(batch, shard, LossDecision::Refuted(LossRefutation::Quorum)).await?;
        let log = Arc::new(MemoryHomeLog::starting_at(Lsn(1)));
        let refused = sharded.reseat_loss_survivor(batch, shard, 1, database, log).await.unwrap_err();
        assert_eq!(refused.code, crate::errors::OWNER_UNREACHABLE);
        let placement = sharded.home.placement();
        assert_eq!(placement.epoch(shard), Some(1));
        assert!(placement.has_fence_intent(shard, 1));
        assert!(sharded.home.loss_roster_is_open());
        Ok(())
    }

    #[test]
    fn a_single_owner_loss_receipt_requires_the_requested_successor() {
        let shard = ShardId(1);
        let successor = uuid::Uuid::from_u128(11);
        let receipt = || OwnerLossBatch {
            owners: BTreeMap::from([(shard, OwnerLossOutcome::Declared { successor })]),
            restoration: Err(Anomaly::from_code(crate::errors::OWNER_UNREACHABLE, "Restoration needs retry")),
        };
        assert_eq!(receipt().into_owner_restore(shard, successor).unwrap_err().code, crate::errors::OWNER_UNREACHABLE);
        assert_eq!(receipt().into_owner_restore(shard, uuid::Uuid::from_u128(12)).unwrap_err().code,
            rtdb_log::errors::DATABASE_ENDED);
        assert_eq!(receipt().into_owner_restore(ShardId(2), successor).unwrap_err().code, crate::errors::TOPOLOGY_INVALID);
    }

    #[tokio::test]
    async fn registered_roots_owner_loss_refuses_a_deregistered_home_listing() {
        use crate::{ShardedCore, test_support::{Cell, DATABASE}};
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_writer::plane::Plane;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut core = cell.writer(DATABASE, 1).await;
        let shard = ShardId(1);
        let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
        crate::ShardPlane::default().start(&mut core, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
        core.split_shard(ShardId::HOME, shard, places, None).await.unwrap();
        core.shard_flush().await.unwrap();

        let runtime = core.sharded().unwrap();
        let home = runtime.home_head().unwrap();
        assert!(matches!(runtime.durable_state(&home, shard).await.unwrap(), Durable::Root(_)));
        rtdb_unit_store::reclaim_ledger::CollectionRecords::new(core.unit_store().as_ref())
            .delete_root_register(DATABASE).await.unwrap();
        let error = runtime.durable_state(&home, shard).await.unwrap_err();
        assert_eq!(error.code, rtdb_fold_persisted::errors::BASIS_RETIRED);
    }

    #[tokio::test]
    async fn owner_loss_evidence_rejects_an_invalid_batch_before_barring_any_owner() {
        use crate::{ShardedCore, test_support::{Cell, DATABASE}};
        use logkeeper_contract::KeeperId;
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_writer::plane::Plane;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut core = cell.writer(DATABASE, 1).await;
        crate::ShardPlane::default().start(&mut core, std::num::NonZeroU32::new(3).unwrap()).await.unwrap();
        for (shard, start) in [(ShardId(1), 0x40), (ShardId(2), 0x80)] {
            let places = vec![PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([start + 0x20, 0, 0, 0]) }];
            core.split_shard(ShardId::HOME, shard, places, None).await.unwrap();
        }

        let request = |shard: ShardId, keepers, size| OwnerLoss {
            shard,
            successor: uuid::Uuid::from_u128(123 + u128::from(shard.0)),
            evidence: logkeeper_contract::LossEvidence { keepers, statement: vec![0; size].into() },
        };
        let valid = request(ShardId(1), vec![KeeperId(1), KeeperId(2)], 4096);
        valid.check_evidence().unwrap();
        for (invalid, code) in [
            (request(ShardId(2), vec![KeeperId(1), KeeperId(1)], 4096), rtdb_log::errors::UNPROVEN_LOSS),
            (request(ShardId(2), vec![KeeperId(1), KeeperId(2)], 4097), rtdb_log::errors::RECORD_TOO_LARGE),
        ] {
            let error = core.declare_owners_lost(vec![valid.clone(), invalid]).await.unwrap_err();
            assert_eq!(error.code, code);
            let home = core.sharded().unwrap().home();
            let placement = home.placement();
            for shard in [ShardId(1), ShardId(2)] {
                assert!(!placement.has_fence_intent(shard, placement.epoch(shard).unwrap()));
            }
            assert!(home.restoring_cut().is_none());
        }
    }

    #[tokio::test]
    async fn a_joined_time_below_the_floor_refuses_before_sealing_the_owner() {
        joined_time_below_floor_refuses_before_seal(false).await;
    }

    #[tokio::test]
    async fn a_checked_loss_compares_the_fixed_floor_before_sealing_the_owner() {
        joined_time_below_floor_refuses_before_seal(true).await;
    }

    async fn joined_time_below_floor_refuses_before_seal(checked: bool) {
        use crate::{OwnDbCore, ShardDatabases, ShardedCore, test_support::{Cell, DATABASE}};
        use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
        use rtdb_history::Entry;
        use rtdb_value::schema::Framed;
        use rtdb_writer::plane::Plane;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut core = cell.writer(DATABASE, 1).await;
        crate::ShardPlane::default().start(&mut core, std::num::NonZeroU32::new(2).unwrap()).await.unwrap();
        cell.at(1_000_000);
        let shard = ShardId(1);
        core.split_shard(ShardId::HOME, shard, vec![PlaceRange::of_cells(1, 5)], None).await.unwrap();
        core.shard_flush().await.unwrap();

        let sharded = core.sharded_or_refuse().unwrap();
        let owner = sharded.home.placement().stream_of(shard).unwrap().database();
        let floor = if checked {
            let time = Timestamp(1_000);
            sharded.home.enter_restoring(Version(u64::MAX));
            let marker = sharded.home.append_checked_cutover(time).await.unwrap();
            let writer = sharded.writers.get_mut(&ShardId::HOME).unwrap();
            let head = writer.head().clone();
            let meta = head.meta.fold_shard_record(&ShardRecord::CutoverChecked { time }, marker.through.0).unwrap();
            writer.rebase(head.with_meta(Arc::new(meta))).unwrap();
            writer.note_frame(marker.through, marker.lsn);
            sharded.home.leave_restoring();
            marker.through
        } else {
            sharded.home_head().unwrap().cut().basis.version()
        };
        let section = Framed::encode(&rtdb_fold_persisted::sections::HistoryFloorRaised {
            position: floor, time: 1_000,
        }).unwrap().into_untyped();
        sharded.raise_floor_global(Entry::new(vec![section]).unwrap()).await.unwrap();
        let head = sharded.home_head().unwrap();
        let read_floor = head.catalog().fold().read_floor();
        assert!(read_floor >= Timestamp(1_000));
        let before = Timestamp(999);
        let database = core.shard_databases().unwrap();
        let context = super::super::restore_context(&mut core).await.unwrap();
        let successor = uuid::Uuid::from_u128(123);
        let evidence = logkeeper_contract::LossEvidence {
            keepers: vec![logkeeper_contract::KeeperId(1), logkeeper_contract::KeeperId(2)],
            statement: Default::default(),
        };
        let error = core.sharded_or_refuse().unwrap().lose_owners(context, vec![OwnerLoss { shard, successor, evidence }], Some(before))
            .await.unwrap_err();
        let expected = if checked {
            crate::errors::LOSS_CUT_BELOW_FLOOR
        } else {
            rtdb_fold_persisted::persisted::history::before_history(read_floor).code
        };
        assert_eq!(error.code, expected);
        let sharded = core.sharded().unwrap();
        let placement = sharded.home.placement();
        assert!(!placement.has_fence_intent(shard, placement.epoch(shard).unwrap()));
        assert_eq!(sharded.home.restoring_cut(), None);
        assert_eq!(database.sealed_loss_successor(owner).await.unwrap(), None);
    }

    #[test]
    fn tenure_fence_succession_joins_the_durable_heads_and_clears_confirmations() {
        let home = DbHead::genesis([1; 16]);
        let namespace = FenceNamespace([5; 32]);
        let lineage = FenceLineage::first(DatabaseId([4; 16]));
        let fence = FenceId { namespace, key: FenceKey { lineage, slot: 1 } };
        let other = FenceId { key: FenceKey { lineage, slot: 2 }, ..fence };
        let mut home_floors = FenceRegister::default();
        home_floors.raise(fence, FenceValue::At(NonZeroU64::new(8).unwrap()), Version(90));
        home_floors.confirm(namespace, lineage, home.fence_incarnation(), Version(91));
        let mut owner_floors = FenceRegister::default();
        owner_floors.raise(fence, FenceValue::At(NonZeroU64::new(7).unwrap()), Version(71));
        owner_floors.raise(other, FenceValue::Sealed, Version(85));
        let owner = home.with_fence_floors(owner_floors);
        let home = home.with_fence_floors(home_floors);

        let successor = succession_fences(&owner, &home).unwrap();
        assert_eq!(successor.fence_floors().get(fence), home.fence_floors().get(fence));
        assert_eq!(successor.fence_floors().get(other), owner.fence_floors().get(other));
        assert_eq!(successor.fence_floors().confirmations().count(), 0);
    }
}
