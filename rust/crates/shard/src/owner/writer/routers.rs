//! The place owner's router port (SHARD-v2 ix-routers, I3).
//!
//! A router generation of a logical place is staged, activated, tainted and retired by one transaction on the version
//! line, decided by the same kernel request the unsharded writer decides ([`Request::Router`]). At N > 1 that request is
//! ordered by the shard that owns the place, behind the fences of its own stream:
//!
//! - **The seat.** The decision is granted under `(shard, epoch, home_epoch)`: a writer whose epoch was fenced, or whose
//!   home was replaced, is refused [`SHARD_STALE`](rtdb_writer::errors::SHARD_STALE) by the grant, and so is a writer whose
//!   placement map says another shard, or the same shard at another epoch, owns the place now.
//! - **The ledger.** The change is planned against the erase ledgers of the database's chain
//!   ([`ShardWriter::plan_routers`]) and refused `publish-ledger-overtaken` where a newer entry was written since, so a
//!   router never carries a model an erase named.
//!
//! Only the place's current owner stages or activates one of its generations. A generation is the place's, not the
//! shard's: its rows follow the place through a split, a merge and a seat transfer
//! ([`rtdb_tx::transact::ResolvedTransact::retaining_places_and_routers`]), so the receiver of a moved place holds what
//! the giver held, tainted generations included.
//!
//! Retirement is the one change a shard that is not the owner commits: the giver keeps the copy of the rows it held, so
//! a shard that ever held a place reports, for each model an erase names, that its own copy is retired
//! ([`ShardWriter::retire_routers`]); the purge settles only once every such shard has reported.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use {
    rtdb_fold_core::erasure::LedgerMark,
    rtdb_index::generation::{RouterGeneration, RouterGenerationState},
};
use rtdb_fold_persisted::{catalog::Admission, persisted::{ReadKey, ReadSet, prefetch}};
use rtdb_format::event::StoredOperation;
use rtdb_tx::typed::derive::RowHistories;
use rtdb_tx::{
    request::Request,
    transact::{Decision, Receipt},
    typed::routers::{RouterCalibrationCommit, RouterChange, RouterCommit, decode_generation, router_generations_table, router_models_table, router_row_id},
};
use rtdb_unit_store::crypt::tokens::VerifiedClaims;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::{Iid, Place}, timestamp::Timestamp};

use crate::{Ask, FrameBatch, GrantAsk, Granted, ShardFrame, ShardGrant, is_definite, is_stale, stale};
use super::{READMISSIONS, ShardWriter, cross};

/// Whether `shard`, at `epoch`, owns a cell of `place` by `placement` (SHARD-v2 R57 §3): the shards that hold a router of it.
fn owns_router_cell(
    placement: &rtdb_fold_persisted::history::ShardPlacement, place: Place, shard: rtdb_format::log_record::shard::ShardId, epoch: u64,
) -> bool {
    let ours = |owner: &rtdb_fold_persisted::history::PlaceOwner| owner.shard == shard && owner.epoch.is_none_or(|held| held == epoch);
    match place {
        Place::Home => placement.sole_owner(place).is_some_and(|owner| ours(&owner)),
        Place::At(_) => placement.owners(place).iter().any(|(_, owner)| ours(owner)),
    }
}

/// The table and logical place bytes a router change is about.
fn scope_place(request: &RouterCommit) -> (&rtdb_value::id::TableRef, &[u8]) {
    match &request.change {
        RouterChange::Stage { scope, .. } => (&scope.table, &scope.place),
        RouterChange::Activate { id, .. } | RouterChange::Taint { id } | RouterChange::Retire { id, .. } => (&id.scope.table, &id.scope.place),
    }
}

/// The table and place a router kernel request is about, and whether only the place's owner may order it: every change but a
/// retirement is the owner's, a calibration included (SHARD-v2 ix-routers, I3).
fn kernel_place(kernel: &Request) -> Result<(&rtdb_value::id::TableRef, &[u8], bool)> {
    match kernel {
        Request::Router(request) => {
            let (table, place) = scope_place(request);
            Ok((table, place, !matches!(request.change, RouterChange::Retire { .. })))
        }
        Request::RouterCalibration(request) => Ok((&request.id.scope.table, &request.id.scope.place, true)),
        _ => Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The router port orders router requests only")),
    }
}

/// The retry key of a router kernel request.
pub(super) fn kernel_key(kernel: &Request) -> Result<rtdb_tx::transact::TxKey> {
    match kernel {
        Request::Router(request) => request.retry(),
        Request::RouterCalibration(request) => request.retry(),
        // An anchor change (SHARD-v2 §5.1 K4) is ordered through the same port, by the anchors' owners.
        Request::Anchors(commit) => Ok(commit.retry()),
        // A legal hold's pre-copy (§2.10-H.15.7) is ordered through the same port, by the erase's coordinator.
        Request::HoldCopies(commit) => Ok(commit.retry()),
        _ => Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The router port orders router requests only")),
    }
}

impl ShardWriter {
    /// The typed place the name `place` of `table` lies at, as this shard locates typed rows.
    pub(crate) fn typed_place(&self, table: &rtdb_value::id::TableRef, place: &[u8]) -> Place { (self.typed_places)(self.head(), table, place) }

    /// The basis a router change is planned at: this shard's head.
    pub fn router_basis(&self) -> rtdb_value::coord::Cut { self.pipeline.durable().cut().basis }

    /// The erase ledgers of the database's chain as a router change is planned against, read afresh.
    pub async fn plan_routers(&mut self) -> Result<LedgerMark> {
        self.hold_family().await?;
        Ok(self.family.mark())
    }

    /// Refuses [`SHARD_STALE`](rtdb_writer::errors::SHARD_STALE) a change this shard may not order: every change but a
    /// retirement is the owner's, the shard `sole_owner` names for the place at this shard's placement map, at this
    /// shard's epoch. A retirement ends a copy of a tainted generation this shard holds, and touches nothing it serves.
    fn require_router_authority(&self, kernel: &Request) -> Result<()> {
        // An anchor change is decided over each anchor as its owner holds it at the predecessor (SHARD-v2 §5.1 K4), and lands
        // only at the owners its `Xact` holds: no place authority applies.
        // A legal hold's pre-copy writes each copy at its source row's owner, every one a participant of its `Xact` (§2.10-H.15.7).
        if matches!(kernel, Request::Anchors(_) | Request::HoldCopies(_)) {
            return Ok(());
        }
        let (table, place, owners_only) = kernel_place(kernel)?;
        if !owners_only {
            return Ok(());
        }
        if !self.owns_router_place(table, place) {
            return Err(stale("The router's place is owned by another shard or epoch"));
        }
        Ok(())
    }

    /// Whether this shard, at its epoch, owns the router place `place` of `table` at its placement map now: the one test the
    /// router port's authority and the calibration scheduler share, so a giver never orders or schedules what the receiver now owns.
    pub(crate) fn owns_router_place(&self, table: &rtdb_value::id::TableRef, place: &[u8]) -> bool {
        // A router is per (table, place, owner) (SHARD-v2 R57 §3): every shard that owns a cell of the place, at its epoch, holds
        // and orders the router of the sections it owns.
        owns_router_cell(self.head().meta.shard_placement(), self.typed_place(table, place), self.shard, self.epoch)
    }

    /// Orders `request`, a change of a router generation of a place this shard owns, planned against `planned`
    /// ([`Self::plan_routers`]) at [`Self::router_basis`], and answers its receipt: the receipt of an earlier ordering of
    /// the same change, when this is its retry. A stale owner, a fenced seat and an overtaken ledger refuse it.
    ///
    /// A change of a place several shards own (every change but a retirement, which ends one owner's copy) is one `Xact` over
    /// every owner of the place, this shard its coordinator (SHARD-v2 R57 §3): each owner holds the generation, and the stage,
    /// activation or taint lands at every owner at the one version of the `Xact`, or at none. A place one shard owns, every
    /// place at N = 1, is ordered on this shard's stream alone, as before.
    pub async fn commit_router(&mut self, planned: LedgerMark, request: RouterCommit) -> Result<Receipt> {
        let activates = matches!(request.change, RouterChange::Activate { .. });
        let kernel = Request::Router(request);
        let receipt = match self.router_owners(&kernel)? {
            Some(owners) => {
                self.transact_cross_from(cross::CrossWork::Router { kernel: &kernel, planned: &planned, scoped: None }, self.xact_parties(owners, BTreeSet::new()), 0).await?
            }
            None => self.commit_router_kernel(planned, kernel).await?,
        };
        // An activation this owner ordered is calibrated by this owner (SHARD-v2 ix-routers): its pass looks for it next.
        self.calibration_due |= activates;
        Ok(receipt)
    }

    /// The owners a router change `kernel` is ordered over as one `Xact`, this shard among them: every shard that owns a cell of
    /// its place at this shard's placement map, where several do and the change is not a retirement. `None` where it is this
    /// shard's alone.
    fn router_owners(&self, kernel: &Request) -> Result<Option<BTreeSet<rtdb_format::log_record::shard::ShardId>>> {
        let (table, place, owners_only) = kernel_place(kernel)?;
        if !owners_only || matches!(kernel, Request::RouterCalibration(_)) {
            return Ok(None);
        }
        let mut owners = self.head().meta.shard_placement().owner_shards(self.typed_place(table, place));
        if owners.len() < 2 {
            return Ok(None);
        }
        owners.insert(self.shard);
        Ok(Some(owners))
    }

    /// The router port's admission of `kernel` (SHARD-v2 ix-routers, I3), planned against `planned`: the erase ledgers have not
    /// moved past the plan, the keeper witness is folded, this shard may order the change, and its bytes fit this shard's quota.
    /// Shared by a change ordered on this stream alone and by one this shard coordinates as an `Xact`.
    pub(super) async fn admit_router(&mut self, planned: &LedgerMark, kernel: &Request) -> Result<Admission> {
        self.hold_family().await?;
        self.admit_router_under_masks(planned, kernel).await
    }

    pub(super) async fn admit_router_under_masks(&mut self, planned: &LedgerMark, kernel: &Request) -> Result<Admission> {
        if self.family.overtaken(planned) {
            return Err(rtdb_fold_persisted::ledger::erase_ledger::overtaken_refusal());
        }
        self.fold_witnessed()?;
        self.require_router_authority(kernel)?;
        self.hold_quota(kernel.admission_bytes()?).await?;
        let max_l0 = {
            let head = self.pipeline.durable().head();
            kernel.tables().iter().map(|table| head.catalog().l0_count(table)).max().unwrap_or(0)
        };
        self.admit_quota(kernel.admission_bytes()?, max_l0, true).await
    }

    /// Whether this owner's calibration pass has work to look for ([`Self::calibrate_routers`]).
    pub(crate) fn calibration_due(&self) -> bool { self.calibration_due }

    /// The committed routers this shard's head holds, each with the calibration its model row carries, if any: a generation and
    /// its calibration are one row of the shard that owns the place, and follow the place through a split.
    pub(crate) async fn committed_routers(&mut self) -> Result<Vec<rtdb_index::router::CommittedRouter>> {
        let head = self.pipeline.durable().head().clone();
        let (lifecycle, models) = (router_generations_table(), router_models_table());
        let keys = BTreeSet::from([
            ReadKey::Range { table: lifecycle.clone(), lo: Vec::new(), hi: Vec::new() },
            ReadKey::Range { table: models.clone(), lo: Vec::new(), hi: Vec::new() },
        ]);
        let mut admission = self.admit_quota(0, 0, true).await?;
        let stored = prefetch(&head, &self.buffers, &keys, head.cut(), &mut admission).await?;
        rtdb_tx::typed::routers::committed_routers(&stored.catalog_rows(&lifecycle)?, &stored.catalog_rows(&models)?, head.snapshot())
    }

    /// One pass of this owner's exact-cosine calibration (SHARD-v2 ix-routers, b69ed7c605 at N > 1): finds an active generation of a
    /// place this shard owns whose calibration is not published, measures it from the activation cut it pins, and orders the
    /// result through [`Self::commit_router_calibration`] under this seat's epoch. It runs wherever the shard's writer runs, so a
    /// remote owner calibrates on its own node, and it moves with the place: a receiver of an adopted place runs it again
    /// ([`Self::apply_tail`]). Answers whether it published one; a pass that finds nothing clears the due flag, and an activation or
    /// an adoption sets it again. A measurement the read cancelled publishes nothing.
    pub async fn calibrate_routers(&mut self, cancelled: &(dyn Fn() -> bool + Sync)) -> Result<bool> {
        use rtdb_tx::typed::router_maintenance::{RouterMaintenance, plan_router_maintenance_for};
        if !self.calibration_due {
            return Ok(false);
        }
        self.settle().await?;
        let planned = self.plan_routers().await?;
        let head = self.pipeline.durable().head().clone();
        let memory = Arc::clone(self.pipeline.durable().memory());
        let (placement, locator, shard, epoch) =
            (self.head().meta.shard_placement().clone(), rtdb_tx::typed::placer::Locator::new(&head, self.typed_places), self.shard, self.epoch);
        let owns = move |table: &rtdb_value::id::TableRef, place: &[u8]| owns_router_cell(&placement, locator.place(table, place), shard, epoch);
        let buffers = Arc::clone(&self.buffers);
        let action = plan_router_maintenance_for(&head, &buffers, &memory, &owns, cancelled).await?;
        let Some(RouterMaintenance::Calibrate(target)) = action else {
            self.calibration_due = false;
            return Ok(false);
        };
        // Pinned for the measurement: neither a flush nor a trim drops the sections at the activation cut while it reads them.
        let _pin = self.progress.pin(target.activation()).await?;
        // The owner measures on its own rows only (SHARD-v2 R57 §3): a row of a cell another shard owns is that owner's to sample.
        let placed = self.typed_place(&target.scope().table, &target.scope().place) != Place::Home;
        let (placement, shard) = (self.head().meta.shard_placement().clone(), self.shard);
        let owns_row = move |iid: [u8; 16]| {
            !placed || placement.owner(rtdb_value::cell::Cell::At(Iid(iid).cell())).shard == shard
        };
        let Some(calibration) = target.measure(&head, &buffers, &memory, &owns_row, cancelled).await? else { return Ok(false) };
        self.commit_router_calibration(planned, calibration).await?;
        Ok(true)
    }

    /// Orders `request`, the exact-cosine calibration of an active generation of a place this shard owns (SHARD-v2 ix-routers, I3),
    /// through the same fences as every router change ([`Self::commit_router`]): the owner's epoch, the seat, the planned ledgers. A
    /// shard that does not own the place now is refused [`SHARD_STALE`](rtdb_writer::errors::SHARD_STALE), so a giver never publishes a
    /// calibration for a place it gave away, and a retry answers the receipt of the first.
    pub async fn commit_router_calibration(&mut self, planned: LedgerMark, request: RouterCalibrationCommit) -> Result<Receipt> {
        self.commit_router_kernel(planned, Request::RouterCalibration(request)).await
    }

    pub(super) async fn commit_router_kernel(&mut self, planned: LedgerMark, request: Request) -> Result<Receipt> {
        let mut readmissions = 0;
        loop {
            self.settle().await?;
            match self.commit_router_once(&planned, &request).await {
                Ok(receipt) => return Ok(receipt),
                Err(error) => {
                    self.pipeline.withdraw();
                    // Anything but a definite refusal leaves the outcome unknown.
                    self.uncertain |= !is_definite(&error);
                    let retry = is_stale(&error) && readmissions < READMISSIONS && match self.catch_up().await {
                        Ok(()) => !self.fenced(),
                        Err(_) => false,
                    };
                    if !retry {
                        return Err(error);
                    }
                    readmissions += 1;
                }
            }
        }
    }

    /// One attempt at the change: the fences, the grant, the decision at its version, the append and the acknowledgement.
    async fn commit_router_once(&mut self, planned: &LedgerMark, kernel: &Request) -> Result<Receipt> {
        let mut admission = self.admit_router(planned, kernel).await?;
        let key = kernel_key(kernel)?;
        let floor = (self.clock)();
        let _requested = self.progress.request();
        let ask = GrantAsk {
            adopt_place: None,
            vector_seen: 0,
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, globals_through: self.globals_through,
            applied_through: self.stream_applied(),
            asks: vec![Ask { floor, time: rtdb_tx::system_time::TimeReq::Observed(floor.0), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false }],
        };
        let granted = self.port.grant(ask).await?;
        let grant = granted.grants.first().copied()
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A grant answers every ask"))?;
        let versions: Vec<Version> = std::iter::once(grant.version).chain(grant.terminal).collect();
        let decided = self.decide_router(&granted, grant, &mut admission, kernel).await;
        match decided {
            Ok(Decision::Append { position, entry }) if position == grant.version.0 => {
                let before = self.stream_applied();
                let batch = FrameBatch { terms: Default::default(),
                    shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
                    frames: vec![ShardFrame::sections(grant.version, entry)], released: grant.terminal.into_iter().collect(),
                };
                let receipts = match self.port.submit(batch).await {
                    Ok(Some(bound)) => {
                        self.note_frame(bound.through, bound.lsn);
                        let receipts = self.pipeline.acknowledge(bound.through.0)?;
                        self.settle_live();
                        receipts
                    }
                    Ok(None) => return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home appended no router change")),
                    Err(error) if is_definite(&error) => return Err(error),
                    // The outcome is unknown: home fences this writer's epoch and reads its stream back, so what landed is
                    // answered and the rest never will.
                    Err(error) => match self.reopen_lost(before).await {
                        Ok(landed) => landed,
                        Err(_) => return Err(error),
                    },
                };
                rtdb_writer::writer::receipt_for(receipts, grant.version.0, &key.key)
            }
            Ok(Decision::Append { .. }) => {
                self.release_granted(versions).await;
                Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A decision appends at the version it was granted"))
            }
            Ok(Decision::Answer(receipt)) => {
                self.release_granted(versions).await;
                Ok(receipt)
            }
            Ok(Decision::NotYet { .. } | Decision::NeedReads(_)) => {
                self.release_granted(versions).await;
                Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A router change decides at its grant"))
            }
            Err(error) => {
                self.release_granted(versions).await;
                Err(error)
            }
        }
    }

    /// Decides `kernel`, a router change, at `grant`, reading this shard's own head: a generation and its model lie at
    /// the shard that owns the place.
    async fn decide_router(
        &mut self, granted: &Granted, grant: ShardGrant, admission: &mut Admission, kernel: &Request,
    ) -> Result<Decision> {
        self.take_granted(granted).await?;
        self.check_grant(&grant)?;
        let buffers = Arc::clone(&self.buffers);
        let claims = VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(grant.frame(), grant.witnessed_lo, Timestamp::MIN, &claims);
        cross::resolve_kernel_across(&mut self.pipeline, &buffers, None, self.shard, kernel, admission,
            |pipeline, reads: &ReadSet| rtdb_writer::writer::into_tx_decision(pipeline.decide_kernel(kernel, reads, context)?)).await
    }

    /// The router generations this shard's head holds, each with the storage id of its model row: the copies of every
    /// place it owns and of every place it ever held, whose rows it kept.
    pub async fn held_router_generations(&mut self) -> Result<Vec<(RouterGeneration, Iid)>> {
        let head = self.pipeline.durable().head().clone();
        let table = router_generations_table();
        let models = router_models_table();
        let keys = BTreeSet::from([ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() }]);
        let mut admission = self.admit_quota(0, 0, true).await?;
        let stored = prefetch(&head, &self.buffers, &keys, head.cut(), &mut admission).await?;
        let mut held = Vec::new();
        for (_, events) in stored.range(&table, &[], &[])? {
            let Some(StoredOperation::Put(cells)) = events.first().map(|event| &event.operation) else { continue };
            let generation = decode_generation(cells)?;
            let model = head.snapshot().iids(&models).of(&router_row_id(generation.id())?);
            held.push((generation, model));
        }
        Ok(held)
    }

    /// Reports, for each of `models` an erase at `erased_at` names, the version at which this shard's own copy of the
    /// model's generation is retired (SHARD-v2 ix-routers, the retirement evidence of the purge): a tainted generation
    /// is retired by an ordered change of this shard's stream, a generation retired since the erase answers its
    /// version, and a model this shard holds no generation of answers the version this shard has applied, which lies
    /// above the erase, since it holds nothing to retire. A shard that has not applied the erase yet refuses retryably.
    pub async fn retire_routers(&mut self, erased_at: Version, models: &BTreeSet<Iid>) -> Result<BTreeMap<Iid, Version>> {
        self.settle().await?;
        self.catch_up().await?;
        let planned = self.plan_routers().await?;
        let mut retired = BTreeMap::new();
        for (generation, model) in self.held_router_generations().await? {
            if !models.contains(&model) {
                continue;
            }
            let at = match generation.state() {
                RouterGenerationState::Retired { retired_at } if retired_at > erased_at => retired_at,
                _ => {
                    let request = RouterCommit {
                        basis: self.router_basis(), change: RouterChange::Retire { id: generation.id().clone(), erased_at },
                    };
                    Version(self.commit_router(planned.clone(), request).await?.basis.position())
                }
            };
            retired.insert(model, at);
        }
        let applied = self.applied_through();
        for model in models {
            if retired.contains_key(model) {
                continue;
            }
            if applied <= erased_at {
                return Err(Anomaly::from_code(rtdb_index::errors::STAGED_INDEX_UNCOVERED,
                    "A shard has not applied the erase whose router retirement it owes"));
            }
            retired.insert(*model, applied);
        }
        Ok(retired)
    }

    /// [`Self::retire_routers`] as witnesses of `database`, the one this shard's stream lives in: what a shard that runs on
    /// another node reports for itself, on its own node, for the erase job to read (SHARD-v2 ix-routers). Home orders no
    /// retirement in a stream it does not write, and the witness names this shard's database, which the purge waits on.
    pub async fn router_witnesses(
        &mut self, database: uuid::Uuid, erased_at: Version, models: &BTreeSet<Iid>,
    ) -> Result<BTreeSet<rtdb_index::generation::RouterRetirement>> {
        Ok(self.retire_routers(erased_at, models).await?.into_iter().map(|(model, retired_at)| {
            rtdb_index::generation::RouterRetirement { database: *database.as_bytes(), model, retired_at }
        }).collect())
    }
}
