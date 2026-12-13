//! Allocation, predecessor judgment and settlement of a framed cross-owner attempt.

use crate::HeadPlacement as _;
use crate::write::placement::PlacementFold;
use super::*;
use super::super::{Admitted, Planned, replies_of};
use crate::{AppendTerms, ShardFrame, XactAsk, multi::{erase_turn::{EraseCross, EraseWork}, xacts::XactEnd}};
use rtdb_tx::time_window::WindowFit;

/// The immutable footprint of a planned attempt. A write or fold obligation
/// takes precedence over that owner's read obligations.
pub(in crate) struct XactParties {
    coordinator: ShardId,
    holders: BTreeSet<ShardId>,
    guards: BTreeSet<ShardId>,
}

impl XactParties {
    fn new(coordinator: ShardId, mut holders: BTreeSet<ShardId>, mut guards: BTreeSet<ShardId>) -> Self {
        holders.remove(&coordinator);
        guards.retain(|shard| *shard != coordinator && !holders.contains(shard));
        Self { coordinator, holders, guards }
    }

    pub(in crate) fn named(&self) -> BTreeSet<ShardId> {
        self.participants().chain(self.guards.iter().copied()).collect()
    }

    fn participants(&self) -> impl Iterator<Item = ShardId> + '_ {
        std::iter::once(self.coordinator).chain(self.holders.iter().copied())
    }

    pub(in crate) fn add_holders(&mut self, owners: impl IntoIterator<Item = ShardId>) {
        for owner in owners {
            if owner != self.coordinator {
                self.guards.remove(&owner);
                self.holders.insert(owner);
            }
        }
    }

    pub(super) fn add_guards(&mut self, owners: impl IntoIterator<Item = ShardId>) {
        self.guards.extend(owners.into_iter().filter(|owner| *owner != self.coordinator && !self.holders.contains(owner)));
    }
}

/// Rechecks a remote point against the durable placement at the decision's predecessor.
pub(super) fn check_remote_points(
    planned: &HeadState, source: &HeadState, shard: ShardId, before: Version, keys: &BTreeSet<ReadKey>,
) -> Result<()> {
    use rtdb_value::cell::Cell;

    let expected = planned.meta.shard_placement();
    let observed = source.meta.shard_placement();
    let snapshot = planned.snapshot();
    for key in keys {
        let ReadKey::Point { table, iid } = key else { continue };
        if snapshot.placement(table).is_home() {
            continue;
        }
        let cell = Cell::At(iid.cell());
        require_point_owner(expected, observed, shard, before, cell)?;
    }
    Ok(())
}

fn require_point_owner(
    expected: &crate::shard_placement::ShardPlacement, observed: &crate::shard_placement::ShardPlacement,
    shard: ShardId, before: Version, cell: rtdb_value::cell::Cell,
) -> Result<()> {
    let planned = expected.owner_at(cell, before.0)?;
    let durable = observed.owner_at(cell, before.0)?;
    if observed.version() >= expected.version() && durable.shard != shard {
        return Err(moved(Version(observed.version()), durable.shard));
    }
    if planned.shard != shard || durable.shard != shard {
        return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
            "The point's predecessor placement is incomplete on its planned owner"));
    }
    Ok(())
}

impl ShardWriter {
    /// Admission of `work` (§3 step 2): a write's by [`Self::admit_cross`], a router change's by the router port's own fences
    /// ([`Self::admit_router`]): the planned ledgers, the coordinator's authority over the place, and its quota.
    async fn admit_work(&mut self, work: CrossWork<'_, '_>, erase: Option<EraseWork<'_>>) -> Result<Admission> {
        match work {
            CrossWork::Write(ready) | CrossWork::Scoped { ready, .. } => self.admit_cross(&ready.transact).await,
            CrossWork::Router { kernel, planned, .. } if erase.is_some_and(|erase| erase.hold.is_some()) =>
                self.admit_router_under_masks(planned, kernel).await,
            CrossWork::Router { kernel, planned, .. } => self.admit_router(planned, kernel).await,
        }
    }

    pub(in crate) fn xact_parties(&self, holders: BTreeSet<ShardId>, guards: BTreeSet<ShardId>) -> XactParties {
        XactParties::new(self.shard, holders, guards)
    }

    pub(in super::super) async fn transact_erase_cross(
        &mut self, work: CrossWork<'_, '_>, parties: XactParties, erase: EraseWork<'_>, joined: &mut Joined<'_, '_>,
    ) -> Result<EraseCross> {
        // §2.10-H.2.3: a hold's instance is bound to its decision by the CAS at its grant, not by a check here.
        if erase.hold.is_some() {
            self.read_committed_masks().await?;
        } else {
            self.hold_family().await?;
        }
        if let Some(ready) = work.write() {
            self.hold_quota_for(joined.writes.iter().map(|ready| &*ready.transact).chain([&*ready.transact])).await?;
        }
        let mut deferred = None;
        match self.cross_attempt_for(work, &parties, joined, Some(erase), &mut deferred).await {
            Ok(Attempted::Committed(receipt)) => Ok(EraseCross::Done(receipt)),
            Ok(Attempted::Answered(reply)) => reply.map(EraseCross::Done),
            Ok(Attempted::Deferred) => Ok(EraseCross::Deferred(deferred.expect("the Home deferred grant has a disposition"))),
            Ok(Attempted::Missed(parties)) => Ok(EraseCross::Replan(parties)),
            Ok(Attempted::Withdrawn) => Ok(EraseCross::Replan(BTreeSet::new())),
            Err(error) => {
                self.pipeline.withdraw();
                self.uncertain |= !is_definite(&error)
                    && !crate::is_moved(&error)
                    && !crate::errors::is_take_deferred(&error)
                    && error.code != rtdb_fold_persisted::errors::UNIT_ERASING
                    && error.code != crate::errors::PLACE_DRAINING;
                Err(error)
            }
        }
    }

    pub(super) async fn cross_attempt(
        &mut self, work: CrossWork<'_, '_>, parties: &XactParties, joined: &mut Joined<'_, '_>,
    ) -> Result<Attempted> {
        self.cross_attempt_for(work, parties, joined, None, &mut None).await
    }

    async fn cross_attempt_for(
        &mut self, work: CrossWork<'_, '_>, parties: &XactParties, joined: &mut Joined<'_, '_>, erase: Option<EraseWork<'_>>,
        deferred: &mut Option<crate::EraseDeferred>,
    ) -> Result<Attempted> {
        self.settle().await?;
        let participants = &parties.participants().collect::<BTreeSet<_>>();
        // The family mask this attempt's decisions read: the fold set the append checks against (SHARD-v2 §5.1 K9).
        let decided_under = Arc::clone(&self.erasures);
        let mut admission = self.admit_work(work, erase).await?;
        // SHARD-v2 R45: a constraint domain the writer does not clear is refused before any participant is held (X1) and
        // before any owner's partial or claim is read.
        if let Some(ready) = work.write() {
            ready.transact.require_constraint_domains(&self.head().meta, ready.visibility)?;
        }
        let floor = (self.clock)();
        if let Some(ready) = work.write() {
            ready.kind.check_grant(floor)?;
        }
        let mut planned: Vec<Option<Planned>> = joined.writes.iter().map(|_| None).collect();
        let mut admitted = Vec::new();
        for (index, write) in joined.writes.iter().enumerate() {
            match self.admit_ready(write).await {
                Ok((admission, floor)) => admitted.push(Admitted { index, admission, floor }),
                Err(error) => planned[index] = Some(Planned::Reply(Err(error))),
            }
        }
        let claims: Vec<Claim> = work.claims().into_iter()
            .chain(admitted.iter().flat_map(|admitted| joined.writes[admitted.index].transact.claims().cloned())).collect();
        let opened = self.claims.open(claims).await;
        let transaction = work.transaction()?;
        let _requested = self.progress.request();
        let ask = work.ask(floor);
        let global = ask.global;
        let request = XactAsk {
            vector_seen: 0,
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, globals_through: self.globals_through,
            applied_through: self.stream_applied(), ask,
            joined: admitted.iter().map(|admitted| Ask::of(&joined.writes[admitted.index].transact, admitted.floor, false)).collect(),
            transaction, participants: participants.clone(), guards: parties.guards.clone(),
            scoped: work.scoped().cloned(),
            span: work.write().and_then(|ready| ready.transact.span_grant()),
        };
        let granted = if let Some(erase) = erase {
            match self.port.grant_erase_xact(crate::EraseXactAsk {
                xact: request, run: erase.run, turn: erase.turn, units: erase.units.to_vec(), frozen: erase.frozen,
                holds: erase.hold.is_some(),
            }).await? {
                crate::EraseGrant::Framed(granted) => granted,
                crate::EraseGrant::Deferred { disposition, joined: plain } => {
                    joined.replies = self.finish_plain_grant(joined.writes, admitted, plain, &*opened, planned, &decided_under).await?;
                    *deferred = Some(disposition);
                    return Ok(Attempted::Deferred);
                }
            }
        } else {
            self.port.grant_xact(request).await?
        };
        // R87 X.37.1: every share of the transaction's `Xact` carries its role, a holder's at the slots Home's take reserved for
        // it. A reply that misses a holder's slots leaves no `Xact` this coordinator can write, not even a `Refuse`: the
        // transaction ends at the coordinator's fence (X7).
        let roles = ShareRoles::new(self.shard, &granted.holders);
        roles.cover(participants)?;
        // Every exit from here appends a `Refuse` where it does not commit (X3): a participant stays held until its copy
        // lands.
        if let Err(error) = self.take_granted(&granted).await {
            return Err(self.refuse_granted(&granted, transaction, participants, error).await);
        }
        // The writes' grants come first, the transaction's framed one last.
        let grant = match granted.grants.last().copied() {
            Some(grant) => grant,
            // No grant names no transaction: home granted nothing to decide.
            None => return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A grant answers every ask")),
        };
        if let Err(error) = self.check_grant(&grant) {
            return Err(self.refuse_granted(&granted, transaction, participants, error).await);
        }
        // §2.10-H.2.3 (HC2): the run's hold instance is bound to `v` by one CAS of its own identity before any X2 read. A lost CAS,
        // the instance closed by Home's due or superseded, refuses `v` at once; the turn runs again under the E.13 budget.
        if let Some(fence) = erase.and_then(|erase| erase.hold)
            && let Err(error) = self.grant_hold(fence, grant.version).await
        {
            return Err(self.refuse_granted(&granted, transaction, participants, error).await);
        }
        debug_assert!(grant.time.map_or(true, |time| time >= grant.commit_ts && time >= grant.witnessed_lo));
        let v = grant.version;
        let Some(xact_at) = grant.terminal else {
            let error = Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A cross-shard grant is framed");
            return Err(self.refuse_granted(&granted, transaction, participants, error).await);
        };

        // The writes ahead of it decide first, at their own versions below `v`, on the head the transaction then decides at.
        let (frames, released) = if admitted.is_empty() { (Vec::new(), Vec::new()) } else {
            let ahead = Granted { grants: granted.grants[..granted.grants.len() - 1].to_vec(), globals: Vec::new(), stream: Vec::new(), erased_through: granted.erased_through, vector: None, holders: std::collections::BTreeMap::new() };
            match self.decide_granted(joined.writes, admitted, ahead, &*opened, &mut planned).await {
                Ok(decided) => decided,
                Err(error) => return Err(self.refuse_granted(&granted, transaction, participants, error).await),
            }
        };
        let ahead: Vec<Version> = frames.iter().map(|frame| frame.version).chain(released.iter().copied()).collect();
        // R55: the sequencer judged the granted instant against the submission's window. A plain write whose window ended
        // before the line's time has no instant possible: it is refused by kind without reading any peer, and its `Xact` is
        // a `Refuse`. A typed submission's refusal is a receipt its decision gives, so it is decided as any other.
        let binding = work.stage_bindings().is_some() || work.write().is_some_and(|ready| has_bindings(&ready.transact));
        let binding_until = tokio::time::Instant::now() + SLOT_WINDOW_MAX;
        let decide = async {
            if grant.fit == WindowFit::Late && work.late_by_kind() {
                Ok(Decided::Answered(Err(Anomaly::from_code(rtdb_tx::errors::WINDOW_EXPIRED, "The transaction window has expired"))))
            } else {
                match work {
                    CrossWork::Write(ready) | CrossWork::Scoped { ready, .. } => self.decide_cross(ready, grant, &mut admission, floor, &*opened, participants, &parties.guards, work.scoped_attempt(), work.hold_capture(), &roles).await,
                    CrossWork::Router { kernel, .. } => self.decide_router_cross(kernel, grant, &mut admission, participants, work.scoped_attempt(), &roles).await
                        .map_err(|error| if work.stage_bindings().is_some() { binding_error(error) } else { error }),
                }
            }
        };
        let decided = if binding {
            tokio::time::timeout_at(binding_until, decide).await.unwrap_or_else(|_| Err(binding_incomplete()))
        } else {
            decide.await
        };
        // SHARD-v2 §5.1 K6: a scoped erase closes its units at every participant, in each one's share, at `v`.
        let decided = match (decided, work.scoped()) {
            // A recorded refusal closes nothing: its share is the receipt alone (R65).
            (Ok(Decided::Writes { shares, receipt }), Some(scoped)) if !rtdb_tx::transact::recorded_total_bound_refusal(&receipt) => {
                self.close_shares(shares, participants, &scoped.scope.digests().collect::<Vec<_>>(), &roles).map(|shares| Decided::Writes { shares, receipt })
            }
            (decided, _) => decided,
        };
        // Home's Mark uses the placed table OIDs of this decision, at its logical version.
        let placed_tables = if global && matches!(&decided, Ok(Decided::Writes { .. })) {
            let ready = work.write().expect("only a write can take a mixed-global grant");
            match self.pipeline.read_head(&ready.transact) {
                Ok(head) => Some(head.snapshot().table_catalog().placements_by_oid().into_iter().map(|(oid, _)| oid).collect()),
                Err(error) => return Err(self.refuse_granted(&granted, transaction, participants, error).await),
            }
        } else {
            None
        };
        // The decision staged nothing this shard keeps: its own share comes back from its `Xact`. The writes below `v` stay.
        self.pipeline.withdraw_from(v.0);
        // X1, X2, X8: the `Xact` waits for every participant's answer; one that never answers makes it a `Refuse`.
        let answered = if binding {
            tokio::time::timeout_at(binding_until, self.port.xact_ready(v)).await
                .map_err(|_| binding_incomplete()).and_then(|answer| answer.map_err(|_| binding_incomplete()))
        } else {
            match tokio::time::timeout(SLOT_WINDOW_MAX, self.port.xact_ready(v)).await {
                Ok(answered) => answered,
                Err(_) => Err(stale("A participant did not answer the hold within slot_window_max")),
            }
        };

        // A stage install uses the same grant verdict and reports its own typed lease refusal.
        let timed = if work.stage_install().is_some() && grant.fit != WindowFit::Inside {
            Err(Anomaly::from_code(rtdb_writer::errors::STAGE_LEASE_LAPSED, "The stage owner's append no longer admits the lease"))
        } else {
            Ok(())
        };
        // SHARD-v2 §5.1 K9, K10: the fold set at the append, read once the participants answered, right before the `Xact`. A write
        // ahead of the transaction that lands a unit closed since its decision is refused, the writes above it are withdrawn,
        // and the transaction, decided over them, refuses and runs again; a transaction that itself lands such a unit refuses
        // it. A fold set that cannot be read appends none of the writes and refuses the transaction, retryably.
        let (frames, released, decided) = match self.folds_at_append(&decided_under, granted.erased_through).await {
            Ok(None) => (frames, released, decided),
            Ok(Some(folds)) => {
                let (frames, released, withdrawn) = match self.cascade(&folds, frames, released, &mut planned) {
                    Ok(cascaded) => cascaded,
                    Err(error) => return Err(self.refuse_granted(&granted, transaction, participants, error).await),
                };
                let decided = match decided {
                    _ if withdrawn => Ok(Decided::Withdrawn),
                    Ok(Decided::Writes { .. }) if work.stage_bindings()
                        .is_some_and(|bindings| bindings.keys().any(|unit| folds.closes(&unit.digest().0))) =>
                    {
                        Ok(Decided::Answered(Err(rtdb_tx::errors::binding_replan())))
                    }
                    Ok(Decided::Writes { shares, receipt }) => {
                        let request = work.write().map(|ready| &*ready.transact);
                        match folds.closed_in_xact(&shares, request) {
                            Ok(Some(unit)) => {
                                let error = if request.is_some_and(|request| crate::owner::writer::fold_set::is_binding_proposal(request, &receipt, &unit)) {
                                    rtdb_tx::errors::binding_closure(&unit)
                                } else {
                                    crate::owner::writer::fold_set::erased_since_decision(&unit)
                                };
                                Ok(Decided::Answered(Err(error)))
                            }
                            Ok(None) => Ok(Decided::Writes { shares, receipt }),
                            Err(error) => Err(error),
                        }
                    }
                    decided => decided,
                };
                (frames, released, decided)
            }
            Err(error) => {
                let first = frames.first().map(|frame| frame.version);
                if let Some(first) = first {
                    self.pipeline.withdraw_from(first.0);
                }
                let mut released = released;
                released.extend(frames.iter().map(|frame| frame.version));
                for slot in planned.iter_mut() {
                    if matches!(slot, Some(Planned::Frame { .. })) {
                        *slot = Some(Planned::Reply(Err(stale("The fold set at the append could not be read"))));
                    }
                }
                (Vec::new(), released, Err(stale(&format!("The fold set at the append could not be read: {}", error.message.as_deref().unwrap_or_default()))))
            }
        };
        // SHARD-v2 R73: the guard of each cursor advance lies with the one custody slot that holds its pending firing, read
        // once every participant answered its hold, so no participant's slot changes before its copy lands. A firing a
        // participant holds is consumed by its copy, and this coordinator's own append covers its own slot.
        let (decided, guarded) = match decided {
            Ok(Decided::Writes { shares, receipt }) if answered.is_ok() => match self.guarded_elsewhere(work, participants).await {
                Ok(guarded) => (Ok(Decided::Writes { shares, receipt }), guarded),
                Err(error) => (Ok(Decided::Answered(Err(error))), GuardedElsewhere::default()),
            },
            decided => (decided, GuardedElsewhere::default()),
        };
        let decided = if binding && answered.is_err() { Ok(Decided::Answered(Err(binding_incomplete()))) } else { decided };
        let (outcome, shares, attempted) = match decided {
            Ok(Decided::Withdrawn) => (XactOutcome::Refuse, Vec::new(), Ok(Attempted::Withdrawn)),
            Ok(Decided::Writes { shares, receipt }) => match (answered, timed) {
                (Ok(()), Ok(())) => (XactOutcome::Commit, shares, Ok(Attempted::Committed(receipt))),
                (Err(error), _) => (XactOutcome::Refuse, Vec::new(), Err(error)),
                (Ok(()), Err(error)) => (XactOutcome::Refuse, Vec::new(), Ok(Attempted::Answered(Err(error)))),
            },
            Ok(Decided::Answered(reply)) => (XactOutcome::Refuse, Vec::new(), Ok(Attempted::Answered(reply))),
            Ok(Decided::Missed(wrote)) => (XactOutcome::Refuse, Vec::new(), Ok(Attempted::Missed(wrote))),
            Err(error) => (XactOutcome::Refuse, Vec::new(), Err(error)),
        };
        let committing = outcome == XactOutcome::Commit;
        let record = xact_record(v, transaction, outcome, &shares, participants, &roles, work.scoped().filter(|_| committing))?;
        let landed = record.clone();
        let before = self.stream_applied();
        // The upper bound is enforced again on the keeper witness of the append (SHARD-v2 §6): a late `Xact` lands
        // nothing, and the `Refuse` that follows is not bound.
        let terms = AppendTerms { admit_before: if committing { work.before() } else { None } };
        // The earliest automatic expiry the writes below `v` arm (SHARD-v2 R69); the `Xact`'s own share publishes its own as it folds.
        let armed = frames.iter().filter_map(|frame| frame.expiries.earliest_armed()).map(Timestamp).min();
        // The writes below `v` and the `Xact` are one append: nothing of this stream lies above `v` before the `Xact` (X4).
        let mut frames = frames;
        frames.push(ShardFrame::record(xact_at, record).with_guarded(if committing { guarded } else { GuardedElsewhere::default() }));
        if committing && let Some(tables) = placed_tables {
            frames.last_mut().expect("the batch ends with its Xact").placed_tables = Some(tables);
        }
        if self.port.hold_gate().is_some() {
            let mark = decided_under.applied_ledger_mark(self.head().cut().basis.database_id());
            for frame in &mut frames { frame.hold_mask = Some(mark.clone()); }
            // §2.10-H.19 U12: a committing `Xact`'s read is the per-ancestor minimum over the coordinator's decision read
            // and every share's prepare read. The empty mark lies at or below each of them, so every ancestor mark that
            // moved since any of those reads is checked.
            if committing && let Some(xact) = frames.last_mut() {
                xact.hold_mask = Some(rtdb_fold_core::erasure::LedgerMark::empty());
            }
        }
        let batch = FrameBatch { terms, shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, frames, released };
        let mut receipts = Vec::new();
        let mut terminal_error = None;
        match self.port.submit(batch).await {
            // The writes landed with the `Xact`: acknowledged first, below the `Xact`'s own share folded next.
            Ok(Some(bound)) => {
                if !joined.writes.is_empty() {
                    match self.pipeline.acknowledge(bound.through.0) {
                        Ok(acknowledged) => receipts = acknowledged,
                        Err(error) => {
                            tracing::warn!(code = %error.code, shard = self.shard.0, "A coordinator did not acknowledge the writes sharing its Xact");
                            self.uncertain = true;
                            terminal_error = Some(error);
                        }
                    }
                }
                if committing {
                    self.fold_own_xact(bound.through, bound.lsn, &landed).await;
                } else {
                    self.note_frame(bound.through, bound.lsn);
                    if !joined.writes.is_empty() {
                        self.settle_live();
                    }
                }
                self.arm_appended(armed);
            }
            Ok(None) => return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home appended no Xact")),
            Err(error) if is_definite(&error) => {
                // Refused: nothing of it landed. A committed one refused is appended as a `Refuse`, so the transaction
                // ends now rather than at the coordinator's fence; a fenced coordinator's transaction its fence voided
                // already.
                if committing {
                    let refuse = xact_record(v, transaction, XactOutcome::Refuse, &[], participants, &roles, None)?;
                    let batch = FrameBatch { terms: Default::default(), shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
                        frames: vec![ShardFrame::record(xact_at, refuse)], released: ahead,
                    };
                    drop(self.port.submit(batch).await);
                } else if !ahead.is_empty() {
                    // The writes' versions are released, so home's completeness does not wait on them; they run again.
                    let batch = FrameBatch { terms: Default::default(), shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
                        frames: Vec::new(), released: ahead,
                    };
                    drop(self.port.submit(batch).await);
                }
                return Err(if work.stage_install().is_some() && error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::ShardLate)) {
                    Anomaly::from_code(rtdb_writer::errors::STAGE_LEASE_LAPSED, "The stage owner's append no longer admits the lease")
                } else {
                    error
                });
            }
            Err(error) => {
                // The outcome is unknown: home fences this writer's epoch, the coordinator's installed end, and reads
                // its stream back, so the transaction's end is definite (X7).
                let Ok(landed) = self.reopen_lost(before).await else { return Err(error) };
                let end = self.port.xact_end(v).await?;
                // What landed of the writes sharing the append is what the reopen recovered.
                joined.replies = replies_of(planned, joined.writes, landed, Some(error.clone()))
                    .unwrap_or_else(|error| joined.writes.iter().map(|_| Err(error.clone())).collect());
                return match (end, attempted) {
                    (XactEnd::Commit, Ok(Attempted::Committed(receipt))) => {
                        self.fold_own_share().await;
                        Ok(Attempted::Committed(receipt))
                    }
                    (XactEnd::Commit, _) => Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A transaction this coordinator refused committed")),
                    (XactEnd::Refuse | XactEnd::Void, Ok(Attempted::Committed(_))) => {
                        Err(stale("The cross-shard transaction's Xact did not land before its coordinator's fence"))
                    }
                    (XactEnd::Refuse | XactEnd::Void, attempted) => attempted,
                };
            }
        }
        if committing {
            self.fold_own_share().await;
        }
        joined.replies = replies_of(planned, joined.writes, receipts, terminal_error)
            .unwrap_or_else(|error| joined.writes.iter().map(|_| Err(error.clone())).collect());
        attempted
    }

    /// Appends a `Refuse` `Xact` for the transaction of `granted` before an exit that decided nothing returns `cause`
    /// (SHARD-v2 §4 X3: every exit after the grant ends it), so no participant stays held until a fence or a reseat. A
    /// transaction ends once: this runs only on those exits, before any decision, and the success path appends through
    /// `cross_attempt`'s own `Xact`. An `Xact` that does not land is reported and leaves the writer uncertain, so its
    /// next request catches up; home's installed end (X7) stays the backstop. The frame is not noted: a failed fold must
    /// not be skipped.
    async fn refuse_granted(&mut self, granted: &Granted, transaction: [u8; 32], participants: &BTreeSet<ShardId>, cause: Anomaly) -> Anomaly {
        let Some(grant) = granted.grants.last().copied() else { return cause };
        let v = grant.version;
        // A framed grant is `(v, v + 1)`: its terminal is the transaction's `Xact`'s. The grants before it are the writes
        // that were to share its append: they are released.
        let xact_at = grant.terminal.unwrap_or(Version(v.0 + 1));
        let released = granted.grants[..granted.grants.len() - 1].iter()
            .flat_map(|ahead| std::iter::once(ahead.version).chain(ahead.terminal)).collect();
        let roles = ShareRoles::new(self.shard, &granted.holders);
        let refuse = match xact_record(v, transaction, XactOutcome::Refuse, &[], participants, &roles, None) {
            Ok(refuse) => refuse,
            Err(error) => {
                // R87 X.37.1: no share of it has a role, so no `Refuse` can be written: its coordinator's fence ends it (X7).
                tracing::warn!(code = %error.code, shard = self.shard.0, v = v.0, "A refusing Xact of an abandoned transaction has no roles");
                self.uncertain = true;
                return cause;
            }
        };
        let batch = FrameBatch { terms: Default::default(), shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
            frames: vec![ShardFrame::record(xact_at, refuse)], released,
        };
        match self.port.submit(batch).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                tracing::warn!(shard = self.shard.0, v = v.0, "Home appended no refusing Xact of an abandoned transaction");
                self.uncertain = true;
            }
            Err(error) => {
                tracing::warn!(code = %error.code, shard = self.shard.0, v = v.0, "A refusing Xact of an abandoned transaction did not land");
                self.uncertain |= !is_definite(&error);
            }
        }
        cause
    }

}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn r87_guard_point_rejects_a_move_only_when_it_is_inside_its_predecessor() -> Result<()> {
        use crate::shard_placement::ShardPlacement;
        use rtdb_format::log_record::shard::PlaceRange;
        use rtdb_value::cell::Cell;

        let old_owner = ShardId(1);
        let new_owner = ShardId(2);
        let old_db = uuid::Uuid::from_u128(1);
        let new_db = uuid::Uuid::from_u128(2);
        let places = || vec![PlaceRange::Prefixes { start: 5u32.to_be_bytes(), end: Some(6u32.to_be_bytes()) }];
        let old = ShardPlacement::default()
            .fold_record(&ShardRecord::Prepare { shard: old_owner, database: old_db, capacity: 16 }, 1)?
            .fold_record(&ShardRecord::Place { places: places(), shard: old_owner, epoch: 1, seat: None }, 2)?;
        let new = old.fold_record(&ShardRecord::Prepare { shard: new_owner, database: new_db, capacity: 16 }, 3)?
            .fold_record(&ShardRecord::Place { places: places(), shard: new_owner, epoch: 1, seat: None }, 4)?;
        let key = Cell::At(5u64 << 32);
        require_point_owner(&old, &new, old_owner, Version(3), key)?;
        let moved = require_point_owner(&old, &new, old_owner, Version(4), key).unwrap_err();
        assert_eq!(moved.code, crate::errors::SHARD_MOVED);
        assert_eq!(moved.context.get("shard"), Some(&new_owner.0.into()));
        assert_eq!(require_point_owner(&new, &old, new_owner, Version(4), key).unwrap_err().code,
            rtdb_writer::errors::INCOMPLETE);
        require_point_owner(&new, &new, new_owner, Version(4), key)?;
        Ok(())
    }

    #[test]
    fn r87_guard_only_owners_exclude_the_coordinator_and_every_possible_writer() {
        let [coordinator, shared, guard, writer] = [1, 2, 3, 4].map(ShardId);
        let plan = XactParties::new(coordinator,
            BTreeSet::from([coordinator, shared, writer]), BTreeSet::from([coordinator, shared, guard]));
        assert_eq!(plan.coordinator, coordinator);
        assert_eq!(plan.holders, BTreeSet::from([shared, writer]));
        assert_eq!(plan.guards, BTreeSet::from([guard]));
        assert_eq!(plan.named(), BTreeSet::from([coordinator, shared, guard, writer]));
    }
}
