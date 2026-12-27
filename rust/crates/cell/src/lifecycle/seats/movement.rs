//! Fences and hands off a writer during a pool move.

#[allow(clippy::indexing_slicing, reason = "The byte comparison checks the fixed array bounds.")]
#[path = "movement_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod movement_step;
#[path = "movement_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod movement_w29_step;
#[path = "movement_w41_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod movement_w41_step;

use std::convert::Infallible;

use super::adopt_run::{self, Act, Told, Unfinished};
use super::leave_run::{self, Place, Stance, Why};
use super::retire_run;
use super::*;
use crate::lifecycle::OwnWrite;
use rtdb_effects::plan::drive;
use rtdb_cell_due::due_runner::row_deadlines::OwedAtMove;
use rtdb_cell_due::selected_move::{AdoptedHead, SelectedMove};
use rtdb_value::{counter::next_u64, error::behind_what_stands};

/// The Move that the destination adopts: its two logs, the source head as it was checked and the fence that the head selects.
struct MoveAdoption<'a> {
    from_log: &'a DatabaseLog,
    log: &'a DatabaseLog,
    old: &'a HeadObservation,
    fence: &'a MoveFence,
    guard: &'a MoveGuard<'a>,
}

/// The adopted head that selects a Move, and what the Move fenced.
struct SelectingHead {
    adopted: HeadObservation,
    fence: MoveFence,
}

/// An adopted head whose source is cleared, and the standing that takes the Move `id` off it.
struct ReleasedHead {
    adopted: HeadObservation,
    id: uuid::Uuid,
    standing: Bytes,
}

/// The head of a database that leaves this pool, and the standing that it carries.
struct LeavingHead {
    observed: HeadObservation,
    standing: Standing,
}

/// What came of one act of the source's half.
type LeaveTold = leave_run::Told<HeadObservation, LeavingHead, SealOutcome, Anomaly>;

/// The fenced `head` as the outcome of the source's half. The writer epoch is the one that the fence found.
fn cut_of(head: &Versioned<Head>, writer_epoch: u64) -> SealOutcome {
    let (version, lsn, writer_epoch) = movement_step::sealed_cut(head.version.0, head.value.recorded().0, writer_epoch);
    SealOutcome::Sealed { version, lsn, writer_epoch }
}

fn settlement_read(settlement: SealSettlement) -> movement_step::Settlement {
    use movement_step::Settlement;
    match settlement {
        SealSettlement::Landed => Settlement::Landed,
        SealSettlement::Moved => Settlement::Moved,
        SealSettlement::Reprepare => Settlement::Reprepare,
        SealSettlement::Resend => Settlement::Resend,
        SealSettlement::Stale => Settlement::Stale,
        SealSettlement::Superseded => Settlement::Superseded,
    }
}

/// Where the head that the source read stands for its pool.
fn place_of(log: &DatabaseLog, observed: &HeadObservation) -> Place {
    use movement_w41_step::{Stay, found_at};
    let head = &observed.head;
    match found_at(matches!(head.value, Head::Ended { .. }), log.holds_pool(head), matches!(head.value, Head::Open { .. })) {
        Stay::Ended => Place::Ended,
        Stay::Elsewhere => Place::Elsewhere,
        Stay::Hot => Place::Hot,
        Stay::Parked => Place::Parked,
    }
}

fn is_resuming(standing: &Standing) -> bool { matches!(standing, Standing::Live { service: Service::Resuming { .. }, .. }) }

async fn selected_control(
    log: &DatabaseLog, old: &HeadObservation, fence: &MoveFence, adopted: &HeadObservation,
) -> Result<Option<bool>> {
    let opened = MoveFence::open(log, adopted).await?.map(|(control, step)| (control, matches!(step, MoveStep::Adopted)));
    let Some(candidate) = movement_step::candidate(opened) else { return Ok(None) };
    let same = candidate.same_selection(fence);
    let Some(control) = movement_step::matching_control(candidate, same) else { return Ok(None) };
    Ok(Some(movement_step::same_digest(&control.selected_digest(&adopted.head)?, &fence.selected_digest(&old.head)?)))
}

/// What an ended adoption tells the caller of the destination.
fn adoption_answer(db: Db, end: std::result::Result<Arc<HeadObservation>, Unfinished<Anomaly>>) -> Result<SealOutcome> {
    match end {
        Ok(adopted) => Ok(SealOutcome::Sealed {
            version: adopted.head.version.0, lsn: adopted.head.value.recorded().0, writer_epoch: adopted.writer_epoch.0,
        }),
        Err(Unfinished::Lost) => Err(head_moved(db, "this move's destination seal did not land")),
        Err(Unfinished::Unsettled) => Err(crate::lifecycle::pool_heads::seal_unsettled(db)),
        Err(Unfinished::Failed(error)) => Err(error),
    }
}

/// Why the source of a move fenced nothing, or could not say.
fn leave_refusal(db: Db, unfinished: leave_run::Unfinished<Anomaly>) -> Anomaly {
    match unfinished {
        leave_run::Unfinished::Failed(error) => error,
        leave_run::Unfinished::Odd => log_error(Refusal::Busy),
        leave_run::Unfinished::Refused(why) => match why {
            Why::Ended => Anomaly::ended(),
            Why::Elsewhere => head_moved(db, "the source does not own the keeper head"),
            Why::Quarantined => rtdb_cell_registers::standing::quarantined(db),
            Why::Retired => Anomaly::from_code(
                rtdb_cell_registers::errors::MOVE_CONFLICT, format!("The move of {db} was refused before it fenced its source"),
            ),
            Why::Resuming => log_error(Refusal::Busy),
            Why::NoRoom => log_error(Refusal::Exhausted),
        },
    }
}

impl Seats {
    /// Fences the held writer and returns its checked predecessor only after the fence confirms. This node stops serving
    /// and releases the seat when the segment is closed or may be, and a failure says so. One before any fence was sent leaves both.
    /// When `target` names a tenure, verifies under the database turn that
    /// both the held seat and observed head still match `(writer_epoch, segment)` before stopping
    /// or fencing, refusing `HEAD_MOVED` if the writer rolled, moved away, or returned on a newer epoch.
    pub async fn fence_for_move(
        &self,
        db: Db,
        target: crate::lifecycle::acts::MoveFenceTarget,
    ) -> Result<Option<Handed>> {
        let serving = match target.expected() {
            None => {
                let Some(serving) = self.held(db) else { return Ok(None) };
                serving
            }
            Some((writer_epoch, segment)) => self.serving_tenure(db, writer_epoch, segment).await?,
        };
        let fenced = match serving.fence_for_move(target.basis()).await {
            Ok(rtdb_writer::FencedForMove::NotFenced(error)) => return Err(error),
            fenced => fenced,
        };
        self.release(db).await;
        // No answer but a refused fence says that the segment is open.
        let cut = behind_what_stands(true, fenced.and_then(rtdb_writer::FencedForMove::confirmed))?;
        Ok(Some(Handed { version: cut.version().0, last_writer: cut.writer() }))
    }

    /// The held seat, if it and the head read now are still of the tenure `writer_epoch` over `segment` that a move names.
    async fn serving_tenure(&self, db: Db, writer_epoch: u64, segment: logkeeper_contract::SegmentId) -> Result<Arc<Seat>> {
        let Some(seated) = self.residency.get(db).and_then(|tenancy| tenancy.held()) else {
            return Err(head_moved(db, "the writer this move is for is no longer held"));
        };
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        let decided = Decision { epoch: writer_epoch, basis: Basis::Segment(segment.0) };
        let authorized = observed.head.value.segment()
            .map(|current| Decision { epoch: observed.writer_epoch.0, basis: Basis::Segment(current.id.0) })
            .map(|current| tenure::authorizes(decided, current));
        let named = self.names_tenure(&observed, &seated.seat, writer_epoch).is_some();
        if !movement_w29_step::tenure_stands(seated.writer_epoch() == writer_epoch, authorized, named) {
            return Err(head_moved(db, "the head moved before this move's cutover"));
        }
        Ok(seated.seat)
    }

    /// Pulls a parked source head, and then arms in this pool what the head owes. A retry arms the rest.
    pub async fn adopt(
        &self, db: Db, expected_version: u64, from: &Pool, authority: &MoveAuthority, pools: Arc<dyn crate::PoolLogs>,
    ) -> Result<SealOutcome> {
        let from_log = pools.of(from).await?.database(db.0);
        let log = self.log(db);
        if !movement_w29_step::moves_between(from_log.db.same_database(&log.db), from_log.db.pool == log.db.pool) {
            return Err(log_error(Refusal::InvalidBasis));
        }
        let old = from_log.observe_head().await.map_err(log_error)?;
        rtdb_log::checked_head(&from_log, &old.head.value)?;
        let records = self.registers.control_records();
        let guard = MoveGuard::new(
            &records, &self.cell, db, from, &self.pool, authority, MovePhase::Adopt,
        );
        guard.check().await?;
        let (fence, step) = MoveFence::open(&from_log, &old).await?
            .ok_or_else(|| head_moved(db, "the prepared Move is unavailable"))?;
        fence.require_order(from, &self.pool, authority)?;
        if fence.cut.head_version != expected_version {
            return Err(head_moved(db, "the move's source head changed"));
        }
        next_u64(expected_version, || log_error(Refusal::Exhausted))?;
        let old = Arc::new(old);
        let adoption = &MoveAdoption { from_log: &from_log, log: &log, old: &old, fence: &fence, guard: &guard };
        let port = |act| async move { Ok::<_, Infallible>(self.adopt_act(adoption, act).await.unwrap_or_else(Told::Failed)) };
        let Ok(end) = drive(adopt_run::begin(expected_version, step, Arc::clone(&old)), port).await;
        adoption_answer(db, end)
    }

    /// Carries out one act of an adoption. An error of the seal is a definite refusal that took no effect.
    async fn adopt_act(
        &self, adoption: &MoveAdoption<'_>, act: Act<Arc<HeadObservation>>,
    ) -> Result<Told<Arc<HeadObservation>, Anomaly>> {
        let MoveAdoption { log, old, fence, guard, .. } = *adoption;
        match act {
            Act::Prove { .. } => {
                self.prove_adoption(adoption).await?;
                guard.check().await?;
                Ok(Told::Proved)
            }
            // `HeadMoved` is read for: an earlier adoption of this Move (a retried request) sends an interchangeable
            // envelope, the same predecessor and selected control.
            Act::Adopt { .. } => match log.adopt_move_at(old, fence.id()?).ours().await {
                Ok(_) => Ok(Told::Sent { committed: true }),
                Err(WriteError::Unknown(_) | WriteError::Definite(Refusal::HeadMoved { .. })) => {
                    crate::lifecycle::may_stand();
                    Ok(Told::Sent { committed: false })
                }
                Err(error) => Err(write_error(error)),
            },
            Act::Look { cut, .. } => {
                let head = log.observe_head().await.map_err(|_| crate::lifecycle::pool_heads::seal_unsettled(fence.database))?;
                guard.check().await?;
                let landing = self.landing(adoption, cut, &head).await?;
                Ok(Told::Seen { landing, head: Arc::new(head) })
            }
            Act::Arm(head) => {
                self.stage_moved_dues(guard, fence.id()?, log, &head.head).await?;
                Ok(Told::Armed(head))
            }
        }
    }

    /// Checks that the parked source head has open deadline roots, and that its cut stands on the inherited birth and floor.
    async fn prove_adoption(&self, adoption: &MoveAdoption<'_>) -> Result<()> {
        let MoveAdoption { from_log, log, old, fence, .. } = *adoption;
        if !matches!(
            rtdb_log::deadline::RowDeadlineHead::from_head(&old.head).map_err(log_error)?,
            rtdb_log::deadline::RowDeadlineHead::Open(_)
        ) {
            return Err(log_error(Refusal::InvalidBasis));
        }
        let MoveMembership { inherited_version, read } = self.move_membership(from_log, &old.head).await?;
        if log.scoped_heads().is_some() {
            let floor = rtdb_log::restorable_floor::RestorableFloor::from_head(&old.head).map_err(log_error)?;
            let floor_frame = if floor.position > 0 {
                let storage = self.databases.opener();
                let history = crate::seal_history::StoredSealHistory::new(
                    Arc::clone(storage.buffers().object_store()), storage.domain_name().to_owned(),
                );
                Some(crate::floor_evidence::exact_floor_frame(
                    read.as_ref(), from_log, old, Some(&history), Version(floor.position),
                ).await?)
            } else {
                None
            };
            old.verify_move_evidence(&from_log.db, inherited_version, self.birth_origin(fence.database).await?, floor_frame.as_ref())?;
        }
        Ok(())
    }

    /// What `adopted`, a head read after the seal, says of the version right after `cut`.
    ///
    /// Whether it answered or not, the seal is settled by Logkeeper's one judgment (`Next::settle_unknown`, SPEC §9.4): the
    /// Move landed only as the seal at exactly `cut + 1`, into this pool, and only with this Move's control selected, RTDB's
    /// meaning of the selection. Only an exact successor that is another seal (`Moved`, `Reprepare`, or another control
    /// selected at `cut + 1` itself) proves this Move did not land. A read below the predecessor (`Stale`), a later seal over
    /// `cut + 1` (`Superseded`, which a landed Move may precede) and a head still at the predecessor leave the outcome
    /// unknown, as a committed send does that the read does not show.
    async fn landing(&self, adoption: &MoveAdoption<'_>, cut: u64, adopted: &HeadObservation) -> Result<Landing> {
        let MoveAdoption { log, old, fence, .. } = *adoption;
        let settlement = Next::Move { to: log_address::group_id(&log.db.pool) }.settle_unknown(HeadVersion(cut), &adopted.head, adopted.last_seal);
        use movement_step::Review;
        match movement_step::settlement(settlement_read(settlement)) {
            Review::Control => {
                let digest = selected_control(log, old, fence, adopted).await?;
                // Later annex writes can replace the selected control without changing the last seal.
                let (selected, exact) = movement_step::seal_evidence(cut, adopted.head.version.0, digest);
                Ok(Landing::Seal { selected, exact })
            }
            Review::Another => Ok(Landing::Another),
            Review::Unclear => Ok(Landing::Unclear),
        }
    }

    /// Arms in the destination what the `adopted` head owes. The route is published, and the move taken off the head, only
    /// after this answered, so the head's dues and reads wait for it.
    async fn stage_moved_dues(
        &self, guard: &MoveGuard<'_>, id: uuid::Uuid, destination: &DatabaseLog, adopted: &Versioned<Head>,
    ) -> Result<()> {
        let open = match rtdb_log::deadline::RowDeadlineHead::from_head(adopted).map_err(log_error)? {
            rtdb_log::deadline::RowDeadlineHead::Open(roots) => Some(roots),
            rtdb_log::deadline::RowDeadlineHead::Frozen { .. } | rtdb_log::deadline::RowDeadlineHead::Gone => None,
        };
        let roots = movement_step::deadline_roots(open).map_err(|()| log_error(Refusal::InvalidBasis))?;
        let head = AdoptedHead::new(destination, id);
        // The move froze the head and parked it at a complete checkpoint, so its newest root holds all that it owes.
        let reader = self.databases.reader_database(DatabaseId::from(guard.database().0)).await?;
        reader.load_newest_root().await?;
        let opener = self.databases.opener();
        let owed = OwedAtMove {
            roots,
            set: reader.due_report(Disposition::Parked).await?.1,
            index_stages: reader.applied_index_stages(&opener.buffers(), &opener.settings().memory).await?,
        };
        rtdb_cell_due::due_runner::row_deadlines::stage_move(
            &self.registers, &SelectedMove::new(guard, &head), destination, &owed, self.node.as_str(), &self.databases.opener().settings().memory,
        ).await
    }

    /// Opens the verified source checkpoint and its inherited version for adoption.
    async fn move_membership(&self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<MoveMembership> {
        let opener = self.databases.opener();
        let reader = match &head.value {
            Head::Ended { .. } => opener.sealed_reader_at_head(log.clone(), head.clone()).await?,
            Head::Sealed { .. } | Head::Open { .. } => opener.recorded_reader_at_head(log.clone(), head.clone()).await?,
        };
        let read = opener.runtime(Arc::new(reader)).await?.read;
        let folded = read.applied_frontier().await?;
        // A regional replacement's history begins at its certified cut, which its imported birth root names.
        let inherited_version = match folded.inherited_birth_version {
            Some(inherited) => Some(inherited),
            None => self.imported_birth(log.database()).await?.map(|imported| imported.birth_version()),
        };
        Ok(MoveMembership { read, inherited_version })
    }

    /// §2.10-H.19 U7 (HC7): no fence instance outlives its issuer's disposal. An End of `db` is refused, retryable `hold-draining`, while
    /// its family's slot holds an instance `db` issued, as the first split is (H.15.8); its own `HoldFenceClose` due removes it.
    /// A database with no birth record has no family, so no slot. The Drop of a quarantined database
    /// skips this check, and its disposal settles the instances before it destroys anything. No instance is ever adopted.
    pub(in crate::lifecycle) async fn require_hold_drained(&self, db: Db) -> Result<()> {
        use rtdb_lineage::{lineage::fork_fence, birth_records};

        let store = self.databases.opener().store();
        let family = match birth_records::lineage_of(store.as_ref(), db.0).await {
            Ok(family) => family,
            Err(error) if error.code == rtdb_lineage::errors::LINEAGE_UNRESOLVED => return Ok(()),
            Err(error) => return Err(error),
        };
        let slot = fork_fence::SlotRecord::current(store.as_ref(), family).await?;
        if slot.instances.iter().any(|instance| instance.identity.issuer == db.0) {
            return Err(fork_fence::fence_draining());
        }
        Ok(())
    }

    /// Selects the source cut in the keeper register before the destination can adopt it.
    pub(in crate::lifecycle) async fn prepare_pool_move(
        &self, db: Db, to: &Pool, authority: MoveAuthority, pools: Arc<dyn crate::PoolLogs>,
    ) -> Result<SealOutcome> {
        pools.of(to).await?;
        let id = crate::lifecycle::move_fence::move_id(db, &authority)?;
        let guard = MoveGuard::new(
            &self.records, &self.cell, db, &self.pool, to, &authority, MovePhase::Adopt,
        );
        let log = self.log(db);
        let (guard, log) = (&guard, &log);
        let port = |act| async move {
            Ok::<_, Infallible>(self.leave_act(guard, log, id, act).await.unwrap_or_else(leave_run::Told::Failed))
        };
        let Ok(end) = drive(leave_run::begin(), port).await;
        end.map_err(|unfinished| leave_refusal(db, unfinished))
    }

    /// Carries out one act by which the database leaves this pool for the move `id`.
    async fn leave_act(
        &self, guard: &MoveGuard<'_>, log: &DatabaseLog, id: uuid::Uuid, act: leave_run::Act<HeadObservation, LeavingHead>,
    ) -> Result<LeaveTold> {
        use leave_run::{Act, Told};

        let db = guard.database();
        Ok(match act {
            Act::Read => {
                guard.check().await?;
                let observed = self.observe(db).await?.ok_or_else(no_head)?;
                self.read_leaving(guard, log, observed).await?
            }
            Act::Weigh(observed) => {
                self.require_hold_drained(db).await?;
                let standing = Standing::read_live(log, &observed.head).await?;
                let stance = Stance {
                    quarantined: standing.is_quarantined(),
                    // The route can be released already.
                    retired: standing.retired_move(id),
                    resuming: is_resuming(&standing),
                    room: rtdb_log::DatabaseLog::require_move_room(&observed.head).is_ok(),
                };
                Told::Weighed { stance, head: LeavingHead { observed, standing } }
            }
            // The segments written here stay on this pool's keepers, which only this pool's nodes may ask to drop them. The
            // route still names this pool, so it cannot have retired, and it cannot retire later while the hold stands.
            Act::Hold(leaving) => {
                self.records.hold_pool_segments(&self.pool, db).await?;
                Told::Held(leaving)
            }
            Act::Park(LeavingHead { observed, standing }) => {
                let writer_epoch = observed.writer_epoch.0;
                let purpose = ParkPurpose::Move {
                    destination: guard.destination().clone(), authority: guard.authority().clone(), writer_epoch, standing,
                };
                Told::Fenced(cut_of(&self.park_for(db, purpose).await?.head, writer_epoch))
            }
            Act::Settle(leaving) => { self.settle_leaving(db, log, leaving).await? }
            Act::Fence(LeavingHead { observed, standing }) => {
                guard.check().await?;
                let version = observed.head.version.0;
                Told::Fenced(self.fence_leaving(guard, log, version, LeavingHead { observed, standing }).await?)
            }
        })
    }

    /// Tells of the fence that the head selects, which has to be of this very order, or else where the head stands.
    async fn read_leaving(&self, guard: &MoveGuard<'_>, log: &DatabaseLog, observed: HeadObservation) -> Result<LeaveTold> {
        let Some((fence, _)) = MoveFence::open(log, &observed).await? else {
            return Ok(leave_run::Told::Seen { place: place_of(log, &observed), head: observed });
        };
        fence.require_order(guard.source(), guard.destination(), guard.authority())?;
        Ok(leave_run::Told::Selected(SealOutcome::Sealed {
            version: fence.cut.head_version, lsn: fence.cut.head_position, writer_epoch: observed.writer_epoch.0,
        }))
    }

    async fn settle_leaving(&self, db: Db, log: &DatabaseLog, leaving: LeavingHead) -> Result<LeaveTold> {
        use leave_run::Told;

        Ok(if log.read_annex(&leaving.observed.head).await.map_err(log_error)?.row_deadline_append.is_none() {
            Told::Settled(leaving)
        } else {
            let head = log.settle_row_deadline_append(leaving.observed.into_head()).await.map_err(write_error)?;
            let observed = self.observe(db).await?.ok_or_else(no_head)?;
            if observed.head != head { return Err(head_moved(db, "the settled Move cut changed")); }
            Told::Settled(LeavingHead { observed, standing: leaving.standing })
        })
    }

    /// Fences the parked head at `version`, the one that was read before the route was checked again.
    async fn fence_leaving(
        &self, guard: &MoveGuard<'_>, log: &DatabaseLog, version: u64, leaving: LeavingHead,
    ) -> Result<SealOutcome> {
        let LeavingHead { observed, standing } = leaving;
        let fence = MoveFence {
            database: guard.database(), source: self.pool.clone(), destination: guard.destination().clone(),
            authority: guard.authority().clone(), predecessor_head_version: version,
            cut: ParkedCut {
                head_version: next_u64(version, || log_error(Refusal::Exhausted))?,
                head_position: observed.head.value.recorded().0, time_micros: observed.cut.time_micros,
                frame_digest: observed.cut.frame_digest,
            },
            standing, original_digest: None,
        };
        let cut = log.fence_parked_for_move(&observed, fence.id()?, fence.encode()?).ours().await.map_err(write_error)?;
        Ok(cut_of(&cut, observed.writer_epoch.0))
    }

    /// Empties this pool's queue of the moved database and releases the freeze, only after the selected route is published.
    /// What only this queue holds is asked for in the destination first, on a request that the destination judges.
    pub(in crate::lifecycle) async fn retire_moved_dues(&self, guard: &MoveGuard<'_>, destination: &PoolLog) -> Result<()> {
        let db = guard.database();
        let destination = &destination.database(db.0);
        let port = |act| async move {
            Ok::<_, Infallible>(self.retire_act(guard, destination, act).await.unwrap_or_else(retire_run::Told::Failed))
        };
        let Ok(end) = drive(retire_run::begin(), port).await;
        end.map_err(|unfinished| match unfinished {
            retire_run::Unfinished::Early => log_error(Refusal::Busy),
            retire_run::Unfinished::Unsettled => crate::lifecycle::pool_heads::seal_unsettled(db),
            retire_run::Unfinished::NotDone(error) | retire_run::Unfinished::Failed(error) => error,
        })
    }

    async fn read_retiring_move(
        &self, guard: &MoveGuard<'_>, destination: &DatabaseLog,
    ) -> Result<retire_run::Told<SelectingHead, ReleasedHead, Anomaly>> {
        use retire_run::Told;
        guard.check().await?;
        let adopted = destination.observe_head().await.map_err(log_error)?;
        if !destination.holds_pool(&adopted.head) { return Err(log_error(Refusal::Busy)); }
        Ok(match MoveFence::open(destination, &adopted).await? {
            None => Told::Unselected,
            Some((fence, step)) => {
                fence.require_order(guard.source(), guard.destination(), guard.authority())?;
                Told::Selected { step, head: SelectingHead { adopted, fence } }
            }
        })
    }

    /// Carries out one act of the last step of a Move. An error says nothing of whether a release landed.
    async fn retire_act(
        &self, guard: &MoveGuard<'_>, destination: &DatabaseLog, act: retire_run::Act<SelectingHead, ReleasedHead>,
    ) -> Result<retire_run::Told<SelectingHead, ReleasedHead, Anomaly>> {
        use retire_run::{Act, Told};

        Ok(match act {
            Act::Read => self.read_retiring_move(guard, destination).await?,
            Act::Clear(SelectingHead { adopted, fence }) => {
                let id = fence.id()?;
                // Another finisher can take the move off the head at any time, and then the source's copies belong to a later stay of
                // the database there. So the head is read again before each removal, and once more after the last.
                let head = AdoptedHead::new(destination, id);
                let selected = SelectedMove::new(guard, &head);
                rtdb_cell_due::due_runner::row_deadlines::retire_move(
                    &self.registers, &self.cell, &selected,
                ).await?;
                let version = next_u64(adopted.head.version.0, || log_error(Refusal::Exhausted))?;
                let standing = Self::moved_standing(guard, fence, version)?;
                selected.check().await?;
                Told::Cleared(ReleasedHead { standing: standing.encode()?, adopted, id })
            }
            Act::Release(ReleasedHead { adopted, id, standing }) => {
                match destination.finish_move(&adopted, id, standing).ours().await {
                    Ok(_) => Told::Released,
                    Err(refused @ WriteError::Definite(_)) => Told::NotDone(write_error(refused)),
                    Err(unknown @ WriteError::Unknown(_)) => return Err(write_error(unknown)),
                }
            }
            // Another control can end the same move between the read and the release.
            Act::Look => Told::Seen { gone: Self::retiring_move_gone(guard, destination).await? },
        })
    }

    fn moved_standing(guard: &MoveGuard<'_>, fence: MoveFence, version: u64) -> Result<Standing> {
        let mut standing = fence.standing.step(rtdb_cell_registers::standing::StandingEvent::PoolMove { next_head_version: version })
            .map_err(rtdb_cell_registers::standing::StandingRefusal::into_anomaly)?;
        // Only an attach moves a prepared fork, and its route stands by now. No other write passes the Move, so this
        // one publishes the fork.
        if matches!(guard.authority(), rtdb_cell_registers::records::MoveAuthority::PreparedFork(_)) {
            standing = standing.bound();
        }
        Ok(standing)
    }

    async fn retiring_move_gone(guard: &MoveGuard<'_>, destination: &DatabaseLog) -> Result<bool> {
        let id = crate::lifecycle::move_fence::move_id(guard.database(), guard.authority())?;
        let selected = match destination.observe_head().await {
            Ok(now) => destination.move_control(&now.head).await.ok().map(|held| held.map(|(held, _)| held == id)),
            Err(_) => None,
        };
        Ok(movement_step::move_gone(selected))
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use rtdb_cell_due::due_store::DueStore;
    use uuid::Uuid;
    use crate::{
        lifecycle::acts::MoveFenceTarget,
        residency::{Opened, Residency, Seated, TenancyState},
        test_support::hosted_cell::HostedCell,
    };

    pub(in crate::lifecycle::seats) struct TestDatabases {
        opener: rtdb_writer::DatabaseOpener,
        collection: Arc<rtdb_erasure::DomainCollection>,
        jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    }

    impl TestDatabases {
        pub(in crate::lifecycle::seats) fn of(cell: &HostedCell) -> Self {
            Self {
                opener: cell.storage().clone(),
                collection: Arc::clone(cell.collection()),
                jobs: Arc::clone(cell.logs().jobs()),
            }
        }

        pub(in crate::lifecycle::seats) fn with_interpreters(self, interpreters: rtdb_writer::OpenerInterpreters) -> Self {
            Self { opener: self.opener.with_interpreters(interpreters), ..self }
        }
    }

    #[async_trait::async_trait]
    impl WriterDatabases for TestDatabases {
        async fn writer_database(&self, db: DatabaseId) -> Result<rtdb_writer::WriterHandle> {
            self.opener.writer_database(db.uuid()).await
        }
        async fn reader_database(&self, db: DatabaseId) -> Result<rtdb_writer::WriterHandle> {
            self.opener.reader_database(db.uuid()).await
        }
        fn opener(&self) -> &rtdb_writer::DatabaseOpener { &self.opener }
        fn collection(&self) -> &rtdb_erasure::DomainCollection { &self.collection }
        fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
        fn membership(&self) -> Option<Arc<rtdb_cell_membership::membership::Membership>> { None }
    }

    #[tokio::test]
    async fn expected_tenure_fence_for_move_refuses_stale_prewarm_across_same_node_return() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x708);
        let db = Db(id);
        cell.create(id).await;

        // Node 1 acquires epoch A1, then B takes over (epoch B), then node 1 returns on the same node (epoch A2).
        let writer_a1 = cell.writer(id, 1).await;
        let obs_a1 = cell.logs().observer(id).observe_head().await.unwrap();
        let seg_a1 = obs_a1.head.value.segment().expect("hot A1").id;
        let epoch_a1 = obs_a1.writer_epoch.0;

        let _writer_b = cell.writer(id, 2).await;
        let writer_a2 = cell.writer(id, 1).await;
        let obs_a2 = cell.logs().observer(id).observe_head().await.unwrap();
        let epoch_a2 = obs_a2.writer_epoch.0;
        assert!(epoch_a2 > epoch_a1);
        let me = match &obs_a2.head.value {
            Head::Open { writer, .. } => *writer,
            other => panic!("expected Hot A2, got {other:?}"),
        };

        let residency = Arc::new(Residency::new(8, 4));
        let seats = Seats::new(SeatsParts {
            cell: Cell::new("cell"),
            pool: Pool::new("pool"),
            node: NodeId::new("node-1"),
            me,
            own: cell.logs().observer_pool(),
            databases: Arc::new(TestDatabases::of(&cell)),
            registers: DueStore::in_memory(),
            residency: Arc::clone(&residency),
        });
        let seat_a2 = Arc::new(Seat::new(writer_a2));
        let tenancy = residency.tenancy(db);
        tenancy.swap_state(TenancyState::Held(Seated {
            tenure: tenure::Tenure::fixture(epoch_a2),
            grant: SeatGrant::Serving { retired_through: 0 },
            seat: Arc::clone(&seat_a2),
            opened: Opened { feed_key: Vec::new(), rolled: false },
            kind: SeatKind::Serving,
        }));

        // 1. Stale Phase-1 PreWarmReady from A1 must refuse HEAD_MOVED without fencing A2.
        let err = seats
            .fence_for_move(db, MoveFenceTarget::ExpectedTenure { writer_epoch: epoch_a1, segment: seg_a1 })
            .await
            .unwrap_err();
        assert_eq!(err.code, rtdb_log::errors::HEAD_MOVED);
        assert!(tenancy.held().is_some_and(|seated| seated.writer_epoch() == epoch_a2 && Arc::ptr_eq(&seated.seat, &seat_a2)));
        assert_eq!(seat_a2.writer().status().role, Role::Writer(WriterEpoch(epoch_a2)));

        // 2. Even if stale A1 were still cached in residency while the head already moved to A2, observed head rejects it.
        let seat_a1 = Arc::new(Seat::new(writer_a1));
        tenancy.swap_state(TenancyState::Held(Seated {
            tenure: tenure::Tenure::fixture(epoch_a1),
            grant: SeatGrant::Serving { retired_through: 0 },
            seat: Arc::clone(&seat_a1),
            opened: Opened { feed_key: Vec::new(), rolled: false },
            kind: SeatKind::Serving,
        }));
        let err = seats
            .fence_for_move(db, MoveFenceTarget::ExpectedTenure { writer_epoch: epoch_a1, segment: seg_a1 })
            .await
            .unwrap_err();
        assert_eq!(err.code, rtdb_log::errors::HEAD_MOVED);
        let _ = seat_a1.shutdown().await;
        let _ = seat_a2.shutdown().await;
    }
}
