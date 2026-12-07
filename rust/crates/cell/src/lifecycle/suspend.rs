use logkeeper::{Condition, RegisterError, Tag};
use logkeeper_contract::{Lsn, Refusal};
use rtdb_log::{head_feed::ChangeKind, log_error};
use rtdb_store::directory::{Db, Tagged};
use rtdb_store::PutOutcome;
use rtdb_store::directory::registers::suspension::{Resume, ResumeStep, ScopeRef, SuspendStep, Suspension, SuspensionRecord, SuspensionRegisters};
use rtdb_store::directory::registers::terminal::TerminalCut;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};

use crate::decide::{self, Outcome, Place};
use crate::wire::{SuspensionAnswer, SuspensionRefusal};

use super::{CellLifecycle, ParkedAt, checked};

fn busy() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/suspension-busy", "Another suspend or resume of the database is deciding; retry")
}

fn unsealed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/suspension-unsealed", "The park kept no exact seal of its head; retry")
}

/// The resume's refusal of a suspension whose record at `position` a reading found not to be erasure.
fn non_erase(name: &str, position: u64) -> Anomaly {
    Anomaly::fault(rtdb_writer::SUSPENSION_NON_ERASE_RECORD, format!("{name}: the record at {position} past the suspension's fence is not erasure"))
        .with_context("position", position.into())
}

fn refused(refusal: SuspensionRefusal) -> Result<(Outcome, Option<SuspensionAnswer>)> {
    Ok((Outcome::Done, Some(SuspensionAnswer::Refused { refusal })))
}

impl CellLifecycle {
    async fn finish_suspension(
        &self, db: Db, before: &Tagged<SuspensionRecord>, record: &SuspensionRecord, kind: ChangeKind,
    ) -> Result<PutOutcome> {
        let Some(feed) = &self.logs.head_feed else {
            return self.registers.shared().suspensions().put_suspension(&self.options.cell, db, Some(&before.tag), record).await;
        };
        let log = self.db_log(db);
        let key = SuspensionRegisters::suspension_key(&self.options.cell, db)?;
        let bytes = SuspensionRegisters::encode_feed_change(record)?;
        let expected = Condition::Matches(Tag(before.tag.entity_tag().expect("Logkeeper registers supply entity tags").to_owned()));
        match feed.put_lifecycle(&log.db, key, bytes.into(), expected, kind).await {
            Ok(tag) => Ok(PutOutcome::Applied(rtdb_store::Tag::new(tag.0))),
            Err(RegisterError::Lost) => Ok(PutOutcome::Conflict),
            Err(_) => Err(busy()),
        }
    }


    /// `rtdb.adapter.v1.suspend` on this node: suspends the database `name` binds under `writer_epoch`, keyed on its
    /// suspension register.
    ///
    /// It checks the epoch, writes `Suspending` before anything else, so every writer opened from then on, here or on any
    /// node, admits no commit but an erase, then parks the database, waking it first if it is parked, since only a park
    /// of its own writer cuts the exact seal of its head. The receipt it records `Suspended` fixes that parked head.
    /// A writer that committed between the epoch check and the park committed before the receipt, and below its fence.
    /// A head another node writes answers `Redirect`, as any act; the `Suspending` an earlier attempt left is carried on
    /// there by a retry under the same key.
    pub async fn suspend(&self, name: &str, scope: ScopeRef, retry_key: Vec<u8>) -> Result<(Outcome, Option<SuspensionAnswer>)> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None)),
        };
        if scope.database_id != db { return Ok((Outcome::Gone, None)); }
        let writer_epoch = scope.writer_epoch;
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let current = self.registers.shared().suspensions().suspension(&self.options.cell, db).await?;
        let deciding = match SuspensionRecord::suspend_step(current.as_ref().map(|record| &record.value), scope, &retry_key) {
            SuspendStep::Answer(suspension) => return Ok((Outcome::Done, Some(SuspensionAnswer::Suspended { suspension }))),
            SuspendStep::Suspended { scope, fence } => return refused(SuspensionRefusal::Suspended { scope, fence }),
            SuspendStep::Retired => return refused(SuspensionRefusal::Retired),
            SuspendStep::Busy => return Err(busy()),
            SuspendStep::Carry => None,
            SuspendStep::Decide { retired_through } => Some(retired_through),
        };
        let log = self.db_log(db);
        let (head, epoch) = match log.head_with_epoch().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Ok((Outcome::Gone, None)),
            Err(error) => return Err(log_error(error)),
        };
        checked(&log, &head.value)?;
        match decide::place(&head, self.options.me) {
            Place::Writer(writer) => return Ok((Outcome::Redirect { writer }, None)),
            Place::Ended { moved: Some(pool) } => return Ok((Outcome::Elsewhere { pool }, None)),
            Place::Ended { moved: None } => return Ok((Outcome::Gone, None)),
            Place::Here if deciding.is_some() && writer_epoch != epoch => {
                return refused(SuspensionRefusal::Fenced { epoch: Some(epoch) });
            }
            Place::Parked { version, .. } if deciding.is_some() && writer_epoch > version.0 => {
                return refused(SuspensionRefusal::Fenced { epoch: None });
            }
            Place::Here | Place::Parked { .. } => {}
        }
        if let Some(retired_through) = deciding {
            let suspending = SuspensionRecord::Suspending { scope, retry_key: retry_key.clone(), retired_through };
            match self.registers.shared().suspensions().put_suspension(&self.options.cell, db, current.as_ref().map(|record| &record.tag), &suspending).await? {
                PutOutcome::Applied(_) => {}
                PutOutcome::Conflict => return Err(busy()),
            }
        }
        let parked = match self.park_here(db).await? {
            Ok(parked) => parked,
            Err(outcome) => return Ok((outcome, None)),
        };
        let fence = self.settled_cut(db, &parked).await?;
        let sealed = parked.sealed.and_then(|seal| seal.bytes());
        if fence.position > 0 && sealed.is_none() {
            return Err(unsealed());
        }
        let suspension = Suspension { scope, retry_key, fence, fence_head_version: parked.head.version.0, frame_digest: parked.frame, sealed };
        let suspending = self.registers.shared().suspensions().suspension(&self.options.cell, db).await?.ok_or_else(busy)?;
        let suspended = suspending.value.suspended(suspension.clone()).ok_or_else(busy)?;
        match self.finish_suspension(db, &suspending, &suspended, ChangeKind::Suspended).await? {
            PutOutcome::Applied(_) => Ok((Outcome::Done, Some(SuspensionAnswer::Suspended { suspension }))),
            PutOutcome::Conflict => Err(busy()),
        }
    }

    /// `rtdb.adapter.v1.resume` on this node: clears the suspension of the database `name` binds under `writer_epoch`
    /// and admits a writer epoch above every one it ran under.
    ///
    /// It parks the database, waking it under the suspension first if it is parked, so the resumed head is exact; the
    /// park reads the tail its writer has not read, as every suspended park does. It reads nothing more itself: it moves
    /// the register to `Resuming` only once the verified head is the parked one, applying its own park's reading where
    /// that park could not record it, and retires every epoch through the head version read before clearing. A record any reading
    /// found not to be erasure refuses [`rtdb_writer::SUSPENSION_NON_ERASE_RECORD`] with its position, and a tail the park
    /// could not read refuses the retryable [`super::SUSPENSION_UNREAD`]: either way the suspension stands. It then wakes
    /// the database here, and records `Resumed` with the epoch that wake installed.
    pub async fn resume(
        &self, name: &str, scope: ScopeRef, retry_key: Vec<u8>, expected_head: TerminalCut,
    ) -> Result<(Outcome, Option<SuspensionAnswer>)> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None)),
        };
        if scope.database_id != db { return Ok((Outcome::Gone, None)); }
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let current = self.registers.shared().suspensions().suspension(&self.options.cell, db).await?;
        let resuming = match SuspensionRecord::resume_step(current.as_ref().map(|record| &record.value), scope, &retry_key, expected_head) {
            ResumeStep::Answer { resume, successor_epoch } => {
                return Ok((Outcome::Done, Some(SuspensionAnswer::Resumed { resume, successor_epoch })));
            }
            ResumeStep::KeyConflict => return refused(SuspensionRefusal::KeyConflict),
            ResumeStep::Suspended { scope, fence } => return refused(SuspensionRefusal::Suspended { scope, fence }),
            ResumeStep::Retired => return refused(SuspensionRefusal::Retired),
            ResumeStep::Nothing => return refused(SuspensionRefusal::Nothing),
            ResumeStep::Busy => return Err(busy()),
            ResumeStep::NonErase { position } => return Err(non_erase(name, position)),
            ResumeStep::Install(_) => current.ok_or_else(busy)?,
            ResumeStep::Clear { suspension, verified_through } => {
                let Some(head) = self.head(db).await? else { return Ok((Outcome::Gone, None)); };
                match decide::place(&head, self.options.me) {
                    Place::Writer(writer) => return Ok((Outcome::Redirect { writer }, None)),
                    Place::Ended { moved: Some(pool) } => return Ok((Outcome::Elsewhere { pool }, None)),
                    Place::Ended { moved: None } => return Ok((Outcome::Gone, None)),
                    Place::Parked { version, .. } if verified_through == head.value.recorded().0 => {
                        let through = head.value.recorded().0;
                        let resumed = if through == suspension.fence.position {
                            suspension.fence
                        } else {
                            TerminalCut {
                                position: through,
                                time_micros: if through == 0 { None } else { self.storage.parked.cold_cut_time(db, through).await? },
                            }
                        };
                        let observed = current.ok_or_else(busy)?;
                        if resumed != expected_head {
                            let held = observed.value.held_identity(db, version.0, resumed.position);
                            return refused(SuspensionRefusal::HeadMoved { db, cut: resumed, head_version: version.0, held });
                        }
                        let sealed = if through == 0 {
                            None
                        } else if through == suspension.fence.position && suspension.sealed.is_some() {
                            suspension.sealed.clone()
                        } else {
                            self.parked_seal_at(db, &head.value, Lsn(through)).await?.and_then(|seal| seal.bytes())
                        };
                        if through > 0 && sealed.is_none() {
                            return Err(unsealed());
                        }
                        let resume = Resume { suspension, retry_key: retry_key.clone(), resumed, sealed };
                        let after = self.head(db).await?.ok_or_else(busy)?;
                        if after.version != version {
                            return Err(busy());
                        }
                        let next = observed.value.resuming(resume, version.0).ok_or_else(busy)?;
                        match self.registers.shared().suspensions().put_suspension(&self.options.cell, db, Some(&observed.tag), &next).await? {
                            PutOutcome::Applied(tag) => Tagged { value: next, tag },
                            PutOutcome::Conflict => return Err(busy()),
                        }
                    }
                    Place::Here | Place::Parked { .. } => {
                        let parked = match self.park_here(db).await? {
                            Ok(parked) => parked,
                            Err(outcome) => return Ok((outcome, None)),
                        };
                        let resumed = self.settled_cut(db, &parked).await?;
                        let sealed = parked.sealed.and_then(|seal| seal.bytes());
                        let observed = self.registers.shared().suspensions().suspension(&self.options.cell, db).await?.ok_or_else(busy)?;
                        let has_sealed = sealed.is_some();
                        let read = match (&observed.value, parked.verified_from) {
                            (SuspensionRecord::Suspended { non_erase_at: Some(position), .. }, _) => return Err(non_erase(name, *position)),
                            (SuspensionRecord::Suspended { verified_through, .. }, _) if *verified_through == resumed.position => observed.value.clone(),
                            (_, Some(from)) => observed.value.verified(from, resumed.position).ok_or_else(busy)?,
                            _ => return Err(Anomaly::new(AnomalyCategory::Unavailable, super::SUSPENSION_UNREAD, format!(
                                "{name}: the records between the suspension's verified head and its head at {} were not read; retry", resumed.position,
                            ))),
                        };
                        if resumed != expected_head {
                            let held = read.held_identity(db, parked.head.version.0, resumed.position);
                            return refused(SuspensionRefusal::HeadMoved { db, cut: resumed, head_version: parked.head.version.0, held });
                        }
                        let resume = Resume { suspension, retry_key: retry_key.clone(), resumed, sealed };
                        if resumed.position > 0 && !has_sealed {
                            return Err(unsealed());
                        }
                        let retired_through = self.head(db).await?.ok_or_else(busy)?.version.0;
                        let next = read.resuming(resume, retired_through).ok_or_else(busy)?;
                        match self.registers.shared().suspensions().put_suspension(&self.options.cell, db, Some(&observed.tag), &next).await? {
                            PutOutcome::Applied(tag) => Tagged { value: next, tag },
                            PutOutcome::Conflict => return Err(busy()),
                        }
                    }
                }
            }
        };
        if self.version(db).is_some_and(|version| version.0 <= resuming.value.retired_through()) {
            self.drop_writer(db).await;
        }
        let successor_epoch = match self.version(db) {
            Some(version) => version.0,
            None => match self.wake_locked(db, false).await? {
                Outcome::Writing { .. } => self.version(db).ok_or_else(busy)?.0,
                other => return Ok((other, None)),
            },
        };
        let SuspensionRecord::Resuming { resume, .. } = &resuming.value else { return Err(busy()) };
        let resume = resume.clone();
        let resumed = resuming.value.resumed(successor_epoch).ok_or_else(|| Anomaly::fault("rtdb.multi/suspension-epoch",
            format!("{name}: the epoch {successor_epoch} after a resume is not above the epochs it retired")))?;
        match self.finish_suspension(db, &resuming, &resumed, ChangeKind::Resumed).await? {
            PutOutcome::Applied(_) => Ok((Outcome::Done, Some(SuspensionAnswer::Resumed { resume, successor_epoch }))),
            PutOutcome::Conflict => Err(busy()),
        }
    }

    /// Refuses [`rtdb_value::error::SUSPENDED`] while `db` is suspended: an act that commits on a parked database without a
    /// writer, as a cold restore does.
    pub(super) async fn require_unsuspended(&self, db: Db) -> Result<()> {
        self.admission(db).await?.require_unsuspended(&self.db_log(db).db)
    }

    /// Checks `expected_head` against a parked database under any held suspension before waking it for an erase.
    /// Returns `Ok(())` when the database is already awake or its parked cut matches `expected_head`.
    pub async fn check_parked_erase(
        &self, db: Db, expected_head: Option<rtdb_tx::adapter_erase::ExpectedHead>,
    ) -> Result<()> {
        use logkeeper_contract::{EndCause, Head};

        let db_bytes = db.0.into_bytes();
        let pool = self.options.pool.as_str();
        let cell = self.options.cell.as_str();
        let mut observed = crate::head_evidence::observe(self.log(), db).await?;
        for _ in 0..3 {
            match &observed.head.value {
                Head::End { cause: EndCause::Moved { to: (pool, _) }, .. } => {
                    return Err(Anomaly::gone("The database moved to another pool")
                        .with_context("cause", "moved".into())
                        .with_context("pool", pool.as_str().into()));
                }
                Head::End { .. } => return Err(Anomaly::ended()),
                Head::Hot { .. } => {
                    if expected_head.is_none() {
                        self.admission(db).await?.require_unsuspended(&self.db_log(db).db)?;
                    }
                    return Ok(());
                }
                Head::Cold(..) => {}
            }
            let current = self.registers.shared().suspensions().suspension(&self.options.cell, db).await?;
            let version = observed.head.version.0;
            let position = observed.head.value.recorded().0;
            let time_micros = match observed.cut.time_micros {
                Some(time) => Some(time),
                None if position > 0 => self.storage.parked.cold_cut_time(db, position).await?,
                None => None,
            };
            let held = match current.as_ref().map(|record| &record.value) {
                Some(SuspensionRecord::Suspending { scope, .. }) => {
                    return Err(if expected_head.is_none() {
                        Anomaly::suspended(db_bytes, scope.writer_epoch, None)
                            .with_context("pool", pool.into()).with_context("cell", cell.into())
                    } else {
                        busy()
                    });
                }
                Some(record @ SuspensionRecord::Suspended { suspension, .. }) => {
                    if expected_head.is_none() {
                        return Err(Anomaly::suspended(
                            db_bytes, suspension.scope.writer_epoch,
                            Some((suspension.fence.position, suspension.fence.time_micros)),
                        ).with_context("pool", pool.into()).with_context("cell", cell.into()));
                    }
                    record.held_identity(db, version, position)
                }
                None | Some(SuspensionRecord::Resuming { .. } | SuspensionRecord::Resumed { .. }) => None,
            };
            if let Some(expected) = expected_head
                && (expected.position != position || expected.time_micros != time_micros)
            {
                let reobserved = crate::head_evidence::observe(self.log(), db).await?;
                if reobserved.head.version.0 != version {
                    observed = reobserved;
                    continue;
                }
                let held = held.as_ref().map(|held| (held.scope.writer_epoch, held.retry_key.as_slice(), pool, cell));
                return Err(Anomaly::head_moved(db_bytes, position, time_micros, version, held));
            }
            return Ok(());
        }
        Err(busy())
    }

    /// The single mask-advance path for `db`: advances its head register when an ancestor's erasure or custody
    /// revocation mask takes effect on it.
    ///
    /// If `db` is parked (whether unsuspended or suspended), checks without waking first; when masks are pending,
    /// wakes under erasure admission (`WriterAdmission::Suspended` if suspended), commits only ordered erase effects
    /// via `apply_lineage_masks`, and parks via `park_settled`, advancing `head.version` while keeping any suspension
    /// identity and updating `verified_through`.
    pub async fn advance_lineage_masks(&self, db: Db) -> Result<bool> {
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        if let Some(writer) = self.writer(db) {
            return writer.suspension.apply_lineage_masks().await;
        }
        let Some(head) = self.head(db).await? else { return Ok(false); };
        if !matches!(head.value, logkeeper_contract::Head::Cold(..)) {
            return Ok(false);
        }
        if !self.storage.parked.needs_lineage_mask_advance(db, &head).await? {
            return Ok(false);
        }
        match self.wake_for_erasure_locked(db, false).await? {
            Outcome::Writing { .. } => {}
            _ => return Ok(false),
        }
        let Some(writer) = self.writer(db) else { return Ok(false); };
        let applied = writer.suspension.apply_lineage_masks().await;
        let parked = self.park_settled(db).await;
        match (applied, parked) {
            (Ok(applied), Ok(_)) => Ok(applied),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }

    /// Advances every descendant of `parent` whose logical census changed under `parent`'s new erasure or custody
    /// revocation masks.
    pub async fn advance_descendant_lineage_masks(&self, parent: Db) -> Result<()> {
        let mut failed = None;
        for child in self.storage.parked.lineage_descendants(parent).await? {
            if let Err(error) = self.advance_lineage_masks(child).await {
                failed.get_or_insert(error);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Parks `db` under the turn, waking it here first when it is parked: the head an exact seal fixes. Another node's
    /// writer, an end or a move is the outcome to answer.
    async fn park_here(&self, db: Db) -> Result<std::result::Result<ParkedAt, Outcome>> {
        if !self.held.lock().contains_key(&db) {
            match self.wake_for_erasure_locked(db, false).await? {
                Outcome::Writing { .. } => {}
                other => return Ok(Err(other)),
            }
        }
        self.reseal_locked(db).await?;
        Ok(Ok(self.park_settled(db).await?))
    }

    /// The parked head's cut: its position, and the time of its last batch at or below it.
    async fn settled_cut(&self, db: Db, parked: &ParkedAt) -> Result<TerminalCut> {
        let position = parked.head.value.recorded().0;
        let time_micros = match position {
            0 => None,
            _ => self.storage.parked.cold_cut_time(db, position).await?,
        };
        Ok(TerminalCut { position, time_micros })
    }
}
