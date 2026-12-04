use rtdb_directory::{Db, Put, Tagged};
use rtdb_directory::registers::suspension::{
    Resume, ResumeStep, ServingScope, SuspendStep, Suspension, SuspensionRecord, WriterAdmission,
};
use rtdb_directory::registers::terminal::TerminalCut;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

use crate::decide::{self, Outcome, Place};
use crate::wire::{SuspensionAnswer, SuspensionRefusal};

use super::{CellLifecycle, ParkedAt};

fn busy() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/suspension-busy", "Another suspend or resume of the database is deciding; retry")
}

fn unsealed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/suspension-unsealed", "The park kept no exact seal of its head; retry")
}

/// The resume's refusal of a suspension whose record at `position` a reading found not to be erasure.
fn non_erase(name: &str, position: u64) -> Anomaly {
    Anomaly::fault(rtdb_db::SUSPENSION_NON_ERASE_RECORD, format!("{name}: the record at {position} past the suspension's fence is not erasure"))
        .with_context("position", position.into())
}

fn refused(refusal: SuspensionRefusal) -> Result<(Outcome, Option<SuspensionAnswer>)> {
    Ok((Outcome::Done, Some(SuspensionAnswer::Refused { refusal })))
}

impl CellLifecycle {
    /// `rtdb.adapter.v1.suspend` on this node: suspends the database `name` binds under `writer_epoch`, keyed on its
    /// suspension register.
    ///
    /// It checks the epoch, writes `Suspending` before anything else, so every writer opened from then on, here or on any
    /// node, admits no commit but an erase, then parks the database, waking it first if it is parked, since only a park
    /// of its own writer cuts the exact seal of its head. The receipt it records `Suspended` fixes that parked head.
    /// A writer that committed between the epoch check and the park committed before the receipt, and below its fence.
    /// A head another node writes answers `Redirect`, as any act; the `Suspending` an earlier attempt left is carried on
    /// there by a retry under the same key.
    pub async fn suspend(&self, name: &str, writer_epoch: u64, retry_key: Vec<u8>) -> Result<(Outcome, Option<SuspensionAnswer>)> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None)),
        };
        let scope = ServingScope { db, writer_epoch };
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let current = self.registers.suspensions().suspension(&self.options.cell, db).await?;
        let deciding = match SuspensionRecord::suspend_step(current.as_ref().map(|record| &record.value), scope, &retry_key) {
            SuspendStep::Answer(suspension) => return Ok((Outcome::Done, Some(SuspensionAnswer::Suspended { suspension }))),
            SuspendStep::Suspended { scope, fence } => return refused(SuspensionRefusal::Suspended { scope, fence }),
            SuspendStep::Retired => return refused(SuspensionRefusal::Retired),
            SuspendStep::Busy => return Err(busy()),
            SuspendStep::Carry => None,
            SuspendStep::Decide { retired_through } => Some(retired_through),
        };
        let Some(head) = self.head(db).await? else { return Ok((Outcome::Gone, None)) };
        let held = self.version(db).map(|version| version.0);
        match decide::place(&head, self.options.me) {
            Place::Writer(writer) => return Ok((Outcome::Redirect { writer }, None)),
            Place::Ended { moved: Some(pool) } => return Ok((Outcome::Elsewhere { pool }, None)),
            Place::Ended { moved: None } => return Ok((Outcome::Gone, None)),
            // The writer here runs under the epoch its seal installed; with none here, the head's version bounds it.
            Place::Here if deciding.is_some() && held.is_some_and(|epoch| epoch != writer_epoch) => {
                return refused(SuspensionRefusal::Fenced { epoch: held });
            }
            Place::Here if deciding.is_some() && held.is_none() && writer_epoch > head.version.0 => {
                return refused(SuspensionRefusal::Fenced { epoch: None });
            }
            // A parked database last ran under an epoch below the version its park sealed.
            Place::Parked { version, .. } if deciding.is_some() && writer_epoch >= version.0 => {
                return refused(SuspensionRefusal::Fenced { epoch: None });
            }
            Place::Here | Place::Parked { .. } => {}
        }
        if let Some(retired_through) = deciding {
            let suspending = SuspensionRecord::Suspending { scope, retry_key: retry_key.clone(), retired_through };
            match self.registers.suspensions().put_suspension(&self.options.cell, db, current.as_ref().map(|record| &record.tag), &suspending).await? {
                Put::Applied(_) => {}
                Put::Conflict => return Err(busy()),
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
        let suspension = Suspension { scope, retry_key, fence, frame_digest: parked.frame, sealed };
        let suspending = self.registers.suspensions().suspension(&self.options.cell, db).await?.ok_or_else(busy)?;
        let suspended = suspending.value.suspended(suspension.clone()).ok_or_else(busy)?;
        match self.registers.suspensions().put_suspension(&self.options.cell, db, Some(&suspending.tag), &suspended).await? {
            Put::Applied(_) => Ok((Outcome::Done, Some(SuspensionAnswer::Suspended { suspension }))),
            Put::Conflict => Err(busy()),
        }
    }

    /// `rtdb.adapter.v1.resume` on this node: clears the suspension of the database `name` binds under `writer_epoch`
    /// and admits a writer epoch above every one it ran under.
    ///
    /// It parks the database, waking it under the suspension first if it is parked, so the resumed head is exact; the
    /// park reads the tail its writer has not read, as every suspended park does. It reads nothing more itself: it moves
    /// the register to `Resuming` only once the verified head is the parked one, applying its own park's reading where
    /// that park could not record it, and retires every epoch through the parked head's version. A record any reading
    /// found not to be erasure refuses [`rtdb_db::SUSPENSION_NON_ERASE_RECORD`] with its position, and a tail the park
    /// could not read refuses the retryable [`super::SUSPENSION_UNREAD`]: either way the suspension stands. It then wakes
    /// the database here, and records `Resumed` with the epoch that wake installed.
    pub async fn resume(&self, name: &str, writer_epoch: u64, retry_key: Vec<u8>) -> Result<(Outcome, Option<SuspensionAnswer>)> {
        let (db, _) = match self.bound(name).await? {
            Ok(bound) => bound,
            Err(outcome) => return Ok((outcome, None)),
        };
        let scope = ServingScope { db, writer_epoch };
        let turn = self.turn(db);
        let _turn = turn.lock().await;
        let current = self.registers.suspensions().suspension(&self.options.cell, db).await?;
        let resuming = match SuspensionRecord::resume_step(current.as_ref().map(|record| &record.value), scope, &retry_key) {
            ResumeStep::Answer { resume, successor_epoch } => {
                return Ok((Outcome::Done, Some(SuspensionAnswer::Resumed { resume, successor_epoch })));
            }
            ResumeStep::Suspended { scope, fence } => return refused(SuspensionRefusal::Suspended { scope, fence }),
            ResumeStep::Retired => return refused(SuspensionRefusal::Retired),
            ResumeStep::Nothing => return refused(SuspensionRefusal::Nothing),
            ResumeStep::Busy => return Err(busy()),
            ResumeStep::NonErase { position } => return Err(non_erase(name, position)),
            ResumeStep::Install(_) => current.ok_or_else(busy)?,
            ResumeStep::Clear { suspension, .. } => {
                let parked = match self.park_here(db).await? {
                    Ok(parked) => parked,
                    Err(outcome) => return Ok((outcome, None)),
                };
                let resumed = self.settled_cut(db, &parked).await?;
                let sealed = parked.sealed.and_then(|seal| seal.bytes());
                let observed = self.registers.suspensions().suspension(&self.options.cell, db).await?.ok_or_else(busy)?;
                let has_sealed = sealed.is_some();
                let read = match (&observed.value, parked.verified_from) {
                    (SuspensionRecord::Suspended { non_erase_at: Some(position), .. }, _) => return Err(non_erase(name, *position)),
                    (SuspensionRecord::Suspended { verified_through, .. }, _) if *verified_through == resumed.position => observed.value.clone(),
                    (_, Some(from)) => observed.value.verified(from, resumed.position).ok_or_else(busy)?,
                    _ => return Err(Anomaly::new(AnomalyCategory::Unavailable, super::SUSPENSION_UNREAD, format!(
                        "{name}: the records between the suspension's verified head and its head at {} were not read; retry", resumed.position,
                    ))),
                };
                let resume = Resume { suspension, retry_key: retry_key.clone(), resumed, sealed };
                let next = read.resuming(resume, parked.head.version.0).ok_or_else(busy)?;
                if resumed.position > 0 && !has_sealed {
                    return Err(unsealed());
                }
                match self.registers.suspensions().put_suspension(&self.options.cell, db, Some(&observed.tag), &next).await? {
                    Put::Applied(tag) => Tagged { value: next, tag },
                    Put::Conflict => return Err(busy()),
                }
            }
        };
        // The register admits every write now: the wake installs a serving writer under an epoch above the retired ones.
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
        match self.registers.suspensions().put_suspension(&self.options.cell, db, Some(&resuming.tag), &resumed).await? {
            Put::Applied(_) => Ok((Outcome::Done, Some(SuspensionAnswer::Resumed { resume, successor_epoch }))),
            Put::Conflict => Err(busy()),
        }
    }

    /// Refuses [`rtdb_types::SUSPENDED`] while `db` is suspended: an act that commits on a parked database without a
    /// writer, as a cold restore does.
    pub(super) async fn require_unsuspended(&self, db: Db) -> Result<()> {
        match self.admission(db).await? {
            WriterAdmission::Suspended { scope, fence, .. } => Err(Anomaly::suspended(
                *scope.db.0.as_bytes(), scope.writer_epoch, fence.map(|fence| (fence.position, fence.time_micros)),
            )),
            WriterAdmission::Serving { .. } => Ok(()),
        }
    }

    /// Parks `db` under the turn, waking it here first when it is parked: the head an exact seal fixes. Another node's
    /// writer, an end or a move is the outcome to answer.
    async fn park_here(&self, db: Db) -> Result<std::result::Result<ParkedAt, Outcome>> {
        if !self.held.lock().contains_key(&db) {
            match self.wake_locked(db, false).await? {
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
            _ => self.storage.cold_cut_time(db, position).await?,
        };
        Ok(TerminalCut { position, time_micros })
    }
}
