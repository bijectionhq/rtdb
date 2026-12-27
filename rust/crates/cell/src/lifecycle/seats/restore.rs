//! Writer-side restore and resume cuts.

use super::*;
use crate::lifecycle::desk::HeadView;
use rtdb_effects::plan::{drive, lent};
use rtdb_value::{counter::next_u64, error::OutcomeEffect};
use std::convert::Infallible;

mod answer_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restore_step;
mod settle_run;

use restore_step::{Settling, Source, TimeStand};
use settle_run::{Ask, Job, Refusal as Unsettled, Told};

/// An admitted order over the head at `version`.
struct Ordered {
    version: u64,
    target: TerminalCut,
    admitted: AdmittedRestore,
    retry_digest: [u8; 32],
    kept: Option<KeptCopy>,
    custody_edep: Option<u64>,
}

/// Acts for [`settle_run`] on one parked head, under the caller's turn.
struct SettlePort<'a> {
    seats: &'a Seats,
    db: Db,
    log: DatabaseLog,
    /// The order of a new restore. `None` settles what another caller left.
    order: Option<Ordered>,
    /// The head that the restore replaces.
    observed: Option<HeadObservation>,
    standing: Option<JudgedStanding>,
    last_commit: Version,
    /// The restored head and the epoch that serves it.
    sealed: Option<(Versioned<Head>, WriterEpoch)>,
}

impl SettlePort<'_> {
    fn order(&self) -> Result<&Ordered> { self.order.as_ref().ok_or_else(astray) }

    fn observed(&self) -> Result<&HeadObservation> { self.observed.as_ref().ok_or_else(astray) }

    async fn answer(&mut self, ask: Ask) -> Result<Told<Anomaly>> {
        let db = self.db;
        Ok(match ask {
            Ask::Pending => {
                let log = &self.log;
                if log.standing_retry().await?.is_none() { return Ok(Told::Pending(false)); }
                let base = match log.scoped_heads() {
                    Some(registers) => registers.observe_restore_basis(&log.db).await,
                    None => log.observe_head().await,
                }.map_err(log_error)?;
                self.observed = Some(base);
                Told::Pending(true)
            }
            Ask::Standing => {
                let base = self.observed()?;
                let standing = restored_standing(&self.log, &base.head, base.writer_epoch).await?;
                let ends = standing.next.is_some();
                self.standing = Some(standing);
                Told::Standing { same_database: self.order.as_ref().is_none_or(|order| order.admitted.database() == db.0.as_u128()), ends }
            }
            behind => self.answer_behind_standing(behind).await?,
        })
    }

    /// Reads the head and carries out what [`settle_run`] asks once it knows the standing.
    async fn answer_behind_standing(&mut self, ask: Ask) -> Result<Told<Anomaly>> {
        let Self { seats, db, .. } = *self;
        Ok(match ask {
            Ask::Pending | Ask::Standing => return Err(astray()),
            Ask::Head => self.read_head().await?,
            Ask::Commits => {
                let Ordered { version, admitted, .. } = *self.order()?;
                let ends = self.standing.as_ref().ok_or_else(astray)?.next.is_some();
                // The writer committed until its park, so the commits are judged again on the head that the restore replaces.
                self.last_commit = seats.restore_frontier(db, HeadVersion(version)).await?.last_commit;
                Told::Commits { covered: admitted.covers(db.0.as_u128(), ends, self.last_commit.0), last: self.last_commit.0 }
            }
            Ask::Time => self.read_time().await?,
            Ask::Write => Told::Shown(self.write().await?),
            Ask::Timers => {
                seats.reconcile_restored_row_deadlines(db).await?;
                Told::Done
            }
            Ask::Outcome => {
                let after = seats.observe(db).await?.ok_or_else(no_head)?;
                self.sealed.as_mut().ok_or_else(astray)?.1 = after.writer_epoch;
                Told::Done
            }
        })
    }

    async fn read_head(&mut self) -> Result<Told<Anomaly>> {
        let observed = self.seats.observe(self.db).await?.ok_or_else(no_head)?;
        let (version, parked) = (observed.head.version.0, matches!(observed.head.value, Head::Sealed { .. }));
        self.observed = Some(observed);
        Ok(Told::Head { version, parked })
    }

    async fn read_time(&mut self) -> Result<Told<Anomaly>> {
        let position = self.order()?.target.position;
        let time_micros = self.seats.cut_time(self.db, Version(position)).await?;
        self.order.as_mut().ok_or_else(astray)?.target.time_micros = time_micros;
        Ok(Told::Done)
    }

    /// Whether the writer shows a restored head now.
    async fn write(&mut self) -> Result<bool> {
        let Self { seats, db, .. } = *self;
        let standing = self.standing.take().ok_or_else(astray)?;
        let Some(order) = &self.order else {
            let reader = seats.databases.reader_database(DatabaseId::from(db.0)).await?;
            return Ok(reader.settle_standing_restore(&self.log, Some(standing)).await?.is_some());
        };
        let Ordered { version, target, retry_digest, kept, custody_edep, .. } = *order;
        let predecessor = self.observed()?.writer_epoch;
        let successor_epoch = next_u64(version,
            || Anomaly::from_code(rtdb_cell_registers::errors::RESTORE_EPOCH, "The restore head version is exhausted"))?;
        let scope_change = RestoreScopeChange {
            database: db.0.into_bytes(),
            retry_digest,
            predecessor_epoch: predecessor.0,
            successor_epoch,
            pool: seats.pool.to_string(),
            cell: seats.cell.to_string(),
            cut_time_micros: None,
            proof: None,
            kept_database: kept.map(|copy| copy.database.0.into_bytes()),
        };
        let reader = seats.databases.reader_database(DatabaseId::from(db.0)).await?;
        // The writer marks every refusal behind a record, and every refusal where one can stand. A lost answer is open by its kind.
        let (head, restored) = crate::lifecycle::own_write(
            reader.restore_cold_cut(&self.log, target, HeadVersion(version), scope_change, custody_edep, Some(standing)),
            |answer| matches!(answer, Err(refused) if refused.effect() == OutcomeEffect::NotApplied),
        ).await?;
        self.sealed = Some((head, predecessor));
        Ok(restored.is_some())
    }
}

/// Reads for [`answer_run`] on the order `retry_digest` of `db`.
struct AnswerPort<'a> {
    seats: &'a Seats,
    db: Db,
    retry_digest: [u8; 32],
    stamp: Option<rtdb_writer::RecordedHeadRestore>,
    rewind: Option<rtdb_writer::RecordedRestore>,
}

impl AnswerPort<'_> {
    async fn answer(&mut self, ask: answer_run::Ask) -> Result<answer_run::Told<Anomaly>> {
        use answer_run::{Ask, Told};

        let Self { seats, db, .. } = *self;
        let log = seats.log(db);
        Ok(match ask {
            Ask::Stamp => Told::Yes(self.read_stamp(log).await?),
            Ask::Rewind => Told::Yes(self.read_rewind(log).await?),
            // A head that cannot be read now says nothing of the timers. Only an ended, removed or moved database owes none here.
            Ask::Keeps => Told::Yes(match log.head().await {
                Ok(head) => log.holds_pool(&head) && !matches!(head.value, Head::Ended { .. }),
                Err(Refusal::NotFound) => false,
                Err(error) => return Err(log_error(error)),
            }),
            Ask::Timers => {
                seats.reconcile_restored_row_deadlines(db).await?;
                Told::Done
            }
        })
    }
}

impl AnswerPort<'_> {
    async fn read_stamp(&mut self, log: DatabaseLog) -> Result<bool> {
        let Self { seats, db, retry_digest, .. } = *self;
        let reader = seats.databases.reader_database(DatabaseId::from(db.0)).await?;
        self.stamp = reader.recorded_stamped_head(log, retry_digest).await?;
        Ok(self.stamp.is_some())
    }

    async fn read_rewind(&mut self, log: DatabaseLog) -> Result<bool> {
        let Self { seats, db, retry_digest, .. } = *self;
        let reader = seats.databases.reader_database(DatabaseId::from(db.0)).await?;
        self.rewind = reader.recorded_restore(log, retry_digest).await?;
        Ok(self.rewind.is_some())
    }
}

/// A step of a restore met another step's answer. The contract of [`settle_run`] rules it out.
fn astray() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::RESTORE_SCOPE, "The restore lost its place; repeat it under its key")
}

/// A commit can still be timed up to the asked time, so the state as of it is not known yet. Nothing here waits for it.
fn time_not_settled() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::BASIS_AHEAD, "The asked time is not settled yet: a commit can still be timed up to it. Ask again in a second, or once that time has passed")
}

/// Which reader answers for `head`.
fn source(head: &Head) -> Source {
    restore_step::source(matches!(head, Head::Open { .. }), matches!(head, Head::Ended { .. }))
}

/// The refusal for a restore of `db` that [`settle_run`] ended without an answer.
fn unsettled(db: Db, port: &SettlePort<'_>, end: Unsettled<Anomaly>) -> Result<Anomaly> {
    Ok(match end {
        Unsettled::Failed(error) => error,
        Unsettled::Moved => {
            head_moved(db, format!("expected version {}, found {}", port.order()?.version, port.observed()?.head.version.0))
        }
        Unsettled::NotParked => {
            Anomaly::from_code(rtdb_attachment::errors::DATABASE_NOT_HELD, format!("{db} is not parked; its writer parks it first"))
        }
        Unsettled::OtherStanding => head_moved(db, "the standing that admitted the restore changed"),
        Unsettled::LaterCommit => later_commit(db, port.last_commit),
        Unsettled::ShortCopy { through } => {
            let copy = port.order()?.kept.ok_or_else(astray)?.database;
            Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_BOUND, format!(
                "{copy} keeps {db} through version {through}, and the last commit is {}. The copy stays as it is, and nothing was \
                 undone. Restore under a new key, with another id for the copy", port.last_commit,
            ))
        }
        Unsettled::Stray => astray(),
    })
}

impl Seats {
    pub(in crate::lifecycle) async fn restore_frontier(&self, db: Db, expected: HeadVersion) -> Result<RestoreFrontier> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        rtdb_log::head_annex::HeadAnnex::decode(&observed.head.annex).ok_or_else(|| log_error(Refusal::Corrupted))?;
        if observed.head.version != expected {
            return Err(head_moved(db, "the restore's recorded head changed"));
        }
        let cold = self.checked_restore_root(db, &observed.head).await?;
        let opener = self.databases.opener();
        let log = self.log(db);
        let from = source(&observed.head.value);
        let writer_epoch = observed.writer_epoch;
        let reader = if matches!(from, Source::Writer) {
            // The awake register fixes the writer's opening boundary. Its
            // committed tail may have appended past that position without CAS.
            let buffers = opener.buffers();
            opener.reader_at_head(log, observed.into_head(), buffers.object_store().as_ref()).await?
        } else if matches!(from, Source::Ended) {
            self.open_fork_reader(&log, &observed).await?
        } else {
            opener.recorded_reader_at_head(log, observed.into_head()).await?
        };
        let applied = reader.applied_frontier().await?;
        let version = match cold {
            Some(ColdRoot::Fork(_)) => applied.inherited_birth_version.ok_or_else(|| {
                Anomaly::from_code(rtdb_writer::errors::RESTORE_EVIDENCE, "The fork birth has no inherited version")
            })?,
            _ => applied.version,
        };
        Ok(RestoreFrontier { version, last_commit: applied.cut.basis.version(), writer_epoch })
    }

    pub(super) async fn checked_restore_root(&self, db: Db, head: &Versioned<Head>) -> Result<Option<ColdRoot>> {
        use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;

        if !matches!(head.value, Head::Sealed { .. }) { return Ok(None); }
        let roots = self.databases.opener().parent_roots();
        let Some(image) = roots.image_of_head(&self.log(db).db, head).await? else { return Ok(None); };
        let cold = image.decode()?;
        if let ColdRoot::Root(_) = &cold {
            let buffers = self.databases.opener().buffers();
            let registered = RegisteredRetainedRoot::parked(buffers.object_store().as_ref(), db.0, &image).await?;
            return Ok(Some(ColdRoot::Root(registered.bind(&image)?)));
        }
        Ok(Some(cold))
    }

    /// Restores `db`, parked at `version`, to `target`: storage rewinds the cold cut and seals the
    /// restored head (`Sealed{R} → Sealed{R′}`), recording the scope change under `retry_digest` (carrying `kept`
    /// when a pre-restore fork was preserved), so a retry finds the restore and its cut proof. The suspension that
    /// `admitted` rests on ends in the same write that shows the restored head.
    #[allow(clippy::too_many_arguments)]
    pub async fn restore(
        &self,
        db: Db,
        version: u64,
        target: TerminalCut,
        admitted: AdmittedRestore,
        retry_digest: [u8; 32],
        kept: Option<KeptCopy>,
        custody_edep: Option<u64>,
    ) -> Result<SealOutcome> {
        // The writer compares a named time with the recorded one before it writes the restore record.
        let job = Job::New { expected: version, ends: admitted.ends_suspension(), timed: target.time_micros.is_some(), kept: kept.map(|copy| copy.through.0) };
        let order = Ordered { version, target, admitted, retry_digest, kept, custody_edep };
        let (head, writer_epoch) = self.settle(db, job, Some(order)).await?.ok_or_else(astray)?;
        Ok(SealOutcome::Sealed { version: head.version.0, lsn: head.value.recorded().0, writer_epoch: writer_epoch.0 })
    }

    /// Ends one restore on `db`'s parked head as [`settle_run`] says, and returns the head of a new one.
    async fn settle(&self, db: Db, job: Job, order: Option<Ordered>) -> Result<Option<(Versioned<Head>, WriterEpoch)>> {
        let port = SettlePort {
            seats: self, db, log: self.log(db), order, observed: None, standing: None, last_commit: Version(0), sealed: None,
        };
        let Ok((end, port)) = drive(lent(settle_run::begin(job), port), |(ask, mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        match end {
            Ok(()) => Ok(port.sealed),
            Err(end) => Err(unsettled(db, &port, end)?),
        }
    }

    /// Ends a restore that another caller left pending on `db`'s parked head, under the caller's turn. A head without a mark
    /// costs one register read. The writer decides every mark, because a stored receipt decides one whose keepers are gone.
    pub async fn settle_standing_restore(&self, db: Db) -> Result<()> {
        self.settle(db, Job::Left, None).await.map(|_| ())
    }

    /// Gives up the restore that hides `db`'s parked head, whose own segment `evidence` shows lost, under the caller's turn.
    /// `false` when a quorum answers for that segment or no restore needs its keepers.
    pub async fn give_up_lost_restore(&self, db: Db, evidence: &crate::decide::LossEvidence) -> Result<bool> {
        crate::decide::check_loss_evidence(evidence)?;
        let log = self.log(db);
        let evidence = crate::decide::log_evidence(evidence);
        match log.hidden_restore(&evidence).await? {
            rtdb_log::HiddenRestore::Settles => return Ok(false),
            rtdb_log::HiddenRestore::Unproven { refusal: Refusal::UnprovenLoss | Refusal::InvalidFence, segment } => {
                return Err(crate::decide::loss_unproven(&db.to_string(), db, &segment.genesis));
            }
            rtdb_log::HiddenRestore::Unproven { refusal, .. } => return Err(log_error(refusal)),
            rtdb_log::HiddenRestore::Lost(_) => {}
        }
        // The writer judges the segment again before it writes anything.
        self.databases.reader_database(DatabaseId::from(db.0)).await?.give_up_lost_restore(&log, evidence).await
    }

    /// Gives up the restore `retry_digest` of `db`, which was refused for good, under the caller's turn. `false` when the head
    /// is hidden or not parked, and nothing is written then.
    pub async fn give_up_refused_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<bool> {
        self.databases.reader_database(DatabaseId::from(db.0)).await?.give_up_refused_restore(&self.log(db), retry_digest).await
    }

    /// The head a restore would replace. While a restore is pending that head is its parked base, which a reader may see
    /// and nobody may write.
    pub async fn restore_basis(&self, db: Db) -> Result<HeadView> {
        let log = self.log(db);
        let observed = match log.scoped_heads() {
            Some(registers) => registers.observe_restore_basis(&log.db).await,
            None => log.observe_head().await,
        }.map_err(log_error)?;
        rtdb_log::checked_head(&log, &observed.head.value)?;
        Ok(HeadView {
            version: observed.head.version.0,
            position: rtdb_value::coord::Lsn(observed.head.value.recorded().0),
            time_micros: observed.cut.time_micros,
            writer_epoch: observed.writer_epoch.0,
            standing: Standing::read_live(&log, &observed.head).await?,
        })
    }

    /// Reads the recorded restore receipt (including its cut proof and marker seal) for `retry_digest`, if
    /// storage already recorded that restore for `db`.
    pub async fn recorded_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<(Option<Db>, RestoreReceipt)>> {
        let port = AnswerPort { seats: self, db, retry_digest, stamp: None, rewind: None };
        let Ok((end, port)) = drive(lent(answer_run::begin(), port), |(ask, mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(answer_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        let recorded = match end {
            Ok(answer_run::Shown::Nothing) => return Ok(None),
            Ok(answer_run::Shown::Stamp) => {
                let recorded = port.stamp.ok_or_else(astray)?;
                return Ok(Some((None, self.stamped_receipt(db, &recorded))));
            }
            Ok(answer_run::Shown::Rewind) => port.rewind.ok_or_else(astray)?,
            Err(answer_run::Refusal::Failed(error)) => return Err(error),
            Err(answer_run::Refusal::Stray) => return Err(astray()),
        };
        rewound_receipt(recorded).map(Some)
    }

    /// The receipt of a restore that stamped the head of `db` where it stood.
    fn stamped_receipt(&self, db: Db, recorded: &rtdb_writer::RecordedHeadRestore) -> RestoreReceipt {
        let scope = ServingScope {
            r#ref: ScopeRef { database_id: db, writer_epoch: recorded.serving_epoch },
            pool: self.pool.clone(),
            cell: self.cell.clone(),
        };
        RestoreReceipt {
            predecessor: scope.clone(), successor: scope, restored: None,
            marker_home_lsn: Some(rtdb_value::coord::Lsn(recorded.at)),
        }
    }

    /// Brings the pool's timers and fired entries in step with the restored head. The restore is answered only after it.
    async fn reconcile_restored_row_deadlines(&self, db: Db) -> Result<()> {
        use rtdb_cell_due::due_runner::row_deadlines::{StoredCopies, reconcile_restored};
        use rtdb_log::deadline::RowDeadlineHead;

        let log = self.log(db);
        let stored = StoredCopies::list(&self.registers, &self.pool, db).await?;
        let head = log.head().await.map_err(log_error)?;
        if let RowDeadlineHead::Open(roots) = log.read_row_deadline_head(&head).await.map_err(log_error)? {
            // A writer that opened the database since arms a timer before the head names it.
            let stored = if RowDeadlineHead::from_head(&head).is_ok() { stored } else { StoredCopies::default() };
            reconcile_restored(
                &self.registers,
                &self.pool,
                &log,
                &stored,
                roots,
                self.node.as_str(),
                &self.databases.opener().settings().memory,
            )
            .await?;
        }
        Ok(())
    }

    pub(in crate::lifecycle) async fn kept_seal(&self, db: Db, named: Option<EvidenceDigest>) -> Result<Option<KeptSeal>> {
        crate::kept_seal::read(&self.log(db), named).await
    }

    pub(in crate::lifecycle) async fn resume_cut(
        &self, db: Db, expected_version: u64, fence: SuspensionCut, fence_sealed: Option<EvidenceDigest>,
    ) -> Result<crate::lifecycle::acts::ResumeCut> {
        let log = self.log(db);
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        log.require_not_moving(&observed.head).await.map_err(log_error)?;
        if !restore_step::is_still_parked(observed.head.version.0, expected_version, matches!(&observed.head.value, Head::Sealed { .. })) {
            return Err(head_moved(db, "the parked suspension changed before Resume"));
        }
        let at = observed.head.value.recorded();
        let parked = ParkedCut {
            head_position: at.0, head_version: expected_version,
            time_micros: observed.cut.time_micros, frame_digest: observed.cut.frame_digest,
        };
        // The receipt of the Resume carries this seal, so a Resume that nobody could answer is not selected.
        self.kept_seal(db, fence_sealed).await?;
        // Only an erase moves the head past the fence. Without one, the seal the suspension kept is the seal of this cut.
        let (cut, sealed) = if restore_step::keeps_fence(at.0, fence.head_position) {
            (parked.suspended_at(fence.cut_version), fence_sealed)
        } else {
            self.suspension_cut(db, &observed, parked, None).await?
        };
        if restore_step::lacks_seal(at.0, sealed.is_some()) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::TERMINAL_EVIDENCE_UNSETTLED, "The Resume cut has no exact seal"));
        }
        Ok(crate::lifecycle::acts::ResumeCut { cut, sealed })
    }

    /// The exact cut `db` restores to as of `as_of_micros`, read from a restore's pending basis if one stands,
    /// else from the head, with that head's writer epoch. Only a head this node may seal answers: an ended one
    /// has nothing to restore, and one another node writes is its writer's to restore.
    ///
    /// The cut holds every commit whose time is up to `as_of_micros`, whenever it is acknowledged: no later one can be granted such
    /// a time ([`instant_step`]). Where the history does not say so yet, the writer of a quiet database marks the time, and a parked
    /// head gets the fence that its next writer reads. It refuses `rtdb/basis-ahead` for a time that has not certainly passed, and
    /// where a writer has just written or none is seated to be asked. The caller asks again a moment later.
    pub async fn resolve_restore_time(&self, db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)> {
        let log = self.log(db);
        let mut marked = false;
        loop {
            let (observed, database) = self.open_restore_head(db, &log).await?;
            let (predecessor, census_floor) = database.applied_census_floor().await?;
            let last = predecessor.map(|time| time.0);
            let stand = if instant_step::instant_settled(last, as_of_micros, census_floor.0) {
                TimeStand::Settled
            } else {
                self.settle_restore_time(db, &log, &observed.head, last, as_of_micros, marked).await?
            };
            match stand {
                TimeStand::Settled =>
                    return Ok((observed.writer_epoch.0, database.resolve_restore_time(&log, observed, Timestamp(as_of_micros)).await?)),
                // The mark is a record of the log, so the head is read again and says itself what it promises.
                TimeStand::Marked => marked = true,
                TimeStand::Open => return Err(time_not_settled()),
            }
        }
    }

    /// Tries to settle `as_of_micros` behind the commit at `last`: by a mark of the idle writer, or by a fence at a parked head.
    async fn settle_restore_time(
        &self, db: Db, log: &DatabaseLog, head: &Versioned<Head>, last: Option<i64>, as_of_micros: i64, marked: bool,
    ) -> Result<TimeStand> {
        let now = rtdb_log::KeeperTime::new(log).witness().await?.lower();
        let floor = instant_step::settling_floor(as_of_micros, now.0).ok_or_else(time_not_settled)?;
        match restore_step::settling(matches!(head.value, Head::Open { .. }), marked) {
            Settling::Mark => {
                let Some(seat) = self.held(db) else { return Ok(TimeStand::Open) };
                let mark = seat.advance_idle_owner_time(Version(0), Version(u64::MAX)).await?;
                Ok(restore_step::after_mark(mark.is_some()))
            }
            Settling::Fence => {
                // The fence is durable before the head is looked at again, so whoever wakes the database reads it.
                let fence = self.records.advance_census_fence(&self.cell, db, floor).await?;
                let current = self.observe(db).await?.map(|current| current.head.version.0);
                if restore_step::has_moved(current, head.version.0) {
                    return Err(head_moved(db, "it was woken while its restore time was read"));
                }
                Ok(restore_step::after_fence(instant_step::instant_settled(last, as_of_micros, fence)))
            }
            Settling::Wait => Ok(TimeStand::Open),
        }
    }

    /// The head that a restore of `db` starts from, and a reader of it.
    async fn open_restore_head(&self, db: Db, log: &DatabaseLog) -> Result<(HeadObservation, rtdb_writer::WriterHandle)> {
        let observed = match log.scoped_heads() {
            Some(registers) => registers.observe_restore_basis(&log.db).await,
            None => log.observe_head().await,
        }.map_err(log_error)?;
        let head = &observed.head;
        rtdb_log::checked_head(log, &head.value)?;
        match decide::place(head, self.me, &self.pool)? {
            Place::Ended { .. } => return Err(ended(db)),
            Place::Writer(_) => {
                return Err(Anomaly::from_code(rtdb_attachment::errors::DATABASE_NOT_HELD, format!("{db}: another node writes it; its writer resolves its restore time")));
            }
            Place::Here | Place::Parked { .. } => {}
        }
        self.checked_restore_root(db, head).await?;
        let storage = self.databases.opener();
        let database = if matches!(source(&head.value), Source::Writer) {
            let buffers = storage.buffers();
            storage.reader_at_head(log.clone(), head.clone(), buffers.object_store().as_ref()).await?
        } else {
            storage.recorded_reader_at_head(log.clone(), head.clone()).await?
        };
        Ok((observed, database))
    }

    /// The readable floor and restorable range, read on the writer this node holds.
    pub async fn restore_points(&self, db: Db) -> Result<RestorePoints> {
        let (floor, window, range, last_commit) = self.writer_for(db)?.writer().restore_points().await?;
        Ok(RestorePoints {
            last_commit,
            readable_floor: ReadableFloor { system_time_micros: floor.0, history_window_secs: window.as_secs() },
            restorable: RestorableRange { from_micros: range.from.0, through_micros: range.through.0 },
        })
    }
}

/// The kept fork and the receipt of a recorded restore that rewound its database.
fn rewound_receipt(recorded: rtdb_writer::RecordedRestore) -> Result<(Option<Db>, RestoreReceipt)> {
    let restore = recorded.restore;
    let scope = restore
        .scope_change
        .ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::RESTORE_SCOPE, "The recorded restore has no scope transition"))?;
    let scope_db = Db(uuid::Uuid::from_bytes(scope.database));
    let at = |writer_epoch| ServingScope {
        r#ref: ScopeRef { database_id: scope_db, writer_epoch },
        pool: Pool::new(&scope.pool),
        cell: Cell::new(&scope.cell),
    };
    let proof = scope
        .proof
        .ok_or_else(|| Anomaly::from_code(rtdb_cell_registers::errors::RESTORE_SCOPE, "The recorded restore has no cut evidence"))?;
    let receipt = RestoreReceipt {
        predecessor: at(scope.predecessor_epoch),
        successor: at(scope.successor_epoch),
        restored: Some(RestoredCut {
            mark: rtdb_cell_records::restore_points::RestoreMark {
                cap: Version(restore.position),
                at: Version(restore.at),
                cap_time_micros: scope.cut_time_micros,
            },
            source_through: rtdb_value::coord::Lsn(restore.through),
            source_root: restore.root,
            proof,
            marker: recorded.marker,
            sealed_restore: recorded.sealed_restore,
        }),
        // A cold restore is one log's (SHARD-v2 R60 S7: the fields of a restore of shards stay absent).
        marker_home_lsn: None,
    };
    let kept = scope.kept_database.map(|bytes| Db(uuid::Uuid::from_bytes(bytes)));
    Ok((kept, receipt))
}

/// The standing of the parked `base` of `writer_epoch`, and the one of a restored head that replaces it. Every caller that
/// shows this restore computes the same answer, since nothing else goes in.
async fn restored_standing(log: &DatabaseLog, base: &Versioned<Head>, writer_epoch: WriterEpoch) -> Result<JudgedStanding> {
    let next = Standing::read_live(log, base).await?.after_restore(writer_epoch.0)?.map(|next| next.encode()).transpose()?;
    Ok(JudgedStanding { found: log.control_annex(base).await.map_err(log_error)?, next })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_cell_due::due_store::DueStore;
    use uuid::Uuid;
    use crate::{residency::Residency, test_support::hosted_cell::HostedCell};
    use super::super::movement::tests::TestDatabases;

    #[tokio::test]
    async fn a_restore_does_not_answer_over_timers_whose_head_it_cannot_read() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10))).with_scoped_heads();
        let db = Db(Uuid::from_u128(0x70a));
        cell.create(db.0).await;
        let seats = Seats::new(SeatsParts {
            cell: Cell::new("cell"),
            pool: Pool::new("pool"),
            node: NodeId::new("node-2"),
            me: [2; 32],
            own: cell.logs().observer_pool(),
            databases: Arc::new(TestDatabases::of(&cell)),
            registers: DueStore::in_memory(),
            residency: Arc::new(Residency::new(8, 4)),
        });
        seats.reconcile_restored_row_deadlines(db).await.expect("a readable head reconciles its timers");
        let unread = seats.reconcile_restored_row_deadlines(Db(Uuid::from_u128(0x70b))).await;
        assert!(unread.is_err(), "no head was read, so nothing is known of its timers");
    }
}
