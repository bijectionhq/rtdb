//! Restores in place, and the cuts that a Resume selects.

use super::*;
use rtdb_cell_registers::records::RetentionEdit;
use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;
use rtdb_log::StorageRefusal;
use rtdb_value::error::OutcomeEffect;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restore_step;

use restore_step::{Settling, TimeStand};

/// The order of a restore that was admitted over the parked database at `version`.
struct Ordered {
    version: u64,
    target: TerminalCut,
    admitted: AdmittedRestore,
    retry_digest: [u8; 32],
}

/// A commit can still be timed up to the asked time, so the state as of it is not known yet. Nothing here waits for it.
fn time_not_settled() -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::BASIS_AHEAD, "The asked time is not settled yet: a commit can still be timed up to it. Ask again in a second, or once that time has passed")
}

impl Seats {
    /// The last record of `db` and its last commit, at `expected`. The writer of this node answers for what it serves.
    pub(in crate::lifecycle) async fn restore_frontier(&self, db: Db, expected: u64) -> Result<RestoreFrontier> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        if observed.version() != expected || observed.record.value.loss().is_some() {
            return Err(head_moved(db, "the database changed since its restore was judged"));
        }
        let applied = match self.held(db) {
            Some(seat) if self.names_tenure(&observed, &seat).is_some() => seat.writer().applied_frontier().await?,
            _ => self.reader_of(&observed).await?.applied_frontier().await?,
        };
        let version = match self.checked_restore_root(&observed).await? {
            Some(ColdRoot::Fork(_)) => applied.inherited_birth_version.ok_or_else(|| {
                Anomaly::from_code(rtdb_writer::errors::RESTORE_EVIDENCE, "The fork birth has no inherited version")
            })?,
            Some(ColdRoot::Root(_) | ColdRoot::Empty { .. } | ColdRoot::Imported(_)) | None => applied.version,
        };
        Ok(RestoreFrontier { version, last_commit: applied.cut.basis.version(), writer_epoch: WriterEpoch(observed.writer_epoch()) })
    }

    /// The root that a parked log stands on, which has to be registered. `None` where the log is not parked, or has no root yet.
    pub(super) async fn checked_restore_root(&self, observed: &Observed) -> Result<Option<ColdRoot>> {
        if !observed.is_parked() { return Ok(None); }
        let db = observed.db.0;
        let Some(root) = self.own.log.durable_root(DatabaseId::from(db)).await.map_err(StorageRefusal::anomaly)? else { return Ok(None) };
        let Some(image) = self.databases.opener().parent_roots().image_of_root(db, &root).await? else { return Ok(None) };
        let cold = image.decode()?;
        if let ColdRoot::Root(_) = &cold {
            let buffers = self.databases.opener().buffers();
            let registered = RegisteredRetainedRoot::parked(buffers.object_store().as_ref(), db, &image).await?;
            return Ok(Some(ColdRoot::Root(registered.bind(&image)?)));
        }
        Ok(Some(cold))
    }

    /// Restores `db`, parked at `version`, to `target`, and parks it again. A writer opened for this act alone commits the restore,
    /// whose record carries the scope change under `retry_digest`, so a retry finds the restore and its proof. The park ends the
    /// suspension that the restore rests on ([`Observed::is_restored_over_suspension`]).
    pub async fn restore(
        &self, db: Db, version: u64, target: TerminalCut, admitted: AdmittedRestore, retry_digest: [u8; 32],
    ) -> Result<SealOutcome> {
        let before = self.observe(db).await?.ok_or_else(no_head)?;
        before.record.value.require_not_moving()?;
        if before.version() != version { return Err(head_moved(db, format!("expected version {version}, found {}", before.version()))); }
        if !before.is_parked() {
            return Err(Anomaly::from_code(rtdb_history::attachment::errors::DATABASE_NOT_HELD, format!("{db} is not parked; its writer parks it first")));
        }
        let epoch = match crate::lifecycle::aside(self.seat(db, version, Permit::Own)).await? {
            SealOutcome::Sealed { writer_epoch, .. } => writer_epoch,
            faulted @ SealOutcome::Equivocated(_) => return Ok(faulted),
        };
        let order = Ordered { version, target, admitted, retry_digest };
        let restored = self.commit_restore(&before, epoch, order).await;
        // The writer was opened for this act alone, so it parks whatever came of it. Without its park the next act finds the log.
        let parked = match &restored {
            Ok(_) => self.park(db).await,
            Err(_) => crate::lifecycle::aside(self.park(db)).await,
        };
        let marker = restored?;
        let parked = parked?;
        Ok(SealOutcome::Sealed { version: parked.version, lsn: marker.0, writer_epoch: epoch })
    }

    /// Commits the restore on the writer of `epoch`, and answers the position of its record.
    async fn commit_restore(&self, before: &Observed, epoch: u64, order: Ordered) -> Result<Lsn> {
        let (db, Ordered { version, mut target, admitted, retry_digest }) = (before.db, order);
        let seat = self.writer_for(db)?;
        let ends = parking::after_restore(&before.standing, epoch)?.is_some();
        // The former writer committed until its park, so the commits are judged again on the log that the restore goes to.
        let last_commit = seat.writer().applied_frontier().await?.cut.basis.version();
        let database = db.0.as_u128();
        match restore_step::recheck(admitted.covers(database, ends, last_commit.0), admitted.covers_scope(database, ends)) {
            restore_step::Recheck::Commit => {}
            restore_step::Recheck::LaterCommit => return Err(later_commit(db, last_commit)),
            restore_step::Recheck::Moved => {
                return Err(head_moved(db, format!("the standing that admitted the restore at version {version} changed")));
            }
        }
        if target.time_micros.is_none() { target.time_micros = self.cut_time(db, Version(target.position)).await?; }
        let scope = RestoreScopeChange {
            database: db.0.into_bytes(),
            retry_digest,
            predecessor_epoch: before.writer_epoch(),
            successor_epoch: epoch,
            pool: self.pool.to_string(),
            cell: self.cell.to_string(),
            cut_time_micros: None,
            proof: None,
        };
        // The writer marks every refusal behind a record, and every refusal where one can stand. A lost answer is open by its kind.
        let recorded = own_write(seat.writer().restore_cut(target, scope),
            |answer| matches!(answer, Err(refused) if refused.effect() == OutcomeEffect::NotApplied)).await?;
        // A record of the writer's own can stand between the root that the restore names and the record of the restore.
        recorded.marker_position()
    }

    /// Ends the suspension of a database whose restore was committed and whose writer did not live to say so. Every order that
    /// reads the standing asks for this first, under its turn.
    pub async fn settle_standing_restore(&self, db: Db) -> Result<()> {
        let Some(observed) = self.observe(db).await? else { return Ok(()) };
        if !observed.is_restored_over_suspension() { return Ok(()); }
        if self.held(db).is_some() { return self.park(db).await.map(drop); }
        // While another writer has the log, its park ends the suspension.
        if !observed.is_parked() { return Ok(()); }
        let Some(next) = observed.standing.after_restore(observed.writer_epoch().saturating_sub(1))? else { return Ok(()) };
        match self.records.replace_standing(&self.cell, &observed.record, &next).await? {
            CasOutcome::Applied(_) => Ok(()),
            CasOutcome::Conflict => Err(head_moved(db, "another write came before the end of the restored suspension")),
        }
    }

    /// Records that the restore `retry_digest` of `db` was refused for good, under the caller's turn. `false` where another writer
    /// has the log, which could still commit it, and nothing is written then.
    pub async fn give_up_refused_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<bool> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        let ours = self.held(db).map(|seat| self.names_tenure(&observed, &seat).is_some());
        if !restore_step::may_give_up(ours, observed.is_parked()) { return Ok(false); }
        let written = self.records.retain(&self.cell, &observed.record, RetentionEdit::GiveUpRestore { retry: retry_digest }).await?;
        Ok(!matches!(written, rtdb_cell_registers::records::Recorded::Written(CasOutcome::Conflict)))
    }

    /// The receipt of the restore `retry_digest` of `db`, with its proof, if its record is committed.
    pub async fn recorded_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<RestoreReceipt>> {
        let reader = self.databases.reader_database(DatabaseId::from(db.0)).await?;
        reader.recorded_restore(retry_digest).await?.map(rewound_receipt).transpose()
    }

    pub(in crate::lifecycle) async fn resume_cut(
        &self, db: Db, expected_version: u64, fence: SuspensionCut, fence_sealed: Option<rtdb_cell_registers::standing::EvidenceDigest>,
    ) -> Result<crate::lifecycle::acts::ResumeCut> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        observed.record.value.require_not_moving()?;
        if !restore_step::is_still_parked(observed.version(), expected_version, observed.is_parked()) {
            return Err(head_moved(db, "the parked suspension changed before Resume"));
        }
        let through = observed.position(&self.own).await?;
        // The receipt of the Resume carries this receipt, so a Resume that nobody could answer is not selected.
        crate::kept_seal::read(&self.records, &self.cell, db, fence_sealed).await?;
        // Only an erase moves the end past the fence. Without one, the receipt that the suspension kept is that of this cut.
        let (cut, sealed) = if restore_step::keeps_fence(through.0, fence.head_position) {
            (SuspensionCut { head_version: expected_version, ..fence }, fence_sealed)
        } else {
            let sealed = self.keep_receipt(db, observed.writer_epoch(), through, None).await?;
            let end = self.parked_record(&observed, through).await?;
            (self.suspension_cut(through, expected_version, end, sealed)?, sealed)
        };
        if restore_step::lacks_seal(through.0, sealed.is_some()) { return Err(super::evidence::no_receipt()); }
        Ok(crate::lifecycle::acts::ResumeCut { cut, sealed })
    }

    /// The exact cut that `db` restores to as of `as_of_micros`, with the epoch of its last writer. An ended database has nothing
    /// to restore, and one that another node writes is its writer's to restore.
    ///
    /// The cut holds every commit whose time is up to `as_of_micros`, whenever it is acknowledged: no later one can be granted such
    /// a time ([`instant_step`]). Where the history does not say so yet, the writer of a quiet database marks the time, and a parked
    /// one gets the fence that its next writer reads. It refuses `rtdb/basis-ahead` for a time that has not certainly passed, and
    /// where a writer has just written or none is seated to be asked. The caller asks again a moment later.
    pub async fn resolve_restore_time(&self, db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)> {
        let mut marked = false;
        loop {
            let observed = self.observe_for_restore(db).await?;
            self.checked_restore_root(&observed).await?;
            let database = self.reader_of(&observed).await?;
            let (predecessor, census_floor) = database.applied_census_floor().await?;
            let last = predecessor.map(|time| time.0);
            let stand = if instant_step::instant_settled(last, as_of_micros, census_floor.0) {
                TimeStand::Settled
            } else {
                self.settle_restore_time(&observed, last, as_of_micros, marked).await?
            };
            match stand {
                TimeStand::Settled =>
                    return Ok((observed.writer_epoch(), database.resolve_restore_time(Timestamp(as_of_micros)).await?)),
                // The mark is a record of the log, so the log is read again and says itself what it promises.
                TimeStand::Marked => marked = true,
                TimeStand::Open => return Err(time_not_settled()),
            }
        }
    }

    /// Tries to settle `as_of_micros` behind the commit at `last`: by a mark of the idle writer, or by a fence for a parked log.
    async fn settle_restore_time(
        &self, observed: &Observed, last: Option<i64>, as_of_micros: i64, marked: bool,
    ) -> Result<TimeStand> {
        let db = observed.db;
        let now = self.own.log.time_window().await?.lower();
        let floor = instant_step::settling_floor(as_of_micros, now.bound_us()).ok_or_else(time_not_settled)?;
        match restore_step::settling(!observed.is_parked(), marked) {
            Settling::Mark => {
                let Some(seat) = self.held(db) else { return Ok(TimeStand::Open) };
                let mark = seat.advance_idle_owner_time(Version(0), Version(u64::MAX)).await?;
                Ok(restore_step::after_mark(mark.is_some()))
            }
            Settling::Fence => {
                // The fence is durable before the record is looked at again, so whoever wakes the database reads it.
                let fence = self.records.advance_restore_time_fence(&self.cell, db, floor).await?;
                let current = self.observe(db).await?.filter(Observed::is_parked).map(|current| current.version());
                if restore_step::has_moved(current, observed.version()) {
                    return Err(head_moved(db, "it was woken while its restore time was read"));
                }
                Ok(restore_step::after_fence(instant_step::instant_settled(last, as_of_micros, fence)))
            }
            Settling::Wait => Ok(TimeStand::Open),
        }
    }

    /// The database that a restore starts from, which this node may write.
    async fn observe_for_restore(&self, db: Db) -> Result<Observed> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        observed.record.value.require_not_moving()?;
        match decide::place(&observed, &self.me) {
            Some(Place::Here | Place::Parked { .. } | Place::Unseated { .. }) => Ok(observed),
            Some(Place::Ended { .. }) => Err(ended(db)),
            Some(Place::Writer(_)) => Err(Anomaly::from_code(rtdb_history::attachment::errors::DATABASE_NOT_HELD,
                format!("{db}: another node writes it; its writer resolves its restore time"))),
            None => Err(self.records.departure(&self.cell, &self.pool, db, observed.life()).await?.refusal()),
        }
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

/// The receipt of a recorded restore that rewound its database.
fn rewound_receipt(recorded: rtdb_writer::RecordedRestore) -> Result<RestoreReceipt> {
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
            source_through: rtdb_storage_encoding::coord::Lsn(restore.through),
            source_root: restore.root,
            proof,
            marker: recorded.marker,
            sealed_restore: recorded.sealed_restore,
        }),
    };
    Ok(receipt)
}
