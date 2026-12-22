//! Writer-side restore and resume cuts.

use super::*;
use crate::lifecycle::desk::HeadView;

impl Seats {
    pub(in crate::lifecycle) async fn restore_frontier(&self, db: Db, expected: HeadVersion) -> Result<RestoreFrontier> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        rtdb_log::head_annex::HeadAnnex::decode(&observed.head.annex).ok_or_else(|| log_error(Refusal::Corrupted))?;
        if observed.head.version != expected {
            return Err(head_moved(db, "the restore's recorded head changed"));
        }
        let cold = self.checked_restore_root(db, &observed.head.value).await?;
        let opener = self.databases.opener();
        let log = self.log(db);
        let reader = if matches!(&observed.head.value, Head::Hot { .. }) {
            // The awake register fixes the writer's opening boundary. Its
            // committed tail may have appended past that position without CAS.
            let buffers = opener.buffers();
            opener.reader_at_head(log, observed.head, buffers.object_store().as_ref()).await?
        } else {
            opener.recorded_reader_at_head(log, observed.head).await?
        };
        let applied = reader.applied_frontier().await?;
        let version = match cold {
            Some(ColdRoot::Fork(_)) => applied.inherited_birth_version.ok_or_else(|| {
                Anomaly::from_code(rtdb_writer::errors::RESTORE_EVIDENCE, "The fork birth has no inherited version")
            })?,
            _ => applied.version,
        };
        Ok(RestoreFrontier { version, last_commit: applied.cut.basis.version(), writer_epoch: WriterEpoch(observed.writer_epoch) })
    }

    pub(super) async fn checked_restore_root(&self, db: Db, head: &Head) -> Result<Option<ColdRoot>> {
        use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;

        let Some(image) = RootImage::of_cold_head(head) else { return Ok(None); };
        let cold = image.decode()?;
        if let ColdRoot::Root(_) = &cold {
            let buffers = self.databases.opener().buffers();
            let registered = RegisteredRetainedRoot::parked(buffers.object_store().as_ref(), db.0, &image).await?;
            return Ok(Some(ColdRoot::Root(registered.bind(&image)?)));
        }
        Ok(Some(cold))
    }

    /// Restores `db`, parked at `version`, to `target`: storage rewinds the cold cut and seals the
    /// restored head (`Cold{R} → Cold{R′}`), recording the scope change under `retry_digest` (carrying `kept`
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
        kept: Option<Db>,
        custody_edep: Option<u64>,
    ) -> Result<SealOutcome> {
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        if observed.head.version.0 != version {
            return Err(head_moved(db, format!("expected version {version}, found {}", observed.head.version.0)));
        }
        if !matches!(observed.head.value, Head::Cold(..)) {
            return Err(Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, format!("{db} is not parked; its writer parks it first")));
        }
        let log = self.log(db);
        let standing = restored_standing(&log, &observed.head, observed.writer_epoch).await?;
        if admitted.database() != db.0.as_u128() || admitted.ends_suspension() != standing.is_some() {
            return Err(head_moved(db, "the standing that admitted the restore changed"));
        }
        // The writer committed until its park, so the commits are judged again on the head that the restore replaces.
        let last_commit = self.restore_frontier(db, HeadVersion(version)).await?.last_commit;
        if !admitted.covers(db.0.as_u128(), standing.is_some(), last_commit.0) {
            return Err(later_commit(db, last_commit));
        }
        // The writer compares a named time with the recorded one before it writes the restore record.
        let time_micros = match target.time_micros {
            Some(named) => Some(named),
            None => self.cut_time(db, Version(target.position)).await?,
        };
        let to = TerminalCut { time_micros, ..target };
        let successor_epoch = version.checked_add(1)
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::RESTORE_EPOCH, "The restore head version is exhausted"))?;
        let scope_change = RestoreScopeChange {
            database: db.0.into_bytes(),
            retry_digest,
            predecessor_epoch: observed.writer_epoch,
            successor_epoch,
            pool: self.pool.to_string(),
            cell: self.cell.to_string(),
            cut_time_micros: None,
            proof: None,
            kept_database: kept.map(|k| k.0.into_bytes()),
        };
        let reader = self.databases.reader_database(DatabaseId::from(db.0)).await?;
        let (head, restored) = reader.restore_cold_cut(&log, to, HeadVersion(version), scope_change, custody_edep, standing).await?;
        if restored.is_some() {
            self.reconcile_restored_row_deadlines(db).await?;
            self.arm_restored_row_expiry(db).await?;
        }
        let after = self.observe(db).await?.ok_or_else(no_head)?;
        Ok(SealOutcome::Sealed { version: head.version.0, lsn: head.value.recorded().0, writer_epoch: after.writer_epoch })
    }

    /// Ends a restore that another caller left pending on `db`'s parked head, under the caller's turn. The first look costs
    /// one register read and settles every mark but a recorded one, whose exposure and timers are finished here.
    pub async fn settle_standing_restore(&self, db: Db) -> Result<()> {
        let log = self.log(db);
        if log.end_unrecorded_restore().await?.is_none() { return Ok(()); }
        // The order was admitted before its record. Its parked base alone says whether the restored head ends a suspension.
        let base = match &log.scoped_heads {
            Some(registers) => registers.observe_restore_basis(&log.db).await,
            None => log.observe_head().await,
        }.map_err(log_error)?;
        let standing = restored_standing(&log, &base.head, base.writer_epoch).await?;
        let reader = self.databases.reader_database(DatabaseId::from(db.0)).await?;
        if reader.settle_standing_restore(&log, standing).await?.is_some() {
            self.reconcile_restored_row_deadlines(db).await?;
            self.arm_restored_row_expiry(db).await?;
        }
        Ok(())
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

    /// The head a restore would replace. While a restore is pending that head is its parked base, which a reader may see
    /// and nobody may write.
    pub async fn restore_basis(&self, db: Db) -> Result<HeadView> {
        let log = self.log(db);
        let observed = match &log.scoped_heads {
            Some(registers) => registers.observe_restore_basis(&log.db).await,
            None => log.observe_head().await,
        }.map_err(log_error)?;
        rtdb_log::checked_head(&log, &observed.head.value)?;
        Ok(HeadView {
            version: observed.head.version.0,
            position: observed.head.value.recorded().0,
            time_micros: observed.cut.time_micros,
            writer_epoch: observed.writer_epoch,
            standing: Standing::read_live(&log, &observed.head).await?,
        })
    }

    /// Reads the recorded restore receipt (including its cut proof and marker seal) for `retry_digest`, if
    /// storage already recorded that restore for `db`.
    pub async fn recorded_restore(&self, db: Db, retry_digest: [u8; 32]) -> Result<Option<(Option<Db>, RestoreReceipt)>> {
        let reader = self.databases.reader_database(DatabaseId::from(db.0)).await?;
        if let Some(recorded) = reader.recorded_stamped_head(self.log(db), retry_digest).await? {
            let scope = ServingScope {
                r#ref: ScopeRef { database_id: db, writer_epoch: recorded.serving_epoch },
                pool: self.pool.clone(),
                cell: self.cell.clone(),
            };
            return Ok(Some((None, RestoreReceipt {
                predecessor: scope.clone(), successor: scope, restored: None,
                marker_home_lsn: Some(rtdb_value::coord::Lsn(recorded.at)),
            })));
        }
        let Some(recorded) = reader.recorded_restore(self.log(db), retry_digest).await? else {
            return Ok(None);
        };
        let local = self.log(db);
        // An earlier attempt can have stopped between the restored head and its timers. A head that cannot be read now says
        // nothing of them, so the retry fails and asks again. Only an ended, removed or moved database owes no timer here.
        let serves = match local.head().await {
            Ok(head) => head.pool == local.db.pool && !matches!(head.value, Head::End { .. }),
            Err(Refusal::NotFound) => false,
            Err(error) => return Err(log_error(error)),
        };
        if serves {
            self.reconcile_restored_row_deadlines(db).await?;
            self.arm_restored_row_expiry(db).await?;
        }
        let restore = recorded.restore;
        let scope = restore
            .scope_change
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::RESTORE_SCOPE, "The recorded restore has no scope transition"))?;
        let scope_db = Db(uuid::Uuid::from_bytes(scope.database));
        let at = |writer_epoch| ServingScope {
            r#ref: ScopeRef { database_id: scope_db, writer_epoch },
            pool: Pool::new(&scope.pool),
            cell: Cell::new(&scope.cell),
        };
        let proof = scope
            .proof
            .ok_or_else(|| Anomaly::from_code(rtdb_cell_records::errors::RESTORE_SCOPE, "The recorded restore has no cut evidence"))?;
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
        Ok(Some((kept, receipt)))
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
                db,
                &stored,
                roots,
                self.node.as_str(),
                &self.databases.opener().settings().memory,
            )
            .await?;
        }
        Ok(())
    }

    async fn arm_restored_row_expiry(&self, db: Db) -> Result<()> {
        let due = self.derive(db, Disposition::Parked).await?;
        self.arm_row_expiry(db, &due).await
    }

    pub(super) async fn arm_row_expiry(&self, db: Db, set: &DueSet) -> Result<()> {
        if let Some(expiry) = rtdb_cell_due::due::due_commit(set).into_iter().find(|due| due.kind == DueKind::RowExpiry) {
            let marker = DueMarker::of_db(self.pool.clone(), expiry.at, DueKind::RowExpiry, db);
            self.registers.timers().arm(&marker, self.node.as_str()).await?;
        }
        Ok(())
    }

    pub(in crate::lifecycle) async fn resume_cut(
        &self, db: Db, expected_version: u64, fence: SuspensionCut, fence_sealed: Option<&[u8]>,
    ) -> Result<crate::lifecycle::acts::ResumeCut> {
        let log = self.log(db);
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        log.require_not_moving(&observed.head).await.map_err(log_error)?;
        if observed.head.version.0 != expected_version || !matches!(&observed.head.value, Head::Cold(_)) {
            return Err(head_moved(db, "the parked suspension changed before Resume"));
        }
        let at = observed.head.value.recorded();
        // Only an erase moves the head past the fence. Without one, the seal the suspension kept is the seal of this cut.
        let sealed = if at.0 == fence.head_position {
            fence_sealed.map(<[u8]>::to_vec)
        } else {
            self.cut_seal_at_observation(db, &log, &observed, at).await?.and_then(|seal| seal.bytes())
        };
        if at.0 != 0 && sealed.is_none() {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::TERMINAL_EVIDENCE_UNSETTLED, "The Resume cut has no exact seal"));
        }
        Ok(crate::lifecycle::acts::ResumeCut {
            cut: SuspensionCut {
                head_position: at.0, head_version: expected_version,
                time_micros: observed.cut.time_micros, frame_digest: observed.cut.frame_digest,
            },
            sealed,
        })
    }

    /// The exact cut `db` restores to as of `as_of_micros`, read from a restore's pending basis if one stands,
    /// else from the head, with that head's writer epoch. Only a head this node may seal answers: an ended one
    /// has nothing to restore, and one another node writes is its writer's to restore.
    pub async fn resolve_restore_time(&self, db: Db, as_of_micros: i64) -> Result<(u64, TerminalCut)> {
        let log = self.log(db);
        let observed = match &log.scoped_heads {
            Some(registers) => registers.observe_restore_basis(&log.db).await,
            None => log.observe_head().await,
        }.map_err(log_error)?;
        let head = &observed.head;
        rtdb_log::checked_head(&log, &head.value)?;
        match decide::place(head, self.me, &self.pool) {
            Place::Ended { .. } => return Err(ended(db)),
            Place::Writer(_) => {
                return Err(Anomaly::from_code(rtdb_database::errors::DATABASE_NOT_HELD, format!("{db}: another node writes it; its writer resolves its restore time")));
            }
            Place::Here | Place::Parked { .. } => {}
        }
        self.checked_restore_root(db, &head.value).await?;
        let storage = self.databases.opener();
        let database = if matches!(head.value, Head::Hot { .. }) {
            let buffers = storage.buffers();
            storage.reader_at_head(log.clone(), head.clone(), buffers.object_store().as_ref()).await?
        } else {
            storage.recorded_reader_at_head(log.clone(), head.clone()).await?
        };
        Ok((observed.writer_epoch, database.resolve_restore_time(&log, observed, Timestamp(as_of_micros)).await?))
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

/// The standing bytes of a restored head that replaces the parked `base` of `writer_epoch`. `None` keeps the standing of the
/// base. Every caller that shows this restore computes the same answer, since nothing else goes in.
async fn restored_standing(log: &DatabaseLog, base: &Versioned<Head>, writer_epoch: u64) -> Result<Option<Bytes>> {
    Standing::read_live(log, base).await?.after_restore(writer_epoch)?.map(|next| next.encode()).transpose()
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
