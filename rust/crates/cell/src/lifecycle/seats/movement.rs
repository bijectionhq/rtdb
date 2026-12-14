//! Fences and hands off a writer during a pool move.

use super::*;

impl Seats {
    /// The old writer's half of a planned move: the node stops answering for `db`, its writer stops, drains, fences
    /// its own segment (a writer may fence it at any time, S1) and withdraws, and is released. The head stays
    /// `Hot{me}` over a fenced segment: a seal installs only the sealer's own key, so the successor seals it to itself
    /// (a takeover). A writer storage withdrew already (an append failed) is fenced through the head, if it still names
    /// this node. Answers whether this node held a writer to fence.
    pub async fn fence_for_move(&self, db: Db) -> Result<bool> {
        let Some(serving) = self.held(db) else { return Ok(false) };
        self.residency.stop_serving(db).await;
        let fenced = match serving.fence_for_move().await {
            Ok(_) => Ok(()),
            Err(error) => match self.observe(db).await? {
                Some(observed) if matches!(&observed.head.value, Head::Hot { writer, .. } if *writer == self.me) => {
                    let segment = observed.head.value.segment()
                        .ok_or_else(|| Anomaly::from_code(crate::errors::MOVE_SEGMENT, "A Hot head names no segment"))?;
                    // Fencing is idempotent: an unknown outcome is this move's refusal, and its retry fences again.
                    self.own.maintenance.fence(&segment).await.map(drop).map_err(|fenced| {
                        tracing::debug!(target: "rtdb_multi::cell", %db, code = %error.code.name, "fence_for_move failed; fenced through the head");
                        write_error(fenced)
                    })
                }
                // The head moved away already: nothing of this node's is left to fence.
                _ => Ok(()),
            },
        };
        self.release(db).await;
        fenced.map(|()| true)
    }

    /// Pulls a parked source head after staging the destination's due and owner records.
    pub async fn adopt(
        &self, db: Db, expected_version: u64, from: &Pool, authority: &MoveAuthority, pools: Arc<dyn crate::PoolLogs>,
    ) -> Result<SealOutcome> {
        let from_log = pools.of(from).await?.database(db.0);
        let log = self.log(db);
        if !from_log.db.same_database(&log.db) || from_log.db.pool == log.db.pool {
            return Err(log_error(Refusal::InvalidBasis));
        }
        let old = from_log.observe_head().await.map_err(log_error)?;
        rtdb_log::checked_head(&from_log, &old.head.value)?;
        let records = self.registers.control_records();
        let guard = MoveGuard {
            records: &records, cell: &self.cell, database: db, from, to: &self.pool,
            authority, phase: MovePhase::Adopt,
        };
        guard.check().await?;
        let (fence, step) = MoveFence::open(&from_log, &old).await?
            .ok_or_else(|| head_moved(db, "the prepared Move is unavailable"))?;
        fence.require_order(from, &self.pool, authority)?;
        if fence.cut.head_version != expected_version {
            return Err(head_moved(db, "the move's source head changed"));
        }
        let adopted_version = expected_version.checked_add(1).ok_or_else(|| log_error(Refusal::Exhausted))?;
        if step == MoveStep::Adopted {
            return Ok(SealOutcome::Sealed {
                version: old.head.version.0,
                lsn: fence.cut.head_position,
                writer_epoch: old.writer_epoch,
            });
        }
        let rtdb_log::deadline::RowDeadlineHead::Open(roots) =
            rtdb_log::deadline::RowDeadlineHead::from_head(&old.head).map_err(log_error)?
        else {
            return Err(log_error(Refusal::InvalidBasis));
        };
        let MoveMembership { inherited_version, read } = self.move_membership(&from_log, &old.head).await?;
        if log.scoped_heads.is_some() {
            let floor = rtdb_log::restorable_floor::RestorableFloor::from_head(&old.head).map_err(log_error)?;
            let floor_frame = if floor.position > 0 {
                let storage = self.databases.opener();
                let history = crate::seal_history::SealHistory::new(
                    Arc::clone(storage.buffers().object_store()), storage.domain_name().to_owned(),
                );
                Some(crate::head_evidence::exact_floor_frame(
                    read.as_ref(), &from_log, &old, Some(&history), Version(floor.position),
                ).await?)
            } else {
                None
            };
            old.verify_move_evidence(&from_log.db, inherited_version, self.birth_origin(db).await?, floor_frame.as_ref())?;
        }
        let timers = self.registers.timers();
        timers.stage_database_move(&guard, db).await?;
        crate::due_runner::row_deadlines::stage_move(&self.registers, &guard, roots, self.node.as_str()).await?;
        self.registers.fired_dues().stage_database_move(&guard, db).await?;
        guard.check().await?;
        if let Err(error) = log.adopt_move_at(&old, fence.id()?).await
            && !matches!(&error, WriteError::Unknown(_) | WriteError::Definite(Refusal::HeadMoved { .. }))
        {
            return Err(write_error(error));
        }
        let adopted = log.observe_head().await.map_err(log_error)?;
        guard.check().await?;
        let selected = MoveFence::open(&log, &adopted).await?;
        if !matches!(selected, Some((ref opened, MoveStep::Adopted)) if opened.same_selection(&fence)
            && opened.selected_digest(&adopted.head)? == fence.selected_digest(&old.head)?)
            || adopted.last_seal.0 != adopted_version
        {
            return Err(head_moved(db, "this move's destination seal could not be opened"));
        }
        Ok(SealOutcome::Sealed {
            version: adopted.head.version.0, lsn: adopted.head.value.recorded().0, writer_epoch: adopted.writer_epoch,
        })
    }

    /// Opens the verified source checkpoint and its inherited version for adoption.
    async fn move_membership(&self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<MoveMembership> {
        let opener = self.databases.opener();
        let reader = match &head.value {
            Head::End { .. } => opener.sealed_reader_at_head(log.clone(), head.clone()).await?,
            Head::Cold(_) | Head::Hot { .. } => opener.recorded_reader_at_head(log.clone(), head.clone()).await?,
        };
        let read = opener.runtime(Arc::new(reader)).await?.read;
        let folded = read.applied_head().await?;
        crate::fences::require_move_cell(
            log.scope().cell.as_str(), self.own.scope.cell.as_str(), folded.meta.fence_floors(),
        )?;
        Ok(MoveMembership {
            read,
            inherited_version: folded.meta.inherited_birth_version(),
        })
    }

    /// §2.10-H.19 U7 (HC7): no fence instance outlives its issuer's End. An End of `db` is refused, retryable `hold-draining`, while
    /// its family's slot holds an instance `db` issued, as the first split is (H.15.8); its own `HoldFenceClose` due removes it.
    /// A database with no birth record has no family, so no slot. Disposal follows End, so no instance is ever adopted.
    pub(in crate::lifecycle) async fn require_hold_drained(&self, db: Db) -> Result<()> {
        use rtdb_unit_store::crypt::{lineage::hold_fence, lineage_secrets};

        let store = self.databases.opener().store();
        let family = match lineage_secrets::lineage_of(store.as_ref(), db.0).await {
            Ok(family) => family,
            Err(error) if error.code == rtdb_unit_store::errors::LINEAGE_UNRESOLVED => return Ok(()),
            Err(error) => return Err(error),
        };
        let slot = hold_fence::SlotRecord::current(store.as_ref(), family).await?;
        if slot.instances.iter().any(|instance| instance.identity.issuer == db.0) {
            return Err(hold_fence::hold_draining());
        }
        Ok(())
    }

    /// Selects the source cut in the keeper register before the destination can adopt it.
    pub(in crate::lifecycle) async fn prepare_pool_move(
        &self, db: Db, to: &Pool, authority: MoveAuthority, pools: Arc<dyn crate::PoolLogs>,
    ) -> Result<SealOutcome> {
        let log = self.log(db);
        pools.of(to).await?;
        let guard = MoveGuard {
            records: &self.records, cell: &self.cell, database: db, from: &self.pool,
            to, authority: &authority, phase: MovePhase::Adopt,
        };
        guard.check().await?;
        let observed = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        if let Some((fence, _)) = MoveFence::open(&log, &observed).await? {
            fence.require_order(&self.pool, to, &authority)?;
            return Ok(SealOutcome::Sealed {
                version: fence.cut.head_version, lsn: fence.cut.head_position, writer_epoch: observed.writer_epoch,
            });
        }
        if matches!(&observed.head.value, Head::End { .. }) { return Err(Anomaly::ended()); }
        if observed.head.pool != log.db.pool { return Err(head_moved(db, "the source does not own the keeper head")); }
        self.require_hold_drained(db).await?;
        let standing = Standing::read_live(&log, &observed.head).await?;
        standing.require_unquarantined(db)?;
        if matches!(standing, Standing::Live { service: Service::Resuming { .. }, .. }) {
            return Err(log_error(Refusal::Busy));
        }
        let writer_epoch = observed.writer_epoch;
        let cut = match &observed.head.value {
            Head::Hot { .. } => {
                let purpose = ParkPurpose::Move {
                    destination: to.clone(), authority, writer_epoch: observed.writer_epoch, standing,
                };
                self.park_for(db, purpose).await?
            }
            Head::Cold(_) => {
                let observed = if log.read_annex(&observed.head).await.map_err(log_error)?.row_deadline_append.is_some() {
                    let head = log.settle_row_deadline_append(observed.head).await.map_err(write_error)?;
                    let settled = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
                    if settled.head != head { return Err(head_moved(db, "the settled Move cut changed")); }
                    settled
                } else {
                    observed
                };
                guard.check().await?;
                let version = observed.head.version.0;
                let fence = MoveFence {
                    database: db, source: self.pool.clone(), destination: to.clone(), authority,
                    predecessor: version,
                    cut: SuspensionCut {
                        head_version: version.checked_add(1).ok_or_else(|| log_error(Refusal::Exhausted))?,
                        head_position: observed.head.value.recorded().0, time_micros: observed.cut.time_micros,
                        frame_digest: observed.cut.frame_digest,
                    },
                    standing, original_digest: None,
                };
                log.fence_parked_for_move(&observed, fence.id()?, fence.encode()?).await.map_err(write_error)?
            }
            Head::End { .. } => return Err(Anomaly::ended()),
        };
        Ok(SealOutcome::Sealed { version: cut.version.0, lsn: cut.value.recorded().0, writer_epoch })
    }

    /// Retires source dues and releases the freeze only after the selected route is published.
    pub(in crate::lifecycle) async fn retire_moved_dues(&self, guard: &MoveGuard<'_>, destination: &PoolLog) -> Result<()> {
        let db = guard.database;
        let destination = destination.database(db.0);
        guard.check().await?;
        let adopted = destination.observe_head().await.map_err(log_error)?;
        if adopted.head.pool != destination.db.pool { return Err(log_error(Refusal::Busy)); }
        let Some((fence, phase)) = MoveFence::open(&destination, &adopted).await? else {
            // Only matching publication can clear a selected adoption. A retry already passed cleanup.
            return Ok(());
        };
        fence.require_order(guard.from, guard.to, guard.authority)?;
        if phase != MoveStep::Adopted { return Err(log_error(Refusal::Busy)); }
        self.registers.timers().retire_database_move(guard, db).await?;
        self.registers.fired_dues().retire_database_move(guard, db).await?;
        let version = adopted.head.version.0.checked_add(1).ok_or_else(|| log_error(Refusal::Exhausted))?;
        let standing = fence.standing.step(rtdb_standing::StandingEvent::PoolMove { next_head_version: version })
            .map_err(rtdb_standing::StandingRefusal::into_anomaly)?;
        guard.check().await?;
        destination.finish_move(&adopted, fence.id()?, standing.encode()?).await.map_err(write_error)?;
        Ok(())
    }
}
