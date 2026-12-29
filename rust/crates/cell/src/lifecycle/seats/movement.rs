//! Hands a database over, to another writer of this pool or to another pool.
//!
//! The record of the database says which move is pending. The source parks the log and records the move, the destination takes
//! the log over and parks it again as it was, and the move is over once the source's queue is empty. No writer has the seat from
//! the record of the move to its end.

#[path = "movement_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod movement_step;

use std::convert::Infallible;

use super::leave_run::{self, Stance, Why};
use super::retire_run;
use super::*;
use crate::lifecycle::{OwnWrite, succession::retire_selection_step};
use crate::maintenance::selected_move::{AdoptedHead, SelectedMove};
use crate::maintenance::succession::OwedAtMove;
use movement_step::{LogAt, Take};
use rtdb_cell_registers::pool_logs::{PoolLogs, ScopedLog};
use rtdb_cell_registers::records::{PendingMove, Recorded};
use rtdb_effects::plan::drive;
use rtdb_log::{State, StorageRefusal, Writer};

type LeaveTold = leave_run::Told<Observed, Observed, SealOutcome, Anomaly>;
type RetireTold = retire_run::Told<Observed, Observed, Anomaly>;

/// Why the source of a move recorded nothing, or could not say.
fn leave_refusal(db: Db, unfinished: leave_run::Unfinished<Anomaly>) -> Anomaly {
    match unfinished {
        leave_run::Unfinished::Failed(error) => error,
        leave_run::Unfinished::Odd => crate::lifecycle::pool_heads::seal_unsettled(db),
        leave_run::Unfinished::Refused(why) => match why {
            Why::Ended => Anomaly::ended(),
            Why::Elsewhere => head_moved(db, "the source does not have the database"),
            Why::Quarantined => rtdb_cell_registers::standing::quarantined(db),
            Why::Retired => move_conflict(format!("The move of {db} was refused before it left its source")),
            Why::Resuming => Anomaly::from_code(rtdb_log::errors::LOG_BUSY, format!("{db} is resuming; retry the move")),
        },
    }
}

fn move_conflict(detail: String) -> Anomaly { Anomaly::from_code(rtdb_cell_registers::errors::MOVE_CONFLICT, detail) }

fn order_of(guard: &MoveGuard<'_>, through: u64) -> PendingMove {
    PendingMove {
        source: guard.source().clone(), destination: guard.destination().clone(), authority: guard.authority().clone(), through,
    }
}

impl Seats {
    /// Stops the held writer without a park and gives its seat up, for a successor that opens the log as it is. The answer names
    /// the record and the writer that the successor replaces. Where `target` names a tenure, the seat and the record have to be of
    /// it still, or nothing is stopped.
    pub async fn fence_for_move(&self, db: Db, target: crate::lifecycle::acts::MoveFenceTarget) -> Result<Option<Handed>> {
        let Some(seated) = self.residency.get(db).and_then(|tenancy| tenancy.held()) else {
            return match target.expected() {
                None => Ok(None),
                Some(_) => Err(head_moved(db, "the writer that this move is for is no longer held")),
            };
        };
        let epoch = target.expected().unwrap_or(seated.writer_epoch());
        let observed = self.observe(db).await?.ok_or_else(no_head)?;
        let stands = seated.writer_epoch() == epoch
            && self.names_tenure(&observed, &seated.seat).is_some_and(|serving| serving.holds(epoch));
        if !stands { return Err(head_moved(db, "another writer came before this one was handed over")); }
        let handed = Handed { version: observed.version(), last_writer: self.me };
        let stopped = seated.seat.withdraw().await;
        self.release(db).await;
        stopped.map_err(Anomaly::with_prior_use_unknown)?;
        Ok(Some(handed))
    }

    /// Takes the log over from the pool that parked it for the recorded move, parks it again as it was, and arms in this pool what
    /// the database owes. A retry goes on from where the log is. The move stays on record until the route is published and the
    /// source's queue is empty, and nobody is seated before.
    ///
    /// Where the move is refused meanwhile, the record names the source as the home of the database, and it takes the log back.
    pub async fn adopt(
        &self, db: Db, expected_version: u64, from: &Pool, authority: &MoveAuthority, pools: Arc<dyn PoolLogs>,
    ) -> Result<SealOutcome> {
        let guard = MoveGuard::new(&self.records, &self.cell, db, from, &self.pool, authority, MovePhase::Adopt);
        guard.check().await?;
        let record = self.records.read_standing(&self.cell, db).await?.ok_or_else(no_head)?.value;
        let pending = record.moving().filter(|held| held.is_order_of(&order_of(&guard, 0)))
            .ok_or_else(|| head_moved(db, "the prepared move is not on record"))?;
        if record.revision() != expected_version { return Err(head_moved(db, "the record of the move changed")); }
        let through = Lsn(pending.through);
        self.databases.opener().admit_write().await?;
        match movement_step::take(self.log_at(db).await?, through.0) {
            Take::Stands => {}
            Take::Refuse => return Err(move_conflict(format!("The log of {db} is not as its source parked it"))),
            Take::Reopen => {
                let writer = self.own.log.open_writer(DatabaseId::from(db.0)).ours().await.map_err(MutationError::anomaly)?;
                self.park_as_it_was(db, &writer, through).await?;
            }
            Take::Adopt => {
                // A writer that opened as the move was recorded, and got no seat, may have written above the parked end.
                let source = pools.of(from).await?;
                if source.log.tip(DatabaseId::from(db.0)).await.map_err(StorageRefusal::anomaly)? != through {
                    return Err(move_conflict(format!("The log of {db} went on after its source parked it")));
                }
                let writer = self.own.log.adopt(DatabaseId::from(db.0)).ours().await.map_err(MutationError::anomaly)?;
                self.park_as_it_was(db, &writer, through).await?;
            }
        }
        self.stage_moved_dues(&guard, pending.id()).await?;
        Ok(SealOutcome::Sealed { version: expected_version, lsn: through.0, writer_epoch: record.last_epoch() })
    }

    async fn log_at(&self, db: Db) -> Result<LogAt> {
        let state = self.own.log.state(DatabaseId::from(db.0)).await.map_err(StorageRefusal::anomaly)?;
        Ok(match state {
            None => LogAt::Source,
            Some(State::Writing(_)) => LogAt::Taken,
            Some(State::Parked { through, .. }) => LogAt::Parked { through: through.0 },
            Some(State::Closed { .. } | State::Lost { .. }) => LogAt::Over,
        })
    }

    /// Parks the log that this pool took over at the root that it was parked at. No writer opened on it, so nothing is above.
    async fn park_as_it_was(&self, db: Db, writer: &Writer, through: Lsn) -> Result<()> {
        let id = DatabaseId::from(db.0);
        let root = self.own.log.durable_root(id).await.map_err(StorageRefusal::anomaly)?
            .ok_or_else(|| move_conflict(format!("The log of {db} was parked without a root")))?;
        let tip = self.own.log.tip(id).await.map_err(StorageRefusal::anomaly)?;
        if !movement_step::is_as_parked(tip.0, root.cursor().through().0, through.0) {
            return Err(move_conflict(format!("The log of {db} went on after its source parked it")));
        }
        writer.park(through, root.digest()).ours().await.map_err(MutationError::anomaly)
    }

    /// Arms in this pool what the adopted database owes. The route is published, and the move taken off the record, only after
    /// this answered, so its dues and reads wait for it.
    async fn stage_moved_dues(&self, guard: &MoveGuard<'_>, id: uuid::Uuid) -> Result<()> {
        let db = guard.database();
        let head = AdoptedHead { records: &self.records, cell: &self.cell, log: &self.own, db, id };
        // The database is parked at a complete root, which holds all that it owes.
        let reader = self.databases.reader_database(DatabaseId::from(db.0)).await?;
        reader.load_newest_root().await?;
        let opener = self.databases.opener();
        let owed = OwedAtMove {
            set: reader.due_report(Disposition::Parked).await?.1,
            index_stages: reader.applied_index_stages(&opener.buffers(), &opener.settings().memory).await?,
        };
        crate::maintenance::succession::stage_move(
            &self.registers, &SelectedMove::new(guard, &head), &owed, self.node.as_str(),
        ).await
    }

    /// §2.10-H.19 U7 (HC7): no fence instance outlives its issuer's disposal. An End of `db` is refused, retryable `hold-draining`, while
    /// its family's slot holds an instance `db` issued, as the first split is (H.15.8); its own `HoldFenceClose` due removes it.
    /// A database with no birth record has no family, so no slot. The Drop of a quarantined database
    /// skips this check, and its disposal settles the instances before it destroys anything. No instance is ever adopted.
    pub(in crate::lifecycle) async fn require_hold_drained(&self, db: Db) -> Result<()> {
        use rtdb_unit_store::{lineage::fork_fence, birth_records};

        let store = self.databases.opener().store();
        let family = match birth_records::lineage_of(store.as_ref(), db.0).await {
            Ok(family) => family,
            Err(error) if error.code == rtdb_unit_store::errors::LINEAGE_UNRESOLVED => return Ok(()),
            Err(error) => return Err(error),
        };
        let slot = fork_fence::SlotRecord::current(store.as_ref(), family).await?;
        if slot.instances.iter().any(|instance| instance.identity.issuer == db.0) {
            return Err(fork_fence::fence_draining());
        }
        Ok(())
    }

    /// Parks the database and records its move to `to`, which the destination needs before it can take the log over.
    pub(in crate::lifecycle) async fn prepare_pool_move(
        &self, db: Db, to: &Pool, authority: MoveAuthority, pools: Arc<dyn PoolLogs>,
    ) -> Result<SealOutcome> {
        pools.of(to).await?;
        let guard = &MoveGuard::new(&self.records, &self.cell, db, &self.pool, to, &authority, MovePhase::Adopt);
        let port = |act| async move {
            Ok::<_, Infallible>(self.leave_act(guard, act).await.unwrap_or_else(leave_run::Told::Failed))
        };
        let Ok(end) = drive(leave_run::begin(), port).await;
        end.map_err(|unfinished| leave_refusal(db, unfinished))
    }

    /// Carries out one act by which the database leaves this pool.
    async fn leave_act(&self, guard: &MoveGuard<'_>, act: leave_run::Act<Observed, Observed>) -> Result<LeaveTold> {
        use leave_run::{Act, Told};

        let db = guard.database();
        Ok(match act {
            Act::Read => {
                guard.check().await?;
                let observed = self.observe(db).await?.ok_or_else(no_head)?;
                if let Some(held) = observed.record.value.moving() {
                    if !held.is_order_of(&order_of(guard, 0)) { return Err(move_conflict(format!("Another move holds {db}"))); }
                    return Ok(Told::Selected(SealOutcome::Sealed {
                        version: observed.version(), lsn: held.through, writer_epoch: observed.writer_epoch(),
                    }));
                }
                let place = movement_step::found_at(observed.standing.is_ended(), observed.left(), observed.is_parked());
                Told::Seen { place, head: observed }
            }
            Act::Weigh(observed) => {
                self.require_hold_drained(db).await?;
                let stance = Stance {
                    quarantined: observed.standing.is_quarantined(),
                    // The route can be released already.
                    retired: observed.standing.retired_move(order_of(guard, 0).id()),
                    resuming: observed.standing.is_resuming(),
                };
                Told::Weighed { stance, head: observed }
            }
            Act::Park(observed) => Told::Parked(self.park_to_leave(db, observed).await?),
            Act::Fence(observed) => {
                guard.check().await?;
                Told::Fenced(self.record_leaving(guard, &observed).await?)
            }
        })
    }

    /// Parks the log of a database that leaves. One that nobody has the seat of gets a writer for it first.
    async fn park_to_leave(&self, db: Db, observed: Observed) -> Result<Observed> {
        if self.held(db).is_none() { self.seat(db, observed.version(), Permit::Own).await?; }
        self.park(db).await?;
        let parked = self.observe(db).await?.ok_or_else(no_head)?;
        // A park that ends an erase moves the cut of the suspension, which stays the same one.
        if !movement_step::parked_for_move(
            parked.is_parked(), parked.standing == observed.standing, observed.standing.is_suspended(),
            parked.standing.is_suspended(), parked.standing.is_quarantined(),
        ) {
            return Err(head_moved(db, "the database changed as it was parked for its move"));
        }
        Ok(parked)
    }

    async fn record_leaving(&self, guard: &MoveGuard<'_>, parked: &Observed) -> Result<SealOutcome> {
        let db = parked.db;
        let LogPlace::Parked { through, .. } = parked.log else { return Err(head_moved(db, "the database is not parked for its move")) };
        let sent = own_write(self.records.begin_move(&self.cell, &parked.record, order_of(guard, through.0)),
            |answer| matches!(answer, Ok(Recorded::Written(CasOutcome::Conflict)))).await?;
        let version = match sent {
            Recorded::Stands => parked.version(),
            Recorded::Written(CasOutcome::Applied(_)) => seats_step::applied_revision(parked.version()),
            Recorded::Written(CasOutcome::Conflict) => return Err(head_moved(db, "another write came before the record of the move")),
        };
        Ok(SealOutcome::Sealed { version, lsn: through.0, writer_epoch: parked.writer_epoch() })
    }

    /// Empties this pool's queue of the moved database and ends the move, only after the selected route is published.
    /// What only this queue holds is asked for in the destination first, on a request that the destination judges.
    pub(in crate::lifecycle) async fn retire_moved_dues(&self, guard: &MoveGuard<'_>, destination: &ScopedLog) -> Result<()> {
        let db = guard.database();
        let port = |act| async move {
            Ok::<_, Infallible>(self.retire_act(guard, destination, act).await.unwrap_or_else(retire_run::Told::Failed))
        };
        let Ok(end) = drive(retire_run::begin(), port).await;
        end.map_err(|unfinished| match unfinished {
            retire_run::Unfinished::Early => Anomaly::from_code(rtdb_log::errors::LOG_BUSY, format!("The destination does not have {db} yet")),
            retire_run::Unfinished::Unsettled => crate::lifecycle::pool_heads::seal_unsettled(db),
            retire_run::Unfinished::NotDone(error) | retire_run::Unfinished::Failed(error) => error,
        })
    }

    /// The database as `destination` has it.
    async fn observe_in(&self, destination: &ScopedLog, db: Db) -> Result<Observed> {
        Observed::read(&self.records, &self.cell, destination, db).await?.ok_or_else(no_head)
    }

    async fn read_retirement(&self, guard: &MoveGuard<'_>, destination: &ScopedLog, asked: &PendingMove) -> Result<RetireTold> {
        let db = guard.database();
        guard.check().await?;
        let observed = self.observe_in(destination, db).await?;
        let selected = observed.record.value.moving().map(|held| held.is_order_of(asked));
        let step = retire_selection_step(selected, observed.log == LogPlace::Absent)
            .map_err(|_| move_conflict(format!("Another move holds {db}")))?;
        Ok(match step {
            Some(step) => retire_run::Told::Selected { step, head: observed },
            None => retire_run::Told::Unselected,
        })
    }

    /// Carries out one act of the last step of a move. An error says nothing of whether its end landed.
    async fn retire_act(
        &self, guard: &MoveGuard<'_>, destination: &ScopedLog, act: retire_run::Act<Observed, Observed>,
    ) -> Result<RetireTold> {
        use retire_run::{Act, Told};

        let db = guard.database();
        let asked = order_of(guard, 0);
        Ok(match act {
            Act::Read => self.read_retirement(guard, destination, &asked).await?,
            Act::Clear(observed) => {
                // Another finisher can end the move at any time, and then the source's copies belong to a later stay of the
                // database there. So the record is read again before each removal, and once more after the last.
                let head = AdoptedHead { records: &self.records, cell: &self.cell, log: destination, db, id: asked.id() };
                crate::maintenance::succession::retire_move(&self.registers, &self.cell, &SelectedMove::new(guard, &head)).await?;
                Told::Cleared(observed)
            }
            Act::Release(observed) => {
                let sent = own_write(self.records.finish_move(&self.cell, &observed.record, asked.id()),
                    |answer| matches!(answer, Ok(Recorded::Written(CasOutcome::Conflict)))).await?;
                match sent {
                    Recorded::Stands | Recorded::Written(CasOutcome::Applied(_)) => Told::Released,
                    Recorded::Written(CasOutcome::Conflict) => Told::NotDone(head_moved(db, "another write came before the end of the move")),
                }
            }
            // Another control can end the same move between the read and the release.
            Act::Look => {
                let read = self.records.read_standing(&self.cell, db).await
                    .map(|row| row.map(|now| now.value.moving().map(|held| held.id() == asked.id())));
                Told::Seen { gone: movement_step::retire_seen_step(read) }
            }
        })
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use rtdb_writer::Role;
    use uuid::Uuid;
    use crate::{
        lifecycle::acts::MoveFenceTarget,
        residency::Residency,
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
        async fn reader_database(&self, db: DatabaseId) -> Result<rtdb_writer::WriterHandle> {
            self.opener.reader_database(db.uuid()).await
        }
        fn opener(&self) -> &rtdb_writer::DatabaseOpener { &self.opener }
        fn collection(&self) -> &rtdb_erasure::DomainCollection { &self.collection }
        fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
        fn membership(&self) -> Option<Arc<rtdb_cell_membership::membership::Membership>> { None }
    }

    /// The seats of node 1, which has the writer that `cell` opens for it.
    fn seats_of(cell: &HostedCell, residency: &Arc<Residency>) -> Seats {
        Seats::new(SeatsParts {
            cell: Cell::new("cell"),
            pool: Pool::new("pool"),
            node: NodeId::new("node-1"),
            me: [1; 32],
            own: cell.logs().observer_pool(),
            databases: Arc::new(TestDatabases::of(cell)),
            registers: cell.logs().registers(),
            residency: Arc::clone(residency),
        })
    }

    #[tokio::test]
    async fn a_handover_for_another_tenure_stops_nobody_across_a_return_to_the_same_node() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let db = Db(Uuid::from_u128(0x708));
        cell.create(db.0).await;
        let residency = Arc::new(Residency::new(8, 4));
        let seats = seats_of(&cell, &residency);
        let epoch_of = |outcome| match outcome {
            SealOutcome::Sealed { writer_epoch, version, .. } => (writer_epoch, version),
            SealOutcome::Equivocated(incident) => panic!("{incident:?}"),
        };
        let version = seats.observe(db).await.unwrap().unwrap().version();
        let (first, version) = epoch_of(seats.seat(db, version, Permit::Own).await.unwrap());
        seats.release(db).await;
        let (second, version) = epoch_of(seats.seat(db, version, Permit::Own).await.unwrap());
        assert!(second > first);

        let stale = seats.fence_for_move(db, MoveFenceTarget::ExpectedTenure { writer_epoch: first }).await.unwrap_err();
        assert_eq!(stale.code, rtdb_log::errors::HEAD_MOVED);
        assert_eq!(residency.tenancy(db).held().unwrap().writer_epoch(), second);
        assert_eq!(seats.held(db).unwrap().writer().status().role, Role::Writer(WriterEpoch(second)));

        let handed = seats.fence_for_move(db, MoveFenceTarget::ExpectedTenure { writer_epoch: second }).await.unwrap().unwrap();
        assert_eq!((handed.version, handed.last_writer), (version, [1; 32]));
        assert!(seats.held(db).is_none());
        assert!(seats.fence_for_move(db, MoveFenceTarget::AnyHeld).await.unwrap().is_none());
    }
}
