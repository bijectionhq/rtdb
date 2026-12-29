//! The standing record of this cell, as the writer and the passes over retained history read and edit it.
use rtdb_cell_registers::records::{
    CommittedRestore as Restored, ControlRecords, RecordedFloor, Recorded, RetentionEdit, StandingRecord,
};
use rtdb_cell_registers::standing::{Service, Standing, TerminalDecision};
use rtdb_log::{MutationError, StorageRefusal};
use rtdb_storage_encoding::coord::{Lsn, SuspensionFence, Version};
use rtdb_store::register::{CasOutcome, Cell, Db, Tagged};
use rtdb_value::error::{Anomaly, Result};
use rtdb_writer_retention::standing::{
    CollectionPass, CommittedRestore, DatabaseStanding, End, LastRestore, Phase, RaisedFloor, StandingRevision, Standings,
};
use uuid::Uuid;
#[cfg(verus_keep_ghost)]
use vstd::prelude::verus_spec;

#[path = "standings_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod standings_step;
use standings_step::{self as step, ServiceState, Source, Write};

pub struct CellStandings {
    cell: Cell,
    records: ControlRecords,
}

fn service_state(service: Service) -> ServiceState<SuspensionFence> {
    match service {
        Service::Serving { .. } => ServiceState::Serving,
        Service::Suspending { .. } => ServiceState::Suspending,
        Service::Suspended { fence, .. } => ServiceState::Suspended(fence.fence()),
        Service::Resuming { .. } => ServiceState::Resuming,
    }
}

fn phase(record: &StandingRecord) -> Result<Phase> {
    Ok(match record.standing()? {
        Standing::Ended(TerminalDecision::Unborn) => return Err(Anomaly::gone("The id was retired before any birth")),
        Standing::Ended(TerminalDecision::Dropped { .. }) => Phase::Ended(End::Dropped),
        Standing::Ended(TerminalDecision::Sealed { .. }) => Phase::Ended(End::Decided),
        Standing::Ended(TerminalDecision::Lost { successor, .. }) => {
            let (successor, proof) = step::loss(successor, record.loss_proof()).ok_or_else(|| {
                Anomaly::from_code(rtdb_log::errors::HEAD_DAMAGED, "A lost database without the proof of its loss")
            })?;
            Phase::Ended(End::Lost { successor, proof })
        }
        Standing::Live { service, .. } => Phase::Live {
            suspended_at: step::suspended_at(service_state(service)),
            moving: record.moving().map(|held| held.id()),
        },
    })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match frame {
        Some(at) => Some((Version(position), time_micros, Lsn(at))),
        None => None,
    },
))]
fn floor(position: u64, time_micros: Option<i64>, frame: Option<u64>) -> Option<(Version, Option<i64>, Lsn)> {
    match step::floor(position, time_micros, frame) {
        Some((version, time, at)) => Some((Version(version), time, Lsn(at))),
        None => None,
    }
}

fn view(record: &StandingRecord) -> Result<DatabaseStanding> {
    let restore = record.last_restore();
    let recorded = record.retained().floor;
    Ok(DatabaseStanding {
        revision: StandingRevision(record.revision()),
        phase: phase(record)?,
        floor: floor(recorded.position, recorded.time_micros, recorded.frame)
            .map(|(position, time_micros, frame)| RaisedFloor { position, time_micros, frame }),
        collected_before: Version(record.retained().collected_before),
        restore: LastRestore {
            committed: restore.committed.map(|held| CommittedRestore {
                retry: held.retry, target: held.target, source_through: Lsn(held.source_through), frame: Lsn(held.frame),
            }),
            given_up: restore.given_up,
        },
    })
}

impl CellStandings {
    pub fn new(cell: Cell, records: ControlRecords) -> Self { Self { cell, records } }

    async fn observed(&self, database: Uuid) -> std::result::Result<Tagged<StandingRecord>, StorageRefusal> {
        step::observed(self.records.read_standing(&self.cell, Db(database)).await.map_err(step::read_refusal)?)
    }

    async fn edit(
        &self, database: Uuid, prior: StandingRevision, edit: RetentionEdit,
    ) -> std::result::Result<DatabaseStanding, MutationError> {
        let held = self.observed(database).await.map_err(MutationError::Refused)?;
        if step::moved_on(held.value.revision(), prior.0) {
            step::replay(held.value.states(edit))?;
            return view(&held.value).map_err(step::edit_error);
        }
        let write = match self.records.retain(&self.cell, &held, edit).await.map_err(step::edit_error)? {
            Recorded::Stands => Write::Stands,
            Recorded::Written(CasOutcome::Conflict) => Write::Conflict,
            Recorded::Written(CasOutcome::Applied(_)) => Write::Applied,
        };
        match step::source(write)? {
            Source::Held => view(&held.value).map_err(step::edit_error),
            Source::ReadBack => {
                let now = step::readback(self.observed(database).await)?;
                step::readback(view(&now.value))
            }
        }
    }
}

#[async_trait::async_trait]
impl Standings for CellStandings {
    async fn read(&self, database: Uuid) -> std::result::Result<Option<DatabaseStanding>, StorageRefusal> {
        step::read(self.observed(database).await)?.map(|held| view(&held.value)).transpose().map_err(step::read_refusal)
    }

    async fn raise_floor(
        &self, database: Uuid, prior: StandingRevision, floor: RaisedFloor, image_through: Option<Lsn>,
    ) -> std::result::Result<DatabaseStanding, MutationError> {
        let (position, time_micros, frame) = step::raise_floor(floor.position.0, floor.time_micros, floor.frame.0);
        let floor = RecordedFloor { position, time_micros, frame };
        self.edit(database, prior, RetentionEdit::Raise { floor, image_through }).await
    }

    async fn record_collection(
        &self, database: Uuid, prior: StandingRevision, pass: CollectionPass,
    ) -> std::result::Result<DatabaseStanding, MutationError> {
        let CollectionPass { before, now, lease_end } = pass;
        self.edit(database, prior, RetentionEdit::Collect { candidate: before.0, now, lease_end }).await
    }

    async fn record_restore(
        &self, database: Uuid, prior: StandingRevision, restore: CommittedRestore,
    ) -> std::result::Result<DatabaseStanding, MutationError> {
        let CommittedRestore { retry, target, source_through, frame } = restore;
        let restore = Restored { retry, target, source_through: source_through.0, frame: frame.0 };
        self.edit(database, prior, RetentionEdit::Restore(restore)).await
    }

    async fn give_up_restore(
        &self, database: Uuid, prior: StandingRevision, retry: [u8; 32],
    ) -> std::result::Result<DatabaseStanding, MutationError> {
        self.edit(database, prior, RetentionEdit::GiveUpRestore { retry }).await
    }
}

#[cfg(test)]
mod tests {
    use rtdb_cell_registers::registers::Registers;
    use rtdb_cell_registers::standing::Standing;

    use super::*;

    const ID: Uuid = Uuid::from_u128(1);

    #[test]
    fn only_a_completed_suspension_exposes_a_fence() {
        assert_eq!(step::suspended_at(ServiceState::Suspended(7)), Some(7));
        assert_eq!(step::suspended_at(ServiceState::<u64>::Serving), None);
        assert_eq!(step::suspended_at(ServiceState::<u64>::Suspending), None);
        assert_eq!(step::suspended_at(ServiceState::<u64>::Resuming), None);
    }

    #[test]
    fn doubt_changes_a_read_refusal_and_leaves_an_edit_unsettled() {
        assert_eq!(step::read_refusal(Anomaly::gone("retired")), StorageRefusal::Gone);
        assert_eq!(step::edit_error(Anomaly::gone("retired")), MutationError::Refused(StorageRefusal::Gone));
        assert_eq!(step::read_refusal(Anomaly::gone("retired").with_prior_use_unknown()), StorageRefusal::Transient);
        assert_eq!(step::edit_error(Anomaly::gone("retired").with_prior_use_unknown()), MutationError::Unknown);
    }

    async fn standings() -> CellStandings {
        let records = Registers::in_memory().control_records();
        let cell = Cell::new("one");
        records.create_standing(&cell, Db(ID), None, &Standing::default()).await.unwrap();
        CellStandings::new(cell, records)
    }

    fn raise(position: u64) -> RaisedFloor {
        RaisedFloor { position: Version(position), time_micros: Some(7), frame: Lsn(position + 5) }
    }

    #[tokio::test]
    async fn an_edit_on_an_old_revision_stands_or_is_refused_and_never_overwrites() {
        let standings = standings().await;
        assert_eq!(standings.read(Uuid::from_u128(2)).await.unwrap(), None);
        let born = standings.read(ID).await.unwrap().unwrap();
        assert_eq!((born.floor, born.phase), (None, Phase::Live { suspended_at: None, moving: None }));
        let raised = standings.raise_floor(ID, born.revision, raise(4), None).await.unwrap();
        assert_eq!(raised.floor, Some(raise(4)));
        assert_eq!(standings.raise_floor(ID, born.revision, raise(4), None).await.unwrap(), raised);
        assert_eq!(
            standings.raise_floor(ID, born.revision, raise(5), None).await.unwrap_err(),
            MutationError::Refused(StorageRefusal::Changed),
        );
        assert_eq!(standings.read(ID).await.unwrap().unwrap(), raised);
    }

    #[tokio::test]
    async fn a_restore_is_named_after_its_frame_and_a_committed_one_is_never_given_up() {
        let standings = standings().await;
        let born = standings.read(ID).await.unwrap().unwrap();
        let target = rtdb_storage_encoding::coord::TerminalCut { position: 3, time_micros: Some(5) };
        let restore = CommittedRestore { retry: [1; 32], target, source_through: Lsn(8), frame: Lsn(9) };
        let restored = standings.record_restore(ID, born.revision, restore).await.unwrap();
        assert_eq!(restored.restore.committed, Some(restore));
        assert!(matches!(
            standings.give_up_restore(ID, restored.revision, [1; 32]).await.unwrap_err(),
            MutationError::Refused(_),
        ));
        let given_up = standings.give_up_restore(ID, restored.revision, [2; 32]).await.unwrap();
        assert_eq!(given_up.restore, LastRestore { committed: Some(restore), given_up: Some([2; 32]) });
    }
}
