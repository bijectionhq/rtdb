//! The standing record of this cell, as the writer and the passes over retained history read and edit it.
use rtdb_cell_registers::records::{
    CommittedRestore as Restored, ControlRecords, RecordedFloor, Recorded, RetentionEdit, StandingRecord,
};
use rtdb_cell_registers::standing::{Service, Standing, TerminalDecision};
use rtdb_log::{MutationError, StorageRefusal};
use rtdb_storage_encoding::coord::{Lsn, Version};
use rtdb_store::register::{CasOutcome, Cell, Db, Tagged};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use rtdb_writer_retention::standing::{
    CollectionPass, CommittedRestore, DatabaseStanding, End, LastRestore, Phase, RaisedFloor, StandingRevision, Standings,
};
use uuid::Uuid;

#[path = "standings_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod standings_step;
use standings_step::{Cause, Fault};

pub struct CellStandings {
    cell: Cell,
    records: ControlRecords,
}

fn phase(record: &StandingRecord) -> Result<Phase> {
    Ok(match record.standing()? {
        Standing::Ended(TerminalDecision::Unborn) => return Err(Anomaly::gone("The id was retired before any birth")),
        Standing::Ended(TerminalDecision::Dropped { .. }) => Phase::Ended(End::Dropped),
        Standing::Ended(TerminalDecision::Sealed { .. }) => Phase::Ended(End::Decided),
        Standing::Ended(TerminalDecision::Lost { successor, .. }) => {
            let proof = record.loss_proof().ok_or_else(|| {
                Anomaly::from_code(rtdb_log::errors::HEAD_DAMAGED, "A lost database without the proof of its loss")
            })?;
            Phase::Ended(End::Lost { successor, proof })
        }
        Standing::Live { service, .. } => Phase::Live {
            suspended_at: match service {
                Service::Suspended { fence, .. } => Some(fence.fence()),
                Service::Serving { .. } | Service::Suspending { .. } | Service::Resuming { .. } => None,
            },
            moving: record.moving().map(|held| held.id()),
        },
    })
}

fn floor(recorded: RecordedFloor) -> Option<RaisedFloor> {
    recorded.frame.map(|frame| RaisedFloor {
        position: Version(recorded.position), time_micros: recorded.time_micros, frame: Lsn(frame),
    })
}

fn view(record: &StandingRecord) -> Result<DatabaseStanding> {
    let restore = record.last_restore();
    Ok(DatabaseStanding {
        revision: StandingRevision(record.revision()),
        phase: phase(record)?,
        floor: floor(record.retained().floor),
        collected_before: Version(record.retained().collected_before),
        restore: LastRestore {
            committed: restore.committed.map(|held| CommittedRestore {
                retry: held.retry, target: held.target, source_through: Lsn(held.source_through), frame: Lsn(held.frame),
            }),
            given_up: restore.given_up,
        },
    })
}

/// What a refusal of the record or of its store says to a pass that only knows the log's words.
fn cause(refused: &Anomaly) -> Cause {
    let fault = match refused.category() {
        AnomalyCategory::Fault => Fault::Damaged,
        AnomalyCategory::NotFound => Fault::Gone,
        AnomalyCategory::Forbidden => Fault::Denied,
        AnomalyCategory::Incorrect | AnomalyCategory::Conflict | AnomalyCategory::Unsupported => Fault::Decided,
        _ => Fault::Passing,
    };
    standings_step::cause(refused.prior_use_unknown(), fault)
}

fn refusal(refused: &Anomaly) -> StorageRefusal {
    match cause(refused) {
        Cause::Damaged => StorageRefusal::IntegrityFault,
        Cause::Gone => StorageRefusal::Gone,
        Cause::Denied => StorageRefusal::Unauthorized,
        Cause::Decided => StorageRefusal::Invalid,
        Cause::Passing | Cause::Unknown => StorageRefusal::Transient,
    }
}

fn unwritten(refused: Anomaly) -> MutationError {
    match cause(&refused) {
        Cause::Unknown => MutationError::Unknown,
        _ => MutationError::Refused(refusal(&refused)),
    }
}

impl CellStandings {
    pub fn new(cell: Cell, records: ControlRecords) -> Self { Self { cell, records } }

    async fn observed(&self, database: Uuid) -> std::result::Result<Tagged<StandingRecord>, StorageRefusal> {
        // A read changes nothing, so a doubt about an earlier use of the store is no doubt about the edit.
        self.records.read_standing(&self.cell, Db(database)).await.map_err(|error| refusal(&error))?.ok_or(StorageRefusal::NotFound)
    }

    async fn edit(
        &self, database: Uuid, prior: StandingRevision, edit: RetentionEdit,
    ) -> std::result::Result<DatabaseStanding, MutationError> {
        let held = self.observed(database).await.map_err(MutationError::Refused)?;
        if standings_step::moved_on(held.value.revision(), prior.0) {
            return match held.value.states(edit) {
                Ok(true) => view(&held.value).map_err(unwritten),
                Ok(false) | Err(_) => Err(MutationError::Refused(StorageRefusal::Changed)),
            };
        }
        match self.records.retain(&self.cell, &held, edit).await.map_err(unwritten)? {
            Recorded::Stands => view(&held.value).map_err(unwritten),
            Recorded::Written(CasOutcome::Conflict) => Err(MutationError::Refused(StorageRefusal::Changed)),
            // The write is in force. If the record cannot be read back, the caller must still learn that it may be.
            Recorded::Written(CasOutcome::Applied(_)) => {
                let now = self.observed(database).await.map_err(|_| MutationError::Unknown)?;
                view(&now.value).map_err(|_| MutationError::Unknown)
            }
        }
    }
}

#[async_trait::async_trait]
impl Standings for CellStandings {
    async fn read(&self, database: Uuid) -> std::result::Result<Option<DatabaseStanding>, StorageRefusal> {
        match self.observed(database).await {
            Ok(held) => view(&held.value).map(Some).map_err(|error| refusal(&error)),
            Err(StorageRefusal::NotFound) => Ok(None),
            Err(refused) => Err(refused),
        }
    }

    async fn raise_floor(
        &self, database: Uuid, prior: StandingRevision, floor: RaisedFloor, image_through: Option<Lsn>,
    ) -> std::result::Result<DatabaseStanding, MutationError> {
        let floor = RecordedFloor { position: floor.position.0, time_micros: floor.time_micros, frame: Some(floor.frame.0) };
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
