//! The standing records of a cell in memory, for tests.

#[path = "memory_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod memory_step;
use memory_step::{self as step, Edit};

use std::{collections::BTreeMap, sync::{Mutex, MutexGuard, PoisonError}};

use rtdb_log::{MutationError, StorageRefusal};
use rtdb_storage_encoding::coord::{Lsn, Version};
use uuid::Uuid;

use super::{CollectionPass, CommittedRestore, DatabaseStanding, End, LastRestore, Phase, RaisedFloor, StandingRevision, Standings};

/// The standing records of a cell, in memory.
#[derive(Default)]
pub struct MemoryStandings(Mutex<BTreeMap<Uuid, DatabaseStanding>>);

impl MemoryStandings {
    fn held(&self) -> MutexGuard<'_, BTreeMap<Uuid, DatabaseStanding>> { self.0.lock().unwrap_or_else(PoisonError::into_inner) }

    pub fn found(&self, db: Uuid) {
        let (revision, collected_before) = step::initial();
        self.held().insert(db, DatabaseStanding {
            revision: StandingRevision(revision),
            phase: Phase::Live { suspended_at: None, moving: None },
            floor: None,
            collected_before: Version(collected_before),
            restore: LastRestore::default(),
        });
    }

    pub fn end(&self, db: Uuid, end: End) {
        let mut standings = self.held();
        if let Some(standing) = standings.get_mut(&db) {
            standing.phase = Phase::Ended(end);
            assert!(standing.revision.0 < u64::MAX);
            standing.revision = StandingRevision(step::next_revision(standing.revision.0));
        }
    }

    /// Applies an edit that was decided on `prior`, unless the record already states it.
    fn edit(
        &self, db: Uuid, prior: StandingRevision, stated: impl FnOnce(&DatabaseStanding) -> bool, apply: impl FnOnce(&mut DatabaseStanding),
    ) -> Result<DatabaseStanding, MutationError> {
        let mut standings = self.held();
        let standing = standings.get_mut(&db).ok_or(MutationError::Refused(StorageRefusal::NotFound))?;
        match step::decide_edit(standing.revision.0, prior.0, stated(standing)) {
            Edit::AlreadyStated => {}
            Edit::Stale => return Err(MutationError::Refused(StorageRefusal::Changed)),
            Edit::Apply => {
                apply(standing);
                assert!(standing.revision.0 < u64::MAX);
                standing.revision = StandingRevision(step::next_revision(standing.revision.0));
            }
        }
        Ok(standing.clone())
    }
}

#[async_trait::async_trait]
impl Standings for MemoryStandings {
    async fn read(&self, database: Uuid) -> Result<Option<DatabaseStanding>, StorageRefusal> {
        Ok(self.held().get(&database).cloned())
    }

    async fn raise_floor(
        &self, database: Uuid, prior: StandingRevision, floor: RaisedFloor, _image_through: Option<Lsn>,
    ) -> Result<DatabaseStanding, MutationError> {
        self.edit(
            database, prior,
            |standing| step::floor_stands(standing.floor.map(|raised| raised.position.0), floor.position.0),
            |standing| standing.floor = Some(floor),
        )
    }

    async fn record_collection(
        &self, database: Uuid, prior: StandingRevision, pass: CollectionPass,
    ) -> Result<DatabaseStanding, MutationError> {
        self.edit(
            database, prior,
            |standing| step::collection_stands(standing.collected_before.0, pass.before.0),
            |standing| standing.collected_before = pass.before,
        )
    }

    async fn record_restore(
        &self, database: Uuid, prior: StandingRevision, restore: CommittedRestore,
    ) -> Result<DatabaseStanding, MutationError> {
        self.edit(
            database, prior,
            |standing| step::restore_stands(standing.restore.committed.map(|record| record.frame.0), restore.frame.0),
            |standing| standing.restore.committed = Some(restore),
        )
    }

    async fn give_up_restore(
        &self, database: Uuid, prior: StandingRevision, retry: [u8; 32],
    ) -> Result<DatabaseStanding, MutationError> {
        self.edit(
            database, prior,
            |standing| step::already_given_up(standing.restore.given_up.as_ref(), &retry),
            |standing| standing.restore.given_up = Some(retry),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_domain::time::TimeWindow;
    use rtdb_storage_encoding::coord::TerminalCut;
    use rtdb_value::timestamp::Timestamp;

    #[tokio::test]
    async fn stale_edits_succeed_only_where_the_standing_already_covers_them() {
        let records = MemoryStandings::default();
        let db = Uuid::nil();
        let first = StandingRevision(1);
        let floor = RaisedFloor { position: Version(7), time_micros: None, frame: Lsn(20) };
        assert_eq!(records.raise_floor(db, first, floor, None).await, Err(MutationError::Refused(StorageRefusal::NotFound)));
        records.found(db);
        let raised = records.raise_floor(db, first, floor, None).await.unwrap();
        assert_eq!(raised.revision, StandingRevision(2));
        assert_eq!(raised.collected_before, Version(0));
        let pass = CollectionPass {
            before: Version(6), now: TimeWindow::from_readings(10, 10, 0, 0).unwrap(), lease_end: Timestamp(11),
        };
        let collected = records.record_collection(db, raised.revision, pass).await.unwrap();
        assert_eq!(collected.revision, StandingRevision(3));
        assert_eq!(collected.collected_before, pass.before);
        let lower = RaisedFloor { position: Version(5), frame: Lsn(21), ..floor };
        assert_eq!(records.raise_floor(db, first, lower, None).await, Ok(collected.clone()));
        assert_eq!(records.record_collection(db, first, pass).await, Ok(collected.clone()));
        let higher = RaisedFloor { position: Version(8), ..floor };
        assert_eq!(records.raise_floor(db, first, higher, None).await, Err(MutationError::Refused(StorageRefusal::Changed)));
        assert_eq!(records.read(db).await.unwrap(), Some(collected));
    }

    #[tokio::test]
    async fn restore_edits_compare_committed_frames_and_exact_given_up_keys() {
        let records = MemoryStandings::default();
        let db = Uuid::nil();
        records.found(db);
        let first = StandingRevision(1);
        let restore = CommittedRestore {
            retry: [1; 32], target: TerminalCut { position: 4, time_micros: None }, source_through: Lsn(9), frame: Lsn(10),
        };
        let committed = records.record_restore(db, first, restore).await.unwrap();
        let earlier = CommittedRestore {
            frame: Lsn(8), source_through: Lsn(7), target: TerminalCut { position: 6, time_micros: None }, ..restore
        };
        assert_eq!(records.record_restore(db, first, earlier).await, Ok(committed.clone()));
        let given_up = records.give_up_restore(db, committed.revision, [2; 32]).await.unwrap();
        assert_eq!(given_up.restore.committed, Some(restore));
        assert_eq!(given_up.restore.given_up, Some([2; 32]));
        assert_eq!(records.give_up_restore(db, first, [2; 32]).await, Ok(given_up));
        let mut other = [2; 32];
        other[31] = 3;
        assert_eq!(records.give_up_restore(db, first, other).await, Err(MutationError::Refused(StorageRefusal::Changed)));
        records.end(db, End::Dropped);
        let ended = records.read(db).await.unwrap().unwrap();
        assert_eq!(ended.phase, Phase::Ended(End::Dropped));
        assert_eq!(ended.revision, StandingRevision(4));
    }
}
