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
