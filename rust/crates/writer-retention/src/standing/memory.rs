//! The standing records of a cell in memory, for tests.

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
        self.held().insert(db, DatabaseStanding {
            revision: StandingRevision(1),
            phase: Phase::Live { suspended_at: None, moving: None },
            floor: None,
            collected_before: Version(0),
            restore: LastRestore::default(),
        });
    }

    pub fn end(&self, db: Uuid, end: End) {
        let mut standings = self.held();
        if let Some(standing) = standings.get_mut(&db) {
            standing.phase = Phase::Ended(end);
            standing.revision.0 += 1;
        }
    }

    /// Applies an edit that was decided on `prior`, unless the record already states it.
    fn edit(
        &self, db: Uuid, prior: StandingRevision, stated: impl FnOnce(&DatabaseStanding) -> bool, apply: impl FnOnce(&mut DatabaseStanding),
    ) -> Result<DatabaseStanding, MutationError> {
        let mut standings = self.held();
        let standing = standings.get_mut(&db).ok_or(MutationError::Refused(StorageRefusal::NotFound))?;
        if stated(standing) { return Ok(standing.clone()); }
        if standing.revision != prior { return Err(MutationError::Refused(StorageRefusal::Changed)); }
        apply(standing);
        standing.revision.0 += 1;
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
            |standing| standing.floor.is_some_and(|recorded| recorded.position >= floor.position),
            |standing| standing.floor = Some(floor),
        )
    }

    async fn record_collection(
        &self, database: Uuid, prior: StandingRevision, pass: CollectionPass,
    ) -> Result<DatabaseStanding, MutationError> {
        self.edit(
            database, prior,
            |standing| standing.collected_before >= pass.before,
            |standing| standing.collected_before = pass.before,
        )
    }

    async fn record_restore(
        &self, database: Uuid, prior: StandingRevision, restore: CommittedRestore,
    ) -> Result<DatabaseStanding, MutationError> {
        self.edit(
            database, prior,
            |standing| standing.restore.committed.is_some_and(|recorded| recorded.frame >= restore.frame),
            |standing| standing.restore.committed = Some(restore),
        )
    }

    async fn give_up_restore(
        &self, database: Uuid, prior: StandingRevision, retry: [u8; 32],
    ) -> Result<DatabaseStanding, MutationError> {
        self.edit(
            database, prior,
            |standing| standing.restore.given_up == Some(retry),
            |standing| standing.restore.given_up = Some(retry),
        )
    }
}
