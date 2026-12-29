//! What is recorded of the one database in memory beside its log. The record ends with the process, as the log does.

use parking_lot::Mutex;
use rtdb_domain::time::DeadlineVerdict;
use rtdb_log::{MutationError, StorageRefusal};
use rtdb_storage_encoding::coord::{Lsn, Version};
use rtdb_value::timestamp::Timestamp;
use rtdb_writer_retention::standing::{
    CollectionPass, CommittedRestore, DatabaseStanding, LastRestore, Phase, RaisedFloor, StandingRevision, Standings,
};
use uuid::Uuid;

/// A clean pass below `before` that may have left leases behind until `until`.
#[derive(Clone, Copy)]
struct PendingPass {
    before: Version,
    until: Timestamp,
}

#[derive(Clone)]
struct Record {
    standing: DatabaseStanding,
    pending: Option<PendingPass>,
}

/// Passive: the record of a database that no cell knows. Nothing suspends, moves or ends it while the process runs.
pub(super) struct MemoryStandings {
    database: Uuid,
    record: Mutex<Record>,
}

/// The record after an edit, or `None` where it states the edit.
type Edited = Result<Option<Record>, StorageRefusal>;

impl Record {
    fn born() -> Self {
        let standing = DatabaseStanding {
            revision: StandingRevision(1),
            phase: Phase::Live { suspended_at: None, moving: None },
            floor: None,
            collected_before: Version(0),
            restore: LastRestore::default(),
        };
        Self { standing, pending: None }
    }

    fn floor(&self) -> Version { self.standing.floor.map_or(Version(0), |floor| floor.position) }

    fn raised(&self, floor: RaisedFloor, image_through: Option<Lsn>) -> Edited {
        if floor.position <= self.floor() { return Ok(None); }
        if image_through.is_some_and(|through| through < floor.frame) { return Err(StorageRefusal::IntegrityFault); }
        let mut next = self.clone();
        next.standing.floor = Some(floor);
        Ok(Some(next))
    }

    /// An earlier pass counts only once its leases are past, and never beyond what `pass` found clean.
    fn collected(&self, pass: CollectionPass) -> Edited {
        let settled = self.standing.collected_before;
        if pass.before > self.floor() { return Err(StorageRefusal::IntegrityFault); }
        if pass.before <= settled { return Ok(None); }
        let settled = match self.pending {
            None => settled,
            Some(held) if held.before > pass.before || pass.now.judge(held.until) != DeadlineVerdict::Past => return Ok(None),
            Some(held) => held.before.max(settled),
        };
        let mut next = self.clone();
        next.standing.collected_before = settled;
        next.pending = (settled != pass.before).then_some(PendingPass { before: pass.before, until: pass.lease_end });
        Ok(Some(next))
    }

    fn restored(&self, restore: CommittedRestore) -> Edited {
        if restore.source_through >= restore.frame { return Err(StorageRefusal::IntegrityFault); }
        if let Some(held) = self.standing.restore.committed {
            if restore == held || restore.frame < held.frame { return Ok(None); }
            if restore.frame == held.frame { return Err(StorageRefusal::IntegrityFault); }
        }
        let mut next = self.clone();
        let given_up = self.standing.restore.given_up.filter(|retry| *retry != restore.retry);
        next.standing.restore = LastRestore { committed: Some(restore), given_up };
        Ok(Some(next))
    }

    fn without_restore(&self, retry: [u8; 32]) -> Edited {
        let LastRestore { committed, given_up } = self.standing.restore;
        if given_up == Some(retry) { return Ok(None); }
        if committed.is_some_and(|held| held.retry == retry) { return Err(StorageRefusal::Invalid); }
        let mut next = self.clone();
        next.standing.restore.given_up = Some(retry);
        Ok(Some(next))
    }
}

impl MemoryStandings {
    pub(super) fn new(database: Uuid) -> Self { Self { database, record: Mutex::new(Record::born()) } }

    fn edit(
        &self, database: Uuid, prior: StandingRevision, edit: impl FnOnce(&Record) -> Edited,
    ) -> Result<DatabaseStanding, MutationError> {
        if database != self.database { return Err(MutationError::Refused(StorageRefusal::NotFound)); }
        let mut record = self.record.lock();
        let revision = record.standing.revision;
        match edit(&record) {
            Ok(None) => {}
            _ if revision != prior => return Err(MutationError::Refused(StorageRefusal::Changed)),
            Err(refused) => return Err(MutationError::Refused(refused)),
            Ok(Some(mut next)) => {
                let following = revision.0.checked_add(1).ok_or(MutationError::Refused(StorageRefusal::Invalid))?;
                next.standing.revision = StandingRevision(following);
                *record = next;
            }
        }
        Ok(record.standing.clone())
    }
}

#[async_trait::async_trait]
impl Standings for MemoryStandings {
    async fn read(&self, database: Uuid) -> Result<Option<DatabaseStanding>, StorageRefusal> {
        Ok((database == self.database).then(|| self.record.lock().standing.clone()))
    }

    async fn raise_floor(
        &self, database: Uuid, prior: StandingRevision, floor: RaisedFloor, image_through: Option<Lsn>,
    ) -> Result<DatabaseStanding, MutationError> {
        self.edit(database, prior, |record| record.raised(floor, image_through))
    }

    async fn record_collection(
        &self, database: Uuid, prior: StandingRevision, pass: CollectionPass,
    ) -> Result<DatabaseStanding, MutationError> {
        self.edit(database, prior, |record| record.collected(pass))
    }

    async fn record_restore(
        &self, database: Uuid, prior: StandingRevision, restore: CommittedRestore,
    ) -> Result<DatabaseStanding, MutationError> {
        self.edit(database, prior, |record| record.restored(restore))
    }

    async fn give_up_restore(
        &self, database: Uuid, prior: StandingRevision, retry: [u8; 32],
    ) -> Result<DatabaseStanding, MutationError> {
        self.edit(database, prior, |record| record.without_restore(retry))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_domain::time::TimeWindow;

    use super::*;

    const DATABASE: Uuid = Uuid::from_u128(1);

    fn floor(position: u64) -> RaisedFloor { RaisedFloor { position: Version(position), time_micros: None, frame: Lsn(position) } }

    fn pass(before: u64, now: i64, lease_end: i64) -> CollectionPass {
        let now = TimeWindow::from_readings(now, now, 0, 0).unwrap();
        CollectionPass { before: Version(before), now, lease_end: Timestamp(lease_end) }
    }

    #[tokio::test]
    async fn a_pass_settles_only_after_the_leases_of_the_one_before_it() {
        let record = MemoryStandings::new(DATABASE);
        let born = record.read(DATABASE).await.unwrap().unwrap();
        let raised = record.raise_floor(DATABASE, born.revision, floor(9), Some(Lsn(9))).await.unwrap();
        let first = record.record_collection(DATABASE, raised.revision, pass(7, 10, 20)).await.unwrap();
        assert_eq!(first.collected_before, Version(0));
        let early = record.record_collection(DATABASE, first.revision, pass(9, 19, 40)).await.unwrap();
        assert_eq!(early, first);
        let second = record.record_collection(DATABASE, first.revision, pass(9, 21, 40)).await.unwrap();
        assert_eq!(second.collected_before, Version(7));
        let above = record.record_collection(DATABASE, second.revision, pass(10, 50, 60)).await;
        assert!(matches!(above, Err(MutationError::Refused(StorageRefusal::IntegrityFault))));
    }

    #[tokio::test]
    async fn an_edit_on_an_old_revision_counts_only_where_the_record_states_it() {
        let record = MemoryStandings::new(DATABASE);
        let born = record.read(DATABASE).await.unwrap().unwrap();
        let raised = record.raise_floor(DATABASE, born.revision, floor(9), None).await.unwrap();
        assert_eq!(record.raise_floor(DATABASE, born.revision, floor(9), None).await.unwrap(), raised);
        let moved_on = record.raise_floor(DATABASE, born.revision, floor(10), None).await;
        assert!(matches!(moved_on, Err(MutationError::Refused(StorageRefusal::Changed))));
        assert_eq!(record.read(Uuid::from_u128(2)).await.unwrap(), None);
    }
}
