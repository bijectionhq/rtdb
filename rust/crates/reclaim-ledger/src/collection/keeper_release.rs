//! The bytes a dropped segment still has on its keepers' disks, one row per segment
//! (`collection/keeper-release/<db>/<segment>/<pool>`).
//!
//! The journal row beside it settles once the segment's key is gone from both regions, and a keeper that missed the drop
//! is not in that fact. This row is, and it alone owns it. It is written before the segment's key can be destroyed, while
//! the database lives and when it ends alike. It holds the segment's genesis members and names its pool, whose nodes
//! alone ask the keepers. It outlives the key, the journal row, the writer and the pool the database moved to, and is
//! deleted only when every genesis member answered or its store is recorded as destroyed. An ended database is forgotten
//! only once it has no row left ([`DropsCompleted`]).

use std::{convert::Infallible, time::Duration};

use bytes::Bytes;
use logkeeper_contract::{
    CellId, DbId, DbRef, DomainId, KeeperId, Member, PoolId, PoolName, Refusal, SegmentId, StoreIncarnation, Zone,
};
use rtdb_blob::{CreateOutcome, DeleteOutcome, ReplaceOutcome, Tag, key::ObjectKey};
use rtdb_effects::plan::drive;
use rtdb_log::{DatabaseLog, database_scope::{EndedLog, MemberReleased, RELEASE_CALL_TIMEOUT, RELEASE_CALLS_PER_MEMBER, SegmentKeepers}};
use rtdb_store::ObjectRead;
use rtdb_unit_store::collection_kind::CollectionKind;
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{CollectionKey, CollectionRecords, SegmentRetirement, bad_key, release::{RowNext, settle_row}, release_row_run};
pub use super::release::{MemberBytes, MemberEvidence, drops_complete, journal_settles_log, release_complete, settle_member};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owed_step;
use owed_step::{Heard, Held};

const KEEPER_RELEASE_FORMAT: u8 = 2;

/// How often a node asks the keepers of its pool again for what they still owe.
pub const KEEPER_RELEASE_RETRY: Duration = Duration::from_secs(30);

/// Rows one pass of one node takes. A later pass starts where this one stopped.
pub const KEEPER_RELEASES_PER_PASS: usize = 256;

/// Rows one pass asks for at the same time.
pub const KEEPER_RELEASES_AT_ONCE: usize = 16;

/// How long a keeper that dropped a segment may still have its records in a file: until its next checkpoint, which
/// Logkeeper takes this often.
pub const KEEPER_CHECKPOINT_INTERVAL: Duration = Duration::from_secs(30);

/// By when the bytes of every one of `owed` segments of a pool are gone from its keepers' disks. The row settles one pass
/// later, when the keeper is asked again and signs it. It runs from the moment
/// their keys are tombstoned in both regions, every genesis member answers and a node of the segments' own pool runs. A
/// database that moved leaves its earlier segments to its former pool, so that pool needs a running node too, and it
/// cannot retire before then. No bound holds for a member that never answers: the row then stays until an operator
/// records that the member's store is destroyed. The bytes are unreadable from the key's deletion on, whatever this says.
pub const fn physical_destruction_bound(owed: usize) -> Duration {
    if owed == 0 {
        return Duration::ZERO;
    }
    let calls = owed_step::calls_of(RELEASE_CALLS_PER_MEMBER, owed_step::rounds_of(KEEPER_RELEASES_PER_PASS, KEEPER_RELEASES_AT_ONCE));
    let pass = KEEPER_RELEASE_RETRY.saturating_add(RELEASE_CALL_TIMEOUT.saturating_mul(calls));
    pass.saturating_mul(owed_step::passes_for(owed, KEEPER_RELEASES_PER_PASS)).saturating_add(KEEPER_CHECKPOINT_INTERVAL)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredRelease {
    format: u8,
    cell: String,
    domain: String,
    issued_by_ms: u64,
    members: Vec<StoredMember>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredMember {
    keeper: Uuid,
    zone: String,
    store: Uuid,
    bytes: MemberBytes,
}

/// A dropped segment whose bytes some keeper may still store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeeperRelease {
    kept: SegmentKeepers,
    /// One entry for each of `kept.members`, in genesis order.
    members: Vec<MemberBytes>,
}

fn malformed_release() -> Anomaly {
    Anomaly::from_code(crate::errors::RETIREMENT_RECORD, "The keeper release row is malformed")
}

/// Proof that nothing of an ended database is left on any keeper that its log names: every segment key is tombstoned in
/// both regions and every keeper gave up what it stored. Only [`CollectionRecords::drops_completed`] makes one, and the
/// record that forgets the database takes it.
pub struct DropsCompleted {
    database: Uuid,
}

impl DropsCompleted {
    pub fn database(&self) -> Uuid { self.database }
}

impl KeeperRelease {
    fn owed(kept: SegmentKeepers) -> Result<Self> {
        if kept.members.is_empty() {
            return Err(rtdb_log::log_error(Refusal::InvalidBasis));
        }
        Ok(Self { members: vec![MemberBytes::Owed; kept.members.len()], kept })
    }

    /// The segment and its genesis members.
    pub fn kept(&self) -> &SegmentKeepers { &self.kept }

    pub fn pool(&self) -> &str { self.kept.db.pool.name.as_str() }

    /// The members that have not settled.
    pub fn owing(&self) -> Vec<Member> {
        self.kept.members.iter().zip(&self.members)
            .filter(|(_, state)| matches!(state, MemberBytes::Owed)).map(|(member, _)| member.clone()).collect()
    }

    fn key(&self) -> CollectionKey {
        CollectionKey::KeeperRelease {
            database: Uuid::from_u128(self.kept.db.db.0), segment: Uuid::from_u128(self.kept.segment.0),
            pool: self.pool().to_owned(),
        }
    }

    fn encode(&self) -> Result<Bytes> {
        serde_json::to_vec(&StoredRelease {
            format: KEEPER_RELEASE_FORMAT, cell: self.kept.db.cell.as_str().to_owned(),
            domain: self.kept.db.pool.domain.as_str().to_owned(), issued_by_ms: self.kept.issued_by_ms,
            members: self.kept.members.iter().zip(&self.members).map(|(member, bytes)| StoredMember {
                keeper: Uuid::from_u128(member.keeper.0), zone: member.zone.as_str().to_owned(),
                store: Uuid::from_u128(member.store.0), bytes: *bytes,
            }).collect(),
        }).map(Bytes::from).map_err(|_| malformed_release())
    }

    /// Decodes the row stored at `key`, which names the database, the segment and its pool.
    fn decode(key: &ObjectKey, database: Uuid, bytes: &[u8]) -> Result<Self> {
        let (segment, pool) = release_of(key, database)?;
        let stored: StoredRelease = serde_json::from_slice(bytes).map_err(|_| malformed_release())?;
        if !owed_step::row_stands(stored.format, KEEPER_RELEASE_FORMAT, stored.members.len()) { return Err(malformed_release()); }
        let place = CellId::new(stored.cell).zip(DomainId::new(stored.domain)).zip(PoolName::new(pool));
        let Some(((cell, domain), name)) = place else { return Err(malformed_release()) };
        let (mut chosen, mut members) = (Vec::new(), Vec::new());
        for member in stored.members {
            chosen.push(Member {
                keeper: KeeperId(member.keeper.as_u128()), zone: Zone::new(member.zone).ok_or_else(malformed_release)?,
                store: StoreIncarnation(member.store.as_u128()),
            });
            members.push(member.bytes);
        }
        let db = DbRef { cell, pool: PoolId { domain, name }, db: DbId(database.as_u128()) };
        let kept = SegmentKeepers { db, segment: SegmentId(segment.as_u128()), members: chosen, issued_by_ms: stored.issued_by_ms };
        Ok(Self { kept, members })
    }
}

/// The segment and the pool that a key under the keeper release prefix of `database` names.
fn release_of(key: &ObjectKey, database: Uuid) -> Result<(Uuid, String)> {
    let CollectionKey::KeeperRelease { segment, pool, .. } = CollectionKey::parse(key, database)? else {
        return Err(bad_key(key, "unexpected key under keeper release prefix"));
    };
    Ok((segment, pool))
}

/// What the members of a segment that is `kept` told a pass, one for each of them in genesis order.
fn evidence_of(kept: &SegmentKeepers, released: &[MemberReleased]) -> Vec<MemberEvidence> {
    let gone = |member: &Member| released.iter().find(|gone| gone.member() == member).map(MemberReleased::store_destroyed);
    kept.members.iter().map(|member| match owed_step::heard_of(gone(member)) {
        Heard::Destroyed => MemberEvidence::StoreDestroyed,
        Heard::Answer => MemberEvidence::Answered,
        Heard::Nothing => MemberEvidence::Silent,
    }).collect()
}

impl CollectionRecords<'_> {
    /// Records, before the segment's key can be destroyed, that its keepers owe its bytes. A row already there keeps the
    /// members it settled.
    pub(super) async fn owe_keeper_release(&self, kept: SegmentKeepers) -> Result<()> {
        let database = Uuid::from_u128(kept.db.db.0);
        let owed = KeeperRelease::owed(kept)?;
        let key = owed.key().encode()?;
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            match owed_step::held_of(self.names_the_same(database, &key, &owed.kept).await?) {
                Held::Same => return Ok(()),
                Held::Other => return Err(malformed_release()),
                Held::Nothing => {}
            }
            if matches!(self.store.create(&key, owed.encode()?).await?, CreateOutcome::Created(_)) { return Ok(()); }
        }
    }

    /// Whether the row at `key` names the segment and the members of `owed`, if there is one.
    async fn names_the_same(&self, database: Uuid, key: &ObjectKey, owed: &SegmentKeepers) -> Result<Option<bool>> {
        let Some((bytes, _)) = self.store.get_tagged(key).await? else { return Ok(None) };
        Ok(Some(KeeperRelease::decode(key, database, &bytes)?.kept.names_the_same(owed)))
    }

    /// Gives this ledger the segment whose key is about to be destroyed: its keepers owe its bytes from here on, and the
    /// members that its installation recorded are no longer needed. A crash in between leaves both, which only asks again.
    pub(super) async fn take_over_segment(&self, log: &DatabaseLog, kept: SegmentKeepers) -> Result<()> {
        let segment = kept.segment;
        self.owe_keeper_release(kept).await?;
        log.hand_over_installed(Some(segment), |kept| self.owe_keeper_release(kept)).await
    }

    /// Does the same for every segment that `log` still records, before a sweep deletes keys that a listing found. Such a
    /// listing names no keeper. For an ended log nothing can be installed later, so the ledger then names every segment
    /// that ever held a record.
    pub(super) async fn take_over_installed(&self, log: &DatabaseLog) -> Result<()> {
        log.hand_over_installed(None, |kept| self.owe_keeper_release(kept)).await
    }

    /// Hands the keepers of a log that an ended node kept for itself to the rows of this ledger, and deletes the keys of its
    /// segments. `true` once no key is left in either region. Until then a repeat goes on.
    pub async fn release_own_log(&self, log: &DatabaseLog, ended: &EndedLog) -> Result<bool> {
        self.take_over_installed(log).await?;
        log.retire_remaining_keys(ended).await
    }

    /// A listing names no keeper. Copy the installed members into the ledger before sending a deletion.
    /// Keep any empty genesis until the pending lease sees both regions retire the key.
    pub async fn owe_listed(&self, log: &DatabaseLog, segment: SegmentId) -> Result<()> {
        if let Some(kept) = log.installed_keepers().await.map_err(rtdb_log::log_error)?
            .into_iter().find(|kept| kept.segment == segment)
        {
            self.owe_keeper_release(kept).await?;
        }
        Ok(())
    }

    /// Hand over the exact entry after a regional receipt, including a receipt recovered on retry.
    pub(super) async fn take_over_listed(&self, log: &DatabaseLog, segment: SegmentId) -> Result<()> {
        log.hand_over_installed(Some(segment), |kept| self.owe_keeper_release(kept)).await
    }

    /// Whether a row of `database` names a segment outside `journal`.
    pub(super) async fn owes_outside_journal(&self, database: Uuid, journal: &[(Uuid, SegmentRetirement)]) -> Result<bool> {
        let prefix = CollectionKind::KeeperRelease.of(database)?.into_key();
        let named: Vec<u128> = journal.iter().map(|(segment, _)| segment.as_u128()).collect();
        for object in self.store.list(Some(&prefix)).await? {
            let (segment, _) = release_of(&object.key, database)?;
            if owed_step::is_outside(&named, segment.as_u128()) { return Ok(true); }
        }
        Ok(false)
    }

    /// Whether the keepers of the ended `database` gave up everything. `keys_settled` says that every segment key of its
    /// log is tombstoned in both regions: no segment can still be dropped then, so no row can still appear.
    pub(super) async fn drops_completed(&self, database: Uuid, keys_settled: bool) -> Result<Option<DropsCompleted>> {
        let keepers_owe = self.owes_keeper_releases(database).await?;
        Ok(drops_complete(keys_settled, keepers_owe).then_some(DropsCompleted { database }))
    }

    /// Whether a keeper of any pool still owes bytes of `database`.
    pub async fn owes_keeper_releases(&self, database: Uuid) -> Result<bool> {
        let prefix = CollectionKind::KeeperRelease.of(database)?.into_key();
        Ok(!self.store.list(Some(&prefix)).await?.is_empty())
    }

    /// Whether a keeper of `pool` still owes bytes of `database`. That pool may not retire while one does.
    pub async fn pool_owes_keeper_releases(&self, database: Uuid, pool: &str) -> Result<bool> {
        let prefix = CollectionKind::KeeperRelease.of(database)?.into_key();
        for object in self.store.list(Some(&prefix)).await? {
            if release_of(&object.key, database)?.1 == pool { return Ok(true); }
        }
        Ok(false)
    }

    /// The rows whose segments belong to `pool`, in key order. The keys name the pool, so no other pool's row is read.
    pub async fn keeper_release_keys(&self, pool: &str) -> Result<Vec<(Uuid, ObjectKey)>> {
        let mut keys = Vec::new();
        for object in self.store.list(Some(&CollectionKind::KeeperRelease.directory()?)).await? {
            let database = CollectionKind::read(&object.key).map(|(_, database, _)| database)
                .ok_or_else(|| bad_key(&object.key, "invalid keeper release database"))?;
            if release_of(&object.key, database)?.1 == pool { keys.push((database, object.key)); }
        }
        keys.sort_by(|(_, a), (_, b)| a.as_str().cmp(b.as_str()));
        Ok(keys)
    }

    /// Reads the row at `key`, or `None` once it settled.
    pub async fn keeper_release(&self, database: Uuid, key: &ObjectKey) -> Result<Option<KeeperRelease>> {
        match self.store.read_object(key, ObjectRead::Fresh).await {
            Ok(bytes) => KeeperRelease::decode(key, database, &bytes).map(Some),
            Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// One attempt at every row of `log`'s database whose segment belongs to this node's own pool.
    pub async fn settle_database_releases(&self, log: &DatabaseLog) -> Result<()> {
        let prefix = CollectionKind::KeeperRelease.of(log.database())?.into_key();
        for object in self.store.list(Some(&prefix)).await? {
            if let Some(row) = self.keeper_release(log.database(), &object.key).await? && log.owns_keepers_of(row.kept()) {
                self.settle_keeper_release(log, &row, &[]).await?;
            }
        }
        Ok(())
    }

    /// One attempt to free the segment of `row` on every member that owes it, by a node of its own pool. `true` once the
    /// row is gone. `destroyed` holds the members whose stores an operator recorded as destroyed. One of them that still
    /// answers owes until it signs. While the key is not tombstoned in both regions nothing is sent and nothing settles.
    pub async fn settle_keeper_release(
        &self, log: &DatabaseLog, row: &KeeperRelease, destroyed: &[Member],
    ) -> Result<bool> {
        let Some(erased) = log.confirm_tombstoned_segment_drop(row.kept.segment).await? else {
            return Ok(false);
        };
        let released = log.release_members(&erased, &row.kept, &row.owing(), destroyed).await.map_err(rtdb_log::log_error)?;
        let evidence = evidence_of(&row.kept, &released);
        let key = row.key().encode()?;
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            if let Some(cleared) = self.settle_row_once(log.database(), &key, row, &evidence).await? { return Ok(cleared); }
        }
    }

    /// Writes `evidence` into the row at `key`, or answers `None` where the row moved meanwhile.
    async fn settle_row_once(
        &self, database: Uuid, key: &ObjectKey, row: &KeeperRelease, evidence: &[MemberEvidence],
    ) -> Result<Option<bool>> {
        let port = |act| async move {
            Ok::<_, Infallible>(self.release_row_act(database, key, row, evidence, act).await.unwrap_or_else(release_row_run::Told::Failed))
        };
        let Ok(end) = drive(release_row_run::begin(), port).await;
        match end {
            Ok(cleared) => Ok(Some(cleared)),
            Err(release_row_run::Unfinished::Moved) => Ok(None),
            Err(release_row_run::Unfinished::Other | release_row_run::Unfinished::Mismatch) => Err(malformed_release()),
            Err(release_row_run::Unfinished::Failed(error)) => Err(error),
        }
    }

    /// Carries out one act of [`release_row_run`] on the row at `key`. `evidence` holds what each member of `asked` answered,
    /// after the segment's key was seen tombstoned in both regions. An error says nothing of whether a write landed.
    async fn release_row_act(
        &self, database: Uuid, key: &ObjectKey, asked: &KeeperRelease, evidence: &[MemberEvidence],
        act: release_row_run::Act<(KeeperRelease, Tag)>,
    ) -> Result<release_row_run::Told<(KeeperRelease, Tag), Anomaly>> {
        use release_row_run::{Act, Told};
        Ok(match act {
            Act::Read => self.read_release_row(database, key, asked, evidence).await?,
            Act::Delete((_, tag)) =>
                Told::Written(matches!(self.store.delete_tagged(key, &tag).await?, DeleteOutcome::Deleted)),
            Act::Store((next, tag)) =>
                Told::Written(matches!(self.store.replace(key, &tag, next.encode()?).await?, ReplaceOutcome::Replaced(_))),
        })
    }

    /// Reads the row at `key` and writes `evidence` into what was read.
    async fn read_release_row(
        &self, database: Uuid, key: &ObjectKey, asked: &KeeperRelease, evidence: &[MemberEvidence],
    ) -> Result<release_row_run::Told<(KeeperRelease, Tag), Anomaly>> {
        use release_row_run::Told;
        let Some((bytes, tag)) = self.store.get_tagged(key).await? else { return Ok(Told::Gone) };
        let mut current = KeeperRelease::decode(key, database, &bytes)?;
        if current.kept != asked.kept { return Ok(Told::Other); }
        let (members, next) = settle_row(&current.members, evidence);
        current.members = members;
        Ok(match next {
            // The tombstone is permanent, so it still holds at the write.
            RowNext::Delete => Told::Paid((current, tag)),
            RowNext::Store => Told::Changed((current, tag)),
            RowNext::Keep => Told::Same,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_answer_or_a_destroyed_store_settles_a_member() {
        for silent in [MemberEvidence::Silent, MemberEvidence::KeyTombstoned] {
            assert_eq!(settle_member(MemberBytes::Owed, silent), MemberBytes::Owed);
            assert_eq!(settle_member(MemberBytes::Released, silent), MemberBytes::Released);
        }
        assert_eq!(settle_member(MemberBytes::Owed, MemberEvidence::Answered), MemberBytes::Released);
        assert_eq!(settle_member(MemberBytes::Owed, MemberEvidence::StoreDestroyed), MemberBytes::StoreDestroyed);
    }

    #[test]
    fn a_row_ends_only_with_a_dead_key_and_no_owing_member() {
        use MemberBytes::{Owed, Released, StoreDestroyed};
        assert!(release_complete(true, &[Released, StoreDestroyed, Released]));
        assert!(!release_complete(false, &[Released, Released, Released]));
        assert!(!release_complete(true, &[Released, Released, Owed]));
        assert!(!release_complete(true, &[]));
    }

    #[test]
    fn an_ended_database_is_forgotten_only_after_its_keys_and_its_keepers() {
        assert!(drops_complete(true, false));
        assert!(!drops_complete(true, true), "a keeper still stores a dropped segment");
        assert!(!drops_complete(false, false), "a live key can still leave a keeper owing");
    }

    #[test]
    fn a_journal_settles_a_log_only_without_a_segment_outside_it() {
        assert!(journal_settles_log(true, false, false));
        for (tiled, recorded, outside) in [(false, false, false), (true, true, false), (true, false, true)] {
            assert!(!journal_settles_log(tiled, recorded, outside));
        }
    }

    #[test]
    fn a_row_keeps_its_segment_and_each_members_state() {
        let database = Uuid::from_u128(7);
        let member = |id| Member { keeper: KeeperId(id), zone: Zone::new(format!("z{id}")).unwrap(), store: StoreIncarnation(id << 64) };
        let mut row = KeeperRelease::owed(SegmentKeepers {
            db: DbRef {
                cell: CellId::new("c1").unwrap(), db: DbId(7),
                pool: PoolId { domain: DomainId::new("d1").unwrap(), name: PoolName::new("p1").unwrap() },
            },
            segment: SegmentId(9), members: vec![member(1), member(2), member(3)], issued_by_ms: 5,
        }).unwrap();
        let inconsistent = SegmentKeepers { issued_by_ms: 4, ..row.kept.clone() };
        assert!(!row.kept.names_the_same(&inconsistent));
        row.members[1] = MemberBytes::Released;
        let key = row.key().encode().unwrap();
        assert_eq!(KeeperRelease::decode(&key, database, &row.encode().unwrap()).unwrap(), row);
        assert_eq!(row.owing(), [member(1), member(3)]);
        assert!(KeeperRelease::decode(&key, Uuid::from_u128(8), &row.encode().unwrap()).is_err());
    }

    #[test]
    fn the_destruction_bound_grows_with_the_backlog() {
        assert_eq!(physical_destruction_bound(0), Duration::ZERO);
        assert_eq!(physical_destruction_bound(1), physical_destruction_bound(KEEPER_RELEASES_PER_PASS));
        let pass = physical_destruction_bound(1) - KEEPER_CHECKPOINT_INTERVAL;
        assert_eq!(physical_destruction_bound(KEEPER_RELEASES_PER_PASS + 1), physical_destruction_bound(1) + pass);
    }
}
