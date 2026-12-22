//! The bytes a dropped segment still has on its keepers' disks, one row per segment
//! (`collection/keeper-release/<db>/<segment>/<pool>`).
//!
//! The journal row beside it settles once the segment's key is gone from both regions, and a keeper that missed the drop
//! is not in that fact. This row is, and it alone owns it. It is written before the first `drop_segment`, holds the whole
//! segment and a checkpoint that covers it, and names the segment's pool, whose nodes alone ask the keepers. It outlives
//! the key, the journal row, the writer and the pool the database moved to, and is deleted only when every genesis member
//! answered or its store is recorded as destroyed.

use std::time::Duration;

use bytes::Bytes;
use logkeeper_contract::{Checkpoint, Lsn, Member, Refusal, SegmentGenesis, SegmentRef};
use rtdb_blob::{CreateOutcome, DeleteOutcome, ReplaceOutcome, key::ObjectKey};
use rtdb_log::{DatabaseLog, TrimBasis, database_scope::{RELEASE_CALL_TIMEOUT, RELEASE_CALLS_PER_MEMBER}};
use rtdb_store::ObjectRead;
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::ordered_hex::hex_bytes;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{CollectionKey, CollectionRecords, bad_key};
pub use super::release::{MemberBytes, MemberEvidence, release_complete, settle_member};

const KEEPER_RELEASE_FORMAT: u8 = 1;
const KEEPER_RELEASE_PREFIX: &str = "collection/keeper-release";

/// How often a node asks the keepers of its pool again for what they still owe.
pub const KEEPER_RELEASE_RETRY: Duration = Duration::from_secs(30);

/// Rows one pass of one node takes. A later pass starts where this one stopped.
pub const KEEPER_RELEASES_PER_PASS: usize = 256;

/// Rows one pass asks for at the same time.
pub const KEEPER_RELEASES_AT_ONCE: usize = 16;

/// Passes a segment can need once all its members answer: a member with a tail above the checkpoint gives it up only on
/// the signed last positions of a quorum, which an earlier pass collects.
const PASSES_PER_RELEASE: u32 = 2;

/// By when the bytes of every one of `owed` segments of a pool are gone from its keepers' disks. It runs from the moment
/// their keys are tombstoned in both regions, every genesis member answers and a node of the segments' own pool runs. A
/// database that moved leaves its earlier segments to its former pool, so that pool needs a running node too, and it
/// cannot retire before then. No bound holds for a member that never answers: the row then stays until an operator
/// records that the member's store is destroyed. The bytes are unreadable from the key's deletion on, whatever this says.
pub const fn physical_destruction_bound(owed: usize) -> Duration {
    let rounds = (KEEPER_RELEASES_PER_PASS / KEEPER_RELEASES_AT_ONCE) as u32;
    let pass = KEEPER_RELEASE_RETRY.saturating_add(RELEASE_CALL_TIMEOUT.saturating_mul(RELEASE_CALLS_PER_MEMBER * rounds));
    let passes = owed.div_ceil(KEEPER_RELEASES_PER_PASS);
    let passes = if passes > u32::MAX as usize { u32::MAX } else { passes as u32 };
    pass.saturating_mul(passes.saturating_mul(PASSES_PER_RELEASE))
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredRelease {
    format: u8,
    genesis: String,
    coverage: String,
    members: Vec<MemberBytes>,
}

/// A dropped segment whose bytes some keeper may still store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeeperRelease {
    segment: SegmentRef,
    coverage: Checkpoint,
    /// One entry for each genesis member, in genesis order.
    members: Vec<MemberBytes>,
}

fn malformed_release() -> Anomaly {
    Anomaly::from_code(crate::errors::RETIREMENT_RECORD, "The keeper release row is malformed")
}

fn unhex_bytes(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) || !text.is_ascii() {
        return None;
    }
    (0..text.len()).step_by(2).map(|at| u8::from_str_radix(&text[at..at + 2], 16).ok()).collect()
}

impl KeeperRelease {
    fn owed(segment: &SegmentRef, coverage: &Checkpoint) -> Result<Self> {
        if !segment.consistent() || !coverage.db.same_database(segment.db()) || segment.members().is_empty() {
            return Err(rtdb_log::log_error(Refusal::InvalidBasis));
        }
        Ok(Self {
            segment: segment.clone(), coverage: coverage.clone(), members: vec![MemberBytes::Owed; segment.members().len()],
        })
    }

    pub fn segment(&self) -> &SegmentRef { &self.segment }

    pub fn pool(&self) -> &str { self.segment.db().pool.name.as_str() }

    /// The members that have not settled.
    pub fn owing(&self) -> Vec<Member> {
        self.segment.members().iter().zip(&self.members)
            .filter(|(_, state)| matches!(state, MemberBytes::Owed)).map(|(member, _)| member.clone()).collect()
    }

    fn key(&self) -> CollectionKey {
        CollectionKey::KeeperRelease {
            database: Uuid::from_u128(self.segment.db().db.0), segment: Uuid::from_u128(self.segment.id.0),
            pool: self.pool().to_owned(),
        }
    }

    fn encode(&self) -> Result<Bytes> {
        serde_json::to_vec(&StoredRelease {
            format: KEEPER_RELEASE_FORMAT, genesis: hex_bytes(&self.segment.genesis.bytes()),
            coverage: hex_bytes(&self.coverage.bytes()), members: self.members.clone(),
        }).map(Bytes::from).map_err(|_| malformed_release())
    }

    /// Decodes the row stored at `key`, which must be the segment the row holds.
    fn decode(key: &ObjectKey, bytes: &[u8]) -> Result<Self> {
        let stored: StoredRelease = serde_json::from_slice(bytes).map_err(|_| malformed_release())?;
        let genesis = unhex_bytes(&stored.genesis).and_then(|bytes| SegmentGenesis::decode(&bytes)).ok_or_else(malformed_release)?;
        let coverage = unhex_bytes(&stored.coverage).and_then(|bytes| Checkpoint::decode(&bytes)).ok_or_else(malformed_release)?;
        let row = Self { members: stored.members, ..Self::owed(&SegmentRef::new(genesis), &coverage)? };
        if stored.format != KEEPER_RELEASE_FORMAT || row.members.len() != row.segment.members().len()
            || row.key().encode()? != *key
        {
            return Err(bad_key(key, "the keeper release row belongs to another segment"));
        }
        Ok(row)
    }
}

impl CollectionRecords<'_> {
    /// Records, before the first drop of `segment`, that its keepers owe its bytes. A row already there keeps its settled
    /// members and takes the later checkpoint. The checkpoint is the trim decision's, which must cover the segment to `end`.
    pub(super) async fn owe_keeper_release(&self, segment: &SegmentRef, end: Lsn, basis: &TrimBasis) -> Result<()> {
        if !basis.covers(segment.db(), end) {
            return Err(rtdb_log::log_error(Refusal::InvalidBasis));
        }
        let owed = KeeperRelease::owed(segment, basis.checkpoint())?;
        let key = owed.key().encode()?;
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            let installed = match self.store.get_tagged(&key).await? {
                None => matches!(self.store.create(&key, owed.encode()?).await?, CreateOutcome::Created(_)),
                Some((bytes, tag)) => {
                    let mut held = KeeperRelease::decode(&key, &bytes)?;
                    if held.segment != owed.segment {
                        return Err(malformed_release());
                    }
                    if held.coverage.through >= owed.coverage.through {
                        return Ok(());
                    }
                    held.coverage = owed.coverage.clone();
                    matches!(self.store.replace(&key, &tag, held.encode()?).await?, ReplaceOutcome::Replaced(_))
                }
            };
            if installed {
                return Ok(());
            }
        }
    }

    /// Whether a keeper of any pool still owes bytes of `database`.
    pub async fn owes_keeper_releases(&self, database: Uuid) -> Result<bool> {
        let prefix = ObjectKey::new(format!("{KEEPER_RELEASE_PREFIX}/{}", database.simple()))?;
        Ok(!self.store.list(Some(&prefix)).await?.is_empty())
    }

    /// Whether a keeper of `pool` still owes bytes of `database`. That pool may not retire while one does.
    pub async fn pool_owes_keeper_releases(&self, database: Uuid, pool: &str) -> Result<bool> {
        let prefix = ObjectKey::new(format!("{KEEPER_RELEASE_PREFIX}/{}", database.simple()))?;
        for object in self.store.list(Some(&prefix)).await? {
            let CollectionKey::KeeperRelease { pool: named, .. } = CollectionKey::parse(&object.key, database)? else {
                return Err(bad_key(&object.key, "unexpected key under keeper release prefix"));
            };
            if named == pool {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The rows whose segments belong to `pool`, in key order. The keys name the pool, so no other pool's row is read.
    pub async fn keeper_release_keys(&self, pool: &str) -> Result<Vec<(Uuid, ObjectKey)>> {
        let mut keys = Vec::new();
        for object in self.store.list(Some(&ObjectKey::new(KEEPER_RELEASE_PREFIX)?)).await? {
            let database = object.key.as_str().strip_prefix(KEEPER_RELEASE_PREFIX)
                .and_then(|rest| rest.strip_prefix('/')?.split_once('/'))
                .and_then(|(database, _)| super::parse_simple_uuid(database))
                .ok_or_else(|| bad_key(&object.key, "invalid keeper release database"))?;
            match CollectionKey::parse(&object.key, database)? {
                CollectionKey::KeeperRelease { pool: named, .. } if named == pool => keys.push((database, object.key)),
                CollectionKey::KeeperRelease { .. } => {}
                _ => return Err(bad_key(&object.key, "unexpected key under keeper release prefix")),
            }
        }
        keys.sort_by(|(_, a), (_, b)| a.as_str().cmp(b.as_str()));
        Ok(keys)
    }

    /// Reads the row at `key`, or `None` once it settled.
    pub async fn keeper_release(&self, key: &ObjectKey) -> Result<Option<KeeperRelease>> {
        match self.store.read_object(key, ObjectRead::Fresh).await {
            Ok(bytes) => KeeperRelease::decode(key, &bytes).map(Some),
            Err(rtdb_blob::error::Error::MissingObject(_)) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    /// One attempt at every row of `log`'s database whose segment belongs to this node's own pool.
    pub async fn settle_database_releases(&self, log: &DatabaseLog) -> Result<()> {
        let prefix = ObjectKey::new(format!("{KEEPER_RELEASE_PREFIX}/{}", log.database().simple()))?;
        for object in self.store.list(Some(&prefix)).await? {
            if let Some(row) = self.keeper_release(&object.key).await? && log.owns_keepers_of(row.segment()) {
                self.settle_keeper_release(log, &row, &[]).await?;
            }
        }
        Ok(())
    }

    /// One attempt to free the segment of `row` on every member that owes it, by a node of its own pool. `true` once the
    /// row is gone. `destroyed` holds the members whose stores an operator recorded as destroyed. While the key is not
    /// tombstoned in both regions nothing is sent and nothing settles.
    pub async fn settle_keeper_release(
        &self, log: &DatabaseLog, row: &KeeperRelease, destroyed: &[Member],
    ) -> Result<bool> {
        let Some(erased) = log.confirm_tombstoned_segment_drop(row.segment.id).await? else {
            return Ok(false);
        };
        let released = log.release_members(&erased, &row.segment, &row.coverage, &row.owing()).await
            .map_err(rtdb_log::log_error)?;
        let evidence: Vec<MemberEvidence> = row.segment.members().iter().map(|member| {
            if released.iter().any(|answer| answer.member() == member) {
                MemberEvidence::Answered
            } else if destroyed.contains(member) {
                MemberEvidence::StoreDestroyed
            } else {
                MemberEvidence::Silent
            }
        }).collect();
        let key = row.key().encode()?;
        let mut backoff = self.store.cas_backoff();
        loop {
            backoff.wait().await;
            let Some((bytes, tag)) = self.store.get_tagged(&key).await? else { return Ok(true) };
            let mut current = KeeperRelease::decode(&key, &bytes)?;
            if current.segment != row.segment {
                return Err(malformed_release());
            }
            let before = current.members.clone();
            for (state, evidence) in current.members.iter_mut().zip(&evidence) {
                *state = settle_member(*state, *evidence);
            }
            // The tombstone is permanent, so it still holds at this write.
            if release_complete(true, &current.members) {
                if matches!(self.store.delete_tagged(&key, &tag).await?, DeleteOutcome::Deleted) {
                    return Ok(true);
                }
            } else if current.members == before
                || matches!(self.store.replace(&key, &tag, current.encode()?).await?, ReplaceOutcome::Replaced(_))
            {
                return Ok(false);
            }
        }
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
    fn the_destruction_bound_grows_with_the_backlog() {
        assert_eq!(physical_destruction_bound(0), Duration::ZERO);
        assert_eq!(physical_destruction_bound(1), physical_destruction_bound(KEEPER_RELEASES_PER_PASS));
        assert_eq!(physical_destruction_bound(KEEPER_RELEASES_PER_PASS + 1), physical_destruction_bound(1) * 2);
    }
}
