//! Durable publication of public head transitions, partitioned by Logkeeper's head hash.

use std::sync::Arc;

use bytes::Bytes;
use logkeeper::{Condition, RegisterError, RegisterStore, Tag, head_key};
use logkeeper_contract::{BoxFuture, CellId, DbId, DbRef, PoolId, Refusal};
use uuid::Uuid;

use crate::scoped_head::{HeadObservation, decode, read_error};

const STATE_TAG: &[u8] = b"rtdb/headfeed-state/v1\0";
const DUE_TAG: &[u8] = b"rtdb/due/v1\0";
const RETAINED: u64 = 8192;
pub const HEAD_FEED_SHARDS: usize = 256;

pub trait FeedRegisters: RegisterStore {
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), RegisterError>>;
}

pub struct HeadFeed(Arc<dyn FeedRegisters>);

pub struct HeadFeedPage {
    pub entries: Vec<(u64, DbRef, HeadFeedEntry)>,
    pub next: u64,
}

pub enum HeadFeedEntry {
    Head(HeadObservation),
    Due(DeadlineDue),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeadlineDue {
    pub slot: String,
    pub at: i64,
    pub token: Uuid,
}

fn due_bytes(db: &DbRef, event: &DeadlineDue) -> Result<Bytes, RegisterError> {
    let mut bytes = DUE_TAG.to_vec();
    for field in [db.cell.as_str(), db.pool.as_str(), &event.slot] {
        let length = u16::try_from(field.len()).map_err(|_| corrupted())?;
        bytes.extend_from_slice(&length.to_be_bytes());
        bytes.extend_from_slice(field.as_bytes());
    }
    bytes.extend_from_slice(&db.db.0.to_be_bytes());
    bytes.extend_from_slice(event.token.as_bytes());
    bytes.extend_from_slice(&event.at.to_be_bytes());
    Ok(bytes.into())
}

fn decode_due(bytes: &[u8]) -> Option<(DbRef, DeadlineDue)> {
    fn string(bytes: &[u8]) -> Option<(&str, &[u8])> {
        let (length, rest) = bytes.split_first_chunk::<2>()?;
        let (text, rest) = rest.split_at_checked(usize::from(u16::from_be_bytes(*length)))?;
        Some((std::str::from_utf8(text).ok()?, rest))
    }
    let (cell, rest) = string(bytes.strip_prefix(DUE_TAG)?)?;
    let (pool, rest) = string(rest)?;
    let (slot, rest) = string(rest)?;
    let (db, rest) = rest.split_first_chunk::<16>()?;
    let (token, at) = rest.split_first_chunk::<16>()?;
    Some((DbRef { cell: CellId::new(cell)?, pool: PoolId::new(pool)?, db: DbId(u128::from_be_bytes(*db)) },
        DeadlineDue { slot: slot.into(), at: i64::from_be_bytes(at.try_into().ok()?), token: Uuid::from_bytes(*token) }))
}

#[derive(Debug)]
pub enum HeadFeedError {
    Retired,
    Refused(Refusal),
}

struct Shard<'a> {
    pool: &'a PoolId,
    index: u8,
}

impl<'a> Shard<'a> {
    fn of(pool: &'a PoolId, key: &str) -> Result<Self, RegisterError> {
        let index = key.rsplit('/').nth(1).and_then(|hex| u8::from_str_radix(hex, 16).ok()).ok_or_else(corrupted)?;
        Ok(Self { pool, index })
    }

    fn state(&self) -> String { format!("headfeed-state/{}/{:02x}", self.pool, self.index) }
    fn entry(&self, sequence: u64) -> String { format!("headfeed/{}/{:02x}/{sequence:020}", self.pool, self.index) }
}

#[derive(Default)]
struct State {
    tail: u64,
    pending: Option<Transition>,
    due: Option<Bytes>,
}

#[derive(Clone)]
struct Transition {
    condition: Condition,
    head: Bytes,
    publish: bool,
}

impl State {
    fn bytes(&self) -> Result<Bytes, RegisterError> {
        let mut bytes = STATE_TAG.to_vec();
        // A failed head CAS can leave the tail unchanged. A helper must still lose the old state tag.
        bytes.extend_from_slice(Uuid::new_v4().as_bytes());
        bytes.extend_from_slice(&self.tail.to_be_bytes());
        if let Some(due) = &self.due {
            bytes.push(3);
            bytes.extend_from_slice(due);
        } else if let Some(pending) = &self.pending {
            bytes.push(if pending.publish { 1 } else { 2 });
            let expected = match &pending.condition {
                Condition::Absent => "",
                Condition::Matches(tag) if !tag.0.is_empty() => &tag.0,
                Condition::Matches(_) => return Err(corrupted()),
            };
            let length = u16::try_from(expected.len()).map_err(|_| corrupted())?;
            bytes.extend_from_slice(&length.to_be_bytes());
            bytes.extend_from_slice(expected.as_bytes());
            bytes.extend_from_slice(&pending.head);
        }
        Ok(bytes.into())
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let (_, bytes) = bytes.strip_prefix(STATE_TAG)?.split_first_chunk::<16>()?;
        let (tail, bytes) = bytes.split_first_chunk::<8>()?;
        let tail = u64::from_be_bytes(*tail);
        if bytes.is_empty() {
            return Some(Self { tail, pending: None, due: None });
        }
        let (&kind, bytes) = bytes.split_first()?;
        if kind == 3 {
            decode_due(bytes)?;
            return Some(Self { tail, pending: None, due: Some(Bytes::copy_from_slice(bytes)) });
        }
        let publish = match kind { 1 => true, 2 => false, _ => return None };
        let (length, bytes) = bytes.split_first_chunk::<2>()?;
        let (expected, head) = bytes.split_at_checked(usize::from(u16::from_be_bytes(*length)))?;
        let condition = if expected.is_empty() {
            Condition::Absent
        } else {
            Condition::Matches(Tag(std::str::from_utf8(expected).ok()?.to_owned()))
        };
        Some(Self { tail, pending: Some(Transition { condition, head: Bytes::copy_from_slice(head), publish }), due: None })
    }
}

fn corrupted() -> RegisterError { RegisterError::Failed("Invalid RTDB head feed".into()) }

impl HeadFeed {
    pub fn new(store: Arc<dyn FeedRegisters>) -> Self { Self(store) }

    async fn state(&self, key: &str) -> Result<(State, Condition), RegisterError> {
        match self.0.get(key).await? {
            Some((bytes, tag)) => Ok((State::decode(&bytes).ok_or_else(corrupted)?, Condition::Matches(tag))),
            None => Ok((State::default(), Condition::Absent)),
        }
    }

    pub(crate) async fn put(
        &self, pool: &PoolId, key: &str, head: Bytes, condition: Condition, publish: bool,
    ) -> Result<Tag, RegisterError> {
        let shard = Shard::of(pool, key)?;
        let state_key = shard.state();
        let pending = Transition { condition, head, publish };
        loop {
            let (mut state, expected) = self.state(&state_key).await?;
            if state.pending.is_some() || state.due.is_some() {
                self.finish(&shard, &state_key, &state, expected).await?;
                continue;
            }
            if publish && state.tail == u64::MAX { return Err(corrupted()); }
            state.pending = Some(pending.clone());
            match self.0.put(&state_key, state.bytes()?, expected).await {
                Ok(tag) => return self.finish(&shard, &state_key, &state, Condition::Matches(tag)).await
                    .map_err(|_| RegisterError::Ambiguous)?.ok_or(RegisterError::Lost),
                Err(RegisterError::Lost) => continue,
                Err(error) => return Err(error),
            }
        }
    }

    pub async fn publish_due(&self, db: &DbRef, event: &DeadlineDue) -> Result<(), RegisterError> {
        let shard = Shard::of(&db.pool, &head_key(db))?;
        let state_key = shard.state();
        let body = due_bytes(db, event)?;
        loop {
            let (mut state, expected) = self.state(&state_key).await?;
            if state.pending.is_some() || state.due.is_some() {
                let same = state.due.as_ref() == Some(&body);
                self.finish(&shard, &state_key, &state, expected).await?;
                if same { return Ok(()); }
                continue;
            }
            if state.tail == u64::MAX { return Err(corrupted()); }
            state.due = Some(body.clone());
            match self.0.put(&state_key, state.bytes()?, expected).await {
                Ok(tag) => {
                    self.finish(&shard, &state_key, &state, Condition::Matches(tag)).await?;
                    return Ok(());
                }
                Err(RegisterError::Lost) => {}
                Err(error) => return Err(error),
            }
        }
    }

    async fn publish(&self, shard: &Shard<'_>, tail: u64, body: &Bytes) -> Result<Tag, RegisterError> {
        let entry = shard.entry(tail);
        let tag = match self.0.put(&entry, body.clone(), Condition::Absent).await {
            Ok(tag) => tag,
            Err(RegisterError::Lost) => self.0.get(&entry).await?
                .and_then(|(stored, tag)| (&stored == body).then_some(tag)).ok_or_else(corrupted)?,
            Err(error) => return Err(error),
        };
        if tail > RETAINED { self.0.delete(&shard.entry(tail - RETAINED)).await?; }
        Ok(tag)
    }

    // The intent survives the authority CAS. Another writer or a watcher can finish it after a lost reply or crash.
    async fn finish(&self, shard: &Shard<'_>, state_key: &str, state: &State, expected: Condition)
        -> Result<Option<Tag>, RegisterError>
    {
        if let Some(body) = &state.due {
            let (db, _) = decode_due(body).ok_or_else(corrupted)?;
            if db.pool != *shard.pool || Shard::of(shard.pool, &head_key(&db))?.index != shard.index {
                return Err(corrupted());
            }
            let tail = state.tail.checked_add(1).ok_or_else(corrupted)?;
            let tag = self.publish(shard, tail, body).await?;
            match self.0.put(state_key, State { tail, ..State::default() }.bytes()?, expected).await {
                Ok(_) | Err(RegisterError::Lost) => return Ok(Some(tag)),
                Err(error) => return Err(error),
            }
        }
        let turn = state.pending.as_ref().ok_or_else(corrupted)?;
        let record = crate::scoped_head::record_for_feed(&turn.head).ok_or_else(corrupted)?;
        let key = head_key(&record.db);
        if record.db.pool != *shard.pool || Shard::of(shard.pool, &key)?.index != shard.index {
            return Err(corrupted());
        }
        let applied = match self.0.put(&key, turn.head.clone(), turn.condition.clone()).await {
            Ok(tag) => Some(tag),
            Err(RegisterError::Lost) => self.0.get(&key).await?
                .and_then(|(head, tag)| (head == turn.head).then_some(tag)),
            Err(error) => return Err(error),
        };
        let mut tail = state.tail;
        if applied.is_some() && turn.publish {
            tail = tail.checked_add(1).ok_or_else(corrupted)?;
            self.publish(shard, tail, &turn.head).await?;
        }
        match self.0.put(state_key, State { tail, ..State::default() }.bytes()?, expected).await {
            Ok(_) => Ok(applied),
            Err(RegisterError::Lost) if applied.is_some() => Ok(applied),
            Err(RegisterError::Lost) => Err(RegisterError::Ambiguous),
            Err(error) => Err(error),
        }
    }

    pub async fn page(&self, pool: &PoolId, shard: u8, after: u64, limit: usize) -> Result<HeadFeedPage, HeadFeedError> {
        let index = shard;
        let refused = |error| HeadFeedError::Refused(read_error(error));
        let corrupt = || HeadFeedError::Refused(Refusal::Corrupted);
        let shard = Shard { pool, index };
        let key = shard.state();
        let tail = loop {
            let (state, expected) = self.state(&key).await.map_err(refused)?;
            if state.pending.is_none() && state.due.is_none() { break state.tail; }
            self.finish(&shard, &key, &state, expected).await.map_err(refused)?;
        };
        if after < tail.saturating_sub(RETAINED) { return Err(HeadFeedError::Retired); }
        if after > tail { return Err(HeadFeedError::Refused(Refusal::InvalidBasis)); }
        let mut entries = Vec::new();
        let mut next = after;
        while next < tail && entries.len() < limit {
            next += 1;
            let (bytes, _) = self.0.get(&shard.entry(next)).await.map_err(refused)?.ok_or(HeadFeedError::Retired)?;
            let (db, entry) = if let Some((db, event)) = decode_due(&bytes) {
                (db, HeadFeedEntry::Due(event))
            } else {
                let (record, writer_epoch, cut, _) = decode(&bytes).ok_or_else(corrupt)?;
                (record.db, HeadFeedEntry::Head(HeadObservation {
                    head: logkeeper_contract::Versioned { value: record.head, version: record.version },
                    writer_epoch, cut,
                }))
            };
            if db.pool != *pool || Shard::of(pool, &head_key(&db)).map_err(refused)?.index != index {
                return Err(corrupt());
            }
            entries.push((next, db, entry));
        }
        Ok(HeadFeedPage { entries, next })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use logkeeper::MemoryRegisters;
    use logkeeper_contract::{EMPTY_CHAIN, Head, HeadRecord, HeadVersion, Lsn, RootBasis};

    use super::*;
    use crate::scoped_head::ScopedHeadRegisters;

    #[derive(Default)]
    struct Registers {
        inner: MemoryRegisters,
        fail_publication: AtomicBool,
    }

    impl RegisterStore for Registers {
        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
            self.inner.get(key)
        }

        fn put<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
            if key.starts_with("headfeed/") && self.fail_publication.swap(false, Ordering::SeqCst) {
                Box::pin(async { Err(RegisterError::Busy) })
            } else {
                self.inner.put(key, bytes, condition)
            }
        }
    }

    impl FeedRegisters for Registers {
        fn delete<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<(), RegisterError>> {
            Box::pin(async { Ok(()) })
        }
    }

    fn record(db: DbRef, version: u64) -> Bytes {
        HeadRecord {
            db, version: HeadVersion(version), nonce: u128::from(version),
            head: Head::Cold { root: Bytes::new(), through: Lsn(0), chain: EMPTY_CHAIN, basis: RootBasis::Empty, last_masking: Lsn(0) },
        }.bytes().into()
    }

    #[tokio::test]
    async fn a_watch_finishes_a_committed_head_after_publication_was_interrupted() {
        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some(Arc::clone(&feed));
        let db = DbRef { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap(), db: DbId(1) };
        let key = head_key(&db);
        let shard = Shard::of(&db.pool, &key).unwrap();
        raw.fail_publication.store(true, Ordering::SeqCst);
        assert_eq!(registers.put(&key, record(db.clone(), 1), Condition::Absent).await, Err(RegisterError::Ambiguous));
        let (_, tag) = registers.get(&key).await.unwrap().unwrap();
        let first = feed.page(&db.pool, shard.index, 0, 1).await.unwrap();
        assert!(matches!(&first.entries[0].2, HeadFeedEntry::Head(head) if head.head.version.0 == 1));
        assert_eq!(first.next, 1);

        assert_eq!(registers.put(&key, record(db.clone(), 2), Condition::Absent).await, Err(RegisterError::Lost));
        registers.put(&key, record(db.clone(), 2), Condition::Matches(tag)).await.unwrap();
        let second = feed.page(&db.pool, shard.index, first.next, 1).await.unwrap();
        assert!(matches!(&second.entries[0].2, HeadFeedEntry::Head(head) if head.head.version.0 == 2));
        assert_eq!(second.next, 2);
        assert!(feed.page(&db.pool, shard.index, second.next, 1).await.unwrap().entries.is_empty());
    }

    #[tokio::test]
    async fn a_due_entry_resumes_after_a_lost_publication_without_changing_the_head() {
        let store = Arc::new(Registers::default());
        let feed = HeadFeed::new(store.clone());
        let db = DbRef { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap(), db: DbId(1) };
        let key = head_key(&db);
        let shard = Shard::of(&db.pool, &key).unwrap();
        let event = DeadlineDue { slot: "refresh".into(), at: 123, token: Uuid::from_u128(7) };
        store.fail_publication.store(true, Ordering::SeqCst);
        assert!(feed.publish_due(&db, &event).await.is_err());
        let page = feed.page(&db.pool, shard.index, 0, 1).await.unwrap();
        assert_eq!(page.next, 1);
        assert_eq!(page.entries[0].1, db);
        assert!(matches!(&page.entries[0].2, HeadFeedEntry::Due(due) if due == &event));
        assert!(feed.page(&db.pool, shard.index, page.next, 1).await.unwrap().entries.is_empty());
        assert!(store.get(&key).await.unwrap().is_none());
        let mut unknown = due_bytes(&db, &event).unwrap().to_vec();
        unknown[9] = b'9';
        assert!(decode_due(&unknown).is_none());
    }

    #[tokio::test]
    async fn any_missing_entry_under_the_tail_retires_the_cursor() {
        let store = Arc::new(Registers::default());
        let feed = HeadFeed::new(store.clone());
        let pool = PoolId::new("pool").unwrap();
        let shard = Shard { pool: &pool, index: 0 };
        store.put(&shard.state(), State { tail: RETAINED + 1, ..State::default() }.bytes().unwrap(), Condition::Absent).await.unwrap();

        assert!(matches!(feed.page(&pool, 0, 0, 1).await, Err(HeadFeedError::Retired)));
        assert!(matches!(feed.page(&pool, 0, 1, 1).await, Err(HeadFeedError::Retired)));
    }
}
