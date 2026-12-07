//! Durable publication of public head transitions to ordered, independently split ranges.

use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use logkeeper::{Condition, RegisterError, RegisterStore, Tag, head_key};
use logkeeper_contract::{BoxFuture, DbId, DbRef, Head, PoolId, Refusal, Scope};
use crate::{deadline::valid_role, feed_key::FeedInterval, feed_key::MAX_FEED_KEY};
use uuid::Uuid;

use crate::scoped_head::{HeadObservation, decode, read_error};

mod merge;
mod publication;
mod replay;
mod snapshot;
mod summary;

pub use publication::repair_prefix;
pub(crate) use publication::PublicationId;
pub use replay::{HeadReplayPage, HeadReplayPlan, HeadReplayPoint, HeadReplayTail, ReplayHistoryLoss};
pub use snapshot::{HeadSnapshotCursor, HeadSnapshotPage};
use merge::{Folded, Join, read_pair};
pub use merge::merge_repair_prefix;
use publication::{BATCH_SIZE, Batch};
pub use summary::summary_repair_prefix;
pub use summary::summary_cursor;
use summary::valid_summary_cursor;

pub mod notifier;
use notifier::FeedNotifier;

const STATE_TAG: &[u8] = b"rtdb/headfeed-state/v7\0";
const ROOTS_SHARD: &str = "roots";
const ROOTS_TAG: &[u8] = b"rtdb/roots-rotated/v1\0";
const DUE_TAG: &[u8] = b"rtdb/due/v4\0";
const RETAINED: u64 = 8192;
const REPLAY_RETAINED: u64 = 2 * RETAINED;
const ENTRY_TAG: &[u8] = b"rtdb/headfeed-entry/v1\0";
const SPLIT_RATE: u32 = 128;
const MAX_SHARD_LEN: usize = 2 + 9 * MAX_FEED_KEY;

pub enum TaggedSummary {
    Missing,
    Unchanged,
    Changed(Bytes, Tag),
}

pub trait FeedRegisters: RegisterStore {
    fn runtime_now(&self) -> std::time::Instant;
    fn read_tagged<'a>(&'a self, key: &'a str, tag: &'a Tag) -> BoxFuture<'a, Result<TaggedSummary, RegisterError>>;
    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), RegisterError>>;
    fn feed_key<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, Result<Vec<u8>, RegisterError>>;
    fn list_heads<'a>(&'a self, prefix: &'a str, after: &'a str, limit: usize) -> BoxFuture<'a, Result<Vec<String>, RegisterError>>;
}

pub struct HeadFeed(Arc<dyn FeedRegisters>, Arc<FeedNotifier>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ChangeKind { Created = 1, Forked, Parked, Woken, Restored, Dropped, Lost, Moved, Suspended, Resumed, Continued, Due, RootsRotated, Split, RowDue }

impl ChangeKind {
    fn decode(value: u8) -> Option<Self> {
        use ChangeKind::*;
        Some(match value {
            1 => Created, 2 => Forked, 3 => Parked, 4 => Woken, 5 => Restored, 6 => Dropped,
            7 => Lost, 8 => Moved, 9 => Suspended, 10 => Resumed, 11 => Continued, 12 => Due, 13 => RootsRotated, 14 => Split, 15 => RowDue, _ => return None,
        })
    }

    pub(crate) fn for_head(head: &Head, condition: &Condition) -> Self {
        match head {
            Head::Cold(logkeeper_contract::ColdImage { basis: logkeeper_contract::RootBasis::Fork { .. }, .. }) if *condition == Condition::Absent => Self::Forked,
            Head::Cold(..) if *condition == Condition::Absent => Self::Created,
            Head::Cold(..) => Self::Parked,
            Head::Hot { .. } => Self::Woken,
            Head::End { cause: logkeeper_contract::EndCause::Lost { .. }, .. } => Self::Lost,
            Head::End { cause: logkeeper_contract::EndCause::Moved { .. }, .. } => Self::Moved,
            Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. } => Self::Split,
            Head::End { .. } => Self::Dropped,
        }
    }
}

pub struct HeadChange {
    pub shard: String,
    pub sequence: u64,
    pub db: DbRef,
    pub feed_key: Bytes,
    pub kind: ChangeKind,
    pub previous_writer_epoch: Option<u64>,
    pub head: Option<HeadObservation>,
    pub detail: Bytes,
    pub encoded_bytes: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeadlineDue {
    pub role: String,
    pub at_micros: i64,
    pub token: Uuid,
}

const ROW_DUE_TAG: &[u8] = b"rtdb/row-due/v2\0";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RowDueNotice {
    pub fired_at_micros: i64,
    pub event_id: Uuid,
}

impl RowDueNotice {
    pub fn valid(self) -> bool { self.fired_at_micros >= 0 && !self.event_id.is_nil() }

    pub(crate) fn bytes(self) -> Vec<u8> {
        [ROW_DUE_TAG, self.fired_at_micros.to_be_bytes().as_slice(), self.event_id.as_bytes()].concat()
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut bytes = bytes.strip_prefix(ROW_DUE_TAG)?;
        let fired_at_micros = i64::from_be_bytes(take_num(&mut bytes)?);
        let event_id = Uuid::from_bytes(take_num(&mut bytes)?);
        let notice = Self { fired_at_micros, event_id };
        (bytes.is_empty() && notice.valid()).then_some(notice)
    }
}

impl DeadlineDue {
    fn bytes(&self) -> Result<Vec<u8>, RegisterError> {
        if !valid_role(&self.role) || self.at_micros < 0 { return Err(corrupted()); }
        let mut bytes = DUE_TAG.to_vec();
        field(&mut bytes, self.role.as_bytes())?;
        bytes.extend_from_slice(self.token.as_bytes());
        bytes.extend_from_slice(&self.at_micros.to_be_bytes());
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let mut bytes = bytes.strip_prefix(DUE_TAG)?;
        let role = std::str::from_utf8(take_field(&mut bytes)?).ok()?;
        if !valid_role(role) { return None; }
        let token = Uuid::from_bytes(take_num(&mut bytes)?);
        let at_micros = i64::from_be_bytes(take_num(&mut bytes)?);
        (bytes.is_empty() && at_micros >= 0).then(|| Self { role: role.to_owned(), at_micros, token })
    }
}

pub fn decode_roots_rotated(detail: &[u8]) -> Option<u64> {
    let version = u64::from_be_bytes(detail.strip_prefix(ROOTS_TAG)?.try_into().ok()?);
    (version > 0).then_some(version)
}

pub struct HeadFeedPage {
    pub shard: String,
    pub entries: Vec<HeadChange>,
    pub after: u64,
    pub through: u64,
    pub more: bool,
}

struct ReadShard {
    name: String,
    after: u64,
    sealed_through: Option<u64>,
}

#[derive(Debug)]
pub enum HeadFeedError {
    Retired,
    HistoryLoss(ReplayHistoryLoss),
    Refused(Refusal),
}

fn key_path(key: &[u8]) -> String {
    use std::fmt::Write as _;
    let (&first, suffix) = key.split_first().unwrap_or((&0, &[]));
    let mut path = format!("{first:02x}");
    for &byte in suffix {
        write!(path, "1{byte:08b}").expect("writing to a string");
    }
    path
}

pub fn valid_shard(shard: &str) -> bool {
    shard.len() <= MAX_SHARD_LEN && shard.as_bytes().get(..2).is_some_and(|base| {
        base.iter().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    }) && shard.as_bytes()[2..].iter().all(|byte| matches!(byte, b'0' | b'1'))
}

pub fn valid_cursor(shard: &str) -> bool {
    valid_shard(shard) || valid_summary_cursor(shard)
}

fn upper_bound(shard: &str) -> Option<String> {
    if let Some(bit) = shard.as_bytes()[2..].iter().rposition(|bit| *bit == b'0') {
        return Some(format!("{}1", &shard[..2 + bit]));
    }
    u8::from_str_radix(&shard[..2], 16).ok()?.checked_add(1).map(|next| format!("{next:02x}"))
}

/// The exact byte-key interval of an active head-feed shard.
pub fn shard_interval(shard: &str) -> Option<FeedInterval> {
    fn boundary(path: &str) -> Option<Vec<u8>> {
        let root = u8::from_str_radix(&path[..2], 16).ok()?;
        if path.len() == 2 {
            return Some(FeedInterval::root(root).start);
        }
        let mut key = vec![root];
        for symbol in path.as_bytes()[2..].chunks(9) {
            if symbol[0] == b'0' {
                // Both the empty byte key and [0] precede the first suffix of root 00.
                if key == [0] { key.clear(); }
                break;
            }
            let byte = symbol[1..].iter().enumerate().fold(0, |byte, (bit, value)| {
                byte | (u8::from(*value == b'1') << (7 - bit))
            });
            key.push(byte);
        }
        Some(key)
    }

    if !valid_shard(shard) {
        return None;
    }
    let start = boundary(shard)?;
    let end = match upper_bound(shard) { Some(end) => Some(boundary(&end)?), None => None };
    let range = FeedInterval { start, end };
    range.valid().then_some(range)
}

fn intersects(shard: &str, ranges: &[(String, Option<String>)]) -> bool {
    let end = upper_bound(shard);
    ranges.iter().any(|(start, limit)| {
        end.as_deref().is_none_or(|end| start.as_str() < end)
            && limit.as_deref().is_none_or(|limit| shard < limit)
    })
}

#[derive(Default)]
struct State {
    tail: u64,
    activity: Activity,
    split: bool,
    route: u64,
    frozen: Option<u64>,
    join: Option<Join>,
    child_base: [u64; 2],
    last_fold: u64,
    replay_floor: u64,
    replay_folds: Vec<u64>,
    pending: Option<Transition>,
    batch: Option<Batch>,
}

#[derive(Clone, Default)]
struct Activity {
    second: u64,
    count: u32,
    sample: Bytes,
    distinct: bool,
}


#[derive(Clone)]
struct Transition {
    condition: Condition,
    authority: String,
    value: Bytes,
    entry: Bytes,
}

fn take<'a>(input: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (value, rest) = input.split_at_checked(n)?;
    *input = rest;
    Some(value)
}

fn take_num<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
    take(input, N)?.try_into().ok()
}

fn take_field<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = u32::from_be_bytes(take_num(input)?) as usize;
    take(input, len)
}

fn field(out: &mut Vec<u8>, value: &[u8]) -> Result<(), RegisterError> {
    let len = u32::try_from(value.len()).map_err(|_| corrupted())?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(value);
    Ok(())
}

impl State {
    fn record_at(&mut self, shard: &str, key: &[u8], now: u64) {
        if shard == ROOTS_SHARD { return; }
        if now > self.activity.second || self.activity.count == 0 {
            self.activity = Activity { second: now, sample: Bytes::copy_from_slice(key), ..Activity::default() };
        }
        self.activity.distinct |= self.activity.sample.as_ref() != key;
        self.activity.count = self.activity.count.saturating_add(1);
        self.split |= self.activity.count >= SPLIT_RATE && self.activity.distinct && shard.len() < MAX_SHARD_LEN;
    }

    fn advance_replay_floor(&mut self, shard: &str) {
        let retained = if shard == ROOTS_SHARD { RETAINED } else { REPLAY_RETAINED };
        self.replay_floor = self.replay_floor.max(self.tail.saturating_sub(retained));
        let retired = self.replay_folds.partition_point(|fold| *fold <= self.replay_floor);
        self.replay_folds.drain(..retired);
    }

    fn bytes(&self) -> Result<Bytes, RegisterError> {
        let mut bytes = STATE_TAG.to_vec();
        // A losing authority CAS can leave the tail unchanged. A helper must still lose the old state tag.
        bytes.extend_from_slice(Uuid::new_v4().as_bytes());
        bytes.extend_from_slice(&self.tail.to_be_bytes());
        bytes.extend_from_slice(&self.activity.second.to_be_bytes());
        bytes.extend_from_slice(&self.activity.count.to_be_bytes());
        bytes.push(u8::from(self.activity.distinct) | (u8::from(self.split) << 1));
        field(&mut bytes, &self.activity.sample)?;
        for value in [self.route, self.frozen.unwrap_or_default(), self.child_base[0], self.child_base[1], self.last_fold] {
            bytes.extend_from_slice(&value.to_be_bytes());
        }
        bytes.extend_from_slice(&self.replay_floor.to_be_bytes());
        bytes.extend_from_slice(&(self.replay_folds.len() as u32).to_be_bytes());
        for fold in &self.replay_folds { bytes.extend_from_slice(&fold.to_be_bytes()); }
        match self.join {
            None => bytes.push(0),
            Some(Join::Freezing) => bytes.push(1),
            Some(Join::Frozen(through)) => {
                bytes.push(2);
                for tail in through { bytes.extend_from_slice(&tail.to_be_bytes()); }
            }
        }
        if let Some(pending) = &self.pending {
            bytes.push(1);
            let expected = match &pending.condition {
                Condition::Absent => "",
                Condition::Matches(tag) if !tag.0.is_empty() => tag.0.as_str(),
                Condition::Matches(_) => return Err(corrupted()),
            };
            field(&mut bytes, expected.as_bytes())?;
            field(&mut bytes, pending.authority.as_bytes())?;
            field(&mut bytes, &pending.value)?;
            bytes.extend_from_slice(&pending.entry);
        } else if let Some(batch) = &self.batch {
            bytes.push(if batch.visible { 3 } else { 2 });
            bytes.extend_from_slice(&batch.second.to_be_bytes());
            for id in &batch.ids { bytes.extend_from_slice(&id.bytes()); }
        }
        Ok(bytes.into())
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let mut input = bytes.strip_prefix(STATE_TAG)?;
        take(&mut input, 16)?;
        let tail = u64::from_be_bytes(take_num(&mut input)?);
        let second = u64::from_be_bytes(take_num(&mut input)?);
        let count = u32::from_be_bytes(take_num(&mut input)?);
        let [flags] = take_num(&mut input)?;
        if flags > 3 { return None; }
        let split = flags & 2 != 0;
        let sample = Bytes::copy_from_slice(take_field(&mut input)?);
        let activity = Activity { second, count, sample, distinct: flags & 1 != 0 };
        let route = u64::from_be_bytes(take_num(&mut input)?);
        let frozen = u64::from_be_bytes(take_num(&mut input)?);
        let child_base = read_pair(&mut input)?;
        let last_fold = u64::from_be_bytes(take_num(&mut input)?);
        let replay_floor = u64::from_be_bytes(take_num(&mut input)?);
        let fold_count = u32::from_be_bytes(take_num(&mut input)?) as usize;
        if replay_floor > tail || fold_count as u64 > REPLAY_RETAINED { return None; }
        let mut replay_folds = Vec::new();
        let mut previous = replay_floor;
        for _ in 0..fold_count {
            let fold = u64::from_be_bytes(take_num(&mut input)?);
            if fold <= previous || fold > last_fold { return None; }
            replay_folds.push(fold);
            previous = fold;
        }
        if last_fold > replay_floor && replay_folds.last() != Some(&last_fold) { return None; }
        let [phase] = take_num(&mut input)?;
        let join = match phase {
            0 => None,
            1 if split && route != 0 => Some(Join::Freezing),
            2 if split && route != 0 => Some(Join::Frozen(read_pair(&mut input)?)),
            _ => return None,
        };
        let frozen = (frozen != 0).then_some(frozen);
        if last_fold > tail || (frozen.is_some() && split) || ((frozen.is_some() || join.is_some()) && !input.is_empty()) {
            return None;
        }
        let mut state = Self { tail, activity, split, route, frozen, join, child_base, last_fold, replay_floor, replay_folds, ..Self::default() };
        if let Some((&turn, rest)) = input.split_first() {
            input = rest;
            match turn {
                1 if !split => {
                    let expected = std::str::from_utf8(take_field(&mut input)?).ok()?;
                    let condition = if expected.is_empty() { Condition::Absent } else { Condition::Matches(Tag(expected.to_owned())) };
                    let authority = std::str::from_utf8(take_field(&mut input)?).ok()?.to_owned();
                    let value = Bytes::copy_from_slice(take_field(&mut input)?);
                    let entry = Bytes::copy_from_slice(input);
                    state.pending = Some(Transition { condition, authority, value, entry });
                }
                2 | 3 => {
                    let second = u64::from_be_bytes(take_num(&mut input)?);
                    let (ids, rest) = input.as_chunks::<{ PublicationId::SIZE }>();
                    if ids.is_empty() || ids.len() > BATCH_SIZE || !rest.is_empty() || (turn == 3 && tail < ids.len() as u64) {
                        return None;
                    }
                    state.batch = Some(Batch {
                        ids: ids.iter().copied().map(PublicationId::decode).collect::<Option<_>>()?,
                        visible: turn == 3, second,
                    });
                }
                _ => return None,
            }
        }
        Some(state)
    }
}

fn corrupted() -> RegisterError { RegisterError::Failed("Invalid RTDB head feed".into()) }
fn state_key(pool: &PoolId, shard: &str) -> String { format!("headfeed-state/{pool}/{shard}") }
fn entry_key(pool: &PoolId, shard: &str, sequence: u64) -> String { format!("headfeed/{pool}/{shard}/{sequence:020}") }

struct FeedEntry<'a> {
    database: DbId,
    key: &'a [u8],
    kind: ChangeKind,
    previous_epoch: Option<u64>,
    head: &'a [u8],
    detail: &'a [u8],
}

impl FeedEntry<'_> {
    fn decode(bytes: &[u8]) -> Option<FeedEntry<'_>> {
        let mut bytes = bytes.strip_prefix(ENTRY_TAG)?;
        let database = DbId(u128::from_be_bytes(take_num(&mut bytes)?));
        let key = take_field(&mut bytes)?;
        let [kind] = take_num(&mut bytes)?;
        let kind = ChangeKind::decode(kind)?;
        let previous_epoch = std::num::NonZeroU64::new(u64::from_be_bytes(take_num(&mut bytes)?)).map(std::num::NonZeroU64::get);
        let head = take_field(&mut bytes)?;
        Some(FeedEntry { database, key, kind, previous_epoch, head, detail: bytes })
    }

    fn bytes(&self) -> Result<Bytes, RegisterError> {
        let mut bytes = ENTRY_TAG.to_vec();
        bytes.extend_from_slice(&self.database.0.to_be_bytes());
        field(&mut bytes, self.key)?;
        bytes.push(self.kind as u8);
        bytes.extend_from_slice(&self.previous_epoch.unwrap_or_default().to_be_bytes());
        field(&mut bytes, self.head)?;
        bytes.extend_from_slice(self.detail);
        Ok(bytes.into())
    }
}

impl HeadFeed {
    pub fn new(store: Arc<dyn FeedRegisters>) -> Self { Self(store, Arc::default()) }

    pub fn notifier(&self) -> &Arc<FeedNotifier> { &self.1 }

    pub async fn feed_key(&self, db: &DbRef) -> Result<Vec<u8>, RegisterError> {
        let key = self.0.feed_key(db).await?;
        if key.is_empty() || key.len() > MAX_FEED_KEY { return Err(corrupted()); }
        Ok(key)
    }

    async fn state(&self, key: &str) -> Result<(State, Condition), RegisterError> {
        match self.0.get(key).await? {
            Some((bytes, tag)) => Ok((State::decode(&bytes).ok_or_else(corrupted)?, Condition::Matches(tag))),
            None => Ok((State::default(), Condition::Absent)),
        }
    }

    pub async fn put_lifecycle(
        &self, db: &DbRef, authority: String, bytes: Bytes, condition: Condition, kind: ChangeKind,
    ) -> Result<Tag, RegisterError> {
        if authority != format!("suspension/{}/{}", db.cell, crate::log_address::database(db)) {
            return Err(corrupted());
        }
        let feed_key = self.feed_key(db).await?;
        self.put(db, &feed_key, authority, bytes.clone(), condition, Some((kind, Bytes::new(), &bytes))).await
    }

    pub async fn publish_due(&self, db: &DbRef, event: &DeadlineDue) -> Result<(), RegisterError> {
        let feed_key = self.feed_key(db).await?;
        self.put(db, &feed_key, String::new(), Bytes::new(), Condition::Absent,
            Some((ChangeKind::Due, Bytes::new(), &event.bytes()?))).await.map(|_| ())
    }

    pub async fn put_roots(
        &self, pool: &PoolId, authority: String, value: Bytes, condition: Condition, version: u64,
    ) -> Result<Tag, RegisterError> {
        if authority != format!("grant-roots/{pool}/current") || version == 0 { return Err(corrupted()); }
        let mut detail = ROOTS_TAG.to_vec();
        detail.extend_from_slice(&version.to_be_bytes());
        let entry = FeedEntry {
            database: DbId(0), key: &[], kind: ChangeKind::RootsRotated, previous_epoch: None, head: &[], detail: &detail,
        }.bytes()?;
        self.put_on(pool, ROOTS_SHARD, ROOTS_SHARD, Transition { condition, authority, value, entry }).await
    }

    pub async fn roots_rotated_after(&self, pool: &PoolId, after: u64) -> Result<Option<(u64, u64)>, RegisterError> {
        let key = state_key(pool, ROOTS_SHARD);
        let (mut state, expected) = self.state(&key).await?;
        if let Some(turn) = &state.pending
            && let Some((value, tag)) = self.0.get(&turn.authority).await?
            && value == turn.value
        {
            self.publish(pool, ROOTS_SHARD, &key, &state, expected, Some(tag), false).await?;
            state = self.state(&key).await?.0;
        }
        if state.tail <= after { return Ok(None); }
        let (bytes, _) = self.0.get(&entry_key(pool, ROOTS_SHARD, state.tail)).await?.ok_or_else(corrupted)?;
        let entry = FeedEntry::decode(&bytes).ok_or_else(corrupted)?;
        if entry.kind != ChangeKind::RootsRotated { return Err(corrupted()); }
        Ok(Some((state.tail, decode_roots_rotated(entry.detail).ok_or_else(corrupted)?)))
    }

    async fn put(
        &self, db: &DbRef, feed_key: &[u8], authority: String, value: Bytes, condition: Condition, event: Option<(ChangeKind, Bytes, &[u8])>,
    ) -> Result<Tag, RegisterError> {
        if feed_key.is_empty() || feed_key.len() > MAX_FEED_KEY { return Err(corrupted()); }
        let path = key_path(feed_key);
        let entry = match event {
            Some((kind, head, detail)) => FeedEntry {
                database: db.db, key: feed_key, kind, previous_epoch: None, head: &head, detail,
            }.bytes()?,
            None => Bytes::new(),
        };
        let pending = Transition { condition, authority, value, entry };
        self.put_on(&db.pool, &path, &path[..2], pending).await
    }

    async fn put_on(&self, pool: &PoolId, path: &str, shard: &str, pending: Transition) -> Result<Tag, RegisterError> {
        let mut shard = shard.to_owned();
        let mut parent_route = None;
        loop {
            let key = state_key(pool, &shard);
            let (mut state, expected) = self.state(&key).await?;
            let expected = self.open_shard(&key, &mut state, expected, parent_route).await?;
            if state.batch.is_some() {
                self.finish_batch(pool, &shard, &key, state, expected).await?;
                continue;
            }
            if state.pending.is_some() {
                let same = pending.authority.is_empty() && state.pending.as_ref()
                    .is_some_and(|before| before.entry == pending.entry);
                let result = self.finish(pool, &shard, &key, &state, expected).await?;
                if same && let Some(tag) = result { return Ok(tag); }
                continue;
            }
            if state.split {
                parent_route = Some(state.route);
                shard.push(side(path, shard.len()));
                continue;
            }
            if !pending.entry.is_empty() && state.tail == u64::MAX { return Err(corrupted()); }
            state.pending = Some(pending.clone());
            match self.0.put(&key, state.bytes()?, expected).await {
                Ok(tag) => return self.finish(pool, &shard, &key, &state, Condition::Matches(tag)).await
                    .map_err(|_| RegisterError::Ambiguous)?.ok_or(RegisterError::Lost),
                Err(RegisterError::Lost) => continue,
                Err(error) => return Err(error),
            }
        }
    }

    // The intent survives the authority CAS. Another publisher or a watcher can finish it.
    async fn finish(&self, pool: &PoolId, shard: &str, state_key: &str, state: &State, expected: Condition)
        -> Result<Option<Tag>, RegisterError>
    {
        let turn = state.pending.as_ref().ok_or_else(corrupted)?;
        let decision_already_durable = turn.authority.is_empty();
        let applied = if decision_already_durable {
            let entry = FeedEntry::decode(&turn.entry).ok_or_else(corrupted)?;
            if entry.kind != ChangeKind::Due { return Err(corrupted()); }
            None
        } else {
            match self.0.put(&turn.authority, turn.value.clone(), turn.condition.clone()).await {
                Ok(tag) => Some(tag),
                Err(RegisterError::Lost) => self.0.get(&turn.authority).await?
                    .and_then(|(head, tag)| (head == turn.value).then_some(tag)),
                Err(error) => return Err(error),
            }
        };
        self.publish(pool, shard, state_key, state, expected, applied, decision_already_durable).await
    }

    async fn publish(
        &self, pool: &PoolId, shard: &str, state_key: &str, state: &State, expected: Condition,
        mut applied: Option<Tag>, decision_already_durable: bool,
    ) -> Result<Option<Tag>, RegisterError> {
        let turn = state.pending.as_ref().ok_or_else(corrupted)?;
        let mut next = State {
            tail: state.tail, activity: state.activity.clone(), route: state.route,
            child_base: state.child_base, last_fold: state.last_fold, replay_floor: state.replay_floor,
            replay_folds: state.replay_folds.clone(), ..State::default()
        };
        let mut change = None;
        if (applied.is_some() || decision_already_durable) && !turn.entry.is_empty() {
            let FeedEntry { database, key, .. } = FeedEntry::decode(&turn.entry).ok_or_else(corrupted)?;
            if shard != ROOTS_SHARD { change = Some((key, database.0)); }
            next.tail = next.tail.checked_add(1).ok_or_else(corrupted)?;
            let entry = entry_key(pool, shard, next.tail);
            let published = self.write_entry(&entry, turn.entry.clone()).await?;
            if decision_already_durable { applied = Some(published); }
            self.mark_summary(pool, shard, next.tail, [key]).await?;
            next.advance_replay_floor(shard);
            self.prune_replay_entry(pool, shard, state.replay_floor).await?;
        }
        match self.0.put(state_key, next.bytes()?, expected).await {
            Ok(_) => {
                if let Some((key, database)) = change { self.1.publish_key(pool, key, database, false); }
            }
            Err(RegisterError::Lost) if applied.is_some() => (),
            Err(RegisterError::Lost) => return Err(RegisterError::Ambiguous),
            Err(error) => return Err(error),
        }
        if change.is_some() { self.advance_summary(pool, shard, next.tail).await?; }
        Ok(applied)
    }

    async fn write_entry(&self, key: &str, value: Bytes) -> Result<Tag, RegisterError> {
        match self.0.put(key, value.clone(), Condition::Absent).await {
            Ok(tag) => Ok(tag),
            Err(RegisterError::Lost) => self.0.get(key).await?
                .and_then(|(body, tag)| (body == value).then_some(tag)).ok_or_else(corrupted),
            Err(error) => Err(error),
        }
    }

    async fn prune_replay_entry(&self, pool: &PoolId, shard: &str, floor: u64) -> Result<(), RegisterError> {
        if floor > 0 { self.0.delete(&entry_key(pool, shard, floor)).await?; }
        Ok(())
    }

    #[cfg(test)]
    async fn tails(&self, scope: &Scope, intervals: &[FeedInterval]) -> Result<Vec<(String, u64)>, HeadFeedError> {
        Ok(self.sample(scope, intervals).await?.into_iter().map(|tail| (tail.shard, tail.sequence)).collect())
    }

    pub async fn pages(
        &self, scope: &Scope, intervals: &[FeedInterval], cursors: &BTreeMap<String, u64>, limit: usize,
    ) -> Result<Vec<HeadFeedPage>, HeadFeedError> {
        if cursors.keys().any(|shard| !valid_cursor(shard)) {
            return Err(HeadFeedError::Refused(Refusal::InvalidBasis));
        }
        let summary = self.summary(&scope.pool, intervals).await.map_err(refused)?;
        let checkpoints = intervals.iter().map(|range| Ok((range, summary.checkpoint(range)?)))
            .collect::<Result<Vec<_>, RegisterError>>().map_err(refused)?;
        let (idle, active): (Vec<_>, Vec<_>) = checkpoints.into_iter()
            .partition(|(_, (key, through))| cursors.get(key) == Some(through));
        let ranges = active.iter().flat_map(|(range, _)| shard_ranges(std::slice::from_ref(*range))).collect::<Vec<_>>();
        let idle_ranges = idle.iter().flat_map(|(range, _)| shard_ranges(std::slice::from_ref(*range))).collect::<Vec<_>>();
        let roots = if ranges.is_empty() { Vec::new() } else {
            root_shards().into_iter().map(|name| ReadShard { name, after: 0, sealed_through: None }).collect()
        };
        let mut pages = self.shard_pages(scope, &ranges, cursors, limit, roots).await?;
        let drained = pages.iter().all(|page| page.after == page.through);
        pages.extend(cursors.iter().filter(|(shard, _)| {
            valid_shard(shard) && intersects(shard, &idle_ranges) && !intersects(shard, &ranges)
        }).map(|(shard, through)| HeadFeedPage { shard: shard.clone(), after: *through, through: *through, entries: Vec::new(), more: false }));
        pages.extend(idle.into_iter().map(|(_, checkpoint)| checkpoint).chain(
            active.into_iter().filter(|_| drained).map(|(_, checkpoint)| checkpoint),
        ).map(|(shard, through)| HeadFeedPage { shard, after: through, through, entries: Vec::new(), more: false }));
        Ok(pages)
    }
    pub async fn key_pages(
        &self, scope: &Scope, range: &FeedInterval, cursors: &BTreeMap<String, u64>, limit: usize,
    ) -> Result<Vec<HeadFeedPage>, HeadFeedError> {
        if cursors.keys().any(|shard| !valid_shard(shard)) {
            return Err(HeadFeedError::Refused(Refusal::InvalidBasis));
        }
        let root = ReadShard {
            name: format!("{:02x}", range.start.first().copied().unwrap_or_default()), after: 0, sealed_through: None,
        };
        self.shard_pages(scope, &shard_ranges(std::slice::from_ref(range)), cursors, limit, vec![root]).await
    }

    async fn shard_pages(
        &self, scope: &Scope, ranges: &[(String, Option<String>)], cursors: &BTreeMap<String, u64>,
        limit: usize, mut visit: Vec<ReadShard>,
    ) -> Result<Vec<HeadFeedPage>, HeadFeedError> {
        let mut pages = Vec::new();
        while let Some(ReadShard { name: shard, after: base, sealed_through }) = visit.pop() {
            if !intersects(&shard, ranges) { continue; }
            let (through, mut after, children) = if let Some(through) = sealed_through {
                (through, cursors.get(&shard).copied().unwrap_or(base).clamp(base, through), None)
            } else {
                let key = state_key(&scope.pool, &shard);
                let (state, exists) = loop {
                    let (state, expected) = self.state(&key).await.map_err(refused)?;
                    if state.pending.is_none() { break (state, expected != Condition::Absent); }
                    self.finish(&scope.pool, &shard, &key, &state, expected).await.map_err(refused)?;
                };
                if !exists {
                    if cursors.contains_key(&shard) { return Err(HeadFeedError::Retired); }
                    continue;
                }
                let descendants = cursors.keys().any(|cursor| cursor.len() > shard.len() && cursor.starts_with(&shard));
                let inherited = if descendants && state.last_fold > 0 {
                    state.last_fold - 1
                } else if descendants && state.split {
                    state.tail
                } else {
                    base
                };
                let after = cursors.get(&shard).copied().unwrap_or(inherited).max(base);
                (state.tail, after, state.split.then_some(state.child_base))
            };
            if after > through { return Err(HeadFeedError::Refused(Refusal::InvalidBasis)); }
            if after < through.saturating_sub(RETAINED) { return Err(HeadFeedError::Retired); }
            let mut entries = Vec::new();
            for sequence in (after..through).take(limit).map(|sequence| sequence + 1) {
                let (value, _) = self.0.get(&entry_key(&scope.pool, &shard, sequence)).await.map_err(refused)?
                    .ok_or(HeadFeedError::Retired)?;
                if let Some(fold) = Folded::decode(&value).map_err(refused)? {
                    if !entries.is_empty() { break; }
                    let children = (0..2).rev().filter_map(|side| {
                        let name = format!("{shard}{side}");
                        intersects(&name, ranges).then_some(ReadShard {
                            name, after: fold.after[side], sealed_through: Some(fold.through[side]),
                        })
                    }).collect::<Vec<_>>();
                    if children.iter().any(|child| {
                        cursors.get(&child.name).copied().unwrap_or(child.after) < child.sealed_through.unwrap()
                    }) {
                        visit.extend(children);
                        break;
                    }
                    after = sequence;
                    continue;
                }
                entries.push(decode_change(scope, &shard, sequence, &value)?);
            }
            if after == through && let Some(base) = children {
                visit.extend((0..2).rev().map(|side| ReadShard { name: format!("{shard}{side}"), after: base[side], sealed_through: None }));
            }
            let more = through - after > entries.len() as u64 || children.is_some() && after < through;
            pages.push(HeadFeedPage { shard, entries, after, through, more });
        }
        Ok(pages)
    }

}

fn decode_change(scope: &Scope, shard: &str, sequence: u64, value: &[u8]) -> Result<HeadChange, HeadFeedError> {
    let FeedEntry { database, key, kind, previous_epoch, head, detail } =
        FeedEntry::decode(value).ok_or(HeadFeedError::Refused(Refusal::Corrupted))?;
    let db = DbRef { cell: scope.cell.clone(), pool: scope.pool.clone(), db: database };
    let head = if head.is_empty() {
        None
    } else {
        let (record, writer_epoch, cut, _, last_seal) = decode(head).ok_or(HeadFeedError::Refused(Refusal::Corrupted))?;
        if record.db != db || record.feed_key.as_bytes() != key { return Err(HeadFeedError::Refused(Refusal::Corrupted)); }
        Some(HeadObservation::from_parts(record.into(), writer_epoch, last_seal, cut))
    };
    Ok(HeadChange { shard: shard.to_owned(), sequence, db, feed_key: Bytes::copy_from_slice(key), kind, previous_writer_epoch: previous_epoch, head, detail: Bytes::copy_from_slice(detail), encoded_bytes: value.len() })
}

fn shard_ranges(intervals: &[FeedInterval]) -> Vec<(String, Option<String>)> {
    intervals.iter().map(|range| (key_path(&range.start), range.end.as_deref().map(key_path))).collect()
}

fn root_shards() -> Vec<String> {
    (0..=u8::MAX).rev().map(|n| format!("{n:02x}")).collect()
}

fn side(path: &str, depth: usize) -> char {
    char::from(path.as_bytes().get(depth).copied().unwrap_or(b'0'))
}

fn in_shard(feed_key: &[u8], shard: &str) -> bool {
    let path = key_path(feed_key);
    path[..2] == shard[..2] && shard.bytes().enumerate().skip(2).all(|(depth, bit)| side(&path, depth) == char::from(bit))
}

fn refused(error: RegisterError) -> HeadFeedError { HeadFeedError::Refused(read_error(error)) }

#[cfg(test)]
mod tests {
    use std::sync::{Mutex, atomic::{AtomicBool, Ordering}};
    use logkeeper_contract::{CellId, EMPTY_CHAIN, FeedKey, HeadRecord, HeadVersion, Lsn, RootBasis};
    use crate::scoped_head::ScopedHeadRegisters;

    use super::*;

    #[derive(Default)]
    struct Registers {
        objects: Mutex<BTreeMap<String, (Bytes, Tag)>>,
        reads: Mutex<Vec<String>>,
        conditional_reads: Mutex<Vec<(String, Tag)>>,
        lists: Mutex<Vec<(String, String)>>,
        fail_append: AtomicBool,
        fail_current: AtomicBool,
        fail_head: AtomicBool,
        fail_summary: AtomicBool,
        lose_head_reply: AtomicBool,
    }

    impl RegisterStore for Registers {
        fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
            Box::pin(async move {
                self.reads.lock().unwrap().push(key.to_owned());
                Ok(self.objects.lock().unwrap().get(key).cloned())
            })
        }

        fn put<'a>(&'a self, key: &'a str, value: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
            Box::pin(async move {
                if key.starts_with("head/") && self.fail_head.swap(false, Ordering::SeqCst) {
                    return Err(RegisterError::Ambiguous);
                }
                if key.starts_with("headfeed/") && self.fail_append.swap(false, Ordering::SeqCst) {
                    return Err(RegisterError::Busy);
                }
                if key.starts_with("headfeed-current/") && self.fail_current.swap(false, Ordering::SeqCst) {
                    return Err(RegisterError::Busy);
                }
                if key.starts_with("headfeed-summary/pool/current/") && self.fail_summary.swap(false, Ordering::SeqCst) {
                    return Err(RegisterError::Busy);
                }
                let mut objects = self.objects.lock().unwrap();
                let actual = objects.get(key).map(|(_, tag)| Condition::Matches(tag.clone())).unwrap_or(Condition::Absent);
                if actual != condition { return Err(RegisterError::Lost); }
                let tag = Tag(Uuid::new_v4().to_string());
                objects.insert(key.to_owned(), (value, tag.clone()));
                if key.starts_with("head/") && self.lose_head_reply.swap(false, Ordering::SeqCst) {
                    return Err(RegisterError::Lost);
                }
                Ok(tag)
            })
        }
    }

    impl FeedRegisters for Registers {
        fn runtime_now(&self) -> std::time::Instant { tokio::time::Instant::now().into_std() }

        fn list_heads<'a>(&'a self, prefix: &'a str, after: &'a str, limit: usize) -> BoxFuture<'a, Result<Vec<String>, RegisterError>> {
            use std::ops::Bound::{Excluded, Unbounded};
            Box::pin(async move {
                self.lists.lock().unwrap().push((prefix.to_owned(), after.to_owned()));
                Ok(self.objects.lock().unwrap().range((Excluded(after.to_owned()), Unbounded))
                    .take_while(|(name, _)| name.starts_with(prefix)).take(limit).map(|(name, _)| name.clone()).collect())
            })
        }

        fn read_tagged<'a>(&'a self, key: &'a str, tag: &'a Tag) -> BoxFuture<'a, Result<TaggedSummary, RegisterError>> {
            Box::pin(async move {
                self.conditional_reads.lock().unwrap().push((key.to_owned(), tag.clone()));
                Ok(match self.objects.lock().unwrap().get(key) {
                    Some((_, actual)) if actual == tag => TaggedSummary::Unchanged,
                    Some((bytes, actual)) => TaggedSummary::Changed(bytes.clone(), actual.clone()),
                    None => TaggedSummary::Missing,
                })
            })
        }

        fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), RegisterError>> {
            Box::pin(async move { self.objects.lock().unwrap().remove(key); Ok(()) })
        }

        fn feed_key<'a>(&'a self, db: &'a DbRef) -> BoxFuture<'a, Result<Vec<u8>, RegisterError>> {
            Box::pin(async move { Ok(db.db.0.to_be_bytes().to_vec()) })
        }
    }

    async fn repair(feed: &HeadFeed, raw: &Registers, scope: &Scope) -> Result<(), RegisterError> {
        let prefix = repair_prefix(&scope.pool);
        let keys = raw.objects.lock().unwrap().keys().filter(|key| key.starts_with(&prefix)).cloned().collect::<Vec<_>>();
        feed.repair(scope, &keys, 1000).await
    }

    fn scope() -> Scope {
        Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() }
    }

    fn span(start: &[u8], end: &[u8]) -> FeedInterval {
        FeedInterval { start: start.to_vec(), end: Some(end.to_vec()) }
    }

    fn head(scope: &Scope, id: u128, key: &[u8], version: u64) -> HeadRecord {
        HeadRecord {
            db: DbRef { cell: scope.cell.clone(), pool: scope.pool.clone(), db: DbId(id) },
            feed_key: FeedKey::new(key.to_vec()).unwrap(),
            version: HeadVersion(version), nonce: u128::from(version), annex: Bytes::new(),
            head: Head::Cold(logkeeper_contract::ColdImage::empty(Bytes::new())),
        }
    }

    #[tokio::test]
    async fn an_annex_only_cas_preserves_the_scope_and_publishes_no_head_change() {
        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((Arc::clone(&feed), Arc::new(|| 1000)));
        let scope = scope();
        let created = head(&scope, 1, b"a", 1);
        let key = head_key(&created.db);
        let tag = registers.put(&key, created.bytes().into(), Condition::Absent).await.unwrap();
        let intervals = [span(b"a", b"b")];
        let before = feed.tails(&scope, &intervals).await.unwrap();
        assert!(before.contains(&("61".into(), 1)));
        let before_state = raw.get(&state_key(&scope.pool, "61")).await.unwrap();
        raw.reads.lock().unwrap().clear();
        let raised = HeadRecord { version: HeadVersion(2), annex: Bytes::from_static(b"floor"), ..created.clone() };
        registers.put(&key, raised.bytes().into(), Condition::Matches(tag)).await.unwrap();
        let observed = registers.read(&created.db).await.unwrap();
        assert_eq!(observed.head, raised.into());
        assert_eq!(observed.writer_epoch, 1);
        assert_eq!(observed.last_seal, HeadVersion(1));
        assert!(raw.reads.lock().unwrap().iter().all(|read| read == &key));
        assert_eq!(raw.get(&state_key(&scope.pool, "61")).await.unwrap(), before_state);
        assert_eq!(feed.tails(&scope, &intervals).await.unwrap(), before);
        let pages = feed.pages(&scope, &intervals, &BTreeMap::new(), 4).await.unwrap();
        assert_eq!(pages[0].entries.len(), 1);
        assert_eq!(pages[0].entries[0].kind, ChangeKind::Created);
    }

    #[tokio::test]
    async fn a_head_cas_with_an_interrupted_feed_append_is_ambiguous_until_repaired() {
        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((Arc::clone(&feed), Arc::new(|| 1000)));
        let scope = scope();
        let initial = head(&scope, 1, b"a", 1);
        let idle = head(&scope, 2, b"z", 1);
        let key = head_key(&initial.db);
        let idle_key = head_key(&idle.db);
        registers.put(&idle_key, idle.bytes().into(), Condition::Absent).await.unwrap();
        repair(&feed, &raw, &scope).await.unwrap();
        raw.reads.lock().unwrap().clear();
        raw.fail_append.store(true, Ordering::SeqCst);
        assert_eq!(registers.put(&key, initial.bytes().into(), Condition::Absent).await, Err(RegisterError::Ambiguous));
        assert_eq!(registers.read(&initial.db).await.unwrap().head.version, HeadVersion(1));
        assert!(feed.tails(&scope, &[span(b"a", b"b")]).await.unwrap().iter().all(|(_, tail)| *tail == 0));
        let recovered = HeadFeed::new(raw.clone());
        repair(&recovered, &raw, &scope).await.unwrap();

        let intervals = [span(b"a", b"b")];
        let first = feed.pages(&scope, &intervals, &BTreeMap::new(), 1).await.unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].entries[0].sequence, 1);
        assert_eq!(first[0].entries[0].head.as_ref().unwrap().head.version, HeadVersion(1));
        assert!(raw.reads.lock().unwrap().iter().all(|read| read != &idle_key));

        let (_, tag) = registers.get(&key).await.unwrap().unwrap();
        let next = head(&scope, 1, b"a", 2);
        assert_eq!(registers.put(&key, next.bytes().into(), Condition::Absent).await, Err(RegisterError::Lost));
        registers.put(&key, next.bytes().into(), Condition::Matches(tag)).await.unwrap();
        let positions = BTreeMap::from([(first[0].shard.clone(), 1)]);
        let second = feed.pages(&scope, &intervals, &positions, 1).await.unwrap();
        assert_eq!(second[0].entries[0].sequence, 2);
        let positions = BTreeMap::from([(second[0].shard.clone(), 2)]);
        raw.reads.lock().unwrap().clear();
        let idle = feed.pages(&scope, &intervals, &positions, 1).await.unwrap();
        assert!(idle.iter().all(|page| page.entries.is_empty()));
        assert!(raw.reads.lock().unwrap().iter().all(|read| read.starts_with("headfeed-state/") || read.starts_with("headfeed-summary/")));
    }

    #[tokio::test]
    async fn a_crash_after_a_row_due_cas_leaves_the_fired_root_and_repairs_the_same_notice() {
        use crate::{deadline::{RowDeadlineHead, RowDeadlineRoots}, head_annex::HeadAnnex, scoped_head::ROW_DUE};

        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((Arc::clone(&feed), Arc::new(|| 1000)));
        let scope = scope();
        let mut initial = head(&scope, 1, b"a", 1);
        let armed = RowDeadlineRoots { slots: Some([1; 32]), fired: None };
        initial.annex = HeadAnnex { row_deadlines: armed, ..HeadAnnex::default() }.encode();
        let key = head_key(&initial.db);
        let tag = registers.put(&key, initial.bytes().into(), Condition::Absent).await.unwrap();

        let pending = RowDeadlineRoots { slots: Some([2; 32]), fired: Some([3; 32]) };
        let next = HeadRecord {
            version: HeadVersion(2),
            annex: HeadAnnex { row_deadlines: pending, ..HeadAnnex::default() }.encode(),
            ..initial.clone()
        };
        let notice = RowDueNotice { fired_at_micros: 20_000, event_id: Uuid::from_u128(42) };
        raw.fail_append.store(true, Ordering::SeqCst);
        let result = ROW_DUE.scope((initial.db.clone(), initial.version, notice),
            registers.put(&key, next.bytes().into(), Condition::Matches(tag))).await;
        assert_eq!(result, Err(RegisterError::Ambiguous));

        let cold = ScopedHeadRegisters::new(raw.clone());
        let observed = cold.read(&initial.db).await.unwrap().head;
        assert_eq!(RowDeadlineHead::from_head(&observed), Ok(RowDeadlineHead::Open(pending)));
        let recovered = HeadFeed::new(raw.clone());
        repair(&recovered, &raw, &scope).await.unwrap();
        repair(&recovered, &raw, &scope).await.unwrap();
        let range = span(b"a", b"b");
        let pages = recovered.pages(&scope, std::slice::from_ref(&range), &BTreeMap::new(), 4).await.unwrap();
        let notices = pages.iter().flat_map(|page| &page.entries).filter(|entry| entry.kind == ChangeKind::RowDue).collect::<Vec<_>>();
        assert_eq!(notices.len(), 1);
        assert_eq!(RowDueNotice::decode(&notices[0].detail), Some(notice));
        let heads = recovered.snapshot_heads(&scope, &range, None, 4).await.unwrap().heads;
        assert_eq!(heads[0].kind, ChangeKind::Created);
    }

    #[test]
    fn a_row_due_notice_refuses_a_named_deadline_and_millisecond_v1_encoding() {
        let bytes = DeadlineDue { role: "expire".into(), at_micros: 1_000, token: Uuid::from_u128(1) }.bytes().unwrap();
        assert_eq!(RowDueNotice::decode(&bytes), None);
        let mut legacy = RowDueNotice { fired_at_micros: 20_000, event_id: Uuid::from_u128(42) }.bytes();
        legacy[..ROW_DUE_TAG.len()].copy_from_slice(b"rtdb/row-due/v1\0");
        assert_eq!(RowDueNotice::decode(&legacy), None);
    }

    #[tokio::test]
    async fn a_matching_head_readback_publishes_and_a_losing_intent_needs_no_repair() {
        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((feed.clone(), Arc::new(|| 1000)));
        let scope = scope();
        let initial = head(&scope, 1, b"a", 1);
        let key = head_key(&initial.db);
        raw.lose_head_reply.store(true, Ordering::SeqCst);
        registers.put(&key, initial.bytes().into(), Condition::Absent).await.unwrap();

        assert_eq!(registers.put(&key, initial.bytes().into(), Condition::Absent).await, Err(RegisterError::Lost));
        let pages = feed.key_pages(&scope, &span(b"a", b"b"), &BTreeMap::new(), 4).await.unwrap();
        assert_eq!(pages[0].entries.len(), 1);
        let prefix = repair_prefix(&scope.pool);
        assert!(!raw.objects.lock().unwrap().keys().any(|key| key.starts_with(&prefix)));
    }

    #[tokio::test]
    async fn a_successor_publishes_its_interrupted_predecessor_before_acknowledging() {
        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((feed.clone(), Arc::new(|| 1000)));
        let scope = scope();
        let initial = head(&scope, 1, b"a", 1);
        let key = head_key(&initial.db);
        raw.fail_append.store(true, Ordering::SeqCst);
        assert_eq!(registers.put(&key, initial.bytes().into(), Condition::Absent).await, Err(RegisterError::Ambiguous));
        let (_, tag) = registers.get(&key).await.unwrap().unwrap();

        let next = head(&scope, 1, b"a", 2);
        registers.put(&key, next.bytes().into(), Condition::Matches(tag)).await.unwrap();

        let pages = feed.pages(&scope, &[span(b"a", b"b")], &BTreeMap::new(), 4).await.unwrap();
        let versions = pages[0].entries.iter().map(|event| event.head.as_ref().unwrap().head.version.0).collect::<Vec<_>>();
        assert_eq!(versions, [1, 2]);
        let replay = feed.snapshot_heads(&scope, &span(b"a", b"b"), None, 4).await.unwrap();
        assert_eq!(replay.heads.len(), 1);
        assert_eq!(replay.heads[0].head.as_ref().unwrap().head.version, HeadVersion(2));
    }

    #[tokio::test]
    async fn head_replay_seeks_the_interval_and_resumes_shared_keys_after_feed_retirement() {
        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((feed.clone(), Arc::new(|| 1000)));
        let scope = scope();
        for (database, key) in [(1, b"a".as_slice()), (2, b"aa"), (3, b"aa"), (4, b"aaa"), (5, b"ab"), (6, b"b")] {
            let created = head(&scope, database, key, 1);
            registers.put(&head_key(&created.db), created.bytes().into(), Condition::Absent).await.unwrap();
        }
        let terminal = HeadRecord {
            head: Head::End {
                end: Lsn(0), chain: EMPTY_CHAIN, root: None, basis: RootBasis::Empty, last_masking: Lsn(0),
                cause: logkeeper_contract::EndCause::Moved { to: (PoolId::new("other").unwrap(), DbId(10)) },
            },
            ..head(&scope, 3, b"aa", 2)
        };
        let key = head_key(&terminal.db);
        let (_, tag) = registers.get(&key).await.unwrap().unwrap();
        registers.put(&key, terminal.bytes().into(), Condition::Matches(tag)).await.unwrap();
        raw.objects.lock().unwrap().retain(|key, _| !(key.starts_with("headfeed/") || key.starts_with("head/")));
        raw.reads.lock().unwrap().clear();

        let interval = span(b"aa", b"ab");
        let first = feed.snapshot_heads(&scope, &interval, None, 1).await.unwrap();
        assert!(first.more);
        assert_eq!(first.heads.len(), 1);
        assert_eq!((first.heads[0].db.db, first.heads[0].feed_key.as_ref()), (DbId(2), b"aa".as_slice()));
        let after = HeadSnapshotCursor { database: first.heads[0].db.db, feed_key: first.heads[0].feed_key.clone() };
        let remaining = HeadFeed::new(raw.clone()).snapshot_heads(&scope, &interval, Some(&after), 2).await.unwrap();
        assert!(!remaining.more);
        assert_eq!(remaining.heads.iter().map(|entry| (entry.db.db, entry.feed_key.as_ref())).collect::<Vec<_>>(),
            [(DbId(3), b"aa".as_slice()), (DbId(4), b"aaa".as_slice())]);
        assert_eq!(remaining.heads[0].kind, ChangeKind::Moved);
        assert_eq!(remaining.heads[0].head.as_ref().unwrap().head.value, terminal.head);
        assert!(raw.reads.lock().unwrap().iter().all(|key| key == "headfeed-state/pool/61"
            || key.starts_with("headfeed-current/pool/61/6161")));
        assert_eq!(*raw.lists.lock().unwrap(), [
            (String::from("headfeed-current/pool/61/"), String::from("headfeed-current/pool/61/6161")),
            (String::from("headfeed-current/pool/61/"), String::from("headfeed-current/pool/61/6161-00000000000000000000000000000002")),
        ]);
    }

    #[tokio::test]
    async fn head_replay_recovers_a_failed_index_write_before_exposing_the_feed_tail() {
        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((feed.clone(), Arc::new(|| 1000)));
        let scope = scope();
        let created = head(&scope, 1, b"a", 1);
        let interval = span(b"a", b"b");
        raw.fail_current.store(true, Ordering::SeqCst);
        assert_eq!(registers.put(&head_key(&created.db), created.bytes().into(), Condition::Absent).await, Err(RegisterError::Ambiguous));
        assert!(feed.tails(&scope, std::slice::from_ref(&interval)).await.unwrap().iter().all(|(_, tail)| *tail == 0));

        let reopened = HeadFeed::new(raw.clone());
        repair(&reopened, &raw, &scope).await.unwrap();
        let page = reopened.snapshot_heads(&scope, &interval, None, 1).await.unwrap();
        assert_eq!(page.heads.len(), 1);
        assert_eq!(page.heads[0].db, created.db);
        assert!(!page.more);
        assert!(reopened.tails(&scope, &[interval]).await.unwrap().contains(&("61".into(), 1)));
    }

    #[tokio::test]
    async fn head_replay_refuses_a_shard_that_predates_the_index() {
        let raw = Arc::new(Registers::default());
        let scope = scope();
        let mut legacy = State { tail: 1, ..State::default() }.bytes().unwrap().to_vec();
        legacy[..STATE_TAG.len()].copy_from_slice(b"rtdb/headfeed-state/v5\0");
        raw.put(&state_key(&scope.pool, "61"), legacy.into(), Condition::Absent).await.unwrap();
        let feed = HeadFeed::new(raw.clone());
        assert!(matches!(feed.snapshot_heads(&scope, &span(b"a", b"b"), None, 1).await, Err(HeadFeedError::Retired)));
        assert!(raw.lists.lock().unwrap().is_empty());
        let empty = feed.snapshot_heads(&scope, &span(b"b", b"c"), None, 1).await.unwrap();
        assert!(empty.heads.is_empty());
        assert!(!empty.more);
    }

    #[tokio::test]
    async fn head_replay_keeps_both_replacements_of_the_same_writer() {
        use logkeeper_contract::{KeeperId, LOG_FORMAT, Member, NodeId, Predecessor, SegmentGenesis, Signer, Zone};

        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((Arc::clone(&feed), Arc::new(|| 1000)));
        let scope = scope();
        let interval = span(b"a", b"b");
        let mut record = head(&scope, 1, b"a", 1);
        let signer = Signer::generate();
        let genesis = SegmentGenesis {
            format: LOG_FORMAT, db: record.db.clone(), feed_key: record.feed_key.clone(),
            writer: [1; 32], writer_node: NodeId(1), segment_key: signer.public_key(), base: Lsn(1),
            predecessor: Predecessor::Empty, members: (1..=3).map(|id| Member {
                keeper: KeeperId(id), zone: Zone::new(format!("zone-{id}")).unwrap(),
            }).collect(), masking_base: Lsn(0), nonce: 1,
        };
        record.head = Head::hot(genesis.clone());
        let key = head_key(&record.db);
        let mut tag = registers.put(&key, record.bytes().into(), Condition::Absent).await.unwrap();
        let after = feed.tails(&scope, std::slice::from_ref(&interval)).await.unwrap().into_iter().collect();
        for writer in 2..=3_u8 {
            record.version = HeadVersion(u64::from(writer));
            record.nonce = u128::from(writer);
            record.head = Head::hot(SegmentGenesis { writer: [writer; 32], nonce: u128::from(writer), ..genesis.clone() });
            tag = registers.put(&key, record.bytes().into(), Condition::Matches(tag)).await.unwrap();
        }
        let through = feed.sample(&scope, std::slice::from_ref(&interval)).await.unwrap();
        record.version = HeadVersion(4);
        record.nonce = 4;
        record.head = Head::hot(SegmentGenesis { writer: [4; 32], nonce: 4, ..genesis });
        registers.put(&key, record.bytes().into(), Condition::Matches(tag)).await.unwrap();

        raw.reads.lock().unwrap().clear();
        let reopened = HeadFeed::new(raw.clone());
        let plan = reopened.plan_replay(&scope, &interval, &after, &through).await.unwrap();
        let first = reopened.read_replay(&scope, &interval, &plan, None, 1).await.unwrap();
        assert!(first.more);
        assert_eq!(first.changes.len(), 1);
        let last = reopened.read_replay(&scope, &interval, &plan, Some(first.changes[0].0), 1).await.unwrap();
        assert!(!last.more);
        assert_eq!(last.changes.len(), 1);
        assert_eq!(first.changes.iter().chain(&last.changes).map(|(_, change)| (
            change.kind, change.previous_writer_epoch, change.head.as_ref().unwrap().writer_epoch,
        )).collect::<Vec<_>>(), [
            (ChangeKind::Continued, Some(1), 2), (ChangeKind::Continued, Some(2), 3),
        ]);
        assert!(raw.reads.lock().unwrap().iter().all(|key| key.starts_with("headfeed/") || key.starts_with("headfeed-state/")));
    }

    #[tokio::test]
    async fn head_replay_uses_the_durable_floor_and_refuses_a_missing_entry() {
        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((Arc::clone(&feed), Arc::new(|| 1000)));
        let scope = scope();
        let interval = span(b"a", b"b");
        let key = state_key(&scope.pool, "61");
        raw.put(&key, State { tail: 2, ..State::default() }.bytes().unwrap(), Condition::Absent).await.unwrap();
        let record = head(&scope, 1, b"a", 1);
        registers.put(&head_key(&record.db), record.bytes().into(), Condition::Absent).await.unwrap();
        let (mut state, expected) = feed.state(&key).await.unwrap();
        state.tail = REPLAY_RETAINED + 2;
        state.advance_replay_floor("61");
        raw.put(&key, state.bytes().unwrap(), expected).await.unwrap();
        assert!(matches!(feed.key_pages(&scope, &interval, &BTreeMap::from([("61".into(), 2)]), 1).await,
            Err(HeadFeedError::Retired)));
        let archived = entry_key(&scope.pool, "61", 3);
        let pinned = [HeadReplayTail { shard: "61".into(), sequence: 3, base: Some(0) }];
        let reopened = HeadFeed::new(raw.clone());
        let plan = reopened.plan_replay(&scope, &interval, &BTreeMap::from([("61".into(), 2)]), &pinned).await.unwrap();
        let page = reopened.read_replay(&scope, &interval, &plan, None, 1).await.unwrap();
        assert_eq!(page.changes[0].1.db, record.db);
        assert!(!page.more);
        assert!(matches!(reopened.plan_replay(&scope, &interval, &BTreeMap::from([("61".into(), 1)]), &pinned).await,
            Err(HeadFeedError::HistoryLoss(ReplayHistoryLoss { floor: 2, .. }))));
        raw.delete(&archived).await.unwrap();
        assert!(matches!(reopened.read_replay(&scope, &interval, &plan, None, 1).await,
            Err(HeadFeedError::HistoryLoss(ReplayHistoryLoss { floor: 2, .. }))));
    }

    #[test]
    fn head_replay_refuses_the_previous_state_and_unscoped_entry_encodings() {
        let mut state = State::default().bytes().unwrap().to_vec();
        state[..STATE_TAG.len()].copy_from_slice(b"rtdb/headfeed-state/v6\0");
        assert!(State::decode(&state).is_none());
        let mut unscoped = vec![0; 16];
        field(&mut unscoped, b"a").unwrap();
        unscoped.push(ChangeKind::Continued as u8);
        field(&mut unscoped, b"head").unwrap();
        assert!(FeedEntry::decode(&unscoped).is_none());
    }

    #[tokio::test]
    async fn repair_resolves_an_ambiguous_head_cas_and_preserves_transition_order() {
        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((feed.clone(), Arc::new(|| 1000)));
        let scope = scope();
        let initial = head(&scope, 1, b"a", 1);
        let key = head_key(&initial.db);
        raw.fail_head.store(true, Ordering::SeqCst);
        assert_eq!(registers.put(&key, initial.bytes().into(), Condition::Absent).await, Err(RegisterError::Ambiguous));
        assert!(raw.get(&key).await.unwrap().is_none());
        repair(&feed, &raw, &scope).await.unwrap();
        let (_, tag) = registers.get(&key).await.unwrap().unwrap();

        let next = head(&scope, 1, b"a", 2);
        let tag = registers.put(&key, next.bytes().into(), Condition::Matches(tag)).await.unwrap();
        let last = head(&scope, 1, b"a", 3);
        registers.put(&key, last.bytes().into(), Condition::Matches(tag)).await.unwrap();
        repair(&feed, &raw, &scope).await.unwrap();
        repair(&feed, &raw, &scope).await.unwrap();
        let pages = feed.pages(&scope, &[span(b"a", b"b")], &BTreeMap::new(), 4).await.unwrap();
        let versions = pages[0].entries.iter().map(|event| event.head.as_ref().unwrap().head.version.0).collect::<Vec<_>>();
        assert_eq!(versions, [1, 2, 3]);
    }

    #[test]
    fn head_feed_state_refuses_batches_without_ring_positions() {
        let mut legacy = State::default().bytes().unwrap().to_vec();
        legacy[..STATE_TAG.len()].copy_from_slice(b"rtdb/headfeed-state/v4\0");
        legacy.push(2);
        legacy.extend_from_slice(&1000u64.to_be_bytes());
        legacy.extend_from_slice(Uuid::new_v4().as_bytes());
        assert!(State::decode(&legacy).is_none());
    }

    #[tokio::test]
    async fn repairs_follow_split_shards_and_recover_an_intent_indexed_before_the_split() {
        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((feed.clone(), Arc::new(|| 1000)));
        let scope = scope();
        let interrupted = |id, name| {
            let record = head(&scope, id, name, 1);
            let raw = raw.clone();
            let registers = &registers;
            async move {
                let before = raw.objects.lock().unwrap().keys().cloned().collect::<std::collections::BTreeSet<_>>();
                raw.fail_head.store(true, Ordering::SeqCst);
                assert_eq!(registers.put(&head_key(&record.db), record.bytes().into(), Condition::Absent).await,
                    Err(RegisterError::Ambiguous));
                let prefix = repair_prefix(&record.db.pool);
                let pending = raw.objects.lock().unwrap();
                pending.keys().find(|key| key.starts_with(&prefix) && !before.contains(*key)).unwrap().clone()
            }
        };
        let parent = interrupted(11, b"a").await;
        let split = State { split: true, ..State::default() };
        raw.put(&state_key(&scope.pool, "61"), split.bytes().unwrap(), Condition::Absent).await.unwrap();
        let left = interrupted(21, b"a").await;
        let another_left = interrupted(31, b"a").await;
        let right = interrupted(41, b"aa").await;
        let directory = |key: &str| key.rsplit_once('/').unwrap().0.to_owned();
        assert_ne!(directory(&parent), directory(&left));
        assert_ne!(directory(&left), directory(&right));
        assert_eq!(directory(&left), directory(&another_left));

        feed.repair(&scope, &[parent, left, another_left], 1000).await.unwrap();
        assert!(raw.get(&right).await.unwrap().is_some());
        let pages = feed.key_pages(&scope, &span(b"a", b"b"), &BTreeMap::new(), 4).await.unwrap();
        let mut databases = pages.iter().flat_map(|page| &page.entries).map(|event| event.db.db.0).collect::<Vec<_>>();
        databases.sort_unstable();
        assert_eq!(databases, [11, 21, 31]);
        feed.repair(&scope, &[right], 1000).await.unwrap();
        let pages = feed.key_pages(&scope, &span(b"a", b"b"), &BTreeMap::new(), 4).await.unwrap();
        assert!(pages.iter().flat_map(|page| &page.entries).any(|event| event.shard == "611" && event.db.db == DbId(41)));
    }

    #[test]
    fn shards_split_on_recent_rate_instead_of_lifetime_tail() {
        let mut shard = State { tail: 1_000_000, ..State::default() };
        for second in 1..=1000 {
            shard.record_at("61", b"a", second);
            shard.record_at("61", b"aa", second);
        }
        assert!(!shard.split);
        for _ in 2..SPLIT_RATE {
            shard.record_at("61", b"a", 1000);
        }
        assert!(shard.split);
        assert!(State::decode(b"rtdb/headfeed-state/v2\0").is_none());
    }

    #[tokio::test]
    async fn a_fork_enters_the_feed_only_after_its_singleton_birth_seal() {
        use logkeeper_contract::{BatchSeal, Checkpoint, CheckpointEvidence, KeeperId, LOG_FORMAT, Member, NodeId, Predecessor, SegmentGenesis, Signer, chain_base, plain_root};
        use crate::{frame_header::ForkBirth, frame_header::ForkBirthCut, frame_header::FrameBirth, frame_header::FrameHeader, frame_header::FrameKind, frame_header::FrameOpening, sealed_frame::SealedBirth, sealed_frame::SealedFrames, writer_seal::WriterSeal};

        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((Arc::clone(&feed), Arc::new(|| 1000)));
        let scope = scope();
        let parent = head(&scope, 1, b"b", 1);
        let mut child = head(&scope, 2, b"a", 1);
        let signer = Signer::generate();
        let members = (1..=3).map(|id| Member { keeper: KeeperId(id), zone: logkeeper_contract::Zone::new(format!("zone-{id}")).unwrap() }).collect::<Vec<_>>();
        let genesis = SegmentGenesis {
            format: LOG_FORMAT, db: parent.db.clone(), feed_key: parent.feed_key,
            writer: [1; 32], writer_node: NodeId(1), segment_key: signer.public_key(), base: Lsn(1),
            predecessor: Predecessor::Empty, members: members.clone(), masking_base: Lsn(0), nonce: 1,
        };
        let parent_seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(1), Lsn(0), chain_base(genesis.id()), [8; 32], [9; 32], Lsn(1));
        let checkpoint = Checkpoint { db: parent.db, through: Lsn(1), chain: parent_seal.chain, root: [4; 32], last_masking: Lsn(0),
            evidence: CheckpointEvidence::Committed { genesis: genesis.header(), batch_seal: parent_seal } };
        child.head = Head::Cold(logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through: Lsn(1), chain: parent_seal.chain, last_masking: Lsn(0) }, root: Bytes::from_static(b"fork"), basis: RootBasis::Fork { parent: Box::new(checkpoint.clone()), cap: Lsn(1) } });
        let key = head_key(&child.db);
        let intervals = [span(b"a", b"b")];
        let tag = registers.put(&key, child.bytes().into(), Condition::Absent).await.unwrap();
        repair(&feed, &raw, &scope).await.unwrap();
        assert!(registers.fork_birth(&child.db).await.unwrap().is_none());
        assert!(feed.pages(&scope, &intervals, &BTreeMap::new(), 4).await.unwrap().iter().all(|page| page.entries.is_empty()));

        let genesis = SegmentGenesis { db: child.db.clone(), feed_key: child.feed_key.clone(),
            base: Lsn(2), predecessor: Predecessor::Root { digest: [4; 32], through: Lsn(1), chain: parent_seal.chain,
                basis: RootBasis::Fork { parent: Box::new(checkpoint), cap: Lsn(1) } }, members, ..genesis };
        child.version = HeadVersion(2);
        child.head = Head::hot(genesis.clone());
        registers.put(&key, child.bytes().into(), Condition::Matches(tag)).await.unwrap();
        repair(&feed, &raw, &scope).await.unwrap();
        assert!(registers.fork_birth(&child.db).await.unwrap().is_none());
        assert!(feed.pages(&scope, &intervals, &BTreeMap::new(), 4).await.unwrap().iter()
            .flat_map(|page| &page.entries).all(|event| event.kind != ChangeKind::Forked));

        let opening = FrameOpening { header: FrameHeader { recorded_micros: 42, kind: FrameKind::Control, coordinates: Default::default(), digest: [3; 32],
            birth: Some(FrameBirth::Forked(ForkBirth {
                cut: ForkBirthCut { child: Uuid::from_u128(2), parent: Uuid::from_u128(1), position: 1, time_micros: Some(40) },
                filter_digest: None,
            })),
            restore_digest: None },
            record_leaf: [7; 32] };
        let root = plain_root(Lsn(2), [opening.commitment().unwrap()].into_iter()).unwrap();
        let seal = BatchSeal::sign_batch(&signer, genesis.id(), Lsn(2), Lsn(1), chain_base(genesis.id()), [9; 32], root, Lsn(2));
        let witness = WriterSeal { genesis, seal: Some(seal) };
        let birth = SealedBirth::from_batch(SealedFrames::open(witness, vec![opening]).unwrap()).unwrap();
        registers.publish_fork_birth(&birth).await.unwrap();
        registers.publish_fork_birth(&birth).await.unwrap();
        repair(&feed, &raw, &scope).await.unwrap();
        let pages = feed.pages(&scope, &intervals, &BTreeMap::new(), 4).await.unwrap();
        let events = pages.iter().flat_map(|page| &page.entries).filter(|event| event.kind == ChangeKind::Forked).collect::<Vec<_>>();
        assert_eq!(events.len(), 1);
        assert_eq!(SealedBirth::decode(&events[0].detail).unwrap(), birth);
        assert_eq!(registers.fork_birth(&child.db).await.unwrap(), Some(birth));
    }

    #[tokio::test]
    async fn a_split_publishes_its_definite_lifecycle_kind_and_successors() {
        use logkeeper_contract::EndCause;

        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((Arc::clone(&feed), Arc::new(|| 1000)));
        let scope = scope();
        let initial = head(&scope, 1, b"a", 1);
        let key = head_key(&initial.db);
        let tag = registers.put(&key, initial.bytes().into(), Condition::Absent).await.unwrap();
        let successors = vec![(head(&scope, 2, b"aa", 1).db, [5; 32])];
        let terminal = HeadRecord {
            head: Head::End {
                end: Lsn(0), chain: EMPTY_CHAIN, root: Some(Bytes::from_static(b"root")), basis: RootBasis::Empty,
                last_masking: Lsn(0), cause: EndCause::Split { successors },
            },
            ..head(&scope, 1, b"a", 2)
        };
        registers.put(&key, terminal.bytes().into(), Condition::Matches(tag)).await.unwrap();
        repair(&feed, &raw, &scope).await.unwrap();
        repair(&feed, &raw, &scope).await.unwrap();
        let pages = feed.pages(&scope, &[span(b"a", b"b")], &BTreeMap::new(), 2).await.unwrap();
        let entry = &pages[0].entries[1];
        assert_eq!(entry.kind, ChangeKind::Split);
        assert_eq!(entry.head.as_ref().unwrap().head.value, terminal.head);
    }

    #[tokio::test]
    async fn a_child_range_resumes_after_the_parent_without_replaying_or_skipping() {
        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((Arc::clone(&feed), Arc::new(|| 1000)));
        let scope = scope();
        let tail = u64::from(SPLIT_RATE);
        let parent = State {
            tail: tail - 1,
            activity: Activity { second: 1000, count: SPLIT_RATE - 1, sample: Bytes::from_static(b"aa"), distinct: true },
            ..State::default()
        };
        raw.put(&state_key(&scope.pool, "61"), parent.bytes().unwrap(), Condition::Absent).await.unwrap();
        let final_parent = head(&scope, 1, b"a", 1);
        registers.put(&head_key(&final_parent.db), final_parent.bytes().into(), Condition::Absent).await.unwrap();
        repair(&feed, &raw, &scope).await.unwrap();
        let first_child = head(&scope, 2, b"aa", 1);
        registers.put(&head_key(&first_child.db), first_child.bytes().into(), Condition::Absent).await.unwrap();
        repair(&feed, &raw, &scope).await.unwrap();
        let interval = [span(b"a", b"b")];

        let parent = feed.pages(&scope, &interval, &BTreeMap::from([("61".into(), tail - 1)]), 1).await.unwrap();
        assert_eq!(parent[0].entries[0].sequence, tail);
        assert!(parent[0].more);
        assert_eq!(parent.len(), 1);

        let child = feed.pages(&scope, &interval, &BTreeMap::from([("61".into(), tail)]), 1).await.unwrap();
        let event = child.iter().flat_map(|page| &page.entries).next().unwrap();
        assert_eq!((event.db.db, event.sequence), (DbId(2), 1));
    }

    #[tokio::test]
    async fn a_cursor_on_a_quiet_leaf_drains_its_remaining_entries_then_resumes_on_the_parent() {
        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((feed.clone(), Arc::new(|| 1000)));
        let scope = scope();
        let parent_key = state_key(&scope.pool, "61");
        let parent = State { split: true, ..State::default() };
        raw.put(&parent_key, parent.bytes().unwrap(), Condition::Absent).await.unwrap();
        feed.mark_split(&scope.pool, "61", 0).await.unwrap();
        let merge = vec![format!("{}61/{:020}", merge_repair_prefix(&scope.pool), 0)];
        for (id, name) in [(1, b"a".as_slice()), (2, b"a".as_slice()), (3, b"aa".as_slice())] {
            let next = head(&scope, id, name, 1);
            registers.put(&head_key(&next.db), next.bytes().into(), Condition::Absent).await.unwrap();
        }
        repair(&feed, &raw, &scope).await.unwrap();
        feed.repair_merges(&scope.pool, &merge, 1000).await.unwrap();
        assert!(feed.state(&parent_key).await.unwrap().0.split);
        feed.repair_merges(&scope.pool, &merge, 1060).await.unwrap();
        let parent = feed.state(&parent_key).await.unwrap().0;
        assert!(!parent.split);
        assert_eq!(parent.child_base, [2, 1]);

        let next = head(&scope, 4, b"aa", 1);
        registers.put(&head_key(&next.db), next.bytes().into(), Condition::Absent).await.unwrap();
        repair(&feed, &raw, &scope).await.unwrap();
        let range = [span(b"a", b"b")];
        let cursors = BTreeMap::from([("610".into(), 1), ("611".into(), 1)]);
        let pages = feed.pages(&scope, &range, &cursors, 4).await.unwrap();
        let entries = pages.iter().flat_map(|page| &page.entries).collect::<Vec<_>>();
        assert_eq!(entries.len(), 1);
        assert_eq!((entries[0].shard.as_str(), entries[0].sequence), ("610", 2));
        let cursors = BTreeMap::from([("61".into(), 0), ("610".into(), 2), ("611".into(), 1)]);
        let pages = feed.pages(&scope, &range, &cursors, 4).await.unwrap();
        let entry = &pages[0].entries[0];
        assert_eq!((entry.shard.as_str(), entry.sequence, entry.db.db), ("61", 2, DbId(4)));
        assert_eq!(pages.len(), 1);
        let (mut parent, condition) = feed.state(&parent_key).await.unwrap();
        parent.activity = Activity { second: 1000, count: SPLIT_RATE - 1, sample: Bytes::from_static(b"a"), distinct: true };
        raw.put(&parent_key, parent.bytes().unwrap(), condition).await.unwrap();
        for (id, name) in [(5, b"aa".as_slice()), (6, b"a".as_slice())] {
            let next = head(&scope, id, name, 1);
            registers.put(&head_key(&next.db), next.bytes().into(), Condition::Absent).await.unwrap();
            repair(&feed, &raw, &scope).await.unwrap();
        }
        let parent = feed.state(&parent_key).await.unwrap().0;
        assert!(parent.split);
        let pages = feed.pages(&scope, &range, &BTreeMap::from([("61".into(), parent.tail)]), 4).await.unwrap();
        let entries = pages.iter().flat_map(|page| &page.entries).collect::<Vec<_>>();
        assert_eq!(entries.len(), 1);
        assert_eq!((entries[0].shard.as_str(), entries[0].sequence, entries[0].db.db), ("610", 3, DbId(6)));
        let through = feed.sample(&scope, &range).await.unwrap();
        let plan = feed.plan_replay(&scope, &range[0], &BTreeMap::from([
            ("61".into(), 0), ("610".into(), 1), ("611".into(), 1),
        ]), &through).await.unwrap();
        let replay = feed.read_replay(&scope, &range[0], &plan, None, 8).await.unwrap();
        assert_eq!(replay.changes.iter().map(|(_, change)| change.db.db).collect::<Vec<_>>(), [DbId(2), DbId(4), DbId(5), DbId(6)]);
        assert!(!replay.more);
        assert!(State::decode(b"rtdb/headfeed-state/v3\0").is_none());
    }

    #[tokio::test]
    async fn publishing_a_due_deadline_signals_waiters_after_the_tail_moves() {
        let feed = HeadFeed::new(Arc::new(Registers::default()));
        let scope = scope();
        let db = head(&scope, 1, b"a", 1).db;
        let mut listener = feed.notifier().listen_database(&scope.pool, &db.db.0.to_be_bytes(), db.db.0);
        let due = DeadlineDue { role: "expiry".into(), at_micros: 3_000, token: Uuid::from_u128(4) };
        feed.publish_due(&db, &due).await.unwrap();
        assert!(futures::poll!(Box::pin(listener.changed())).is_ready());
        let pages = feed.pages(&scope, &[FeedInterval { start: Vec::new(), end: None }], &BTreeMap::new(), 1).await.unwrap();
        assert_eq!(pages[0].through, 1);
        assert_eq!(DeadlineDue::decode(&pages[0].entries[0].detail), Some(due));
    }

    #[test]
    fn refuses_a_due_entry_from_the_millisecond_or_slot_format() {
        let due = DeadlineDue { role: "expiry".into(), at_micros: 3_000, token: Uuid::from_u128(4) };
        let mut bytes = due.bytes().unwrap();
        bytes[..DUE_TAG.len()].copy_from_slice(b"rtdb/due/v3\0");
        assert_eq!(DeadlineDue::decode(&bytes), None);
        bytes[..DUE_TAG.len()].copy_from_slice(b"rtdb/due/v2\0");
        assert_eq!(DeadlineDue::decode(&bytes), None);
    }

    #[tokio::test]
    async fn feed_position_reads_split_tails_without_reading_entries() {
        let raw = Arc::new(Registers::default());
        let feed = HeadFeed::new(raw.clone());
        let scope = scope();
        for (shard, tail, split) in [("61", RETAINED + 1, true), ("610", 19, false)] {
            let state = State { tail, split, ..State::default() };
            raw.put(&state_key(&scope.pool, shard), state.bytes().unwrap(), Condition::Absent).await.unwrap();
        }
        let interval = [span(b"a", b"b")];
        let tails = feed.tails(&scope, &interval).await.unwrap();
        assert_eq!(&tails[..2], &[("61".into(), RETAINED + 1), ("610".into(), 19)]);
        assert!(raw.reads.lock().unwrap().iter().all(|key| key.starts_with("headfeed-state/") || key.starts_with("headfeed-summary/")));
        raw.reads.lock().unwrap().clear();
        let pages = feed.pages(&scope, &interval, &tails.into_iter().collect(), 1).await.unwrap();
        assert!(pages.iter().all(|page| page.entries.is_empty()));
        assert!(raw.reads.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_database_feed_read_uses_its_shard_without_the_pool_summary() {
        let raw = Arc::new(Registers::default());
        let feed = HeadFeed::new(raw.clone());
        let scope = scope();
        let db = DbRef { cell: scope.cell.clone(), pool: scope.pool.clone(), db: DbId(u128::from_be_bytes(*b"z000000000000000")) };
        let due = DeadlineDue { role: "expiry".into(), at_micros: 3_000, token: Uuid::from_u128(4) };
        feed.publish_due(&db, &due).await.unwrap();
        raw.reads.lock().unwrap().clear();

        let range = span(b"z000000000000000", b"z000000000000000\0");
        let pages = feed.key_pages(&scope, &range, &BTreeMap::new(), 4).await.unwrap();
        assert_eq!(pages.iter().flat_map(|page| &page.entries).count(), 1);
        assert!(raw.reads.lock().unwrap().iter().all(|key| {
            key.starts_with("headfeed-state/pool/7a") || key.starts_with("headfeed/pool/7a/")
        }));
    }

    #[tokio::test]
    async fn publishing_due_advances_the_summary_and_reopens_only_intervals_with_progress() {
        let raw = Arc::new(Registers::default());
        let feed = HeadFeed::new(raw.clone());
        let scope = scope();
        let quiet = [span(b"a", b"b")];
        let changed = [span(b"za", b"zb")];
        let same_root = [span(b"zb", b"zc")];
        let quiet_cursor = feed.tails(&scope, &quiet).await.unwrap().into_iter().collect();
        let changed_cursor = feed.tails(&scope, &changed).await.unwrap().into_iter().collect();
        let due = DeadlineDue { role: "expiry".into(), at_micros: 3_000, token: Uuid::from_u128(4) };
        let db = DbRef { cell: scope.cell.clone(), pool: scope.pool.clone(), db: DbId(u128::from_be_bytes(*b"za00000000000000")) };
        let mut exact = feed.notifier().listen_database(&scope.pool, b"za00000000000000", db.db.0);
        let mut in_range = feed.notifier().listen_ranges(&scope.pool, Arc::from(changed.clone()));
        let mut out_of_range = feed.notifier().listen_ranges(&scope.pool, Arc::from(same_root));
        feed.publish_due(&db, &due).await.unwrap();
        assert!(futures::poll!(Box::pin(exact.changed())).is_ready());
        assert!(futures::poll!(Box::pin(in_range.changed())).is_ready());
        assert!(futures::poll!(Box::pin(out_of_range.changed())).is_pending());
        raw.reads.lock().unwrap().clear();
        let pages = feed.pages(&scope, &quiet, &quiet_cursor, 4).await.unwrap();
        assert!(pages.iter().all(|page| page.entries.is_empty()));
        assert!(raw.reads.lock().unwrap().is_empty());
        let pages = feed.pages(&scope, &changed, &changed_cursor, 4).await.unwrap();
        assert_eq!(pages.iter().flat_map(|page| &page.entries).count(), 1);
    }

    #[tokio::test]
    async fn publishing_heads_advances_the_summary_and_wakes_only_changed_keys_before_returning() {
        use std::collections::BTreeSet;
        use notifier::NoticeRelay;

        #[derive(Default)]
        struct Relay(Mutex<Vec<(u8, BTreeSet<Vec<u8>>)>>);
        impl NoticeRelay for Relay {
            fn range_interest(&self, _: &PoolId, _: &FeedInterval, _: bool) {}
            fn database_interest(&self, _: &PoolId, _: &[u8], _: u128, _: bool) {}
            fn publish_key(&self, _: &PoolId, _: u8, _: &[u8], _: u128, wake_ranges: bool) {
                assert!(!wake_ranges);
            }
            fn publish_summary(&self, _: &PoolId, root: u8, keys: BTreeSet<Vec<u8>>) {
                self.0.lock().unwrap().push((root, keys));
            }
        }

        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((Arc::clone(&feed), Arc::new(|| 1000)));
        let relay = Arc::new(Relay::default());
        feed.notifier().install_relay(relay.clone());
        let scope = scope();
        let intervals = [span(b"aa", b"ab"), span(b"ac", b"ad")];
        let cursor = feed.tails(&scope, &intervals).await.unwrap().into_iter().collect();
        let mut first = feed.notifier().listen_ranges(&scope.pool, Arc::from([intervals[0].clone()]));
        let mut second = feed.notifier().listen_ranges(&scope.pool, Arc::from([intervals[1].clone()]));
        let mut quiet = feed.notifier().listen_ranges(&scope.pool, Arc::from([span(b"ab", b"ac")]));

        let one = head(&scope, 1, b"aa", 1);
        registers.put(&head_key(&one.db), one.bytes().into(), Condition::Absent).await.unwrap();
        assert!(futures::poll!(Box::pin(first.changed())).is_ready());
        assert!(futures::poll!(Box::pin(second.changed())).is_pending());
        let two = head(&scope, 2, b"ac", 1);
        registers.put(&head_key(&two.db), two.bytes().into(), Condition::Absent).await.unwrap();
        assert!(futures::poll!(Box::pin(first.changed())).is_pending());
        assert!(futures::poll!(Box::pin(second.changed())).is_ready());
        assert!(futures::poll!(Box::pin(quiet.changed())).is_pending());
        assert_eq!(*relay.0.lock().unwrap(), [
            (b'a', BTreeSet::from([b"aa".to_vec()])), (b'a', BTreeSet::from([b"ac".to_vec()])),
        ]);

        let pages = feed.pages(&scope, &intervals, &cursor, 4).await.unwrap();
        assert_eq!(pages.iter().flat_map(|page| &page.entries).map(|event| event.db.db).collect::<Vec<_>>(), [DbId(1), DbId(2)]);
        let prefix = summary_repair_prefix(&scope.pool);
        assert!(!raw.objects.lock().unwrap().keys().any(|key| key.starts_with(&prefix)));
    }

    #[tokio::test]
    async fn summary_repair_recovers_a_visible_batch_after_an_interrupted_advance() {
        let raw = Arc::new(Registers::default());
        let feed = Arc::new(HeadFeed::new(raw.clone()));
        let mut registers = ScopedHeadRegisters::new(raw.clone());
        registers.feed = Some((Arc::clone(&feed), Arc::new(|| 1000)));
        let scope = scope();
        let interval = [span(b"aa", b"ab")];
        let cursor = feed.tails(&scope, &interval).await.unwrap().into_iter().collect();
        let mut changed = feed.notifier().listen_ranges(&scope.pool, Arc::from(interval.clone()));
        let mut quiet = feed.notifier().listen_ranges(&scope.pool, Arc::from([span(b"ab", b"ac")]));
        let record = head(&scope, 1, b"aa", 1);

        raw.fail_summary.store(true, Ordering::SeqCst);
        assert_eq!(registers.put(&head_key(&record.db), record.bytes().into(), Condition::Absent).await, Err(RegisterError::Ambiguous));
        let pages = feed.key_pages(&scope, &interval[0], &BTreeMap::new(), 4).await.unwrap();
        assert_eq!(pages[0].through, 1);
        let pages = feed.pages(&scope, &interval, &cursor, 4).await.unwrap();
        assert!(pages.iter().all(|page| page.entries.is_empty()));
        assert!(futures::poll!(Box::pin(changed.changed())).is_pending());

        let prefix = summary_repair_prefix(&scope.pool);
        let marks = raw.objects.lock().unwrap().keys().filter(|key| key.starts_with(&prefix)).cloned().collect::<Vec<_>>();
        assert_eq!(marks.len(), 1);
        feed.repair_summary(&scope.pool, &marks).await.unwrap();
        assert!(futures::poll!(Box::pin(changed.changed())).is_ready());
        assert!(futures::poll!(Box::pin(quiet.changed())).is_pending());
        let pages = feed.pages(&scope, &interval, &cursor, 4).await.unwrap();
        assert_eq!(pages.iter().flat_map(|page| &page.entries).count(), 1);
        assert!(raw.get(&marks[0]).await.unwrap().is_none());

        let through = feed.tails(&scope, &interval).await.unwrap();
        repair(&feed, &raw, &scope).await.unwrap();
        feed.repair_summary(&scope.pool, &marks).await.unwrap();
        assert_eq!(feed.tails(&scope, &interval).await.unwrap(), through);
        assert!(futures::poll!(Box::pin(changed.changed())).is_pending());
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_pages_share_conditional_summary_revalidation_after_a_notice() {
        let raw = Arc::new(Registers::default());
        let publisher = HeadFeed::new(raw.clone());
        let reader = HeadFeed::new(raw.clone());
        let scope = scope();
        let db = DbRef { cell: scope.cell.clone(), pool: scope.pool.clone(), db: DbId(u128::from_be_bytes(*b"ab00000000000000")) };
        let interval = [span(b"ab", b"ac")];
        let due = DeadlineDue { role: "expiry".into(), at_micros: 3_000, token: Uuid::from_u128(4) };
        publisher.publish_due(&db, &due).await.unwrap();
        let cursor = reader.tails(&scope, &interval).await.unwrap().into_iter().collect();
        let shard = summary::summary_key(&scope.pool, b'a');
        raw.reads.lock().unwrap().clear();

        assert!(reader.pages(&scope, &interval, &cursor, 4).await.unwrap().iter().all(|page| page.entries.is_empty()));
        assert!(raw.reads.lock().unwrap().is_empty());
        assert!(raw.conditional_reads.lock().unwrap().is_empty());

        reader.notifier().wake_summary(&scope.pool, b'a', [b"ab00000000000000".as_slice()]);
        let (first, second) = tokio::join!(
            reader.pages(&scope, &interval, &cursor, 4),
            reader.pages(&scope, &interval, &cursor, 4),
        );
        assert!(first.unwrap().iter().chain(second.unwrap().iter()).all(|page| page.entries.is_empty()));
        let reads = std::mem::take(&mut *raw.conditional_reads.lock().unwrap());
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0].0, shard);
        assert!(raw.reads.lock().unwrap().is_empty());

        let due = DeadlineDue { token: Uuid::from_u128(5), ..due };
        publisher.publish_due(&db, &due).await.unwrap();
        reader.notifier().wake_summary(&scope.pool, b'a', [b"ab00000000000000".as_slice()]);
        let page = reader.pages(&scope, &interval, &cursor, 4).await.unwrap();
        assert_eq!(page.iter().flat_map(|page| &page.entries).count(), 1);
        assert_eq!(*raw.conditional_reads.lock().unwrap(), reads);

        let caught_up = page.into_iter().map(|page| (page.shard, page.after)).collect();
        let due = DeadlineDue { token: Uuid::from_u128(6), ..due };
        publisher.publish_due(&db, &due).await.unwrap();
        let page = reader.pages(&scope, &interval, &caught_up, 4).await.unwrap();
        assert!(page.iter().all(|page| page.entries.is_empty()));

        tokio::time::advance(summary::RECHECK_AFTER).await;
        let page = reader.pages(&scope, &interval, &caught_up, 4).await.unwrap();
        assert_eq!(page.iter().flat_map(|page| &page.entries).count(), 1);
    }

    #[tokio::test]
    async fn retired_positions_and_holes_refuse_the_watch() {
        let raw = Arc::new(Registers::default());
        let feed = HeadFeed::new(raw.clone());
        let scope = scope();
        raw.put(&state_key(&scope.pool, "61"), State { tail: RETAINED + 1, ..State::default() }.bytes().unwrap(), Condition::Absent).await.unwrap();
        let intervals = [span(b"a", b"b")];
        assert!(matches!(feed.pages(&scope, &intervals, &BTreeMap::new(), 1).await, Err(HeadFeedError::Retired)));
        let position = BTreeMap::from([("61".into(), 1)]);
        assert!(matches!(feed.pages(&scope, &intervals, &position, 1).await, Err(HeadFeedError::Retired)));
        assert!(State::decode(b"rtdb/headfeed-state/v1\0").is_none());
        assert!(DeadlineDue::decode(b"rtdb/due/v1\0").is_none());
    }
    #[test]
    fn refuses_an_unknown_roots_rotated_format() {
        let version = 17_u64.to_be_bytes();
        assert_eq!(decode_roots_rotated(&[ROOTS_TAG, &version].concat()), Some(17));
        assert_eq!(decode_roots_rotated(&[b"rtdb/roots-rotated/v0\0".as_slice(), &version].concat()), None);
    }

}
