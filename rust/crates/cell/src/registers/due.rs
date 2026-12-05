//! Pool-scoped due work. A subject register records its exact pending markers, and each shard has a deadline-ordered
//! queue of invitations to fire them. The subject register owns each marker's payload and current queue location.

use std::collections::BTreeMap;

use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{Db, cas_at, component, encode_at, list_all, read_at};
use rtdb_store::directory::{Millis, Pool};
use rtdb_store::directory::RegisterObjects;
use rtdb_store::{Condition, PutOutcome};

const DUE_FORMAT: u32 = 2;
const ROOT_BITS: usize = 4;
const MAX_SHARD_BITS: usize = 32;

/// A prefix of the timer's hash, written as one digit per bit.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DueShard(String);

impl DueShard {
    fn parse(prefix: &str) -> Option<Self> {
        ((ROOT_BITS..=MAX_SHARD_BITS).contains(&prefix.len()) && prefix.bytes().all(|bit| matches!(bit, b'0' | b'1')))
            .then(|| Self(prefix.into()))
    }

    fn children(&self) -> Option<[Self; 2]> {
        (self.0.len() < MAX_SHARD_BITS).then(|| [Self(format!("{}0", self.0)), Self(format!("{}1", self.0))])
    }

    fn child(&self, marker: &DueMarker) -> Option<Self> {
        let hash = marker.hash();
        let depth = self.0.len();
        self.children().map(|children| children[((hash >> (63 - depth)) & 1) as usize].clone())
    }

    pub fn roots() -> Vec<Self> { (0..1 << ROOT_BITS).map(|id| Self(format!("{id:04b}"))).collect() }

    pub fn as_str(&self) -> &str { &self.0 }
}

/// Why a timer fires (SPEC r4 §5.5, and the storage lane's kinds).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DueKind {
    /// `orphan/<S>`: armed before a failover's or planned move's CAS for the segment `S` the CAS fences, its subject in
    /// the body. Fence `S`; if the head still names it, its writer is silent: fail it over.
    Orphan,
    /// `awake/<db>`: armed on winning a wake. Head still `Hot` and its writer silent: request failover, then park.
    Awake,
    /// `unbound/<db>`: armed before a create. No name binds the head: end it.
    Unbound,
    /// `fork/<C>`: armed before a fork. Edge still pending, or no name binds `C`: end it.
    Fork,
    /// `fork_edge/<C>`: armed before a fork opens its edge, naming the parent. Close the edge and release its hold:
    /// by then `C` never bound, ended, or bound and only the edge's own close failed.
    ForkEdge,
    /// `dispose/<db>`: armed before a drop; drives disposal by reachability.
    Dispose,
    /// `fence/<S>`: a declared loss retries `fence(S)`.
    Fence,
    /// An erasure's puncture deadline, `erase_by − L_key`. Armed before the erase is acknowledged.
    Erasure,
    /// Collection of retired files (GC by reachability).
    Collect,
    /// The erasure-verification sample.
    Sweep,
    /// `pin_expiry/<db>`: a history pin's folded expiry. Reach the database's writer, waking it if parked, so that a
    /// fold past the expiry drops the pin and the next root and collection let its history go.
    PinExpiry,
    /// A durable wake request for the parked head whose upstream offset advanced, or a request to restore its watch.
    Source,
    Deadline,
    DeadlineEdit,
}

impl DueKind {
    pub const ALL: [Self; 14] = [
        Self::Orphan, Self::Awake, Self::Unbound, Self::Fork, Self::ForkEdge, Self::Dispose, Self::Fence, Self::Erasure,
        Self::Collect, Self::Sweep, Self::PinExpiry, Self::Source, Self::Deadline, Self::DeadlineEdit,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Orphan => "orphan",
            Self::Awake => "awake",
            Self::Unbound => "unbound",
            Self::Fork => "fork",
            Self::ForkEdge => "fork_edge",
            Self::Dispose => "dispose",
            Self::Fence => "fence",
            Self::Erasure => "erasure",
            Self::Collect => "collect",
            Self::Sweep => "sweep",
            Self::PinExpiry => "pin_expiry",
            Self::Source => "source",
            Self::Deadline => "deadline",
            Self::DeadlineEdit => "deadline_edit",
        }
    }

    fn parse(text: &str) -> Option<Self> { Self::ALL.into_iter().find(|kind| kind.as_str() == text) }

    /// `orphan` and `fence`: the id is a segment's, and the body carries the [`SegmentSubject`] it fences.
    pub fn is_segment(self) -> bool { matches!(self, Self::Orphan | Self::Fence) }
}

/// One timer's logical identity. The id names a database, or a segment for `orphan` and `fence`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DueMarker {
    pub pool: Pool,
    /// Milliseconds since the Unix epoch.
    pub at: Millis,
    pub kind: DueKind,
    pub id: String,
}

/// The hashed timer prefix of an id: the first byte of SHA-256 over it.
pub fn due_prefix(id: &str) -> u8 {
    Sha256::digest(id.as_bytes())[0]
}

impl DueMarker {
    /// A marker about database `db`.
    pub fn of_db(pool: Pool, at: Millis, kind: DueKind, db: Db) -> Self { Self { pool, at, kind, id: db.to_string() } }

    /// A marker about segment `segment`.
    pub fn of_segment(pool: Pool, at: Millis, kind: DueKind, segment: u128) -> Self {
        Self { pool, at, kind, id: format!("{segment:032x}") }
    }

    /// The database this marker is about, when it is about one. A segment timer's id is a segment's, never a database's,
    /// although both are 32 hex digits.
    pub fn db(&self) -> Option<Db> {
        if self.kind.is_segment() { return None; }
        uuid::Uuid::try_parse(self.subject()).ok().filter(|_| self.subject().len() == 32).map(Db)
    }

    fn hash(&self) -> u64 {
        let digest = Sha256::digest(format!("{}/{}/{}", self.id, self.kind.as_str(), self.at.max(0)).as_bytes());
        u64::from_be_bytes(digest[..8].try_into().expect("a SHA-256 digest has eight bytes"))
    }

    pub fn prefix(&self) -> DueShard { DueShard(format!("{:04b}", self.hash() >> (64 - ROOT_BITS))) }

    pub fn subject(&self) -> &str { self.id.split_once('.').map_or(&self.id, |(subject, _)| subject) }

    fn index_key(&self) -> String {
        match self.id.split_once('.') {
            Some((_, token)) => format!("{:020}/{}/{token}", self.at.max(0), self.kind.as_str()),
            None => format!("{:020}/{}", self.at.max(0), self.kind.as_str()),
        }
    }

    pub fn key(&self) -> String { format!("due/{}/by-db/{}/{}", self.pool, self.subject(), self.index_key()) }

    fn from_index(pool: &Pool, subject: &str, key: &str) -> Option<Self> {
        let (at, kind) = key.split_once('/')?;
        let (kind, token) = kind.split_once('/').map_or((kind, None), |(kind, token)| (kind, Some(token)));
        let id = token.map_or_else(|| subject.into(), |token| format!("{subject}.{token}"));
        Some(Self { pool: pool.clone(), at: at.parse().ok()?, kind: DueKind::parse(kind)?, id })
    }

    pub fn parse(key: &str) -> Result<Self> {
        let mut parts = key.splitn(5, '/');
        if let (Some("due"), Some(pool), Some("by-db"), Some(id), Some(item)) =
            (parts.next(), parts.next(), parts.next(), parts.next(), parts.next())
            && let Some(marker) = Self::from_index(&Pool::new(pool), id, item)
            && marker.key() == key
        {
            return Ok(marker);
        }
        Err(invalid_key(key))
    }

}

/// What a segment timer (`orphan`, `fence`) fences, written into its body when it is armed, before the CAS it covers.
/// An r4 fence addresses a segment by its genesis, and the key names only the segment id: the members are where the
/// runner asks for that genesis, which they return checked against the id (`Log::genesis(id, members)`), and `db` is
/// the database whose head the runner re-reads after the fence.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentSubject {
    pub db: Db,
    pub members: Vec<SubjectMember>,
}

/// One member of a [`SegmentSubject`]'s segment: the keeper's id (its certificate's UUID, in hex) and its zone, as the
/// genesis names them. It names no key: a keeper's fence replies verify under its cell-CA identity.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "SubjectMemberBody")]
pub struct SubjectMember {
    pub keeper: String,
    pub zone: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SubjectMemberBody {
    keeper: String,
    zone: String,
    #[serde(default, rename = "key")]
    _legacy_key: Option<String>,
}

impl From<SubjectMemberBody> for SubjectMember {
    fn from(body: SubjectMemberBody) -> Self {
        Self {
            keeper: body.keeper,
            zone: body.zone,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MarkerBody {
    name: Option<String>,
    segment: Option<SegmentSubject>,
    deadline: Millis,
    armed_by: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IndexedMarker {
    generation: uuid::Uuid,
    shard: DueShard,
    body: MarkerBody,
}

type MarkerIndex = BTreeMap<String, IndexedMarker>;

#[derive(Debug)]
pub struct DueWork {
    pub marker: DueMarker,
    shard: DueShard,
    generation: uuid::Uuid,
}

impl DueWork {
    fn key(&self) -> String {
        format!("{}{:020}/{}/{}/{}", queue_prefix(&self.marker.pool, &self.shard), self.marker.at.max(0),
            self.marker.kind.as_str(), self.marker.id, self.generation.simple())
    }

    fn parse(pool: &Pool, shard: &DueShard, key: &str) -> Result<Self> {
        let prefix = queue_prefix(pool, shard);
        let suffix = key.strip_prefix(&prefix).ok_or_else(|| invalid_key(key))?;
        let parts: Vec<_> = suffix.split('/').collect();
        let [at, kind, id, generation] = parts.as_slice() else { return Err(invalid_key(key)) };
        let marker = DueMarker::from_index(pool, id, &format!("{at}/{kind}")).ok_or_else(|| invalid_key(key))?;
        let generation = uuid::Uuid::try_parse(generation).map_err(|_| invalid_key(key))?;
        let work = Self { marker, shard: shard.clone(), generation };
        if work.key() != key { return Err(invalid_key(key)); }
        Ok(work)
    }
}

fn invalid_key(key: &str) -> Anomaly {
    Anomaly::incorrect("rtdb.directory/due-key", format!("Not a timer key: {key}"))
}

fn subject_key(pool: &Pool, id: &str) -> Result<String> {
    component("pool", pool.as_str())?;
    component("timer id", id)?;
    Ok(format!("due/{pool}/by-db/{id}"))
}

fn queue_prefix(pool: &Pool, shard: &DueShard) -> String {
    format!("due/{pool}/queue/{}/", shard.as_str())
}

fn split_prefix(pool: &Pool) -> String { format!("due/{pool}/split/") }
fn split_key(pool: &Pool, shard: &DueShard) -> String { format!("{}{}", split_prefix(pool), shard.as_str()) }

pub struct DueRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

impl DueRegisters<'_> {
    pub async fn arm(&self, marker: &DueMarker, armed_by: &str) -> Result<()> {
        self.arm_named(marker, armed_by, None).await
    }

    pub async fn arm_named(&self, marker: &DueMarker, armed_by: &str, name: Option<&str>) -> Result<()> {
        self.arm_body(marker, MarkerBody { name: name.map(str::to_owned), segment: None, deadline: marker.at, armed_by: armed_by.into() }).await
    }

    pub async fn arm_segment(&self, marker: &DueMarker, armed_by: &str, subject: &SegmentSubject) -> Result<()> {
        if !marker.kind.is_segment() { return Err(invalid_key(&marker.key())); }
        self.arm_body(marker, MarkerBody { name: None, segment: Some(subject.clone()), deadline: marker.at, armed_by: armed_by.into() }).await
    }

    async fn arm_body(&self, marker: &DueMarker, body: MarkerBody) -> Result<()> {
        let key = subject_key(&marker.pool, marker.subject())?;
        let item = marker.index_key();
        loop {
            let observed = read_at::<MarkerIndex>(self.store, &key, DUE_FORMAT).await?;
            if let Some(entry) = observed.as_ref().and_then(|index| index.value.get(&item)) {
                return self.enqueue(marker, entry).await;
            }
            let mut shard = marker.prefix();
            while self.store.get_tagged(&split_key(&marker.pool, &shard)).await?.is_some() {
                let Some(child) = shard.child(marker) else { break };
                shard = child;
            }
            let entry = IndexedMarker { generation: uuid::Uuid::new_v4(), shard, body: body.clone() };
            let (mut index, tag) = observed.map_or_else(|| (MarkerIndex::new(), None), |index| (index.value, Some(index.tag)));
            index.insert(item.clone(), entry.clone());
            if let PutOutcome::Applied(_) = cas_at(self.store, &key, tag.as_ref(), &index, DUE_FORMAT).await? {
                return self.enqueue(marker, &entry).await;
            }
        }
    }

    async fn enqueue(&self, marker: &DueMarker, entry: &IndexedMarker) -> Result<()> {
        let normalized = DueMarker { at: marker.at.max(0), ..marker.clone() };
        let key = DueWork { marker: normalized, shard: entry.shard.clone(), generation: entry.generation }.key();
        self.store.put_if(&key, encode_at(DUE_FORMAT, &())?, Condition::Absent).await?;
        Ok(())
    }

    async fn entry(&self, marker: &DueMarker) -> Result<Option<IndexedMarker>> {
        let key = subject_key(&marker.pool, marker.subject())?;
        let index = read_at::<MarkerIndex>(self.store, &key, DUE_FORMAT).await?;
        Ok(index.and_then(|mut index| index.value.remove(&marker.index_key())))
    }

    pub async fn marker_name(&self, marker: &DueMarker) -> Result<Option<String>> {
        Ok(self.entry(marker).await?.and_then(|entry| entry.body.name))
    }

    pub async fn marker_segment(&self, marker: &DueMarker) -> Result<Option<SegmentSubject>> {
        Ok(self.entry(marker).await?.and_then(|entry| entry.body.segment))
    }

    pub async fn marker_deadline(&self, marker: &DueMarker) -> Result<Millis> {
        Ok(self.entry(marker).await?.map_or(marker.at, |entry| entry.body.deadline))
    }

    pub async fn armed(&self, marker: &DueMarker) -> Result<bool> {
        let Some(entry) = self.entry(marker).await? else { return Ok(false) };
        let work = DueWork { marker: marker.clone(), shard: entry.shard, generation: entry.generation };
        Ok(self.store.get_tagged(&work.key()).await?.is_some())
    }

    pub async fn migration_complete(&self, pool: &Pool) -> Result<bool> {
        Ok(self.store.get_tagged(&format!("due/{pool}/migration/format-2")).await?.is_some())
    }

    pub async fn migrate(&self, pool: &Pool) -> Result<()> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct LegacyMarker {
            format: u32,
            kind: DueKind,
            armed_by: String,
            name: Option<String>,
            segment: Option<SegmentSubject>,
        }

        component("pool", pool.as_str())?;
        for prefix in 0..=u8::MAX {
            let prefix = format!("due/{pool}/{prefix:02x}/");
            loop {
                let keys = self.store.list(&prefix, None, 64).await?;
                if keys.is_empty() { break; }
                for key in keys {
                    let Some((bytes, _)) = self.store.get_tagged(&key).await? else { continue };
                    let parts: Vec<_> = key.strip_prefix(&prefix).ok_or_else(|| invalid_key(&key))?.split('/').collect();
                    let [at, kind, id] = parts.as_slice() else { return Err(invalid_key(&key)) };
                    let marker = DueMarker::from_index(pool, id, &format!("{at}/{kind}")).ok_or_else(|| invalid_key(&key))?;
                    let body: LegacyMarker = serde_json::from_slice(&bytes)
                        .map_err(|error| Anomaly::fault("rtdb.directory/codec", error.to_string()))?;
                    if body.format != 1 || body.kind != marker.kind {
                        return Err(Anomaly::incorrect("rtdb.directory/format-unsupported", format!("Cannot import {key}")));
                    }
                    self.arm_body(&marker, MarkerBody { name: body.name, segment: body.segment,
                        deadline: marker.at, armed_by: body.armed_by }).await?;
                    self.store.delete(&key).await?;
                }
            }
        }
        self.store.put_if(&format!("due/{pool}/migration/format-2"), encode_at(DUE_FORMAT, &())?, Condition::Absent).await?;
        Ok(())
    }

    /// Lists the shard tree. Internal shards still accept invitations from writers that raced with a split.
    pub async fn shards(&self, pool: &Pool) -> Result<Vec<(DueShard, bool)>> {
        component("pool", pool.as_str())?;
        let prefix = split_prefix(pool);
        let mut splits = std::collections::BTreeSet::new();
        for key in list_all(self.store, &prefix).await? {
            let shard = key.strip_prefix(&prefix).and_then(DueShard::parse).ok_or_else(|| invalid_key(&key))?;
            splits.insert(shard);
        }
        let mut shards = Vec::new();
        let mut remaining = DueShard::roots();
        while let Some(shard) = remaining.pop() {
            let children = splits.contains(&shard).then(|| shard.children()).flatten();
            let split = children.is_some();
            if let Some(children) = children { remaining.extend(children); }
            shards.push((shard, split));
        }
        Ok(shards)
    }

    pub async fn split(&self, pool: &Pool, shard: &DueShard) -> Result<bool> {
        component("pool", pool.as_str())?;
        if shard.children().is_none() { return Ok(false); }
        self.store.put_if(&split_key(pool, shard), encode_at(DUE_FORMAT, &())?, Condition::Absent).await?;
        Ok(true)
    }

    pub async fn due(&self, pool: &Pool, shard: &DueShard, until: Millis, limit: usize) -> Result<Vec<DueWork>> {
        component("pool", pool.as_str())?;
        let mut due = Vec::new();
        for key in self.store.list(&queue_prefix(pool, shard), None, limit).await? {
            let work = DueWork::parse(pool, shard, &key)?;
            if work.marker.at > until { break; }
            due.push(work);
        }
        Ok(due)
    }

    /// Publish the new invitation before removing the old one. If a mover stops after the CAS, the old invitation
    /// still names the generation and any runner can finish publishing it.
    pub async fn relocate(&self, work: &DueWork) -> Result<()> {
        let Some(child) = work.shard.child(&work.marker) else { return Ok(()) };
        let key = subject_key(&work.marker.pool, work.marker.subject())?;
        let item = work.marker.index_key();
        loop {
            let Some(mut index) = read_at::<MarkerIndex>(self.store, &key, DUE_FORMAT).await? else { break };
            let Some(entry) = index.value.get_mut(&item).filter(|entry| entry.generation == work.generation) else { break };
            if entry.shard != work.shard {
                self.enqueue(&work.marker, entry).await?;
                break;
            }
            entry.shard = child.clone();
            let entry = entry.clone();
            if let PutOutcome::Applied(_) = cas_at(self.store, &key, Some(&index.tag), &index.value, DUE_FORMAT).await? {
                self.enqueue(&work.marker, &entry).await?;
                break;
            }
        }
        self.store.delete(&work.key()).await
    }

    /// A delayed invitation for an already cleared generation can be dropped. A delayed invitation for a moved
    /// generation can also complete its interrupted relocation.
    pub async fn current(&self, work: &DueWork) -> Result<bool> {
        if let Some(entry) = self.entry(&work.marker).await?.filter(|entry| entry.generation == work.generation) {
            if entry.shard == work.shard { return Ok(true); }
            self.enqueue(&work.marker, &entry).await?;
        }
        self.store.delete(&work.key()).await?;
        Ok(false)
    }

    pub async fn markers_of(&self, pool: &Pool, id: &str) -> Result<Vec<DueMarker>> {
        let key = subject_key(pool, id)?;
        let Some(index) = read_at::<MarkerIndex>(self.store, &key, DUE_FORMAT).await? else { return Ok(Vec::new()) };
        index.value.keys().map(|item| DueMarker::from_index(pool, id, item).ok_or_else(|| invalid_key(item))).collect()
    }

    pub async fn copy_to(&self, marker: &DueMarker, pool: &Pool) -> Result<()> {
        if let Some(entry) = self.entry(marker).await? {
            self.arm_body(&DueMarker { pool: pool.clone(), ..marker.clone() }, entry.body).await?;
        }
        Ok(())
    }

    pub async fn rearm_failed(&self, work: &DueWork, at: Millis) -> Result<()> {
        let Some(entry) = self.entry(&work.marker).await?.filter(|entry| entry.generation == work.generation) else { return Ok(()) };
        let id = match work.marker.kind {
            DueKind::Deadline | DueKind::DeadlineEdit => work.marker.id.clone(),
            _ => format!("{}.{}", work.marker.subject(), work.generation.simple()),
        };
        let later = DueMarker { at, id, ..work.marker.clone() };
        self.arm_body(&later, entry.body).await?;
        self.clear_generation(&work.marker, work.generation).await
    }

    pub async fn settle(&self, work: &DueWork) -> Result<()> { self.clear_generation(&work.marker, work.generation).await }

    pub async fn clear(&self, marker: &DueMarker) -> Result<()> {
        if let Some(entry) = self.entry(marker).await? { self.clear_generation(marker, entry.generation).await?; }
        Ok(())
    }

    async fn clear_generation(&self, marker: &DueMarker, generation: uuid::Uuid) -> Result<()> {
        let key = subject_key(&marker.pool, marker.subject())?;
        let item = marker.index_key();
        while let Some(mut index) = read_at::<MarkerIndex>(self.store, &key, DUE_FORMAT).await? {
            let Some(entry) = index.value.remove(&item).filter(|entry| entry.generation == generation) else { break };
            let cleared = if index.value.is_empty() {
                self.store.delete_tagged(&key, &index.tag).await?
            } else {
                cas_at(self.store, &key, Some(&index.tag), &index.value, DUE_FORMAT).await?.applied().is_some()
            };
            if cleared {
                let work = DueWork { marker: marker.clone(), shard: entry.shard, generation };
                return self.store.delete(&work.key()).await;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use super::super::tests::db;
    use crate::registers::Registers;
    use rtdb_testkit::memory_store::MemoryStore;
    use rtdb_store::{ObjectRead, ObjectStore, StoredObject, Tag};
    use rtdb_types::store::{ObjectKey, Result as StoreResult};
    use bytes::Bytes;

    #[test]
    fn marker_keys_round_trip_and_keep_segment_ids_distinct() {
        let marker = DueMarker::of_db(Pool::new("p"), 12, DueKind::PinExpiry, db(3));
        assert_eq!(DueMarker::parse(&marker.key()).unwrap(), marker);
        assert_eq!(marker.db(), Some(db(3)));
        let segment = DueMarker::of_segment(Pool::new("p"), 12, DueKind::Fence, 3);
        assert_eq!(DueMarker::parse(&segment.key()).unwrap().db(), None);
    }

    struct NoList(MemoryStore);

    #[async_trait::async_trait]
    impl ObjectStore for NoList {
        async fn get_tagged(&self, key: &ObjectKey) -> StoreResult<Option<(Bytes, Tag)>> { self.0.get_tagged(key).await }
        async fn put_if(&self, key: &ObjectKey, bytes: Bytes, condition: Condition) -> StoreResult<PutOutcome> { self.0.put_if(key, bytes, condition).await }
        async fn delete(&self, key: &ObjectKey) -> StoreResult<()> { self.0.delete(key).await }
        async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> StoreResult<bool> { self.0.delete_tagged(key, tag).await }
        async fn list(&self, _: Option<&ObjectKey>) -> StoreResult<Vec<StoredObject>> { panic!("listed the timer queue") }
        async fn head(&self, key: &ObjectKey) -> StoreResult<StoredObject> { self.0.head(key).await }
        async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> StoreResult<Bytes> { self.0.read_object(key, read).await }
        async fn put_file(&self, key: &ObjectKey, file: &std::path::Path) -> StoreResult<()> { self.0.put_file(key, file).await }
    }

    #[tokio::test]
    async fn markers_of_reads_exact_subject_keys_without_listing() {
        let registers = Registers::new(Arc::new(NoList(MemoryStore::default())));
        let pool = Pool::new("p");
        let timers = registers.timers();
        let marker = DueMarker::of_db(pool.clone(), 20, DueKind::Fork, db(1));
        timers.arm_named(&marker, "x", Some("first")).await.unwrap();
        timers.arm_named(&marker, "y", Some("second")).await.unwrap();
        let other = DueMarker::of_db(pool.clone(), 21, DueKind::Fork, db(2));
        timers.arm_named(&other, "x", Some("other")).await.unwrap();
        assert_eq!(timers.marker_name(&marker).await.unwrap().as_deref(), Some("first"));
        assert_eq!(timers.markers_of(&pool, &marker.id).await.unwrap(), [marker.clone()]);
        timers.clear(&marker).await.unwrap();
        assert!(timers.markers_of(&pool, &marker.id).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn settling_the_last_timer_deletes_its_index_and_a_stale_settle_spares_the_rearmed_timer() {
        let store = RegisterObjects::new(Arc::new(MemoryStore::default()));
        let timers = DueRegisters { store: &store };
        let pool = Pool::new("p");
        let marker = DueMarker::of_segment(pool.clone(), 20, DueKind::Fence, 1);
        timers.arm(&marker, "n").await.unwrap();
        let work = timers.due(&pool, &marker.prefix(), 20, 1).await.unwrap().pop().unwrap();
        timers.settle(&work).await.unwrap();
        let key = subject_key(&pool, marker.subject()).unwrap();
        assert!(store.get_tagged(&key).await.unwrap().is_none());
        timers.arm(&marker, "n").await.unwrap();
        timers.settle(&work).await.unwrap();
        assert!(timers.armed(&marker).await.unwrap());
    }

    #[tokio::test]
    async fn due_registers_refuse_the_previous_format() {
        let store = RegisterObjects::new(std::sync::Arc::new(MemoryStore::default()));
        let pool = Pool::new("p");
        let subject = db(1).to_string();
        let key = subject_key(&pool, &subject).unwrap();
        store.put_if(&key, encode_at(1, &MarkerIndex::new()).unwrap(), Condition::Absent).await.unwrap();
        let error = DueRegisters { store: &store }.markers_of(&pool, &subject).await.unwrap_err();
        assert_eq!(error.code, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn a_split_moves_an_existing_invitation_and_routes_new_ones_to_its_children() {
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let timers = registers.timers();
        let pool = Pool::new("p");
        let marker = DueMarker::of_db(pool.clone(), 10, DueKind::Fork, db(1));
        let root = marker.prefix();
        let child = root.child(&marker).unwrap();
        timers.arm_named(&marker, "n", Some("name")).await.unwrap();
        assert!(timers.split(&pool, &root).await.unwrap());
        let work = timers.due(&pool, &root, 10, 10).await.unwrap();
        timers.relocate(&work[0]).await.unwrap();
        let later = (20..).map(|at| DueMarker { at, ..marker.clone() })
            .find(|later| later.prefix() == root && root.child(later) == Some(child.clone())).unwrap();
        timers.arm(&later, "n").await.unwrap();
        assert!(timers.due(&pool, &root, Millis::MAX, 10).await.unwrap().is_empty());
        assert_eq!(timers.due(&pool, &child, Millis::MAX, 10).await.unwrap().into_iter()
            .map(|work| work.marker).collect::<Vec<_>>(), [marker.clone(), later]);
        assert_eq!(timers.marker_name(&marker).await.unwrap().as_deref(), Some("name"));
    }

    #[tokio::test]
    async fn cutover_imports_a_legacy_segment_timer_with_its_subject() {
        let store = RegisterObjects::new(std::sync::Arc::new(MemoryStore::default()));
        let timers = DueRegisters { store: &store };
        let pool = Pool::new("p");
        let marker = DueMarker::of_segment(pool.clone(), 5, DueKind::Fence, 7);
        let key = format!("due/p/{:02x}/{:016}/fence/{}", due_prefix(&marker.id), marker.at, marker.id);
        let bytes = serde_json::to_vec(&serde_json::json!({
            "format": 1, "kind": "fence", "armed_by": "x",
            "segment": {"db": db(9), "members": [{"keeper": "3", "zone": "a", "key": "0a".repeat(32)}]},
        })).unwrap();
        store.put_if(&key, bytes, Condition::Absent).await.unwrap();
        timers.migrate(&pool).await.unwrap();
        assert!(timers.migration_complete(&pool).await.unwrap());
        assert!(timers.armed(&marker).await.unwrap());
        assert_eq!(timers.marker_segment(&marker).await.unwrap().unwrap().db, db(9));
        assert!(store.get_tagged(&key).await.unwrap().is_none());
    }
}
