use std::collections::BTreeMap;

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use super::{Db, Tagged, cas_at, component, decode_at, read_at};
use crate::directory::{Pool, RegisterObjects};
use crate::{PutOutcome, TaggedRead};

const SOURCE_WATCH_FORMAT: u32 = 3;
pub const SOURCE_WATCH_SHARDS: u8 = 32;

pub struct SourceWatchRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SourceStream {
    name: String,
    generation: u64,
}

impl SourceStream {
    pub fn name(&self) -> &str { &self.name }
}

pub struct SourceWatchIndex(Tagged<BTreeMap<String, u64>>);

impl SourceWatchIndex {
    pub fn streams(&self) -> impl Iterator<Item = SourceStream> + '_ {
        self.0.value.iter().map(|(name, &generation)| SourceStream { name: name.clone(), generation })
    }
}

#[derive(Deserialize, Serialize)]
struct Checkpoint<T> {
    generation: u64,
    revision: u64,
    observed: u64,
    demand: Demand<T>,
}

impl<T> Default for Checkpoint<T> {
    fn default() -> Self { Self { generation: 0, revision: 0, observed: 0, demand: Demand::Vacant } }
}

#[derive(Deserialize, Serialize)]
enum Demand<T> {
    Vacant,
    Open(T),
    Closing(T),
}

pub struct SourceSample<T> {
    pub binding: T,
    pub observed: u64,
    pub first: SourceWait,
}

#[derive(Debug)]
pub struct SourceWait {
    pub db: Db,
    pub epoch: u64,
    pub cursor: u64,
    key: String,
    by_db: String,
}

impl SourceWait {
    pub fn key(&self) -> &str { &self.key }
}

pub fn index_key(pool: &Pool, shard: u8) -> String { format!("source-watch/{pool}/index/{shard:02x}") }

fn shard(name: &str) -> u8 { crate::sha256(name.as_bytes())[0] % SOURCE_WATCH_SHARDS }

fn checkpoint(pool: &Pool, name: &str) -> String { format!("source-watch/{pool}/observed/{name}") }

fn waiting(pool: &Pool, stream: &SourceStream) -> String {
    format!("source-watch/{pool}/waiting/{}/{:020}/", stream.name, stream.generation)
}

fn database_waits(pool: &Pool, db: Db) -> String { format!("source-watch/{pool}/by-db/{db}/") }

fn database_wait(pool: &Pool, stream: &SourceStream, db: Db, epoch: u64, cursor: u64) -> String {
    format!("{}{}/{:020}/{cursor:020}/{epoch:020}", database_waits(pool, db), stream.name, stream.generation)
}

impl SourceWatchRegisters<'_> {
    pub async fn subscribe<T: Clone + Serialize + DeserializeOwned>(
        &self, pool: &Pool, name: &str, binding: &T, db: Db, epoch: u64, cursor: u64,
    ) -> Result<()> {
        component("pool", pool.as_str())?;
        component("source stream", name)?;
        let key = checkpoint(pool, name);
        loop {
            let (mut value, tag) = self.read_checkpoint::<T>(&key).await?;
            if matches!(value.demand, Demand::Vacant) {
                value.generation = next(value.generation)?;
                self.edit_index(pool, name, value.generation, true).await?;
                value.demand = Demand::Open(binding.clone());
                if !self.write_checkpoint(&key, tag.as_ref(), value).await? { continue; }
                continue;
            }
            let stream = SourceStream { name: name.into(), generation: value.generation };
            let wait = SourceWait {
                db, epoch, cursor,
                key: format!("{}{cursor:020}/{db}/{epoch:020}", waiting(pool, &stream)),
                by_db: database_wait(pool, &stream, db, epoch, cursor),
            };
            // A crash before publishing the stream entry still leaves disposal a key to resume from.
            cas_at(self.store, &wait.by_db, None, &(), SOURCE_WATCH_FORMAT).await?;
            cas_at(self.store, &wait.key, None, &(), SOURCE_WATCH_FORMAT).await?;
            loop {
                let (current, _) = self.read_checkpoint::<T>(&key).await?;
                if current.generation != stream.generation || matches!(current.demand, Demand::Vacant) {
                    self.clear(wait).await?;
                    break;
                }
                if matches!(current.demand, Demand::Open(_)) { return Ok(()); }
                self.sample::<T>(pool, &stream).await?;
            }
        }
    }

    pub async fn refresh_index(&self, pool: &Pool, shard: u8, cached: &mut Option<SourceWatchIndex>) -> Result<()> {
        let key = index_key(pool, shard);
        let read = match cached {
            Some(index) => self.store.read_tagged(&key, &index.0.tag).await?,
            None => self.store.get_tagged(&key).await?.map_or(TaggedRead::Missing, |(bytes, tag)| TaggedRead::Changed(bytes, tag)),
        };
        match read {
            TaggedRead::Missing => *cached = None,
            TaggedRead::Unchanged => {},
            TaggedRead::Changed(bytes, tag) => {
                *cached = Some(SourceWatchIndex(Tagged { tag, value: decode_at(SOURCE_WATCH_FORMAT, &bytes)? }));
            }
        }
        Ok(())
    }

    async fn edit_index(&self, pool: &Pool, name: &str, generation: u64, insert: bool) -> Result<()> {
        let key = index_key(pool, shard(name));
        loop {
            let current = read_at::<BTreeMap<String, u64>>(self.store, &key, SOURCE_WATCH_FORMAT).await?;
            let (mut streams, tag) = current.map_or_else(|| (BTreeMap::new(), None), |entry| (entry.value, Some(entry.tag)));
            let indexed = streams.get(name).copied();
            if insert {
                if indexed.is_some_and(|indexed| indexed >= generation) { return Ok(()); }
                streams.insert(name.into(), generation);
            } else {
                if indexed != Some(generation) { return Ok(()); }
                streams.remove(name);
            }
            if let PutOutcome::Applied(_) = cas_at(self.store, &key, tag.as_ref(), &streams, SOURCE_WATCH_FORMAT).await? {
                return Ok(());
            }
        }
    }

    async fn read_checkpoint<T: DeserializeOwned>(&self, key: &str) -> Result<(Checkpoint<T>, Option<crate::Tag>)> {
        Ok(read_at::<Checkpoint<T>>(self.store, key, SOURCE_WATCH_FORMAT).await?
            .map_or_else(|| (Checkpoint::default(), None), |entry| (entry.value, Some(entry.tag))))
    }

    async fn write_checkpoint<T: Serialize>(&self, key: &str, tag: Option<&crate::Tag>, mut value: Checkpoint<T>) -> Result<bool> {
        value.revision = next(value.revision)?;
        Ok(matches!(cas_at(self.store, key, tag, &value, SOURCE_WATCH_FORMAT).await?, PutOutcome::Applied(_)))
    }

    pub async fn sample<T: Serialize + DeserializeOwned>(&self, pool: &Pool, stream: &SourceStream) -> Result<Option<SourceSample<T>>> {
        let key = checkpoint(pool, &stream.name);
        loop {
            let (mut value, tag) = self.read_checkpoint::<T>(&key).await?;
            if value.generation < stream.generation && matches!(value.demand, Demand::Vacant) {
                // A failed opener may have published the index before claiming the generation.
                value.generation = stream.generation;
                self.write_checkpoint(&key, tag.as_ref(), value).await?;
                continue;
            }
            if value.generation != stream.generation || matches!(value.demand, Demand::Vacant) {
                self.edit_index(pool, &stream.name, stream.generation, false).await?;
                return Ok(None);
            }
            let first = self.ready(pool, stream, None, None, 1).await?.pop();
            value.demand = match (value.demand, first) {
                (Demand::Open(binding), Some(first)) => return Ok(Some(SourceSample { binding, observed: value.observed, first })),
                // Freeze admission before checking emptiness again. A subscriber that saw Open after
                // writing its wait is visible on the second read.
                (Demand::Open(binding), None) => Demand::Closing(binding),
                (Demand::Closing(binding), Some(_)) => Demand::Open(binding),
                (Demand::Closing(_), None) => Demand::Vacant,
                (Demand::Vacant, _) => unreachable!(),
            };
            self.write_checkpoint(&key, tag.as_ref(), value).await?;
        }
    }

    pub async fn advance<T: Serialize + DeserializeOwned>(&self, pool: &Pool, stream: &SourceStream, offset: u64) -> Result<Option<u64>> {
        let key = checkpoint(pool, &stream.name);
        loop {
            let (mut value, tag) = self.read_checkpoint::<T>(&key).await?;
            if value.generation != stream.generation || matches!(value.demand, Demand::Vacant) { return Ok(None); }
            if value.observed >= offset { return Ok(Some(value.observed)); }
            value.observed = offset;
            if self.write_checkpoint(&key, tag.as_ref(), value).await? { return Ok(Some(offset)); }
        }
    }

    pub async fn ready(
        &self, pool: &Pool, stream: &SourceStream, observed: Option<u64>, after: Option<&str>, limit: usize,
    ) -> Result<Vec<SourceWait>> {
        let prefix = waiting(pool, stream);
        let mut ready = Vec::new();
        for key in self.store.list(&prefix, after, limit).await? {
            let invalid = || Anomaly::incorrect("rtdb.directory/source-wait", format!("Invalid source subscription key: {key}"));
            let parts: Vec<_> = key.strip_prefix(&prefix).ok_or_else(invalid)?.split('/').collect();
            let [cursor, db, epoch] = parts.as_slice() else { return Err(invalid()) };
            let cursor = cursor.parse::<u64>().map_err(|_| invalid())?;
            if observed.is_some_and(|observed| cursor >= observed) { break; }
            let db = Db(uuid::Uuid::try_parse(db).map_err(|_| invalid())?);
            let epoch = epoch.parse().map_err(|_| invalid())?;
            let by_db = database_wait(pool, stream, db, epoch, cursor);
            ready.push(SourceWait { db, epoch, cursor, key, by_db });
        }
        Ok(ready)
    }

    pub async fn clear(&self, wait: SourceWait) -> Result<()> {
        self.store.delete(&wait.key).await?;
        self.store.delete(&wait.by_db).await
    }

    pub async fn forget(&self, pool: &Pool, db: Db) -> Result<()> {
        let prefix = database_waits(pool, db);
        let mut after = None;
        loop {
            let page = self.store.list(&prefix, after.as_deref(), 256).await?;
            if page.is_empty() { return Ok(()); }
            for key in &page {
                let parts: Vec<_> = key[prefix.len()..].split('/').collect();
                let [stream, generation, cursor, epoch] = parts.as_slice() else {
                    return Err(Anomaly::incorrect("rtdb.directory/source-wait", format!("Invalid database subscription key: {key}")));
                };
                self.store.delete(&format!("source-watch/{pool}/waiting/{stream}/{generation}/{cursor}/{db}/{epoch}")).await?;
                self.store.delete(key).await?;
            }
            after = page.into_iter().last();
        }
    }
}

fn next(version: u64) -> Result<u64> {
    version.checked_add(1).ok_or_else(|| Anomaly::fault("rtdb.directory/source-watch-version", "The source watch version is exhausted"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Condition, directory::{registers::encode_at, test_store::MemoryStore}};
    use std::sync::Arc;

    #[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
    struct Binding { owner: [u8; 16], settings: Vec<u8> }

    fn binding(owner: Db) -> Binding {
        Binding { owner: *owner.0.as_bytes(), settings: vec![3] }
    }

    #[tokio::test]
    async fn source_watch_refuses_the_previous_checkpoint_and_unknown_index_formats() {
        let store = RegisterObjects::new(Arc::new(MemoryStore::default()));
        let watches = SourceWatchRegisters { store: &store };
        let pool = Pool::new("p");
        let source = "example";
        let db = Db(uuid::Uuid::from_u128(1));
        store.put_if(&checkpoint(&pool, source), encode_at(2, &Checkpoint::<Binding>::default()).unwrap(), Condition::Absent).await.unwrap();
        let error = watches.subscribe(&pool, source, &binding(db), db, 1, 0).await.unwrap_err();
        assert_eq!(error.code, "rtdb.directory/format-unsupported");

        store.put_if(&index_key(&pool, shard(source)), encode_at(SOURCE_WATCH_FORMAT + 1, &()).unwrap(), Condition::Absent).await.unwrap();
        let error = watches.refresh_index(&pool, shard(source), &mut None).await.unwrap_err();
        assert_eq!(error.code, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn disposal_removes_only_the_databases_waits_and_resumes_an_incomplete_publication() {
        let registers = super::super::tests::registers();
        let watches = registers.source_watches();
        let pool = Pool::new("p");
        let db = Db(uuid::Uuid::from_u128(1));
        let other = Db(uuid::Uuid::from_u128(2));
        watches.subscribe(&pool, "shared", &binding(db), db, 1, 0).await.unwrap();
        watches.subscribe(&pool, "shared", &binding(other), other, 1, 2).await.unwrap();
        let stream = SourceStream { name: "shared".into(), generation: 1 };
        let orphan = database_wait(&pool, &stream, db, 3, 5);
        cas_at(watches.store, &orphan, None, &(), SOURCE_WATCH_FORMAT).await.unwrap();

        watches.forget(&pool, db).await.unwrap();
        watches.forget(&pool, db).await.unwrap();

        assert!(watches.store.list(&database_waits(&pool, db), None, 1).await.unwrap().is_empty());
        assert_eq!(watches.ready(&pool, &stream, None, None, 5).await.unwrap()
            .into_iter().map(|wait| wait.db).collect::<Vec<_>>(), vec![other]);
    }

    #[tokio::test]
    async fn a_source_watch_reopens_with_its_offset_and_fences_old_observers() {
        let store = RegisterObjects::new(Arc::new(MemoryStore::default()));
        let watches = SourceWatchRegisters { store: &store };
        let pool = Pool::new("p");
        let source = "example";
        let db = Db(uuid::Uuid::from_u128(1));
        watches.subscribe(&pool, source, &binding(db), db, 1, 2).await.unwrap();
        let mut index = None;
        watches.refresh_index(&pool, shard(source), &mut index).await.unwrap();
        let old = index.as_ref().unwrap().streams().next().unwrap();
        assert_eq!(watches.advance::<Binding>(&pool, &old, 4).await.unwrap(), Some(4));
        let wait = watches.sample::<Binding>(&pool, &old).await.unwrap().unwrap().first;
        watches.clear(wait).await.unwrap();
        assert!(watches.sample::<Binding>(&pool, &old).await.unwrap().is_none());
        assert!(matches!(watches.read_checkpoint::<Binding>(&checkpoint(&pool, source)).await.unwrap().0.demand, Demand::Vacant));

        watches.subscribe(&pool, source, &binding(db), db, 2, 4).await.unwrap();
        assert!(watches.sample::<Binding>(&pool, &old).await.unwrap().is_none());
        assert_eq!(watches.advance::<Binding>(&pool, &old, 5).await.unwrap(), None);
        watches.refresh_index(&pool, shard(source), &mut index).await.unwrap();
        let new = index.as_ref().unwrap().streams().next().unwrap();
        assert_ne!(old, new);
        assert_eq!(watches.sample::<Binding>(&pool, &new).await.unwrap().unwrap().observed, 4);
    }

    #[tokio::test]
    async fn a_subscription_arriving_during_closure_keeps_the_same_generation_open() {
        let store = RegisterObjects::new(Arc::new(MemoryStore::default()));
        let watches = SourceWatchRegisters { store: &store };
        let pool = Pool::new("p");
        let source = "example";
        let db = Db(uuid::Uuid::from_u128(1));
        watches.subscribe(&pool, source, &binding(db), db, 1, 0).await.unwrap();
        let key = checkpoint(&pool, source);
        let (mut value, tag) = watches.read_checkpoint::<Binding>(&key).await.unwrap();
        let stream = SourceStream { name: source.into(), generation: value.generation };
        watches.clear(watches.sample::<Binding>(&pool, &stream).await.unwrap().unwrap().first).await.unwrap();
        value.demand = Demand::Closing(binding(db));
        assert!(watches.write_checkpoint(&key, tag.as_ref(), value).await.unwrap());

        watches.subscribe(&pool, source, &binding(db), db, 2, 5).await.unwrap();
        let next = watches.sample::<Binding>(&pool, &stream).await.unwrap().unwrap();
        assert_eq!(next.first.epoch, 2);
    }

    #[tokio::test]
    async fn an_index_publication_without_an_opener_is_retired() {
        let store = RegisterObjects::new(Arc::new(MemoryStore::default()));
        let watches = SourceWatchRegisters { store: &store };
        let pool = Pool::new("p");
        let source = "example";
        watches.edit_index(&pool, source, 1, true).await.unwrap();
        let mut index = None;
        watches.refresh_index(&pool, shard(source), &mut index).await.unwrap();
        let abandoned = index.as_ref().unwrap().streams().next().unwrap();
        assert!(watches.sample::<Binding>(&pool, &abandoned).await.unwrap().is_none());
        watches.refresh_index(&pool, shard(source), &mut index).await.unwrap();
        assert_eq!(index.as_ref().unwrap().streams().count(), 0);

        let db = Db(uuid::Uuid::from_u128(1));
        watches.subscribe(&pool, source, &binding(db), db, 1, 0).await.unwrap();
        watches.refresh_index(&pool, shard(source), &mut index).await.unwrap();
        let new = index.as_ref().unwrap().streams().next().unwrap();
        assert_ne!(abandoned, new);
        assert!(watches.sample::<Binding>(&pool, &new).await.unwrap().is_some());
    }
}

#[cfg(test)]
#[test]
fn a_source_watch_keeps_the_callers_payload_under_the_same_demand_arm() {
    let binding = serde_json::json!({"kind": "fixture", "cursor": {"next": 7}});
    let value = Checkpoint { generation: 1, revision: 2, observed: 3, demand: Demand::Open(binding.clone()) };
    let encoded = super::encode_at(SOURCE_WATCH_FORMAT, &value).unwrap();
    let wire: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(wire["format"], SOURCE_WATCH_FORMAT);
    assert_eq!(wire["value"]["demand"]["Open"], binding);
    let decoded: Checkpoint<serde_json::Value> = decode_at(SOURCE_WATCH_FORMAT, &encoded).unwrap();
    assert!(matches!(decoded.demand, Demand::Open(value) if value == binding));
}
