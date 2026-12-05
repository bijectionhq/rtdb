use std::collections::BTreeMap;

use rtdb_types::{Anomaly, Result, source::SourceBinding};
use serde::{Deserialize, Serialize};

use super::{Db, Tagged, cas_at, component, decode_at, read_at};
use crate::directory::{Pool, RegisterObjects};
use crate::{PutOutcome, TaggedRead};

const SOURCE_WATCH_FORMAT: u32 = 2;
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

#[derive(Default, Deserialize, Serialize)]
struct Checkpoint {
    generation: u64,
    revision: u64,
    observed: u64,
    demand: Demand,
}

#[derive(Default, Deserialize, Serialize)]
enum Demand {
    #[default]
    Vacant,
    Open(SourceBinding),
    Closing(SourceBinding),
}

pub struct SourceSample {
    pub binding: SourceBinding,
    pub observed: u64,
    pub first: SourceWait,
}

#[derive(Debug)]
pub struct SourceWait {
    pub db: Db,
    pub epoch: u64,
    pub cursor: u64,
    key: String,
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

impl SourceWatchRegisters<'_> {
    pub async fn subscribe(
        &self, pool: &Pool, name: &str, binding: &SourceBinding, db: Db, epoch: u64, cursor: u64,
    ) -> Result<()> {
        component("pool", pool.as_str())?;
        component("source stream", name)?;
        let key = checkpoint(pool, name);
        loop {
            let (mut value, tag) = self.read_checkpoint(&key).await?;
            if matches!(value.demand, Demand::Vacant) {
                value.generation = next(value.generation)?;
                self.edit_index(pool, name, value.generation, true).await?;
                value.demand = Demand::Open(binding.clone());
                if !self.write_checkpoint(&key, tag.as_ref(), value).await? { continue; }
                continue;
            }
            let stream = SourceStream { name: name.into(), generation: value.generation };
            let wait = format!("{}{cursor:020}/{db}/{epoch:020}", waiting(pool, &stream));
            cas_at(self.store, &wait, None, &(), SOURCE_WATCH_FORMAT).await?;
            loop {
                let (current, _) = self.read_checkpoint(&key).await?;
                if current.generation != stream.generation || matches!(current.demand, Demand::Vacant) {
                    self.store.delete(&wait).await?;
                    break;
                }
                if matches!(current.demand, Demand::Open(_)) { return Ok(()); }
                self.sample(pool, &stream).await?;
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

    async fn read_checkpoint(&self, key: &str) -> Result<(Checkpoint, Option<crate::Tag>)> {
        Ok(read_at::<Checkpoint>(self.store, key, SOURCE_WATCH_FORMAT).await?
            .map_or_else(|| (Checkpoint::default(), None), |entry| (entry.value, Some(entry.tag))))
    }

    async fn write_checkpoint(&self, key: &str, tag: Option<&crate::Tag>, mut value: Checkpoint) -> Result<bool> {
        value.revision = next(value.revision)?;
        Ok(matches!(cas_at(self.store, key, tag, &value, SOURCE_WATCH_FORMAT).await?, PutOutcome::Applied(_)))
    }

    pub async fn sample(&self, pool: &Pool, stream: &SourceStream) -> Result<Option<SourceSample>> {
        let key = checkpoint(pool, &stream.name);
        loop {
            let (mut value, tag) = self.read_checkpoint(&key).await?;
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

    pub async fn advance(&self, pool: &Pool, stream: &SourceStream, offset: u64) -> Result<Option<u64>> {
        let key = checkpoint(pool, &stream.name);
        loop {
            let (mut value, tag) = self.read_checkpoint(&key).await?;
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
            ready.push(SourceWait { db, epoch, cursor, key });
        }
        Ok(ready)
    }

    pub async fn clear(&self, wait: SourceWait) -> Result<()> { self.store.delete(&wait.key).await }
}

fn next(version: u64) -> Result<u64> {
    version.checked_add(1).ok_or_else(|| Anomaly::fault("rtdb.directory/source-watch-version", "The source watch version is exhausted"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Condition, directory::{registers::encode_at, test_store::MemoryStore}};
    use rtdb_types::source::CredentialRef;
    use std::sync::Arc;

    fn binding(owner: Db) -> SourceBinding {
        SourceBinding {
            owner: *owner.0.as_bytes(), kind: "kafka".into(), settings: Vec::new(),
            credential: CredentialRef::new("source").unwrap(), rewound: false, bound_at: 1, snapshot_until: None,
        }
    }

    #[tokio::test]
    async fn source_watch_refuses_the_previous_checkpoint_and_unknown_index_formats() {
        let store = RegisterObjects::new(Arc::new(MemoryStore::default()));
        let watches = SourceWatchRegisters { store: &store };
        let pool = Pool::new("p");
        let source = "example";
        let db = Db(uuid::Uuid::from_u128(1));
        store.put_if(&checkpoint(&pool, source), encode_at(1, &10_u64).unwrap(), Condition::Absent).await.unwrap();
        let error = watches.subscribe(&pool, source, &binding(db), db, 1, 0).await.unwrap_err();
        assert_eq!(error.code, "rtdb.directory/format-unsupported");

        store.put_if(&index_key(&pool, shard(source)), encode_at(SOURCE_WATCH_FORMAT + 1, &()).unwrap(), Condition::Absent).await.unwrap();
        let error = watches.refresh_index(&pool, shard(source), &mut None).await.unwrap_err();
        assert_eq!(error.code, "rtdb.directory/format-unsupported");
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
        assert_eq!(watches.advance(&pool, &old, 4).await.unwrap(), Some(4));
        let wait = watches.sample(&pool, &old).await.unwrap().unwrap().first;
        watches.clear(wait).await.unwrap();
        assert!(watches.sample(&pool, &old).await.unwrap().is_none());
        assert!(matches!(watches.read_checkpoint(&checkpoint(&pool, source)).await.unwrap().0.demand, Demand::Vacant));

        watches.subscribe(&pool, source, &binding(db), db, 2, 4).await.unwrap();
        assert!(watches.sample(&pool, &old).await.unwrap().is_none());
        assert_eq!(watches.advance(&pool, &old, 5).await.unwrap(), None);
        watches.refresh_index(&pool, shard(source), &mut index).await.unwrap();
        let new = index.as_ref().unwrap().streams().next().unwrap();
        assert_ne!(old, new);
        assert_eq!(watches.sample(&pool, &new).await.unwrap().unwrap().observed, 4);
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
        let (mut value, tag) = watches.read_checkpoint(&key).await.unwrap();
        let stream = SourceStream { name: source.into(), generation: value.generation };
        watches.clear(watches.sample(&pool, &stream).await.unwrap().unwrap().first).await.unwrap();
        value.demand = Demand::Closing(binding(db));
        assert!(watches.write_checkpoint(&key, tag.as_ref(), value).await.unwrap());

        watches.subscribe(&pool, source, &binding(db), db, 2, 5).await.unwrap();
        let next = watches.sample(&pool, &stream).await.unwrap().unwrap();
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
        assert!(watches.sample(&pool, &abandoned).await.unwrap().is_none());
        watches.refresh_index(&pool, shard(source), &mut index).await.unwrap();
        assert_eq!(index.as_ref().unwrap().streams().count(), 0);

        let db = Db(uuid::Uuid::from_u128(1));
        watches.subscribe(&pool, source, &binding(db), db, 1, 0).await.unwrap();
        watches.refresh_index(&pool, shard(source), &mut index).await.unwrap();
        let new = index.as_ref().unwrap().streams().next().unwrap();
        assert_ne!(abandoned, new);
        assert!(watches.sample(&pool, &new).await.unwrap().is_some());
    }
}
