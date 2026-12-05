use rtdb_types::{Anomaly, Result, source::SourceBinding};

use super::{Db, cas_at, component, read_at};
use crate::directory::{Pool, RegisterObjects};
use crate::PutOutcome;

const SOURCE_WATCH_FORMAT: u32 = 1;

pub struct SourceWatchRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

#[derive(Clone, Debug)]
pub struct SourceWait {
    pub db: Db,
    pub epoch: u64,
    key: String,
}

fn streams(pool: &Pool) -> String { format!("source-watch/{pool}/streams/") }

fn waiting(pool: &Pool, stream: &str) -> String { format!("source-watch/{pool}/waiting/{stream}/") }

impl SourceWatchRegisters<'_> {
    pub async fn subscribe(
        &self, pool: &Pool, stream: &str, binding: &SourceBinding, db: Db, epoch: u64, cursor: u64,
    ) -> Result<()> {
        component("pool", pool.as_str())?;
        component("source stream", stream)?;
        let key = format!("{}{stream}", streams(pool));
        if self.store.get_tagged(&key).await?.is_none() {
            cas_at(self.store, &key, None, binding, SOURCE_WATCH_FORMAT).await?;
        }
        let key = format!("{}{cursor:020}/{db}/{epoch:020}", waiting(pool, stream));
        cas_at(self.store, &key, None, &(), SOURCE_WATCH_FORMAT).await?;
        Ok(())
    }

    pub async fn streams(&self, pool: &Pool) -> Result<Vec<String>> {
        component("pool", pool.as_str())?;
        let prefix = streams(pool);
        Ok(super::list_all(self.store, &prefix).await?.into_iter().map(|key| key[prefix.len()..].into()).collect())
    }

    pub async fn binding(&self, pool: &Pool, stream: &str) -> Result<Option<SourceBinding>> {
        Ok(read_at(self.store, &format!("{}{stream}", streams(pool)), SOURCE_WATCH_FORMAT).await?.map(|record| record.value))
    }

    pub async fn observed(&self, pool: &Pool, stream: &str) -> Result<u64> {
        let key = format!("source-watch/{pool}/observed/{stream}");
        Ok(read_at(self.store, &key, SOURCE_WATCH_FORMAT).await?.map_or(0, |record| record.value))
    }

    pub async fn advance(&self, pool: &Pool, stream: &str, offset: u64) -> Result<u64> {
        let key = format!("source-watch/{pool}/observed/{stream}");
        loop {
            let previous = read_at::<u64>(self.store, &key, SOURCE_WATCH_FORMAT).await?;
            if let Some(record) = &previous && record.value >= offset { return Ok(record.value); }
            if let PutOutcome::Applied(_) = cas_at(self.store, &key, previous.as_ref().map(|record| &record.tag), &offset, SOURCE_WATCH_FORMAT).await? {
                return Ok(offset);
            }
        }
    }

    pub async fn ready(&self, pool: &Pool, stream: &str, observed: u64, limit: usize) -> Result<Vec<SourceWait>> {
        let prefix = waiting(pool, stream);
        let mut ready = Vec::new();
        for key in self.store.list(&prefix, None, limit).await? {
            let invalid = || Anomaly::incorrect("rtdb.directory/source-wait", format!("Invalid source subscription key: {key}"));
            let parts: Vec<_> = key.strip_prefix(&prefix).ok_or_else(invalid)?.split('/').collect();
            let [cursor, db, epoch] = parts.as_slice() else { return Err(invalid()) };
            if cursor.parse::<u64>().map_err(|_| invalid())? >= observed { break; }
            let db = Db(uuid::Uuid::try_parse(db).map_err(|_| invalid())?);
            let epoch = epoch.parse().map_err(|_| invalid())?;
            ready.push(SourceWait { db, epoch, key });
        }
        Ok(ready)
    }

    pub async fn clear(&self, wait: SourceWait) -> Result<()> { self.store.delete(&wait.key).await }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::test_store::MemoryStore;

    #[tokio::test]
    async fn a_source_watch_refuses_the_previous_register_format() {
        let store = RegisterObjects::new(std::sync::Arc::new(MemoryStore::default()));
        let registers = SourceWatchRegisters { store: &store };
        let pool = Pool::new("p");
        store.put_if("source-watch/p/observed/example", super::super::encode_at(0, &5u64).unwrap(),
            crate::Condition::Absent).await.unwrap();
        assert_eq!(registers.observed(&pool, "example").await.unwrap_err().code, "rtdb.directory/format-unsupported");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Condition, directory::test_store::MemoryStore};
    use crate::directory::registers::encode_at;

    #[tokio::test]
    async fn source_watch_refuses_an_unknown_offset_format() {
        let store = RegisterObjects::new(std::sync::Arc::new(MemoryStore::default()));
        store.put_if("source-watch/p/observed/example", encode_at(SOURCE_WATCH_FORMAT + 1, &10_u64).unwrap(), Condition::Absent)
            .await.unwrap();
        let error = SourceWatchRegisters { store: &store }.observed(&Pool::new("p"), "example").await.unwrap_err();
        assert_eq!(error.code, "rtdb.directory/format-unsupported");
    }
}
