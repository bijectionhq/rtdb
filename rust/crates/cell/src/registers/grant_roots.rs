use {rtdb_value::error::{Anomaly, Result}, rtdb_identity::capability::RootSet};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use rtdb_store::directory::{Pool, RegisterObjects, Tagged, registers::{component, encode_at, read_at}};

const FORMAT: u32 = 3;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    write_id: Uuid,
    roots: RootSet,
}

pub struct GrantRootRegisters<'a> {
    store: &'a RegisterObjects,
}

impl<'a> GrantRootRegisters<'a> {
    pub fn new(store: &'a RegisterObjects) -> Self { Self { store } }

    pub fn key(pool: &Pool) -> Result<String> {
        component("pool", pool.as_str())?;
        Ok(format!("grant-roots/{pool}/current"))
    }

    pub fn encode(roots: &RootSet) -> Result<Vec<u8>> {
        if roots.version == 0 || !roots.valid() { return Err(invalid()); }
        encode_at(FORMAT, &Snapshot { write_id: Uuid::new_v4(), roots: roots.clone() })
    }

    pub async fn current(&self, pool: &Pool) -> Result<Option<Tagged<RootSet>>> {
        let held = read_at::<Snapshot>(self.store, &Self::key(pool)?, FORMAT).await?;
        let Some(Tagged { value: Snapshot { write_id, roots }, tag }) = held else { return Ok(None); };
        if write_id.is_nil() || roots.version == 0 || !roots.valid() { return Err(invalid()); }
        Ok(Some(Tagged { value: roots, tag }))
    }
}

fn invalid() -> Anomaly { Anomaly::incorrect("rtdb.directory/grant-roots", "Invalid pool grant trust roots") }

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_store::Condition;
    use rtdb_testkit::memory_store::MemoryStore;

    #[tokio::test]
    async fn root_set_format_refuses_the_previous_snapshot() {
        let store = RegisterObjects::new(std::sync::Arc::new(MemoryStore::default()));
        let pool = Pool::new("p");
        let legacy = Snapshot { write_id: Uuid::new_v4(), roots: RootSet { version: 1, roots: Default::default() } };
        store.put_if(&GrantRootRegisters::key(&pool).unwrap(), encode_at(2, &legacy).unwrap(), Condition::Absent).await.unwrap();
        let error = GrantRootRegisters { store: &store }.current(&pool).await.err().unwrap();
        assert_eq!(error.code, "rtdb.directory/format-unsupported");
    }
}
