//! Names bind databases within a pool.

use rtdb_types::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use super::{Db, Tagged, cas, component, read};
use crate::directory::Pool;
use crate::directory::store::{ConditionalStore, Put};

/// `name/<pool>/<name>`: what a name is in that pool. Three states, none an intent (SPEC r4 §5.1): every lifecycle step
/// is a seal on the database's head, and the name changes only around it (create-only bind after the head exists,
/// `Dropped` after `seal(End)`, `Moved` after a pool move's successor is bound). A crash between leaves an unnamed head,
/// which its `unbound` or `fork` timer ends, or a name whose head is `End`, which answers `Gone`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum NameRecord {
    Bound {
        /// The fork depth is not here: its only copy is the root encoding, which storage's `fork_cold` checks.
        db: Db,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        share: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        read_fanout: Option<u32>,
    },
    Dropped { db: Db },
    /// The database moved to `pool`; the route says so too once the control plane updates it.
    Moved { pool: Pool },
}

impl NameRecord {
    pub fn bound(db: Db) -> Self { Self::Bound { db, share: None, read_fanout: None } }

    /// The database a bound name serves.
    pub fn serving(&self) -> Option<Db> {
        match self {
            Self::Bound { db, .. } => Some(*db),
            _ => None,
        }
    }
}

pub struct NameRegisters<'a> {
    pub(super) store: &'a dyn ConditionalStore,
}

impl NameRegisters<'_> {
    pub fn name_key(pool: &Pool, name: &str) -> Result<String> {
        component("pool", pool.as_str())?;
        component("name", name)?;
        Ok(format!("name/{pool}/{name}"))
    }

    pub async fn name(&self, pool: &Pool, name: &str) -> Result<Option<Tagged<NameRecord>>> {
        read(self.store, &Self::name_key(pool, name)?).await
    }

    /// Names in lexical order, including dropped names and names that moved.
    pub async fn page(&self, pool: &Pool, after: Option<&str>, limit: usize) -> Result<Vec<String>> {
        component("pool", pool.as_str())?;
        let prefix = format!("name/{pool}/");
        let after = after.map(|name| Self::name_key(pool, name)).transpose()?;
        let keys = self.store.list(&prefix, after.as_deref(), limit).await?;
        Ok(keys.into_iter().filter_map(|key| key.strip_prefix(&prefix).map(str::to_owned)).collect())
    }

    /// A CAS on a name by a node of `pool`, from `observed` (absent: create-only). The legal moves:
    /// - bind: absent, `Dropped` or `Moved` → `Bound{db}` with a database the name did not just drop;
    /// - drop: `Bound{db}` → `Dropped{db}`;
    /// - move: `Bound{db}` → `Moved{pool}`;
    /// - declared loss: `Bound{D}` → `Bound{D′}`.
    pub async fn put_name(&self, pool: &Pool, name: &str, observed: Option<&Tagged<NameRecord>>, record: &NameRecord) -> Result<Put> {
        use NameRecord::*;
        let legal = match (observed.map(|observed| &observed.value), record) {
            (None, Bound { .. }) => true,
            (Some(Dropped { db: was }), Bound { db, .. }) => was != db,
            (Some(Moved { .. }), Bound { .. }) => true,
            (Some(Bound { db: was, .. }), Dropped { db }) => was == db,
            (Some(Bound { .. }), Moved { pool: to }) => to != pool,
            (Some(Bound { db: was, .. }), Bound { db, .. }) => was != db,
            _ => false,
        };
        if !legal {
            return Err(Anomaly::incorrect(
                "rtdb.directory/name-transition",
                format!("A name cannot go from {:?} to {record:?}", observed.map(|observed| &observed.value)),
            ));
        }
        cas(self.store, &Self::name_key(pool, name)?, observed.map(|observed| &observed.tag), record).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{db, registers};

    #[tokio::test]
    async fn names_bind_create_only_and_move_only_along_their_three_states() {
        let registers = registers();
        let pool = Pool::new("p");
        let first = NameRecord::bound(db(1));
        assert!(registers.names().put_name(&pool, "orders", None, &first).await.unwrap().applied().is_some());
        // A second create loses: the name is taken.
        assert_eq!(registers.names().put_name(&pool, "orders", None, &first).await.unwrap(), Put::Conflict);
        let bound = registers.names().name(&pool, "orders").await.unwrap().unwrap();
        assert!(registers.names().put_name(&pool, "orders", Some(&bound), &NameRecord::Dropped { db: db(2) }).await.is_err());
        registers.names().put_name(&pool, "orders", Some(&bound), &NameRecord::Dropped { db: db(1) }).await.unwrap().applied().unwrap();
        let dropped = registers.names().name(&pool, "orders").await.unwrap().unwrap();
        assert!(registers.names().put_name(&pool, "orders", Some(&dropped), &NameRecord::bound(db(1))).await.is_err(), "a dropped db is not rebound");
        registers.names().put_name(&pool, "orders", Some(&dropped), &NameRecord::bound(db(2))).await.unwrap().applied().unwrap();
        // A stale tag loses.
        assert_eq!(registers.names().put_name(&pool, "orders", Some(&dropped), &NameRecord::bound(db(3))).await.unwrap(), Put::Conflict);
    }
}
