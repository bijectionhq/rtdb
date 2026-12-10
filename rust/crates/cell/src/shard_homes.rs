//! The pool's reverse index from a shard's own database to its home (SHARD-v2 R4, R11): a Passive Object over the
//! `shard-home` registers.
//!
//! A shard's database is named by home's database and the shard alone ([`crate::lifecycle::shard_topology::database_of`]),
//! a hash that does not run backwards. A due armed under a shard's database (a row deadline its frames edit) names no
//! head of its own, so the due runner finds the database that owns it here: home's, whose writer dispatches to the shard
//! lane the placement map seats.
//! A split records the entry before it places the receiver, so a shard's database never exists without it.

use serde::{Deserialize, Serialize};

use rtdb_store::register::{Db, Pool, RegisterStore, decode_envelope, encode_envelope};
use rtdb_value::error::Result;

use crate::records::ControlFamily;

const SHARD_HOME_FORMAT: u32 = ControlFamily::ShardHome.declaration().format();

/// The database a shard's own database belongs to, and the shard it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShardHome {
    pub home: Db,
    pub shard: u32,
}

pub struct ShardHomes<'a> {
    pub(crate) store: &'a RegisterStore,
}

impl ShardHomes<'_> {
    /// Records that `shard_db` is shard `shard` of `home`. The entry is create-only and its value is fixed by the split's
    /// arguments, so a repeated split finds the one the first wrote.
    pub async fn record(&self, pool: &Pool, shard_db: Db, home: ShardHome) -> Result<()> {
        let key = ControlFamily::ShardHome.key(pool.as_str(), &[&shard_db.to_string()])?;
        let _ = self.store.create(key.as_str(), encode_envelope(SHARD_HOME_FORMAT, &home)?).await?;
        Ok(())
    }

    /// The home of `db` when it is a shard's own database, else `None`.
    pub async fn of(&self, pool: &Pool, db: Db) -> Result<Option<ShardHome>> {
        let key = ControlFamily::ShardHome.key(pool.as_str(), &[&db.to_string()])?;
        match self.store.get_tagged(key.as_str()).await? {
            Some((bytes, _)) => Ok(Some(decode_envelope(SHARD_HOME_FORMAT, &bytes)?)),
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registers::Registers;

    fn db(n: u128) -> Db { Db(uuid::Uuid::from_u128(n)) }

    #[tokio::test]
    async fn a_shards_database_names_its_home_and_a_home_names_none() {
        let registers = Registers::in_memory();
        let pool = Pool::new("p1");
        let home = ShardHome { home: db(1), shard: 2 };
        registers.shard_homes().record(&pool, db(22), home).await.unwrap();
        assert_eq!(registers.shard_homes().of(&pool, db(22)).await.unwrap(), Some(home));
        assert_eq!(registers.shard_homes().of(&pool, db(1)).await.unwrap(), None);
        assert_eq!(registers.shard_homes().of(&Pool::new("p2"), db(22)).await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_repeated_split_keeps_the_entry_the_first_wrote() {
        let registers = Registers::in_memory();
        let pool = Pool::new("p1");
        let home = ShardHome { home: db(1), shard: 2 };
        registers.shard_homes().record(&pool, db(22), home).await.unwrap();
        registers.shard_homes().record(&pool, db(22), home).await.unwrap();
        assert_eq!(registers.shard_homes().of(&pool, db(22)).await.unwrap(), Some(home));
    }
}
