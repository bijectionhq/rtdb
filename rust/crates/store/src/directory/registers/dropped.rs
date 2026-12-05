//! `dropped/<pool>/<db>`: the first drop receipt, written create-only by the pool's node whose act
//! decides the drop, before its seal, whatever asked for the drop. The first recorded drop is the earliest and stands;
//! the database's disposal pages against it, and the lifecycle API answers it until the disposal timer collects it.

use serde::{Deserialize, Serialize};

use super::{Db, cas, component, read};
use crate::directory::Pool;
use crate::directory::RegisterObjects;
use crate::{PutOutcome};

use rtdb_value::error::{Anomaly, Result};

/// The value of `dropped/<pool>/<db>`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropRecord {
    /// By when the dropped database's data is unreadable, in microseconds: the lower bound of the keepers' witnessed
    /// time when the drop was admitted, plus the legal erasure bound.
    pub unreadable_by_micros: i64,
    pub origin: DropOrigin,
}

/// The admitted caller metadata of a drop, empty for an operator or timer drop.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropOrigin {
    #[serde(deserialize_with = "caller_label")]
    pub caller_label: Vec<u8>,
    pub retry: Option<super::retry::RetryId>,
    #[serde(deserialize_with = "Deserialize::deserialize")]
    pub scope_epoch: Option<u64>,
}

fn caller_label<'de, D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Vec<u8>, D::Error> {
    let label = Vec::<u8>::deserialize(deserializer)?;
    if label.len() > crate::directory::registers::dropped::MAX_DROP_CALLER_LABEL_BYTES {
        return Err(serde::de::Error::custom("A drop caller label may contain at most 256 bytes"));
    }
    Ok(label)
}

pub struct DropRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

impl DropRegisters<'_> {
    pub fn drop_key(pool: &Pool, db: Db) -> Result<String> {
        component("pool", pool.as_str())?;
        Ok(format!("dropped/{pool}/{db}"))
    }

    /// `db`'s recorded drop in `pool`, read now.
    pub async fn dropped(&self, pool: &Pool, db: Db) -> Result<Option<DropRecord>> {
        Ok(read::<DropRecord>(self.store, &Self::drop_key(pool, db)?).await?.map(|record| record.value))
    }

    /// One page of this pool's drop record ids, in key order.
    pub async fn drop_ids(&self, pool: &Pool, after: Option<Db>, limit: usize) -> Result<Vec<Db>> {
        component("pool", pool.as_str())?;
        let prefix = format!("dropped/{pool}/");
        let after = after.map(|db| Self::drop_key(pool, db)).transpose()?;
        self.store.list(&prefix, after.as_deref(), limit).await?.into_iter().map(|key| {
            key.strip_prefix(&prefix).and_then(|id| uuid::Uuid::try_parse(id).ok()).map(Db)
                .ok_or_else(|| Anomaly::incorrect("rtdb.directory/key", format!("Not a drop register key: {key:?}")))
        }).collect()
    }

    /// Records `record` create-only and answers the drop that stands: `record`, or an earlier drop's.
    pub async fn record_drop(&self, pool: &Pool, db: Db, record: &DropRecord) -> Result<DropRecord> {
        let key = Self::drop_key(pool, db)?;
        match cas(self.store, &key, None, record).await? {
            PutOutcome::Applied(_) => Ok(record.clone()),
            PutOutcome::Conflict => read::<DropRecord>(self.store, &key).await?.map(|recorded| recorded.value)
                .ok_or_else(|| crate::directory::outcome_unknown("A recorded drop vanished; retry")),
        }
    }

    /// The pool's disposal timer forgets this record once the disposal and the retention window are complete.
    pub async fn forget_drop(&self, pool: &Pool, db: Db) -> Result<()> {
        self.store.delete(&Self::drop_key(pool, db)?).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{db, registers};

    #[test]
    fn a_deadline_only_drop_record_from_the_previous_format_is_refused() {
        assert!(serde_json::from_str::<DropRecord>(r#"{"unreadable_by_micros":10}"#).is_err());
    }

    #[test]
    fn a_drop_record_without_its_scope_field_is_refused() {
        assert!(serde_json::from_str::<DropRecord>(
            r#"{"unreadable_by_micros":10,"origin":{"caller_label":[],"retry":null}}"#,
        ).is_err());
    }

    #[tokio::test]
    async fn the_first_recorded_drop_stands() {
        let registers = registers();
        let pool = Pool::new("p");
        let first = DropRecord { unreadable_by_micros: 10, origin: DropOrigin { caller_label: vec![0, 255], ..DropOrigin::default() } };
        assert_eq!(registers.drops().record_drop(&pool, db(1), &first).await.unwrap(), first);
        assert_eq!(registers.drops().record_drop(&pool, db(1), &DropRecord { unreadable_by_micros: 20, origin: DropOrigin::default() }).await.unwrap(), first);
        assert_eq!(registers.drops().dropped(&pool, db(1)).await.unwrap(), Some(first));
        assert_eq!(registers.drops().dropped(&pool, db(2)).await.unwrap(), None);
    }
}

/// Maximum byte length of the opaque caller label on a database drop.
pub const MAX_DROP_CALLER_LABEL_BYTES: usize = 256;
