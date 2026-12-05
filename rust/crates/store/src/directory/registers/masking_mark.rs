//! Masking marks track acknowledged erase and revocation positions.

use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};

use super::{Db, Tagged, cas, component, read};
use crate::directory::RegisterObjects;

/// `masking-mark/<domain>/<db>`: the newest position of each of a database's erase ledgers, which a descendant reads
/// in place of listing them. Its writer advances it before acknowledging the erase or revocation at that position, so
/// a ledger listing that ends past the mark holds only what was never acknowledged.
///
/// Wire shape (format 1): `{"erase": <position> | null, "revocation": <position> | null}`, positions as the ledgers
/// name their entries and records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaskingMark {
    /// The newest entry of the database's erase ledger.
    pub erase: Option<u64>,
    /// The newest custody revocation record of the database.
    pub revocation: Option<u64>,
}

impl MaskingMark {
    /// The newer of each position of `self` and `other`.
    pub fn joined(self, other: Self) -> Self {
        Self { erase: self.erase.max(other.erase), revocation: self.revocation.max(other.revocation) }
    }
}

pub struct MaskingMarkRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

impl MaskingMarkRegisters<'_> {
    pub fn masking_mark_key(domain: &str, db: Db) -> Result<String> {
        component("domain", domain)?;
        Ok(format!("masking-mark/{domain}/{db}"))
    }

    pub async fn masking_mark(&self, domain: &str, db: Db) -> Result<Option<Tagged<MaskingMark>>> {
        read(self.store, &Self::masking_mark_key(domain, db)?).await
    }

    pub async fn forget(&self, domain: &str, db: Db) -> Result<()> {
        self.store.delete(&Self::masking_mark_key(domain, db)?).await
    }

    /// Advances `db`'s masking mark to at least `to`, by CAS from the mark as read; a mark already there is left as it
    /// is, so a mark never moves back.
    pub async fn advance_masking_mark(&self, domain: &str, db: Db, to: MaskingMark) -> Result<()> {
        let key = Self::masking_mark_key(domain, db)?;
        for _ in 0..16 {
            let observed = read::<MaskingMark>(self.store, &key).await?;
            let joined = observed.as_ref().map_or(to, |observed| observed.value.joined(to));
            if observed.as_ref().is_some_and(|observed| observed.value == joined) { return Ok(()) }
            if cas(self.store, &key, observed.as_ref().map(|observed| &observed.tag), &joined).await?.applied().is_some() { return Ok(()) }
        }
        Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.directory/masking-mark-contended",
            format!("{key} kept changing under its advance")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::{db, registers};

    #[tokio::test]
    async fn a_masking_mark_only_moves_forward() {
        let registers = registers();
        assert_eq!(registers.masking_marks().masking_mark("blue", db(1)).await.unwrap(), None);
        registers.masking_marks().advance_masking_mark("blue", db(1), MaskingMark { erase: Some(7), revocation: None }).await.unwrap();
        registers.masking_marks().advance_masking_mark("blue", db(1), MaskingMark { erase: Some(3), revocation: Some(5) }).await.unwrap();
        assert_eq!(registers.masking_marks().masking_mark("blue", db(1)).await.unwrap().unwrap().value, MaskingMark { erase: Some(7), revocation: Some(5) });
    }
}
