//! Masking marks track acknowledged erase positions per database.

use rtdb_log::terminal_register::{cas, component, read};
use rtdb_store::register::{Db, RegisterStore, Tagged};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

/// `masking-mark/<domain>/<db>`: the newest position of a database's erase ledger, which a descendant reads
/// in place of listing it. Its writer advances it before acknowledging the erase at that position, so
/// a ledger listing that ends past the mark holds only what was never acknowledged.
/// Its writer opens it at no position before it writes its first entry. A ledger with entries therefore always has a mark,
/// and a reader refuses one without.
///
/// Wire shape: `{"erase": <position> | null}`, position as the ledger names its entries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaskingMark {
    /// The newest entry of the database's erase ledger.
    pub erase: Option<u64>,
}

impl MaskingMark {
    /// The newer position of `self` and `other`.
    pub fn joined(self, other: Self) -> Self {
        Self { erase: self.erase.max(other.erase) }
    }
}

/// Passive single-writer register codec for `masking-mark/<domain>/<db>`.
pub struct MaskingMarkRegisters<'a> {
    store: &'a RegisterStore,
}

impl<'a> MaskingMarkRegisters<'a> {
    pub fn new(store: &'a RegisterStore) -> Self {
        Self { store }
    }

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
        Err(Anomaly::from_code(crate::errors::MASKING_MARK_CONTENDED,
            format!("{key} kept changing under its advance")))
    }
}

#[cfg(test)]
mod tests {
    use rtdb_log::terminal_register::Registers;

    use super::*;

    #[tokio::test]
    async fn a_publisher_mark_cannot_be_read_or_advanced_as_a_home_mark() {
        let registers = Registers::in_memory();
        let db = Db(uuid::Uuid::from_u128(2));
        let marks = MaskingMarkRegisters::new(registers.objects());
        let key = MaskingMarkRegisters::masking_mark_key("blue", db).unwrap();
        let old = serde_json::json!({"erase": 7, "publisher_marks": {"inherited": null, "through": {"1": 7}}});
        assert!(cas(registers.objects(), &key, None, &old).await.unwrap().applied().is_some());
        assert!(marks.masking_mark("blue", db).await.is_err());
        assert!(marks.advance_masking_mark("blue", db, MaskingMark { erase: Some(8) }).await.is_err());
        assert_eq!(read::<serde_json::Value>(registers.objects(), &key).await.unwrap().unwrap().value, old);
    }

    #[tokio::test]
    async fn a_masking_mark_only_moves_forward() {
        let registers = Registers::in_memory();
        let marks = MaskingMarkRegisters::new(registers.objects());
        let db = Db(uuid::Uuid::from_u128(1));
        assert_eq!(marks.masking_mark("blue", db).await.unwrap(), None);
        marks.advance_masking_mark("blue", db, MaskingMark { erase: Some(7) }).await.unwrap();
        marks.advance_masking_mark("blue", db, MaskingMark { erase: Some(3) }).await.unwrap();
        let observed = marks.masking_mark("blue", db).await.unwrap().unwrap().value;
        assert_eq!(observed, MaskingMark { erase: Some(7) });
        assert_eq!(serde_json::to_value(observed).unwrap(), serde_json::json!({"erase": 7}));
    }
}
