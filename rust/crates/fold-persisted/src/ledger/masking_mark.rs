//! Masking marks track acknowledged erase positions per database.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_log::terminal_register::{cas, component, read};
use rtdb_store::register::{Db, RegisterStore, Tagged};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

/// `masking-mark/<domain>/<db>`: the newest position of a database's erase ledger, which a descendant reads
/// in place of listing it. Its writer advances it before acknowledging the erase at that position, so
/// a ledger listing that ends past the mark holds only what was never acknowledged.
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

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MaskingRecord {
    pub(super) erase: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    publisher_marks: Option<PublisherMarks>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct PublisherMarks {
    /// The common mark that previously authenticated all published partitions.
    inherited: Option<u64>,
    through: BTreeMap<u32, u64>,
}

impl MaskingRecord {
    pub(super) fn covers_publisher(&self, publisher: u32, position: u64) -> bool {
        self.publisher_marks.as_ref().map_or_else(
            || self.erase.is_some_and(|through| through >= position),
            |marks| marks.inherited.max(marks.through.get(&publisher).copied()).is_some_and(|through| through >= position),
        )
    }

    fn advance(&mut self, to: MaskingMark, publishers: &BTreeSet<u32>) {
        if let Some(position) = to.erase && !publishers.is_empty() {
            let inherited = self.erase;
            let marks = self.publisher_marks.get_or_insert_with(|| PublisherMarks { inherited, through: BTreeMap::new() });
            for &publisher in publishers {
                let through = marks.through.entry(publisher).or_insert(position);
                *through = (*through).max(position);
            }
        }
        self.erase = MaskingMark { erase: self.erase }.joined(to).erase;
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
        Ok(self.record(domain, db).await?.map(|record| Tagged {
            value: MaskingMark { erase: record.value.erase }, tag: record.tag,
        }))
    }

    pub(super) async fn record(&self, domain: &str, db: Db) -> Result<Option<Tagged<MaskingRecord>>> {
        read(self.store, &Self::masking_mark_key(domain, db)?).await
    }

    pub async fn forget(&self, domain: &str, db: Db) -> Result<()> {
        self.store.delete(&Self::masking_mark_key(domain, db)?).await
    }

    /// Advances `db`'s masking mark to at least `to`, by CAS from the mark as read; a mark already there is left as it
    /// is, so a mark never moves back.
    pub async fn advance_masking_mark(&self, domain: &str, db: Db, to: MaskingMark) -> Result<()> {
        self.advance_partitions(domain, db, to, &BTreeSet::new()).await
    }

    /// Advances the common prefix and every newly published historical partition in one register write.
    pub(super) async fn advance_partitions(
        &self, domain: &str, db: Db, to: MaskingMark, publishers: &BTreeSet<u32>,
    ) -> Result<()> {
        let key = Self::masking_mark_key(domain, db)?;
        for _ in 0..16 {
            let observed = read::<MaskingRecord>(self.store, &key).await?;
            let mut joined = observed.as_ref().map_or_else(MaskingRecord::default, |observed| observed.value.clone());
            joined.advance(to, publishers);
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
    async fn publisher_marks_advance_independently_and_keep_the_legacy_boundary() {
        let registers = Registers::in_memory();
        let marks = MaskingMarkRegisters::new(registers.objects());
        let db = Db(uuid::Uuid::from_u128(2));
        let at = |erase| MaskingMark { erase: Some(erase) };
        marks.advance_masking_mark("blue", db, at(7)).await.unwrap();
        let old = marks.record("blue", db).await.unwrap().unwrap().value;
        assert_eq!(serde_json::to_value(&old).unwrap(), serde_json::json!({"erase": 7}));

        marks.advance_partitions("blue", db, at(9), &BTreeSet::from([1, 2])).await.unwrap();
        marks.advance_partitions("blue", db, at(8), &BTreeSet::from([1, 2])).await.unwrap();
        marks.advance_partitions("blue", db, at(12), &BTreeSet::from([3])).await.unwrap();
        marks.advance_masking_mark("blue", db, at(13)).await.unwrap();
        let held = marks.record("blue", db).await.unwrap().unwrap().value;
        assert_eq!(held.erase, Some(13));
        assert!(held.covers_publisher(1, 9));
        assert!(held.covers_publisher(2, 9));
        assert!(!held.covers_publisher(1, 10));
        assert!(held.covers_publisher(3, 12));
        assert!(!held.covers_publisher(3, 13));
        assert!(held.covers_publisher(4, 7));
        assert!(!held.covers_publisher(4, 8));
        assert_eq!(marks.masking_mark("blue", db).await.unwrap().unwrap().value, at(13));
    }

    #[tokio::test]
    async fn a_masking_mark_only_moves_forward() {
        let registers = Registers::in_memory();
        let marks = MaskingMarkRegisters::new(registers.objects());
        let db = Db(uuid::Uuid::from_u128(1));
        assert_eq!(marks.masking_mark("blue", db).await.unwrap(), None);
        marks.advance_masking_mark("blue", db, MaskingMark { erase: Some(7) }).await.unwrap();
        marks.advance_masking_mark("blue", db, MaskingMark { erase: Some(3) }).await.unwrap();
        assert_eq!(marks.masking_mark("blue", db).await.unwrap().unwrap().value, MaskingMark { erase: Some(7) });
    }
}
