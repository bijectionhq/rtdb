//! The pool's index of fired, unclaimed row deadlines (wave 46 R7): a Passive Object over the `row-due-fired` registers.
//!
//! A database's own fired index (its head's fired root) is the authority for which of its row deadlines fired and are
//! still pending. This index is the pool-wide projection that lets a reader find them without reading every database:
//! one body per fired deadline under keys chosen for the selection:
//!
//! - `row/<table digest>/<purpose>/k<row key head, hex>.<db>.<event>`, which pages one table's and one purpose's fired
//!   deadlines in row-key order, so a row-key prefix is a key prefix; and
//! - `db/<db>/<event>`, which names one database's fired deadlines; and
//! - `family/<purpose>/<schema>/t<table name, hex>.k<row key head, hex>.<db>.<event>` for a typed table-name prefix.
//!
//! It is a superset of the authority, never a subset, by the order of its writes:
//! - a fire records its entry before the head CAS that publishes the fire, so a published fire is never missing;
//! - a claim (a cancel of a fired slot), a re-arm (a set or move of it) or a deletion of its row forgets the entry only
//!   after its append settled, so an entry leaves only once its deadline is no longer pending;
//! - a restore or a pool move re-indexes the database's pending fired slots after it changes them.
//!
//! An entry a lost fire CAS, a crashed claim or an undone fire left behind is spurious: a reader verifies every entry
//! against its database's head and forgets one whose slot no longer holds that event.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use rtdb_fold_persisted::row_deadlines::RowDeadlineTimer;
use rtdb_store::register::{Db, Pool, RegisterStore, check_component, decode_envelope, encode_envelope};
use rtdb_typed::model::typed_table;
use rtdb_value::{error::{Anomaly, Kind, Result, UnavailableKind}, id::TableRef};

use crate::records::ControlFamily;

const FIRED_FORMAT: u32 = 1;

/// The row-key bytes a `row/` key names in order; a longer key is told apart by its body.
pub const ROW_KEY_HEAD_BYTES: usize = 128;

/// The keys one register listing page returns.
pub(crate) const LIST_PAGE: usize = 128;

/// One fired deadline the index names: its database and the deadline as it was armed (row, purpose, time and event).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FiredDue {
    pub db: Db,
    pub timer: RowDeadlineTimer,
}

#[derive(Clone, Copy, Debug)]
pub enum FiredTables<'a> {
    Exact(&'a TableRef),
    Prefix(&'a TableRef),
}

/// A table selection, one purpose, and the row keys under a prefix.
#[derive(Clone, Copy, Debug)]
pub struct FiredSelection<'a> {
    pub table: FiredTables<'a>,
    pub purpose: &'a str,
    pub row_key_prefix: &'a [u8],
}

impl FiredSelection<'_> {
    pub fn admits(&self, due: &FiredDue) -> bool {
        let table = &due.timer.table;
        let included = match self.table {
            FiredTables::Exact(exact) => exact == table,
            FiredTables::Prefix(prefix) => table.schema == prefix.schema && table.table.starts_with(&prefix.table),
        };
        included && due.timer.role == self.purpose && due.timer.row_key.starts_with(self.row_key_prefix)
    }
}

/// Where a page of the `row/` index stopped: the last entry name it examined in its selection's directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiredDuePosition {
    after: String,
}

impl FiredDuePosition {
    /// The position a client's opaque cursor names: a well-formed entry name of one of the two indexes.
    pub fn from_name(name: String) -> Option<Self> {
        let row_name = name.strip_prefix('t').and_then(|family| family.split_once(".k"))
            .is_some_and(|(table, _)| !table.is_empty() && table.len() % 2 == 0
                && table.bytes().all(|byte| byte.is_ascii_hexdigit()));
        ((name.starts_with('k') || row_name) && check_component(&name).is_ok()).then_some(Self { after: name })
    }

    pub fn name(&self) -> &str { &self.after }
}

/// One index entry: its name in the selection's directory and its body if it still exists.
pub struct FiredEntry {
    pub name: String,
    pub due: Option<FiredDue>,
}

/// The startup reconciliation of existing exact-table entries into the family projection.
#[derive(Default)]
pub(crate) enum FamilyBackfill {
    #[default]
    Start,
    After(String),
    Complete,
}

pub struct FiredDues<'a> {
    pub(crate) store: &'a RegisterStore,
}

impl FiredDues<'_> {
    /// Records every projection before the fire is published, creating each key only if absent.
    pub async fn record(&self, pool: &Pool, due: &FiredDue) -> Result<()> {
        let body = encode_envelope(FIRED_FORMAT, due)?;
        if let Some(key) = family_key(pool, due)? {
            self.store.create(&key, body.clone()).await?;
        }
        for key in [row_key(pool, due)?, db_key(pool, due.db, due.timer.event_id)?] {
            self.store.create(&key, body.clone()).await?;
        }
        Ok(())
    }

    /// Forgets every projection. Delete the exact-table entry first so backfill stops seeing it.
    pub async fn forget(&self, pool: &Pool, due: &FiredDue) -> Result<()> {
        self.store.delete(&row_key(pool, due)?).await?;
        if let Some(key) = family_key(pool, due)? {
            self.store.delete(&key).await?;
        }
        self.store.delete(&db_key(pool, due.db, due.timer.event_id)?).await
    }

    /// Fill one page of the family projection from the existing fired index.
    /// New fires already publish their family key before their exact-table key.
    /// The pool can answer prefix reads once the sweep reaches the end.
    pub(crate) async fn backfill_family_page(&self, pool: &Pool, progress: &mut FamilyBackfill) -> Result<()> {
        let after = match progress {
            FamilyBackfill::Start => None,
            FamilyBackfill::After(key) => Some(key.as_str()),
            FamilyBackfill::Complete => return Ok(()),
        };
        let ready = ready_key(pool)?;
        if self.store.get_tagged(&ready).await?.is_some() {
            *progress = FamilyBackfill::Complete;
            return Ok(());
        }
        let prefix = ControlFamily::FiredRowDues.prefix(pool.as_str(), &["row"])?.into_string();
        let keys = self.store.list(&prefix, after, LIST_PAGE).await?;
        for key in &keys {
            if let Some((bytes, _)) = self.store.get_tagged(key).await? {
                let due = decode_envelope(FIRED_FORMAT, &bytes)?;
                if let Some(key) = family_key(pool, &due)? {
                    self.store.create(&key, bytes).await?;
                }
            }
        }
        *progress = if keys.len() == LIST_PAGE {
            FamilyBackfill::After(keys.into_iter().last().expect("a full list page has a last key"))
        } else {
            self.store.create(&ready, encode_envelope(FIRED_FORMAT, &())?).await?;
            FamilyBackfill::Complete
        };
        Ok(())
    }

    pub(crate) async fn require_family_index(&self, pool: &Pool) -> Result<()> {
        if self.store.get_tagged(&ready_key(pool)?).await?.is_none() {
            return Err(Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(),
                "The pool's fired deadline family index is still being populated"));
        }
        Ok(())
    }

    /// The entries of the selected index after `after`, in name order, at most `limit` and [`LIST_PAGE`].
    /// The exact index can seek the row-key prefix directly, up to [`ROW_KEY_HEAD_BYTES`].
    /// In the family index the table name comes first, so [`FiredSelection::admits`] checks the row-key prefix.
    pub async fn row_page(
        &self, pool: &Pool, selection: &FiredSelection<'_>, after: Option<&FiredDuePosition>, limit: usize,
    ) -> Result<Vec<FiredEntry>> {
        let (directory, start) = match selection.table {
            FiredTables::Exact(table) => {
                let directory = ControlFamily::FiredRowDues
                    .prefix(pool.as_str(), &["row", &table_digest(table), selection.purpose])?
                    .into_string();
                let head = &selection.row_key_prefix[..selection.row_key_prefix.len().min(ROW_KEY_HEAD_BYTES)];
                (directory, format!("k{}", hex(head)))
            }
            FiredTables::Prefix(table) => {
                let directory = ControlFamily::FiredRowDues
                    .prefix(pool.as_str(), &["family", selection.purpose, &table.schema])?
                    .into_string();
                (directory, format!("t{}", hex(table.table.as_bytes())))
            }
        };
        let prefix = format!("{directory}{start}");
        let after = after.map(|after| format!("{directory}{}", after.after));
        let keys = self.store.list(&prefix, after.as_deref(), limit.min(LIST_PAGE)).await?;
        let mut entries = Vec::with_capacity(keys.len());
        for key in keys {
            let name = key[directory.len()..].to_owned();
            let due = match self.store.get_tagged(&key).await? {
                Some((bytes, _)) => Some(decode_envelope(FIRED_FORMAT, &bytes)?),
                None => None,
            };
            entries.push(FiredEntry { name, due });
        }
        Ok(entries)
    }

    /// Every entry of `db` in `pool`, at most `limit`, by event.
    pub async fn of_database(&self, pool: &Pool, db: Db, limit: usize) -> Result<Vec<FiredDue>> {
        let prefix = ControlFamily::FiredRowDues.prefix(pool.as_str(), &["db", &db.to_string()])?.into_string();
        let mut dues = Vec::new();
        let mut after: Option<String> = None;
        while dues.len() < limit {
            let keys = self.store.list(&prefix, after.as_deref(), (limit - dues.len()).min(LIST_PAGE)).await?;
            let complete = keys.len() < (limit - dues.len()).min(LIST_PAGE);
            for key in &keys {
                if let Some((bytes, _)) = self.store.get_tagged(key).await? {
                    dues.push(decode_envelope(FIRED_FORMAT, &bytes)?);
                }
            }
            if complete { break; }
            after = keys.into_iter().last();
        }
        Ok(dues)
    }

    /// Brings `db`'s entries in `pool` in step with `pending`, the fired slots its head now holds: records each one
    /// missing and forgets each one `pending` no longer names. A restore and a pool move call it once they changed the
    /// slots, so an undone claim is listed again and an undone fire is not.
    pub async fn reconcile(&self, pool: &Pool, db: Db, pending: &[RowDeadlineTimer]) -> Result<()> {
        for timer in pending {
            self.record(pool, &FiredDue { db, timer: timer.clone() }).await?;
        }
        for indexed in self.of_database(pool, db, usize::MAX).await? {
            if !pending.iter().any(|timer| timer.event_id == indexed.timer.event_id) {
                self.forget(pool, &indexed).await?;
            }
        }
        Ok(())
    }

    /// Copies the exact database's fired projection, including entries whose slots live on its shards.
    /// The readers still verify membership of each entry against the committed slot.
    pub(crate) async fn stage_database_move(&self, from: &Pool, to: &Pool, db: Db) -> Result<()> {
        for due in self.of_database(from, db, usize::MAX).await? {
            self.record(to, &due).await?;
        }
        Ok(())
    }

    /// Forgets every entry of a disposed `db` in `pool`.
    pub async fn forget_database(&self, pool: &Pool, db: Db) -> Result<()> {
        for indexed in self.of_database(pool, db, usize::MAX).await? {
            self.forget(pool, &indexed).await?;
        }
        Ok(())
    }
}

fn row_name(due: &FiredDue) -> String {
    let timer = &due.timer;
    let head = &timer.row_key[..timer.row_key.len().min(ROW_KEY_HEAD_BYTES)];
    format!("k{}.{}.{}", hex(head), due.db, timer.event_id.simple())
}

fn row_key(pool: &Pool, due: &FiredDue) -> Result<String> {
    let timer = &due.timer;
    Ok(ControlFamily::FiredRowDues.key(pool.as_str(), &["row", &table_digest(&timer.table), &timer.role, &row_name(due)])?.into_string())
}

fn family_key(pool: &Pool, due: &FiredDue) -> Result<Option<String>> {
    let table = &due.timer.table;
    if !typed_table(&table.schema, &table.table) {
        return Ok(None);
    }
    let name = format!("t{}.{}", hex(table.table.as_bytes()), row_name(due));
    Ok(Some(ControlFamily::FiredRowDues.key(pool.as_str(), &["family", &due.timer.role, &table.schema, &name])?.into_string()))
}

fn ready_key(pool: &Pool) -> Result<String> {
    Ok(ControlFamily::FiredRowDues.key(pool.as_str(), &["family-ready"])?.into_string())
}

fn db_key(pool: &Pool, db: Db, event_id: uuid::Uuid) -> Result<String> {
    Ok(ControlFamily::FiredRowDues.key(pool.as_str(), &["db", &db.to_string(), &event_id.simple().to_string()])?.into_string())
}

/// The exact-table projection uses a bounded digest of the schema and table name.
fn table_digest(table: &TableRef) -> String {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.cell/fired-row-dues/table\0");
    for part in [table.schema.as_bytes(), table.table.as_bytes()] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    hex(&digest.finalize()[..16])
}

/// Lowercase hex, whose order is the bytes' order and whose prefixes are the bytes' prefixes.
fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::with_capacity(2 * bytes.len()), |mut out, byte| {
        write!(out, "{byte:02x}").expect("writing to a string succeeds");
        out
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registers::Registers;
    use uuid::Uuid;

    fn due(db: u128, table: &str, purpose: &str, row_key: &[u8], event: u128) -> FiredDue {
        FiredDue {
            db: Db(Uuid::from_u128(db)),
            timer: RowDeadlineTimer {
                target: rtdb_fold_persisted::row_deadlines::DueTarget::Unsharded,
                table: TableRef::new("app", table), row_key: row_key.to_vec(), role: purpose.into(), at_micros: 5_000,
                event_id: Uuid::from_u128(event),
            },
        }
    }

    async fn names(fired: &FiredDues<'_>, pool: &Pool, selection: &FiredSelection<'_>) -> Vec<(Vec<u8>, u128)> {
        let mut out = Vec::new();
        let mut after = None;
        loop {
            let page = fired.row_page(pool, selection, after.as_ref(), 2).await.unwrap();
            let complete = page.len() < 2;
            for due in page.iter().filter_map(|entry| entry.due.as_ref()).filter(|due| selection.admits(due)) {
                out.push((due.timer.row_key.clone(), due.timer.event_id.as_u128()));
            }
            after = page.last().map(|entry| FiredDuePosition::from_name(entry.name.clone()).unwrap());
            if complete { return out; }
        }
    }

    #[tokio::test]
    async fn the_row_index_pages_one_table_and_purpose_in_row_key_order_under_a_prefix() {
        let registers = Registers::in_memory();
        let fired = registers.fired_dues();
        let pool = Pool::new("pool");
        for entry in [
            due(1, "ranges", "owner", b"range/b", 1), due(2, "ranges", "owner", b"range/a", 2),
            due(3, "ranges", "owner", b"range/a\0", 3), due(1, "ranges", "owner", b"other/a", 4),
            due(1, "ranges", "lease", b"range/c", 5), due(1, "leases", "owner", b"range/d", 6),
            due(4, "ranges", "owner", b"", 7),
        ] {
            fired.record(&pool, &entry).await.unwrap();
        }
        let table = TableRef::new("app", "ranges");
        let every = FiredSelection { table: FiredTables::Exact(&table), purpose: "owner", row_key_prefix: b"" };
        assert_eq!(names(&fired, &pool, &every).await, vec![
            (b"".to_vec(), 7), (b"other/a".to_vec(), 4), (b"range/a".to_vec(), 2), (b"range/a\0".to_vec(), 3),
            (b"range/b".to_vec(), 1),
        ]);
        let ranges = FiredSelection { row_key_prefix: b"range/", ..every };
        assert_eq!(names(&fired, &pool, &ranges).await, vec![
            (b"range/a".to_vec(), 2), (b"range/a\0".to_vec(), 3), (b"range/b".to_vec(), 1),
        ]);
        let leases = FiredSelection { purpose: "lease", ..every };
        assert_eq!(names(&fired, &pool, &leases).await, vec![(b"range/c".to_vec(), 5)]);
    }

    #[tokio::test]
    async fn the_family_index_pages_matching_tables_and_purpose_with_one_position() {
        let registers = Registers::in_memory();
        let fired = registers.fired_dues();
        let pool = Pool::new("pool");
        let existing = due(1, "ranges_a", "owner", b"match/z", 1);
        fired.store.create(&row_key(&pool, &existing).unwrap(), encode_envelope(FIRED_FORMAT, &existing).unwrap())
            .await.unwrap();
        for entry in [
            due(2, "ranges_a", "owner", b"skip", 2),
            due(2, "ranges_b", "owner", b"match/a", 3),
            due(1, "ranges_b", "owner", b"match/a", 4),
            due(1, "ranges_b", "lease", b"match/a", 5),
            due(1, "other_ranges", "owner", b"match/a", 6),
        ] {
            fired.record(&pool, &entry).await.unwrap();
        }
        let prefix = TableRef::new("app", "ranges_");
        let selection = FiredSelection { table: FiredTables::Prefix(&prefix), purpose: "owner", row_key_prefix: b"match/" };
        assert!(fired.require_family_index(&pool).await.is_err());
        let mut progress = FamilyBackfill::Start;
        fired.backfill_family_page(&pool, &mut progress).await.unwrap();
        assert!(matches!(progress, FamilyBackfill::Complete));
        fired.require_family_index(&pool).await.unwrap();
        assert_eq!(names(&fired, &pool, &selection).await, vec![
            (b"match/z".to_vec(), 1), (b"match/a".to_vec(), 4), (b"match/a".to_vec(), 3),
        ]);

        fired.forget(&pool, &existing).await.unwrap();
        assert_eq!(names(&fired, &pool, &selection).await, vec![(b"match/a".to_vec(), 4), (b"match/a".to_vec(), 3)]);
    }

    #[tokio::test]
    async fn a_long_row_key_is_ordered_by_its_head_and_selected_by_its_body() {
        let registers = Registers::in_memory();
        let fired = registers.fired_dues();
        let pool = Pool::new("pool");
        let mut long = vec![b'r'; ROW_KEY_HEAD_BYTES];
        long.extend_from_slice(b"/tail-a");
        let mut other = vec![b'r'; ROW_KEY_HEAD_BYTES];
        other.extend_from_slice(b"/tail-b");
        fired.record(&pool, &due(1, "ranges", "owner", &long, 1)).await.unwrap();
        fired.record(&pool, &due(1, "ranges", "owner", &other, 2)).await.unwrap();
        let table = TableRef::new("app", "ranges");
        let selection = FiredSelection { table: FiredTables::Exact(&table), purpose: "owner", row_key_prefix: &long };
        assert_eq!(names(&fired, &pool, &selection).await, vec![(long.clone(), 1)]);
    }

    #[tokio::test]
    async fn forgetting_and_reconciling_keep_both_keys_in_step() {
        let registers = Registers::in_memory();
        let fired = registers.fired_dues();
        let pool = Pool::new("pool");
        let db = Db(Uuid::from_u128(1));
        let (kept, undone, restored) = (due(1, "ranges", "owner", b"a", 1), due(1, "ranges", "owner", b"b", 2), due(1, "ranges", "owner", b"c", 3));
        fired.record(&pool, &kept).await.unwrap();
        fired.record(&pool, &kept).await.unwrap();
        fired.record(&pool, &undone).await.unwrap();
        fired.reconcile(&pool, db, &[kept.timer.clone(), restored.timer.clone()]).await.unwrap();
        assert_eq!(fired.of_database(&pool, db, 16).await.unwrap(), vec![kept.clone(), restored.clone()]);
        let table = TableRef::new("app", "ranges");
        let every = FiredSelection { table: FiredTables::Exact(&table), purpose: "owner", row_key_prefix: b"" };
        assert_eq!(names(&fired, &pool, &every).await, vec![(b"a".to_vec(), 1), (b"c".to_vec(), 3)]);
        fired.forget(&pool, &kept).await.unwrap();
        assert_eq!(names(&fired, &pool, &every).await, vec![(b"c".to_vec(), 3)]);
        fired.forget_database(&pool, db).await.unwrap();
        assert!(fired.of_database(&pool, db, 16).await.unwrap().is_empty());
        assert!(names(&fired, &pool, &every).await.is_empty());
    }

    #[test]
    fn a_position_names_only_a_well_formed_entry() {
        assert!(FiredDuePosition::from_name("k0a.x.y".into()).is_some());
        for invalid in ["", "0a.x.y", "k/a", ".k"] {
            assert!(FiredDuePosition::from_name(invalid.into()).is_none(), "{invalid}");
        }
    }
}
