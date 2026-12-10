//! The pool's index of fired, unclaimed row deadlines (wave 46 R7): a Passive Object over the `row-due-fired` registers.
//!
//! A database's own fired index (its head's fired root) is the authority for which of its row deadlines fired and are
//! still pending. This index is the pool-wide projection that lets a reader find them without reading every database:
//! one entry per fired deadline, under two keys of one body,
//!
//! - `row/<table digest>/<purpose>/k<row key head, hex>.<db>.<event>`, which pages one table's and one purpose's fired
//!   deadlines in row-key order, so a row-key prefix is a key prefix; and
//! - `db/<db>/<event>`, which names one database's fired deadlines.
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
use rtdb_value::{error::Result, id::TableRef};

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

/// The fired deadlines a pool-wide page selects: one table, one purpose, and the row keys under a prefix.
#[derive(Clone, Copy, Debug)]
pub struct FiredSelection<'a> {
    pub table: &'a TableRef,
    pub purpose: &'a str,
    pub row_key_prefix: &'a [u8],
}

impl FiredSelection<'_> {
    pub fn admits(&self, due: &FiredDue) -> bool {
        due.timer.table == *self.table && due.timer.role == self.purpose && due.timer.row_key.starts_with(self.row_key_prefix)
    }
}

/// Where a page of the `row/` index stopped: the last entry name it examined in its selection's directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiredDuePosition {
    after: String,
}

impl FiredDuePosition {
    /// The position a client's opaque cursor names: a well-formed entry name.
    pub fn from_name(name: String) -> Option<Self> {
        (name.starts_with('k') && check_component(&name).is_ok()).then_some(Self { after: name })
    }

    pub fn name(&self) -> &str { &self.after }
}

/// One listed `row/` entry: its name in the selection's directory, and its body unless it was forgotten since the
/// listing.
pub struct FiredEntry {
    pub name: String,
    pub due: Option<FiredDue>,
}

pub struct FiredDues<'a> {
    pub(crate) store: &'a RegisterStore,
}

impl FiredDues<'_> {
    /// Records `due` under both of its keys. Each key is created only where absent, so a repeated record (a retried fire,
    /// a re-index) changes nothing.
    pub async fn record(&self, pool: &Pool, due: &FiredDue) -> Result<()> {
        let body = encode_envelope(FIRED_FORMAT, due)?;
        for key in [row_key(pool, due)?, db_key(pool, due.db, due.timer.event_id)?] {
            self.store.create(&key, body.clone()).await?;
        }
        Ok(())
    }

    /// Forgets `due` under both of its keys.
    pub async fn forget(&self, pool: &Pool, due: &FiredDue) -> Result<()> {
        self.store.delete(&row_key(pool, due)?).await?;
        self.store.delete(&db_key(pool, due.db, due.timer.event_id)?).await
    }

    /// The `row/` entries of `selection` after `after`, in name order, at most `limit` (and at most [`LIST_PAGE`]); a
    /// page shorter than that ends the selection. A row key longer than [`ROW_KEY_HEAD_BYTES`] is named by its head, so
    /// an entry under a longer prefix's head is listed here and left out by [`FiredSelection::admits`].
    pub async fn row_page(
        &self, pool: &Pool, selection: &FiredSelection<'_>, after: Option<&FiredDuePosition>, limit: usize,
    ) -> Result<Vec<FiredEntry>> {
        let directory = ControlFamily::FiredRowDues
            .prefix(pool.as_str(), &["row", &table_digest(selection.table), selection.purpose])?
            .into_string();
        let head = &selection.row_key_prefix[..selection.row_key_prefix.len().min(ROW_KEY_HEAD_BYTES)];
        let prefix = format!("{directory}k{}", hex(head));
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

    /// Forgets every entry of a disposed `db` in `pool`.
    pub async fn forget_database(&self, pool: &Pool, db: Db) -> Result<()> {
        for indexed in self.of_database(pool, db, usize::MAX).await? {
            self.forget(pool, &indexed).await?;
        }
        Ok(())
    }
}

fn row_key(pool: &Pool, due: &FiredDue) -> Result<String> {
    let timer = &due.timer;
    let head = &timer.row_key[..timer.row_key.len().min(ROW_KEY_HEAD_BYTES)];
    let name = format!("k{}.{}.{}", hex(head), due.db, timer.event_id.simple());
    Ok(ControlFamily::FiredRowDues.key(pool.as_str(), &["row", &table_digest(&timer.table), &timer.role, &name])?.into_string())
}

fn db_key(pool: &Pool, db: Db, event_id: uuid::Uuid) -> Result<String> {
    Ok(ControlFamily::FiredRowDues.key(pool.as_str(), &["db", &db.to_string(), &event_id.simple().to_string()])?.into_string())
}

/// A table's key component: the first 16 bytes of SHA-256 over its schema and name, in hex. A selection names one table
/// exactly, so the component needs no order, only a bounded register-safe spelling.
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
        let every = FiredSelection { table: &table, purpose: "owner", row_key_prefix: b"" };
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
        let selection = FiredSelection { table: &table, purpose: "owner", row_key_prefix: &long };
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
        let every = FiredSelection { table: &table, purpose: "owner", row_key_prefix: b"" };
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
