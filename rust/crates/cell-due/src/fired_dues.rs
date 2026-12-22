//! The pool's index of fired, unclaimed row deadlines (wave 46 R7): a Passive Object over the `row-due-fired` registers.
//!
//! A database's own fired index (its head's fired root) is the authority for which of its row deadlines fired and are
//! still pending. This index is the pool-wide projection that lets a reader find them without reading every database:
//! one body per fired deadline under keys chosen for the selection:
//!
//! - `row/<table digest>/<purpose>/k<row key head, hex>.<db>.<event>`, which pages one table's and one purpose's fired
//!   deadlines in row-key order, so a row-key prefix is a key prefix; and
//! - `db/<db>/<event>`, which names one database's fired deadlines, and by its directories every database that has one; and
//! - `family/<purpose>/<schema>/t<table name, hex>.k<row key head, hex>.<db>.<event>` for a typed table-name prefix.
//!
//! It is a superset of the authority, never a subset, by the order of its writes:
//! - a fire records its entry before the head CAS that publishes the fire, so a published fire is never missing;
//! - a claim (a cancel of a fired slot), a re-arm (a set or move of it) or a deletion of its row forgets the entry only
//!   after its append settled, so an entry leaves only once its deadline is no longer pending;
//! - a restore records the fired slots it brings back before the head names them, and a pool move before it adopts the head;
//! - every record writes its keys, also where they stand, and an entry is forgotten only at the writes it was listed at,
//!   for a head read after the listing. So an older judgement never takes the entry a later publication relies on
//!   (`RTDB.Erase.DeadlineTimers.a_named_slot_is_found`).
//!
//! So a reader that walks the databases of `db/` ([`FiredDues::databases`]) finds every database whose served head holds a
//! fired, unclaimed deadline, whatever the reader missed before. `db/` is the strongest of the three: its key is written
//! first and deleted last, so it holds an entry whenever another does. Where the head names the slot before the entry is
//! written, no caller can reach the database yet:
//! - a fork's head holds the fires it inherits before [`crate::due_runner::row_deadlines::arm_fork`] records them, and the
//!   birth answers only afterwards. A birth that stopped is repeated, or its unbound database is dropped;
//! - a pool move adopts the head in the destination before it records there, and publishes the route only afterwards. Until
//!   then the source keeps its entries, and a move that stopped is finished by its record;
//! - a restore of a parked database arms and records before its head is exposed, and is answered after it reconciled.
//!
//! An erase ends the slots of its rows in the head that commits it and forgets their entries only afterwards, so it hides
//! no other deadline of the database. A database that is ended serves no claim, and its entries go.
//!
//! An entry a lost fire CAS, a crashed claim or an undone fire left behind is spurious: a reader verifies every entry
//! against its database's head and forgets one whose slot no longer holds that event.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use uuid::Uuid;

use rtdb_row_deadlines::RowDeadlineTimer;
use rtdb_blob::Tag;
use rtdb_store::register::{CasOutcome, Db, Pool, RegisterStore, check_component, decode_envelope, encode_envelope};
use rtdb_typed::model::typed_table;
use rtdb_value::{error::{Anomaly, Result}, id::TableRef};

use rtdb_cell_records::records::ControlFamily;
use crate::selected_move::SelectedMove;

const FIRED_FORMAT: u32 = 1;

/// The row-key bytes a `row/` or `family/` key names in order; a longer key is told apart by its body.
/// Bounded so `family/<purpose>/<schema>/t<table_hex>.k<head_hex>.<db>.<event>` stays within POSIX NAME_MAX (255 bytes).
pub const ROW_KEY_HEAD_BYTES: usize = 48;

/// The table-name bytes a `family/` key names in order; a longer table name is told apart by its body.
pub const TABLE_HEAD_BYTES: usize = 32;

/// The keys one register listing page returns.
pub const LIST_PAGE: usize = 128;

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

/// Where a walk of the databases that have an entry stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FiredDatabasePosition {
    /// The walk is done with this database and every one before it.
    Past(Db),
    /// The walk is done with the entries of this database through this event, and with every database before it.
    Within(Db, Uuid),
}

impl FiredDatabasePosition {
    /// The position at which `db` is read from its first entry. No event has the nil id.
    pub fn at(db: Db) -> Self { Self::Within(db, Uuid::nil()) }

    pub fn from_name(name: &str) -> Option<Self> {
        let id = |text: &str| Uuid::try_parse(text).ok().filter(|id| id.simple().to_string() == text);
        match name.split_once('.') {
            None => id(name).map(|db| Self::Past(Db(db))),
            Some((db, event)) => Some(Self::Within(Db(id(db)?), id(event)?)),
        }
    }

    pub fn name(&self) -> String {
        match self {
            Self::Past(db) => db.to_string(),
            Self::Within(db, event) => format!("{db}.{}", event.simple()),
        }
    }
}

/// One index entry: its name in the selection's directory and its body if it still exists.
pub struct FiredEntry {
    pub name: String,
    pub due: Option<FiredDue>,
}

/// An entry and the exact writes its keys held when it was listed, in the order they are deleted.
#[derive(Clone, Debug)]
pub struct ListedFired {
    pub due: FiredDue,
    writes: Vec<(String, Tag)>,
}

impl ListedFired {
    pub fn is_stored(&self) -> bool { !self.writes.is_empty() }
}

pub struct FiredDues<'a> {
    pub(crate) store: &'a RegisterStore,
}

impl FiredDues<'_> {
    /// Records every projection before the fired slot is published, writing each key also where it stands.
    /// The database's own key goes first and is deleted last, so an interrupted call never leaves a projection that
    /// [`Self::of_database`] cannot find: the others are named by the row's key.
    pub async fn record(&self, pool: &Pool, due: &FiredDue) -> Result<()> {
        self.write(&db_key(pool, due.db, due.timer.event_id)?, due).await?;
        if let Some(key) = family_key(pool, due)? {
            self.write(&key, due).await?;
        }
        self.write(&row_key(pool, due)?, due).await
    }

    async fn write(&self, key: &str, due: &FiredDue) -> Result<()> {
        let mut stored: Option<Tag> = None;
        while self.store.cas(key, stored.as_ref(), encode_envelope(FIRED_FORMAT, due)?).await? == CasOutcome::Conflict {
            stored = self.store.get_tagged(key).await?.map(|(_, tag)| tag);
        }
        Ok(())
    }

    /// What the pool stores of `due` now, for [`Self::forget_listed`].
    pub async fn listed(&self, pool: &Pool, due: FiredDue) -> Result<ListedFired> {
        let keys = [Some(row_key(pool, &due)?), family_key(pool, &due)?, Some(db_key(pool, due.db, due.timer.event_id)?)];
        let mut writes = Vec::with_capacity(keys.len());
        for key in keys.into_iter().flatten() {
            if let Some((_, tag)) = self.store.get_tagged(&key).await? { writes.push((key, tag)); }
        }
        Ok(ListedFired { due, writes })
    }

    /// Every entry of `db` in `pool` with the writes it holds.
    pub async fn listed_of(&self, pool: &Pool, db: Db) -> Result<Vec<ListedFired>> {
        let mut listed = Vec::new();
        for due in self.of_database(pool, db, usize::MAX).await? { listed.push(self.listed(pool, due).await?); }
        Ok(listed)
    }

    /// Forgets an entry whose keys still hold the writes it was listed at, and answers whether it is gone. `false`: it was
    /// recorded again since, so what the caller judged of it no longer holds. The database's own key then stays, and the
    /// entry can be listed and judged again.
    ///
    /// The caller lists, and then finds a head that does not name the slot and that no publication in progress will name.
    pub async fn forget_listed(&self, listed: &ListedFired) -> Result<bool> {
        for (key, tag) in &listed.writes {
            if !self.store.delete_tagged(key, tag).await?.is_absent() { return Ok(false); }
        }
        Ok(true)
    }

    /// Forgets every projection of a database that nothing reads any more.
    async fn forget(&self, pool: &Pool, due: &FiredDue) -> Result<()> {
        self.store.delete(&row_key(pool, due)?).await?;
        if let Some(key) = family_key(pool, due)? {
            self.store.delete(&key).await?;
        }
        self.store.delete(&db_key(pool, due.db, due.timer.event_id)?).await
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
                let head = &table.table.as_bytes()[..table.table.len().min(TABLE_HEAD_BYTES)];
                (directory, format!("t{}", hex(head)))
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

    /// The databases with an entry in `pool`, strictly after `after`, by id, at most `limit`. It costs one scan of the
    /// names under `db/`, so it follows the fired, unclaimed deadlines and not the databases of the pool.
    pub async fn databases(&self, pool: &Pool, after: Option<Db>, limit: usize) -> Result<Vec<Db>> {
        let prefix = ControlFamily::FiredRowDues.prefix(pool.as_str(), &["db"])?.into_string();
        let after = after.map(|db| db.to_string());
        self.store.list_directories(&prefix, after.as_deref(), limit).await?.iter()
            .map(|name| parsed(name).map(Db)).collect()
    }

    /// The events of `db`'s entries in `pool`, strictly after `after`, in order, at most `limit`.
    pub async fn events(&self, pool: &Pool, db: Db, after: Option<Uuid>, limit: usize) -> Result<Vec<Uuid>> {
        let prefix = ControlFamily::FiredRowDues.prefix(pool.as_str(), &["db", &db.to_string()])?.into_string();
        let after = after.map(|event| format!("{prefix}{}", event.simple()));
        self.store.list(&prefix, after.as_deref(), limit).await?.iter()
            .map(|key| parsed(&key[prefix.len()..])).collect()
    }

    /// The entry of one event of `db`, if it is still there.
    pub async fn entry(&self, pool: &Pool, db: Db, event: Uuid) -> Result<Option<FiredDue>> {
        self.store.get_tagged(&db_key(pool, db, event)?).await?
            .map(|(bytes, _)| decode_envelope(FIRED_FORMAT, &bytes)).transpose()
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

    /// Brings `db`'s entries in `pool` in step with the slots its head holds: records each fired slot of `pending` that is
    /// missing, and forgets each entry of `stored` that names neither a pending nor an `armed` slot. A restore calls it
    /// once it changed the slots, so an undone claim is listed again and an undone fire is not.
    ///
    /// `stored` was listed before the head was read, so an entry a later fire recorded is not in it. The entry of an armed
    /// slot stays, because a fire records it before the head CAS that publishes it.
    pub async fn reconcile(
        &self, pool: &Pool, db: Db, stored: &[ListedFired], pending: &[RowDeadlineTimer], armed: &[RowDeadlineTimer],
    ) -> Result<()> {
        for timer in pending {
            self.record(pool, &FiredDue { db, timer: timer.clone() }).await?;
        }
        for indexed in stored {
            if !pending.iter().chain(armed).any(|timer| timer.event_id == indexed.due.timer.event_id) {
                self.forget_listed(indexed).await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn reconcile_move(&self, guard: &SelectedMove<'_>, pending: &[RowDeadlineTimer]) -> Result<()> {
        let db = guard.database();
        for timer in pending {
            guard.check().await?;
            self.record(guard.destination(), &FiredDue { db, timer: timer.clone() }).await?;
        }
        for indexed in self.of_database(guard.destination(), db, usize::MAX).await? {
            if !pending.iter().any(|timer| timer.event_id == indexed.timer.event_id) {
                self.forget_at_move(guard, guard.destination(), &indexed).await?;
            }
        }
        Ok(())
    }

    pub async fn retire_database_move(&self, guard: &SelectedMove<'_>, db: Db) -> Result<()> {
        for indexed in self.of_database(guard.source(), db, usize::MAX).await? {
            self.forget_at_move(guard, guard.source(), &indexed).await?;
        }
        Ok(())
    }

    /// Forgets `due` at the writes that were read before the move was checked. An entry that a later fire recorded is another write.
    async fn forget_at_move(&self, guard: &SelectedMove<'_>, pool: &Pool, due: &FiredDue) -> Result<()> {
        let family = family_key(pool, due)?;
        let row = row_key(pool, due)?;
        let database = db_key(pool, due.db, due.timer.event_id)?;
        for key in [Some(row), family, Some(database)].into_iter().flatten() {
            if let Some((bytes, tag)) = self.store.get_tagged(&key).await?
                && decode_envelope::<FiredDue>(FIRED_FORMAT, &bytes)? == *due
            {
                guard.check().await?;
                self.store.delete_tagged(&key, &tag).await?;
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
    let head = &table.table.as_bytes()[..table.table.len().min(TABLE_HEAD_BYTES)];
    let name = format!("t{}.{}", hex(head), row_name(due));
    Ok(Some(ControlFamily::FiredRowDues.key(pool.as_str(), &["family", &due.timer.role, &table.schema, &name])?.into_string()))
}

fn parsed(name: &str) -> Result<Uuid> {
    Uuid::try_parse(name).map_err(|_| {
        Anomaly::from_code(rtdb_store::errors::KEY, format!("Not a database or event in the fired index: {name:?}"))
    })
}

fn db_key(pool: &Pool, db: Db, event_id: Uuid) -> Result<String> {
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
    use crate::due_store::DueStore;

    fn due(db: u128, table: &str, purpose: &str, row_key: &[u8], event: u128) -> FiredDue {
        FiredDue {
            db: Db(Uuid::from_u128(db)),
            timer: RowDeadlineTimer {
                target: rtdb_row_deadlines::DueTarget::Unsharded,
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
        let registers = DueStore::in_memory();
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
        let registers = DueStore::in_memory();
        let fired = registers.fired_dues();
        let pool = Pool::new("pool");
        let existing = due(1, "ranges_a", "owner", b"match/z", 1);
        fired.record(&pool, &existing).await.unwrap();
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
        assert_eq!(names(&fired, &pool, &selection).await, vec![
            (b"match/z".to_vec(), 1), (b"match/a".to_vec(), 4), (b"match/a".to_vec(), 3),
        ]);

        fired.forget(&pool, &existing).await.unwrap();
        assert_eq!(names(&fired, &pool, &selection).await, vec![(b"match/a".to_vec(), 4), (b"match/a".to_vec(), 3)]);
    }

    #[tokio::test]
    async fn a_long_row_key_is_ordered_by_its_head_and_selected_by_its_body() {
        let registers = DueStore::in_memory();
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
        let registers = DueStore::in_memory();
        let fired = registers.fired_dues();
        let pool = Pool::new("pool");
        let db = Db(Uuid::from_u128(1));
        let (kept, undone, restored) = (due(1, "ranges", "owner", b"a", 1), due(1, "ranges", "owner", b"b", 2), due(1, "ranges", "owner", b"c", 3));
        fired.record(&pool, &kept).await.unwrap();
        fired.record(&pool, &kept).await.unwrap();
        fired.record(&pool, &undone).await.unwrap();
        let stored = fired.listed_of(&pool, db).await.unwrap();
        fired.reconcile(&pool, db, &stored, &[kept.timer.clone(), restored.timer.clone()], &[]).await.unwrap();
        assert_eq!(fired.of_database(&pool, db, 16).await.unwrap(), vec![kept.clone(), restored.clone()]);
        let table = TableRef::new("app", "ranges");
        let every = FiredSelection { table: FiredTables::Exact(&table), purpose: "owner", row_key_prefix: b"" };
        assert_eq!(names(&fired, &pool, &every).await, vec![(b"a".to_vec(), 1), (b"c".to_vec(), 3)]);
        let stale = fired.listed(&pool, kept.clone()).await.unwrap();
        fired.record(&pool, &kept).await.unwrap();
        assert!(!fired.forget_listed(&stale).await.unwrap(), "a record since the listing keeps the entry");
        assert_eq!(names(&fired, &pool, &every).await, vec![(b"a".to_vec(), 1), (b"c".to_vec(), 3)]);
        let current = fired.listed(&pool, kept).await.unwrap();
        assert!(fired.forget_listed(&current).await.unwrap());
        assert_eq!(names(&fired, &pool, &every).await, vec![(b"c".to_vec(), 3)]);
        fired.forget_database(&pool, db).await.unwrap();
        assert!(fired.of_database(&pool, db, 16).await.unwrap().is_empty());
        assert!(names(&fired, &pool, &every).await.is_empty());
    }

    #[tokio::test]
    async fn the_databases_with_a_fire_are_walked_once_each_whatever_they_hold() {
        let registers = DueStore::in_memory();
        let fired = registers.fired_dues();
        let pool = Pool::new("pool");
        let id = |db: u128| Db(Uuid::from_u128(db));
        for event in 1..=5 { fired.record(&pool, &due(1, "ranges", "owner", b"a", event)).await.unwrap(); }
        for db in 2..=3 { fired.record(&pool, &due(db, "leases", "lease", b"b", 9)).await.unwrap(); }
        fired.record(&Pool::new("other"), &due(4, "ranges", "owner", b"a", 1)).await.unwrap();
        assert_eq!(fired.databases(&pool, None, 2).await.unwrap(), [id(1), id(2)]);
        assert_eq!(fired.databases(&pool, Some(id(2)), 2).await.unwrap(), [id(3)]);
        assert_eq!(fired.events(&pool, id(1), Some(Uuid::from_u128(3)), 8).await.unwrap(), [Uuid::from_u128(4), Uuid::from_u128(5)]);
        assert_eq!(fired.events(&pool, id(1), Some(Uuid::nil()), 1).await.unwrap(), [Uuid::from_u128(1)]);
        assert_eq!(fired.entry(&pool, id(1), Uuid::from_u128(4)).await.unwrap(), Some(due(1, "ranges", "owner", b"a", 4)));
        fired.forget_database(&pool, id(2)).await.unwrap();
        assert_eq!(fired.entry(&pool, id(2), Uuid::from_u128(9)).await.unwrap(), None);
        assert_eq!(fired.databases(&pool, None, 8).await.unwrap(), [id(1), id(3)]);
    }

    #[test]
    fn a_database_position_names_only_its_own_form() {
        let db = Db(Uuid::from_u128(1));
        for position in [FiredDatabasePosition::Past(db), FiredDatabasePosition::Within(db, Uuid::from_u128(2)), FiredDatabasePosition::at(db)] {
            assert_eq!(FiredDatabasePosition::from_name(&position.name()), Some(position));
        }
        let name = FiredDatabasePosition::Past(db).name();
        for invalid in [String::new(), "../due-item".into(), format!("{name}/"), format!("{name}."), format!("{name}.x"), db.0.to_string(), "k0a.x.y".into()] {
            assert_eq!(FiredDatabasePosition::from_name(&invalid), None, "{invalid}");
        }
    }

    #[test]
    fn a_position_names_only_a_well_formed_entry() {
        assert!(FiredDuePosition::from_name("k0a.x.y".into()).is_some());
        for invalid in ["", "0a.x.y", "k/a", ".k"] {
            assert!(FiredDuePosition::from_name(invalid.into()).is_none(), "{invalid}");
        }
    }
}
