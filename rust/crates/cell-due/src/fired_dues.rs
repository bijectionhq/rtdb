//! The pool's index of fired, unclaimed row deadlines (wave 46 R7): a Passive Object over the `row-due-fired` registers.
//!
//! A database's own fired index (its head's fired root) is the authority for which of its row deadlines fired and are
//! still pending. This index is the pool-wide projection that lets a reader find them without reading every database:
//! one body per fired deadline under keys chosen for the selection:
//!
//! - `row/<table digest>/<purpose>/<db>.<timer>`, which pages one table's and one purpose's fired deadlines;
//! - `db/<db>/<timer>`, which names one database's fired deadlines, and by its directories every database that has one; and
//! - `family/<purpose>/<schema>/t<table name, hex>.<db>.<timer>` for a typed table-name prefix.
//!
//! Neither the names nor the bodies name a row. A deadline is named by its keyed [`TimerId`], and only the index of its
//! database resolves it. So an entry that a stopped process left in a pool, or wrote there after its database moved away,
//! tells a table, a purpose, a time and a database, and nothing of the row (`RTDB.Erase.SealedCopies`). A selection by
//! row key therefore judges the resolved row, and the pages are in no order of the row keys.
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
//! - a fork's head holds the fires it inherits before [`crate::due_runner::row_deadlines::arm_newborn`] records them, and the
//!   birth answers only afterwards. A birth that stopped is repeated, or its unbound database is dropped;
//! - a pool move adopts the head in the destination before it records there, and publishes the route only afterwards. Until
//!   then the source keeps its entries, and a move that stopped is finished by its record;
//! - a restore of a parked database arms and records before its head is exposed, and is answered after it reconciled.
//!
//! An erase ends the slots of its rows in the head that commits it and forgets their entries only afterwards, so it hides
//! no other deadline of the database. A database that is ended serves no claim, and its entries go.
//!
//! An entry a lost fire CAS, a crashed claim or an undone fire left behind is spurious: a reader verifies every entry
//! against its database's head and forgets one that no slot there has the name of.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use uuid::Uuid;

use rtdb_history::row_deadline::RowAddress;
use rtdb_attachment::timer::{EventTimer, TimerId};
use rtdb_store::removable_family;
use rtdb_store::register::{RemovableFamily, RemovableKey}};
use rtdb_register_schema::register::check_component;
use rtdb_store::register::{CasOutcome, Db, Expected, Pool, RegisterStore, Tag, decode_envelope, encode_envelope};
use rtdb_typed_model::model::typed_table;
use rtdb_value::{error::{Anomaly, Kind, Result}, id::TableRef};

use rtdb_cell_records::records::ControlFamily;
use crate::{
    fired_dues_step,
    listing_step::{AfterRefusal, Refused, after_refusal},
    selected_move::SelectedMove,
    stray_keys::StrayKeys,
};

const FIRED_FORMAT: u32 = 2;

/// The table-name bytes a `family/` key names in order; a longer table name is told apart by its body.
/// Bounded so that `t<table_hex>.<db>.<timer>` stays within POSIX NAME_MAX (255 bytes).
pub const TABLE_HEAD_BYTES: usize = 32;

/// The keys one register listing page returns.
pub const LIST_PAGE: usize = 128;

/// One fired deadline the index names: its database and the timer it was armed as.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FiredDue {
    pub db: Db,
    pub timer: EventTimer,
}

#[derive(Clone, Copy, Debug)]
pub enum FiredTables<'a> {
    Exact(&'a TableRef),
    Prefix(&'a TableRef),
}

/// A table selection, one purpose, and the row keys under a prefix. An entry names no row, so the caller judges the prefix
/// with [`Self::admits_row`] once the database's index resolved the entry.
#[derive(Clone, Copy, Debug)]
pub struct FiredSelection<'a> {
    pub table: FiredTables<'a>,
    pub purpose: &'a str,
    pub row_key_prefix: &'a [u8],
}

impl FiredSelection<'_> {
    pub fn admits_row(&self, row: &RowAddress) -> bool { row.row_key.starts_with(self.row_key_prefix) }

    /// Whether an entry is of the selected tables and purpose.
    pub fn admits(&self, due: &FiredDue) -> bool {
        let table = &due.timer.table;
        let (is_exact, exact_matches, schema_matches, prefix_matches) = match self.table {
            FiredTables::Exact(exact) => (true, exact == table, false, false),
            FiredTables::Prefix(prefix) => (false, false, table.schema == prefix.schema, table.table.starts_with(&prefix.table)),
        };
        fired_dues_step::selection_admits_entry(
            is_exact,
            exact_matches,
            schema_matches,
            prefix_matches,
            due.timer.role == self.purpose,
        )
    }
}

/// Where a page of the `row/` index stopped: the last entry name it examined in its selection's directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiredDuePosition {
    after: String,
}

impl FiredDuePosition {
    /// The position a client's opaque cursor names: a well-formed entry name of one of the two indexes.
    pub fn from_name(name: String) -> Option<Self> { Self::placed(name).map(|(at, _)| at) }

    /// The position of `name`, and the database that it names.
    fn placed(name: String) -> Option<(Self, Db)> {
        let entry = match name.strip_prefix('t') {
            Some(family) => {
                let (table, entry) = family.split_once('.')?;
                let all_hex = table.bytes().all(|byte| byte.is_ascii_hexdigit());
                if !fired_dues_step::family_hex_prefix_valid(table.len(), all_hex) { return None; }
                entry
            }
            None => &name,
        };
        let parsed = parse_entry(entry);
        if !fired_dues_step::entry_component_valid(parsed.is_some(), check_component(&name).is_ok()) {
            return None;
        }
        parsed.map(|(db, _)| (Self { after: name }, db))
    }

    pub fn name(&self) -> &str { &self.after }
}

/// Where a walk of the databases that have an entry stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FiredDatabasePosition {
    /// The walk is done with this database and every one before it.
    Past(Db),
    /// The walk is done with the entries of this database through this timer, and with every database before it.
    Within(Db, TimerId),
}

impl FiredDatabasePosition {
    /// The position at which `db` is read from its first entry.
    pub fn at(db: Db) -> Self { Self::Within(db, TimerId::first()) }

    pub fn from_name(name: &str) -> Option<Self> {
        if fired_dues_step::database_position_is_past(name.contains('.')) {
            return parse_db(name).map(Self::Past);
        }
        let (db, timer) = parse_entry(name)?;
        Some(Self::Within(db, timer))
    }

    pub fn name(&self) -> String {
        match self {
            Self::Past(db) => db.to_string(),
            Self::Within(db, timer) => format!("{db}.{timer}"),
        }
    }
}

/// One index entry: its place in the selection's directory, the database that its name says, and what is stored there.
pub struct FiredEntry {
    pub at: FiredDuePosition,
    pub db: Db,
    pub body: FiredBody,
}

pub enum FiredBody {
    /// It went since it was listed.
    Gone,
    /// This build cannot decode it.
    Unread(Anomaly),
    Read(FiredDue),
}

/// The keys of one listing of the fired index, as what they name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiredNames<T> {
    /// `None` for a key that does not name what every key of its place names. An operator is told of it, and the listing goes on.
    pub names: Vec<Option<T>>,
    /// The last name of the listing, after which the next one goes on. It is stored text that names nothing for certain, so no
    /// caller is told it. `None` where the index ends.
    pub through: Option<String>,
}

/// How a listing goes on after `error`, which a read of one database gave ([`after_refusal`]). A caller that read the pool's
/// own registers allows no `silent` database: their silence is that of the whole listing.
pub fn after_error(error: &Anomaly, tries: u32, silent: usize) -> AfterRefusal {
    use rtdb_log::errors::{HEAD_MOVED, REGION_REPLACED, REGION_UNCOVERED, REGION_UNWITNESSED};
    let of_pool = [REGION_REPLACED, REGION_UNCOVERED, REGION_UNWITNESSED, rtdb_blob::error::PERMISSION_DENIED].contains(&error.code);
    let refused = if error.code == HEAD_MOVED {
        Refused::Moved
    } else if of_pool {
        Refused::OfPool
    } else if matches!(error.kind, Kind::Busy(_) | Kind::Unavailable(_) | Kind::Interrupted(_)) {
        Refused::Silent
    } else {
        Refused::OfDatabase
    };
    after_refusal(refused, tries, silent)
}

/// An entry and the exact writes its keys held when it was listed, in the order they are deleted.
#[derive(Clone, Debug)]
pub struct ListedFired {
    pub due: FiredDue,
    writes: Vec<Tag>,
}

impl ListedFired {
    pub fn is_stored(&self) -> bool { fired_dues_step::listed_has_writes(self.writes.len()) }
}

pub struct FiredDues<'a> {
    pub(crate) store: &'a RegisterStore,
    pub(crate) strays: &'a StrayKeys,
}

impl FiredDues<'_> {
    /// Records every projection before the fired slot is published, writing each key also where it stands.
    /// The database's own key goes first and is deleted last, so an interrupted call never leaves a projection that
    /// [`Self::of_database`] cannot find: the others are named by the table.
    pub async fn record(&self, pool: &Pool, due: &FiredDue) -> Result<()> {
        self.write(&db_key(pool, due.db, due.timer.id)?, due).await?;
        if let Some(key) = family_key(pool, due)? {
            self.write(&key, due).await?;
        }
        self.write(&row_key(pool, due)?, due).await
    }

    async fn write(&self, key: &str, due: &FiredDue) -> Result<()> {
        let mut stored: Option<Tag> = None;
        while self.store.cas(Expected::at(key, stored.as_ref())?, encode_envelope(FIRED_FORMAT, due)?).await? == CasOutcome::Conflict {
            stored = self.store.get_tagged(key).await?.map(|(_, tag)| tag);
        }
        Ok(())
    }

    /// What the pool stores of `due` now, for [`Self::forget_listed`].
    pub async fn listed(&self, pool: &Pool, due: FiredDue) -> Result<ListedFired> {
        let keys = [Some(row_key(pool, &due)?), family_key(pool, &due)?, Some(db_key(pool, due.db, due.timer.id)?)];
        let mut writes = Vec::with_capacity(keys.len());
        for key in keys.into_iter().flatten() {
            if let Some((_, tag)) = self.store.get_tagged(&key).await? { writes.push(tag); }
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
        for tag in &listed.writes {
            if !self.store.delete_tagged(&REMOVABLE.removable_tag(tag)?).await?.is_absent() { return Ok(false); }
        }
        Ok(true)
    }

    /// Forgets every projection of a database that nothing reads any more.
    async fn forget(&self, pool: &Pool, due: &FiredDue) -> Result<()> {
        self.store.delete(&removable_key(&row_key(pool, due)?)?).await?;
        if let Some(key) = family_key(pool, due)? {
            self.store.delete(&removable_key(&key)?).await?;
        }
        self.store.delete(&removable_key(&db_key(pool, due.db, due.timer.id)?)?).await
    }

    /// The entries of the selected index after the name `after`, in name order, at most `limit` and [`LIST_PAGE`].
    /// An entry that this build cannot decode ends no page: it is told as [`FiredBody::Unread`].
    /// [`FiredSelection::admits`] tells the entries of a longer table name apart.
    pub async fn row_page(
        &self, pool: &Pool, selection: &FiredSelection<'_>, after: Option<&str>, limit: usize,
    ) -> Result<FiredNames<FiredEntry>> {
        let (directory, start) = selection_directory(pool, selection)?;
        let prefix = format!("{directory}{start}");
        let after = after.map(|after| format!("{directory}{after}"));
        let effective = fired_dues_step::row_page_effective_limit(limit, LIST_PAGE);
        let page = self.store.list(&prefix, after.as_deref(), effective).await?;
        let through = page.resume().map(|key| key.strip_prefix(directory.as_str()).unwrap_or(key).to_owned());
        let keys = page.into_items();
        let mut names = Vec::with_capacity(keys.len());
        for key in keys {
            let named = key.strip_prefix(directory.as_str()).map(str::to_owned).and_then(FiredDuePosition::placed);
            let Some((at, db)) = self.named(&key, named) else {
                names.push(None);
                continue;
            };
            let body = self.read_fired_body(&key).await?;
            names.push(Some(FiredEntry { at, db, body }));
        }
        Ok(FiredNames { names, through })
    }

    async fn read_fired_body(&self, key: &str) -> Result<FiredBody> {
        Ok(match self.store.get_tagged(key).await? {
            Some((bytes, _)) => decode_envelope(FIRED_FORMAT, &bytes).map_or_else(FiredBody::Unread, FiredBody::Read),
            None => FiredBody::Gone,
        })
    }

    /// What `key` names, and an operator is told where it names nothing.
    fn named<T>(&self, key: &str, named: Option<T>) -> Option<T> {
        if named.is_none() { self.strays.tell("fired deadlines", key); }
        named
    }

    /// The databases with an entry in `pool`, strictly after the name `after`, by id, at most `limit`. It costs one scan of the names under `db/`, so it follows the fired, unclaimed deadlines and not the databases of the pool.
    pub async fn databases(&self, pool: &Pool, after: Option<&str>, limit: usize) -> Result<FiredNames<Db>> {
        let prefix = ControlFamily::FiredRowDues.prefix(pool.as_str(), &["db"])?.into_string();
        let page = self.store.list_directories(&prefix, after, limit).await?;
        let names = page.as_slice().iter().map(|name| self.named(&format!("{prefix}{name}"), parse_db(name))).collect();
        Ok(FiredNames { names, through: page.resume().cloned() })
    }

    /// The timers of `db`'s entries in `pool`, strictly after the name `after`, in order, at most `limit`.
    pub async fn ids(&self, pool: &Pool, db: Db, after: Option<&str>, limit: usize) -> Result<FiredNames<TimerId>> {
        let prefix = ControlFamily::FiredRowDues.prefix(pool.as_str(), &["db", &db.to_string()])?.into_string();
        let after = after.map(|name| format!("{prefix}{name}"));
        let page = self.store.list(&prefix, after.as_deref(), limit).await?;
        let names = page.as_slice().iter()
            .map(|key| self.named(key, key.strip_prefix(prefix.as_str()).and_then(TimerId::parse))).collect();
        Ok(FiredNames { names, through: page.resume().map(|key| key.strip_prefix(prefix.as_str()).unwrap_or(key).to_owned()) })
    }

    /// The entry of one timer of `db`, if it is still there.
    pub async fn entry(&self, pool: &Pool, db: Db, timer: TimerId) -> Result<Option<FiredDue>> {
        self.store.get_tagged(&db_key(pool, db, timer)?).await?
            .map(|(bytes, _)| decode_envelope(FIRED_FORMAT, &bytes)).transpose()
    }

    /// Every entry of `db` in `pool`, at most `limit`, by timer.
    pub async fn of_database(&self, pool: &Pool, db: Db, limit: usize) -> Result<Vec<FiredDue>> {
        let prefix = ControlFamily::FiredRowDues.prefix(pool.as_str(), &["db", &db.to_string()])?.into_string();
        let mut dues = Vec::new();
        let mut after: Option<String> = None;
        while fired_dues_step::of_database_more_needed(dues.len(), limit) {
            let ask = fired_dues_step::of_database_page_limit(limit, dues.len(), LIST_PAGE);
            let page = self.store.list(&prefix, after.as_deref(), ask).await?;
            for key in page.as_slice() {
                if let Some((bytes, _)) = self.store.get_tagged(key).await? {
                    dues.push(decode_envelope(FIRED_FORMAT, &bytes)?);
                }
            }
            let Some(last) = page.resume() else { break };
            after = Some(last.clone());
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
        &self, pool: &Pool, db: Db, stored: &[ListedFired], pending: &[EventTimer], armed: &[EventTimer],
    ) -> Result<()> {
        for timer in pending {
            self.record(pool, &FiredDue { db, timer: timer.clone() }).await?;
        }
        for indexed in stored {
            let names = |timers: &[EventTimer]| timers.iter().any(|timer| timer.id == indexed.due.timer.id);
            if crate::due_runner::row_step::entry_goes(names(pending), names(armed)) {
                self.forget_listed(indexed).await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn reconcile_move(&self, guard: &SelectedMove<'_>, pending: &[EventTimer]) -> Result<()> {
        let db = guard.database();
        for timer in pending {
            guard.check().await?;
            self.record(guard.destination(), &FiredDue { db, timer: timer.clone() }).await?;
        }
        for indexed in self.of_database(guard.destination(), db, usize::MAX).await? {
            if fired_dues_step::move_entry_needs_forget(pending.iter().any(|timer| timer.id == indexed.timer.id)) {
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
        let database = db_key(pool, due.db, due.timer.id)?;
        for key in [Some(row), family, Some(database)].into_iter().flatten() {
            if let Some((bytes, tag)) = self.store.get_tagged(&key).await?
                && decode_envelope::<FiredDue>(FIRED_FORMAT, &bytes)? == *due
            {
                guard.check().await?;
                self.store.delete_tagged(&REMOVABLE.removable_tag(&tag)?).await?;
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

fn selection_directory(pool: &Pool, selection: &FiredSelection<'_>) -> Result<(String, String)> {
    match selection.table {
        FiredTables::Exact(table) => {
            let directory = ControlFamily::FiredRowDues
                .prefix(pool.as_str(), &["row", &table_digest(table), selection.purpose])?
                .into_string();
            Ok((directory, String::new()))
        }
        FiredTables::Prefix(table) => {
            let directory = ControlFamily::FiredRowDues
                .prefix(pool.as_str(), &["family", selection.purpose, &table.schema])?
                .into_string();
            Ok((directory, format!("t{}", hex(table_head(table)))))
        }
    }
}

fn entry_name(due: &FiredDue) -> String { format!("{}.{}", due.db, due.timer.id) }

fn parse_entry(name: &str) -> Option<(Db, TimerId)> {
    let (db, timer) = name.split_once('.')?;
    Some((parse_db(db)?, TimerId::parse(timer)?))
}

fn parse_db(name: &str) -> Option<Db> {
    let parsed = Uuid::try_parse(name).ok().map(Db);
    let canonical = parsed.is_some_and(|db| db.to_string() == name);
    if !fired_dues_step::canonical_db_name_valid(parsed.is_some(), canonical) {
        return None;
    }
    parsed
}

const REMOVABLE: RemovableFamily = removable_family!(ControlFamily::FiredRowDues.declaration());

fn removable_key(key: &str) -> Result<RemovableKey> { REMOVABLE.removable_key(key) }

fn row_key(pool: &Pool, due: &FiredDue) -> Result<String> {
    let timer = &due.timer;
    Ok(ControlFamily::FiredRowDues.key(pool.as_str(), &["row", &table_digest(&timer.table), &timer.role, &entry_name(due)])?.into_string())
}

fn family_key(pool: &Pool, due: &FiredDue) -> Result<Option<String>> {
    let table = &due.timer.table;
    if !fired_dues_step::family_projection_needed(typed_table(&table.schema, &table.table)) {
        return Ok(None);
    }
    let name = format!("t{}.{}", hex(table_head(table)), entry_name(due));
    Ok(Some(ControlFamily::FiredRowDues.key(pool.as_str(), &["family", &due.timer.role, &table.schema, &name])?.into_string()))
}

/// The first [`TABLE_HEAD_BYTES`] of the table's name, or all of a shorter one.
fn table_head(table: &TableRef) -> &[u8] {
    let name = table.table.as_bytes();
    let len = fired_dues_step::table_head_len(name.len(), TABLE_HEAD_BYTES);
    name.get(..len).unwrap_or(name)
}

fn db_key(pool: &Pool, db: Db, timer: TimerId) -> Result<String> {
    Ok(ControlFamily::FiredRowDues.key(pool.as_str(), &["db", &db.to_string(), &timer.to_string()])?.into_string())
}

/// The exact-table projection uses a bounded digest of the schema and table name.
fn table_digest(table: &TableRef) -> String {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.cell/fired-row-dues/table\0");
    for part in [table.schema.as_bytes(), table.table.as_bytes()] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    let digest: [u8; 32] = digest.finalize().into();
    hex(&digest[..16])
}

/// Lowercase hex, whose prefixes are the bytes' prefixes.
pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::due_store::DueStore;

    fn due(db: u128, table: &str, purpose: &str, id: u128) -> FiredDue {
        FiredDue {
            db: Db(Uuid::from_u128(db)),
            timer: EventTimer {
                target: rtdb_attachment::timer::DueTarget::Unsharded, id: TimerId::of_test(id),
                table: TableRef::new("app", table), role: purpose.into(), at_micros: 5_000,
            },
        }
    }

    async fn names(fired: &FiredDues<'_>, pool: &Pool, selection: &FiredSelection<'_>) -> Vec<(Db, TimerId)> {
        let mut out = Vec::new();
        let mut after = None;
        loop {
            let page = fired.row_page(pool, selection, after.as_deref(), 2).await.unwrap();
            for entry in page.names.iter().flatten() {
                let FiredBody::Read(due) = &entry.body else { panic!("every entry of the test is stored and readable") };
                assert_eq!(due.db, entry.db);
                if selection.admits(due) { out.push((due.db, due.timer.id)); }
            }
            after = page.through;
            if after.is_none() { return out; }
        }
    }

    fn named(entries: &[(u128, u128)]) -> Vec<(Db, TimerId)> {
        entries.iter().map(|(db, id)| (Db(Uuid::from_u128(*db)), TimerId::of_test(*id))).collect()
    }

    #[tokio::test]
    async fn the_row_index_pages_one_table_and_purpose() {
        let registers = DueStore::in_memory();
        let fired = registers.fired_dues();
        let pool = Pool::new("pool");
        for entry in [
            due(1, "ranges", "owner", 1), due(2, "ranges", "owner", 2), due(3, "ranges", "owner", 3),
            due(1, "ranges", "owner", 4), due(1, "ranges", "lease", 5), due(1, "leases", "owner", 6), due(4, "ranges", "owner", 7),
        ] {
            fired.record(&pool, &entry).await.unwrap();
        }
        let table = TableRef::new("app", "ranges");
        let every = FiredSelection { table: FiredTables::Exact(&table), purpose: "owner", row_key_prefix: b"" };
        assert_eq!(names(&fired, &pool, &every).await, named(&[(1, 1), (1, 4), (2, 2), (3, 3), (4, 7)]));
        let leases = FiredSelection { purpose: "lease", ..every };
        assert_eq!(names(&fired, &pool, &leases).await, named(&[(1, 5)]));
        let row = |key: &[u8]| RowAddress { table: table.clone(), row_key: key.to_vec() };
        let ranges = FiredSelection { row_key_prefix: b"range/", ..every };
        assert!(ranges.admits_row(&row(b"range/a")) && !ranges.admits_row(&row(b"other/a")), "the resolved row is judged");
    }

    #[tokio::test]
    async fn the_family_index_pages_matching_tables_and_purpose_with_one_position() {
        let registers = DueStore::in_memory();
        let fired = registers.fired_dues();
        let pool = Pool::new("pool");
        let existing = due(1, "ranges_a", "owner", 1);
        fired.record(&pool, &existing).await.unwrap();
        for entry in [
            due(2, "ranges_a", "owner", 2), due(2, "ranges_b", "owner", 3), due(1, "ranges_b", "owner", 4),
            due(1, "ranges_b", "lease", 5), due(1, "other_ranges", "owner", 6),
        ] {
            fired.record(&pool, &entry).await.unwrap();
        }
        let prefix = TableRef::new("app", "ranges_");
        let selection = FiredSelection { table: FiredTables::Prefix(&prefix), purpose: "owner", row_key_prefix: b"" };
        assert_eq!(names(&fired, &pool, &selection).await, named(&[(1, 1), (2, 2), (1, 4), (2, 3)]));

        fired.forget(&pool, &existing).await.unwrap();
        assert_eq!(names(&fired, &pool, &selection).await, named(&[(2, 2), (1, 4), (2, 3)]));
    }

    /// What a stopped process leaves in a pool tells nothing of the row.
    #[tokio::test]
    async fn no_stored_name_or_body_holds_the_row_key_or_the_event() {
        let registers = DueStore::in_memory();
        let pool = Pool::new("pool");
        let db = Db(Uuid::from_u128(1));
        let event = Uuid::from_u128(0xfeed_beef_feed_beef);
        let deadline = rtdb_row_deadlines::RowDeadlineTimer {
            target: rtdb_attachment::timer::DueTarget::Unsharded, table: TableRef::new("app", "ranges"),
            row_key: b"customer-77".to_vec(), role: "owner".into(), at_micros: 5_000, event_id: event,
        };
        // The first write of an index makes the secret that names its timers.
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 24);
        let index = rtdb_row_deadline_store::RowDeadlineIndex::new(registers.deadlines(), &memory, "cell", db);
        let timer = index.written_names().await.unwrap().timer(&deadline);
        registers.fired_dues().record(&pool, &FiredDue { db, timer }).await.unwrap();
        let store = registers.directory().shared();
        let keys = store.list("", None, 64).await.unwrap().into_items();
        assert!(keys.len() >= 2);
        for key in keys {
            let (body, _) = store.get_tagged(&key).await.unwrap().unwrap();
            let stored = [key.as_bytes(), body.as_ref()].concat();
            for secret in [b"customer-77".to_vec(), hex(b"customer-77").into_bytes(), event.simple().to_string().into_bytes(), event.to_string().into_bytes()] {
                assert!(!stored.windows(secret.len()).any(|window| window == secret), "{key}");
            }
        }
    }

    #[tokio::test]
    async fn forgetting_and_reconciling_keep_both_keys_in_step() {
        let registers = DueStore::in_memory();
        let fired = registers.fired_dues();
        let pool = Pool::new("pool");
        let db = Db(Uuid::from_u128(1));
        let (kept, undone, restored) = (due(1, "ranges", "owner", 1), due(1, "ranges", "owner", 2), due(1, "ranges", "owner", 3));
        fired.record(&pool, &kept).await.unwrap();
        fired.record(&pool, &kept).await.unwrap();
        fired.record(&pool, &undone).await.unwrap();
        let stored = fired.listed_of(&pool, db).await.unwrap();
        fired.reconcile(&pool, db, &stored, &[kept.timer.clone(), restored.timer.clone()], &[]).await.unwrap();
        assert_eq!(fired.of_database(&pool, db, 16).await.unwrap(), vec![kept.clone(), restored.clone()]);
        let table = TableRef::new("app", "ranges");
        let every = FiredSelection { table: FiredTables::Exact(&table), purpose: "owner", row_key_prefix: b"" };
        assert_eq!(names(&fired, &pool, &every).await, named(&[(1, 1), (1, 3)]));
        let stale = fired.listed(&pool, kept.clone()).await.unwrap();
        fired.record(&pool, &kept).await.unwrap();
        assert!(!fired.forget_listed(&stale).await.unwrap(), "a record since the listing keeps the entry");
        assert_eq!(names(&fired, &pool, &every).await, named(&[(1, 1), (1, 3)]));
        let current = fired.listed(&pool, kept).await.unwrap();
        assert!(fired.forget_listed(&current).await.unwrap());
        assert_eq!(names(&fired, &pool, &every).await, named(&[(1, 3)]));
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
        for event in 1..=5 { fired.record(&pool, &due(1, "ranges", "owner", event)).await.unwrap(); }
        for db in 2..=3 { fired.record(&pool, &due(db, "leases", "lease", 9)).await.unwrap(); }
        fired.record(&Pool::new("other"), &due(4, "ranges", "owner", 1)).await.unwrap();
        fn page<T>(names: Vec<T>, through: Option<String>) -> FiredNames<T> {
            FiredNames { names: names.into_iter().map(Some).collect(), through }
        }
        let timer = |id: u128| TimerId::of_test(id).to_string();
        let two = id(2).to_string();
        assert_eq!(fired.databases(&pool, None, 2).await.unwrap(), page(vec![id(1), id(2)], Some(two.clone())));
        assert_eq!(fired.databases(&pool, Some(&two), 2).await.unwrap(), page(vec![id(3)], None));
        assert_eq!(fired.ids(&pool, id(1), Some(&timer(3)), 8).await.unwrap(), page(vec![TimerId::of_test(4), TimerId::of_test(5)], None));
        assert_eq!(fired.ids(&pool, id(1), Some(&TimerId::first().to_string()), 1).await.unwrap(), page(vec![TimerId::of_test(1)], Some(timer(1))));
        assert_eq!(fired.entry(&pool, id(1), TimerId::of_test(4)).await.unwrap(), Some(due(1, "ranges", "owner", 4)));
        fired.forget_database(&pool, id(2)).await.unwrap();
        assert_eq!(fired.entry(&pool, id(2), TimerId::of_test(9)).await.unwrap(), None);
        assert_eq!(fired.databases(&pool, None, 8).await.unwrap(), page(vec![id(1), id(3)], None));
    }

    /// A key that names nothing is passed as such, and what lies behind it is listed.
    #[tokio::test]
    async fn a_key_that_names_no_database_ends_no_listing() {
        let registers = DueStore::in_memory();
        let fired = registers.fired_dues();
        let pool = Pool::new("pool");
        let id = |db: u128| Db(Uuid::from_u128(db));
        let last = due(3, "ranges", "owner", 1);
        for due in [due(1, "ranges", "owner", 1), last.clone()] { fired.record(&pool, &due).await.unwrap(); }
        let timer = TimerId::of_test(1).to_string();
        let digest = table_digest(&last.timer.table);
        let third = id(3).to_string();
        for parts in [vec!["db", "00", timer.as_str()], vec!["db", third.as_str(), "0"], vec!["row", digest.as_str(), "owner", "00"]] {
            let key = ControlFamily::FiredRowDues.key(pool.as_str(), &parts).unwrap().into_string();
            fired.write(&key, &last).await.unwrap();
        }
        assert_eq!(fired.databases(&pool, None, 1).await.unwrap(), FiredNames { names: vec![None], through: Some("00".into()) });
        assert_eq!(fired.databases(&pool, Some("00"), 8).await.unwrap().names, [Some(id(1)), Some(id(3))]);
        assert_eq!(fired.ids(&pool, id(3), None, 8).await.unwrap().names, [None, Some(TimerId::of_test(1))]);
        let table = TableRef::new("app", "ranges");
        let every = FiredSelection { table: FiredTables::Exact(&table), purpose: "owner", row_key_prefix: b"" };
        let page = fired.row_page(&pool, &every, None, 8).await.unwrap();
        assert_eq!(page.names.iter().map(|entry| entry.as_ref().map(|entry| entry.db)).collect::<Vec<_>>(), [None, Some(id(1)), Some(id(3))]);
    }

    #[test]
    fn a_database_position_names_only_its_own_form() {
        let db = Db(Uuid::from_u128(1));
        for position in [FiredDatabasePosition::Past(db), FiredDatabasePosition::Within(db, TimerId::of_test(2)), FiredDatabasePosition::at(db)] {
            assert_eq!(FiredDatabasePosition::from_name(&position.name()), Some(position));
        }
        let name = FiredDatabasePosition::Past(db).name();
        for invalid in [String::new(), "../due-item".into(), format!("{name}/"), format!("{name}."), format!("{name}.x"), db.0.to_string(), "k0a.x.y".into()] {
            assert_eq!(FiredDatabasePosition::from_name(&invalid), None, "{invalid}");
        }
    }

    #[test]
    fn a_position_names_only_a_well_formed_entry() {
        let entry = entry_name(&due(1, "ranges", "owner", 2));
        for name in [entry.clone(), format!("t0a.{entry}")] { assert!(FiredDuePosition::from_name(name).is_some()); }
        for invalid in [String::new(), "k0a.x.y".into(), format!("t.{entry}"), format!("t0.{entry}"), format!("{entry}/a"), format!("../{entry}")] {
            assert!(FiredDuePosition::from_name(invalid.clone()).is_none(), "{invalid}");
        }
    }
}
