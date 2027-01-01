//! Lower a typed batch to the ordered writer operations that carry its effects.

#[path = "lowering_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lowering_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lowering_w35_step;
use lowering_step as step;
use lowering_w35_step::{names_place, valid_end};

use super::*;
use rtdb_bounds::bound;
use rtdb_value::time::Interval;
use super::licence::{By, Change, Licence, licensed};

/// What a typed batch does to one row.
pub(in crate::transact) enum RowEdit {
    Put { valid: Option<ValidTime>, cells: StructFields<Value> },
    Delete { valid: Option<ValidTime>, units: BTreeSet<Vec<u8>> },
    /// Masks exactly `versions`. `ends_visible` as in [`LoweredOp::EraseVersions`].
    Erase { versions: Vec<EraseMark>, ends_visible: bool },
}

/// A row of a table that holds bounds. Those tables have no index and take no guard, so its change has no entry.
pub(in crate::transact) struct BoundRow { table: TableName, key: Vec<u8> }

impl BoundRow {
    fn of(table: &TableName, key: &[u8]) -> Option<Self> {
        rtdb_bounds::bound::is_bound_table(table).then(|| Self { table: table.clone(), key: key.to_vec() })
    }
}

/// An operation of a typed batch that changes no row of an indexed table: none of them can name one.
pub(in crate::transact) enum EngineOp {
    Table(TableOp),
    Bound { row: BoundRow, edit: RowEdit, placed: bool },
    CloseUnits(BTreeSet<Vec<u8>>),
    FoldExpired { table: TableName, place: Vec<u8>, projection: [u8; 32], events: BTreeSet<ExpiredEvent> },
}

/// A table definition and its ordered catalog and registry effects.
pub(in crate::transact) enum TableOp {
    Catalog(CatalogEffect),
    TypedStorage { table: TableRef, columns: StructFields<LogicalType> },
    /// Records a table's definition in the registry.
    Define { id: Vec<u8>, cells: StructFields<Value> },
    /// Ends a table's definition in the registry.
    Undefine { id: Vec<u8> },
}

/// How a row and its index entries are written.
#[derive(Clone, Copy, Default)]
pub(in crate::transact) struct Placing {
    /// Whether the table is placed, so that the row and each entry name their place.
    pub(super) placed: bool,
}

/// A typed batch under construction. A row of an indexed table changes only through [`rtdb_query::sections::seek::put_row`] and
/// [`rtdb_query::sections::seek::remove_row`], which write its change entry in the same step.
pub(super) type TypedBatch = rtdb_query::sections::seek::RowBatch<RowEdit, Placing, EngineOp>;

/// The operations of one typed batch, in order. Only [`lowered`] makes them, from a batch whose changed rows are posted.
pub(in crate::transact) struct Lowered(Vec<LoweredOp>);

impl std::ops::Deref for Lowered {
    type Target = [LoweredOp];

    fn deref(&self) -> &[LoweredOp] { &self.0 }
}

impl IntoIterator for Lowered {
    type Item = LoweredOp;
    type IntoIter = std::vec::IntoIter<LoweredOp>;

    fn into_iter(self) -> Self::IntoIter { self.0.into_iter() }
}

/// Writer-internal lowered operation produced by [`lower`] for an adapter submission, in the submission's order.
/// Keeps `EraseVersions` strictly writer-internal: no [`Effects`] branch can carry it.
pub(in crate::transact) enum LoweredOp {
    Catalog(CatalogEffect),
    /// A typed table's row or index storage uses binary keys and its own definition registry.
    TypedStorage { table: TableRef, columns: StructFields<LogicalType> },
    Put { table: TableRef, id: EntityId, valid: Option<ValidTime>, cells: StructFields<Value> },
    Row(RowEffect),
    /// Ends one row, named with the locality value that places it, over `valid`. The removal depends on `units`.
    Delete {
        table: TableRef, id: EntityId, locality: Option<EntityId>, valid: Option<ValidTime>, units: BTreeSet<Vec<u8>>,
    },
    EraseVersions {
        table: TableRef,
        id: EntityId,
        versions: Vec<EraseMark>,
        /// Whether the row's visible version is among them, so the erase removes the row.
        ends_visible: bool,
    },
    /// The units the selected arm's erases close, each marked in [`erased_units::marker_table`].
    CloseUnits(BTreeSet<Vec<u8>>),
    FoldExpired { table: TableName, place: Vec<u8>, projection: [u8; 32], events: BTreeSet<ExpiredEvent> },
}

/// The units the operations of the selected arm erase, which its batch closes.
pub(in crate::transact) fn closed_units(ops: &[adapter::Mutation]) -> BTreeSet<Vec<u8>> {
    ops.iter().filter_map(|op| match op {
        adapter::Mutation::Erase(erase) => Some(erase.scope_keys.iter().cloned()),
        _ => None,
    }).flatten().collect()
}

/// The batch's writes, at `position`, as table operations, in order. A row is stored at its storage key, its place and
/// id together. An erase by unit masks exactly the versions it names ([`LoweredOp::EraseVersions`]), never the whole row. A definition is a registry row, and every definition declares the table and its indexes erasable, its
/// schema redeclaring a dropped table; an evolving definition keeps the table's rows, and only a drop empties it and
/// its indexes. Each put, delete and erase writes its index entries ([`index`]) beside the row. The units `closed` the
/// batch's erases close are marked first ([`LoweredOp::CloseUnits`]), so no put of the batch carries one.
///
/// A table placed by its key's place (SHARD-v2) declares that placement, the one SQL `PARTITION BY` declares, for itself and
/// each of its index tables ahead of its storage, and every row and index entry of it is keyed at its place: a put
/// carries the `_key_prefix` cell its locality is read from, and a delete or erase names the place as its row's locality value
/// ([`LoweredOp::Delete`], [`RowEffect::ErasePlaced`]). `placed` says which tables the head already places; a table
/// the batch defines placed is placed from its define on. A table that is not placed lowers exactly as before.
pub(in crate::transact) fn lower(
    writes: &[adapter::Write], closed: &BTreeSet<Vec<u8>>, position: u64, commit_time: Timestamp,
    placed: &dyn Fn(&TableRef) -> bool,
) -> Result<Lowered> {
    let mut batch = TypedBatch::with_capacity(
        position,
        writes.len().saturating_mul(4).saturating_add(usize::from(!closed.is_empty())),
    );
    if !closed.is_empty() {
        batch = batch.other(EngineOp::CloseUnits(closed.clone()));
    }
    lowered(lower_onto(batch, writes, commit_time, placed)?)
}

/// `batch`, then the steps of `writes` at its position.
pub(super) fn lower_onto(
    mut batch: TypedBatch, writes: &[adapter::Write], commit_time: Timestamp,
    placed: &dyn Fn(&TableRef) -> bool,
) -> Result<TypedBatch> {
    let mut lowering = Lowering {
        placed, defined_placed: BTreeSet::new(), commit_time,
        cached_indexes: [const { None }; 4], next_cache_slot: 0,
    };
    for write in writes {
        batch = lowering.lower_write(batch, write)?;
    }
    Ok(batch)
}

/// The head's placement, extended by preceding definitions of this batch.
struct Lowering<'p> {
    placed: &'p dyn Fn(&TableRef) -> bool,
    defined_placed: BTreeSet<TableRef>,
    commit_time: Timestamp,
    /// Small inline cache of `(table, is_placed, changes, places, units, expires)` with lazy `units`/`expires`.
    cached_indexes: [Option<CachedIndexes>; 4],
    next_cache_slot: usize,
}

struct CachedIndexes {
    table: TableName,
    is_placed: bool,
    changes: TableRef,
    places: TableRef,
    units: Option<TableRef>,
    expires: Option<TableRef>,
}

impl CachedIndexes {
    fn post(&self, batch: TypedBatch, row: &typed::Row, edit: RowEdit) -> Result<TypedBatch> {
        let note = Placing { placed: self.is_placed };
        rtdb_query::sections::seek::put_row_with_tables(
            batch, &self.table, &self.changes, &self.places,
            self.units.as_ref().filter(|_| !row.units.is_empty()),
            self.expires.as_ref().filter(|_| row.expires.is_some()),
            row, edit, note, self.is_placed,
        ).ok_or_else(invalid_record)
    }

    fn request(&mut self, units: bool, expires: bool) {
        if step::needs_index(units, self.units.is_some()) { self.units = Some(Index::Units.of(&self.table)); }
        if step::needs_index(expires, self.expires.is_some()) { self.expires = Some(Index::Expires.of(&self.table)); }
    }
}

impl Lowering<'_> {
    fn index_tables(&mut self, table: &TableName, need_units: bool, need_expires: bool) -> Result<&CachedIndexes> {
        let indexes = match self.cached_indexes.iter().position(|slot| slot.as_ref().is_some_and(|c| &c.table == table)) {
            Some(pos) => self.cached_indexes.get_mut(pos).and_then(Option::as_mut).ok_or_else(invalid_record)?,
            None => self.cache_table(table)?,
        };
        indexes.request(need_units, need_expires);
        Ok(indexes)
    }

    fn cache_table(&mut self, table: &TableName) -> Result<&mut CachedIndexes> {
        let is_placed = self.is_placed(table);
        let slot = self.cached_indexes.get_mut(self.next_cache_slot).ok_or_else(invalid_record)?;
        self.next_cache_slot = step::next_slot(self.next_cache_slot);
        Ok(slot.insert(CachedIndexes {
            table: table.clone(), is_placed,
            changes: Index::Changes.of(table), places: Index::Places.of(table),
            units: None, expires: None,
        }))
    }

    fn is_placed(&self, table: &TableName) -> bool {
        let table = table.table_ref();
        names_place((self.placed)(&table), self.defined_placed.contains(&table))
    }

    fn from_commit(&self) -> Result<ValidTime> {
        Interval::new(self.commit_time, Timestamp::MAX).map(ValidTime::Literal)
    }

    fn lower_write(&mut self, batch: TypedBatch, write: &adapter::Write) -> Result<TypedBatch> {
        match write {
            adapter::Write::Define { def, lineage, visibility, uncovered_fields } =>
                self.lower_definition(batch, def, lineage, visibility.as_ref(), uncovered_fields),
            adapter::Write::Drop(table) => Ok(Self::lower_drop(batch, table)),
            adapter::Write::SetGlobal { .. } | adapter::Write::InstantSeries(_) => Ok(batch),
            adapter::Write::FoldExpired { table, place, projection, events } =>
                Ok(batch.other(fold_op(table, place, *projection, events))),
            other => self.lower_row_write(batch, other),
        }
    }

    fn lower_row_write(&mut self, batch: TypedBatch, write: &adapter::Write) -> Result<TypedBatch> {
        match write {
            adapter::Write::Put { table, row } => self.lower_put(batch, table, row),
            adapter::Write::Delete { table, key, valid, units } => self.lower_delete(batch, table, key, valid, units),
            adapter::Write::Erase { table, key, units, versions, ends_visible, expiries } =>
                erase_posted(batch, table, key, units.iter().map(|unit| rtdb_storage_encoding::key_id::KeyId::of(unit).0),
                    versions, expiries, *ends_visible, self.is_placed(table)),
            adapter::Write::EndExpiries { table, key, expiries } => Ok(self.lower_expiries(batch, table, key, expiries)),
            _ => Err(invalid_record()),
        }
    }

    fn placement_class(placement: lowering_w35_step::TablePlacement) -> Option<rtdb_storage_encoding::id::PlacementClass> {
        use lowering_w35_step::TablePlacement;
        match placement {
            TablePlacement::Unplaced => None,
            TablePlacement::Home => Some(rtdb_storage_encoding::id::PlacementClass::Home),
            TablePlacement::ByKey => Some(rtdb_storage_encoding::id::PlacementClass::PartitionBy {
                column: rtdb_storage_encoding::id::KEY_PREFIX_COLUMN.into(),
            }),
        }
    }

    fn lower_definition(
        &mut self, mut batch: TypedBatch, def: &TableDef, lineage: &adapter::Lineage,
        visibility: Option<&rtdb_domain::scope::ScopeTagColumn>, uncovered_fields: &BTreeSet<String>,
    ) -> Result<TypedBatch> {
        let position = batch.position();
        let table = def.table.table_ref();
        // A table is placed by what it declares and never changes it: a define of a table the head places that
        // does not repeat the declaration is refused as incompatible, because the catalog keeps the class the
        // table was declared with, even across a drop.
        let declared = def.partition_by.is_some();
        let placement = lowering_w35_step::table_placement((self.placed)(&table), declared);
        let class = Self::placement_class(placement);
        let places_entries = class.is_some();
        if let Some(class) = class { batch = Self::place_tables(batch, &def.table, class); }
        if declared { self.note_placement(&def.table); }
        batch = Self::define_storage(batch, &def.table, visibility, places_entries);
        let id = cells::definition_id(&def.table);
        let stored = cells::encode_definition(&lineage.defined(def.clone(), position, uncovered_fields.clone()))?;
        batch = batch.other(EngineOp::Table(TableOp::Define { id, cells: StructFields::from([(cells::DEFINITION_CELL.to_owned(), stored)]) }));
        Ok(batch)
    }

    fn place_tables(
        mut batch: TypedBatch, name: &TableName, class: rtdb_storage_encoding::id::PlacementClass,
    ) -> TypedBatch {
        for table in std::iter::once(name.table_ref()).chain(Index::ALL.map(|kind| kind.of(name))) {
            batch = batch.other(EngineOp::Table(TableOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Place(class.clone()) })));
        }
        batch
    }

    fn note_placement(&mut self, name: &TableName) {
        self.defined_placed.insert(name.table_ref());
        for cached in self.cached_indexes.iter_mut().flatten() {
            if &cached.table == name { cached.is_placed = true; }
        }
    }

    fn define_storage(
        mut batch: TypedBatch, name: &TableName, visibility: Option<&rtdb_domain::scope::ScopeTagColumn>, placed: bool,
    ) -> TypedBatch {
        let table = name.table_ref();
        batch = batch.other(EngineOp::Table(TableOp::TypedStorage { table: table.clone(), columns: system_schema() }));
        if let Some(visibility) = visibility {
            batch = batch.other(EngineOp::Table(TableOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Visibility(visibility.clone()) })));
        }
        for kind in Index::ALL {
            batch = batch.other(EngineOp::Table(TableOp::TypedStorage { table: kind.of(name), columns: index_schema(placed) }));
        }
        batch
    }

    fn lower_drop(mut batch: TypedBatch, table: &TableName) -> TypedBatch {
        for dropped in std::iter::once(table.table_ref()).chain(Index::ALL.map(|kind| kind.of(table))) {
            batch = batch.other(EngineOp::Table(TableOp::Catalog(CatalogEffect::Declare { table: dropped, change: Declaration::Drop })));
        }
        batch.other(EngineOp::Table(TableOp::Undefine { id: cells::definition_id(table) }))
    }

    fn lower_put(&mut self, batch: TypedBatch, table: &TableName, row: &typed::Row) -> Result<TypedBatch> {
        let stored = cells::cells(row)?;
        if rtdb_bounds::bound::is_bound_table(table) {
            let bound = BoundRow { table: table.clone(), key: row.key() };
            let edit = RowEdit::Put { valid: Some(self.from_commit()?), cells: stored };
            return Ok(batch.other(EngineOp::Bound { row: bound, edit, placed: self.is_placed(table) }));
        }
        let valid = ValidTime::Literal(Interval::from_micros(row.valid.from, valid_end(row.valid.to))?);
        let edit = RowEdit::Put { valid: Some(valid), cells: stored };
        let cached = self.index_tables(table, !row.units.is_empty(), row.expires.is_some())?;
        cached.post(batch, row, edit)
    }

    fn lower_delete(
        &self, batch: TypedBatch, table: &TableName, key: &[u8], valid: &adapter::DeleteValidTime,
        units: &BTreeSet<Vec<u8>>,
    ) -> Result<TypedBatch> {
        let is_placed = self.is_placed(table);
        let valid = match valid {
            adapter::DeleteValidTime::FromCommit => Some(self.from_commit()?),
            adapter::DeleteValidTime::All => Some(ValidTime::Literal(Interval::ALL)),
            adapter::DeleteValidTime::Interval(valid) =>
                Some(ValidTime::Literal(Interval::from_micros(valid.from, valid_end(valid.to))?)),
        };
        let edit = RowEdit::Delete { valid, units: units.clone() };
        // A bound row has no index entry to end (SHARD-v2 R59), as its put writes none.
        let batch = if let Some(bound) = BoundRow::of(table, key) {
            batch.other(EngineOp::Bound { row: bound, edit, placed: is_placed })
        } else {
            let note = Placing { placed: is_placed };
            rtdb_query::sections::seek::remove_row(batch, table, key, false, units, edit, note).ok_or_else(invalid_record)?
        };
        Ok(batch)
    }

    fn lower_expiries(
        &self, mut batch: TypedBatch, table: &TableName, key: &[u8], expiries: &BTreeSet<i64>,
    ) -> TypedBatch {
        let is_placed = self.is_placed(table);
        for entry in rtdb_query::sections::seek::expiry_ends(table, key, expiries) {
            batch = batch.entry(entry, Placing { placed: is_placed });
        }
        batch
    }
}

/// `batch`, then the erase of exactly `versions` of the row at storage key `key`. The entries under `digests`, those of its
/// erased units, and the ends `expiries` go with them. The commit judge's erase by unit and a fork's
/// resolution of its family's erase both end here, so a guard hears of either.
#[allow(clippy::too_many_arguments)]
pub(super) fn erase_posted(
    batch: TypedBatch, table: &TableName, key: &[u8], digests: impl IntoIterator<Item = [u8; 32]>, versions: &[VersionAt],
    expiries: &BTreeSet<i64>, ends_visible: bool, placed: bool,
) -> Result<TypedBatch> {
    let versions = versions.iter().map(|version| EraseMark { time: version.system_from, version: version.version, ordinal: version.ordinal }).collect();
    let edit = RowEdit::Erase { versions, ends_visible };
    rtdb_query::sections::seek::remove_posted(batch, table, key, true, digests, expiries, edit, Placing { placed }).ok_or_else(invalid_record)
}

/// The operations of a finished batch, one for each step, in order.
pub(super) fn lowered(batch: TypedBatch) -> Result<Lowered> {
    batch.into_steps().into_iter().map(|step| match step {
        index::Step::Row(row, edit, note) => {
            let (table, key) = row.into_parts();
            Ok(row_op_owned(table, key, edit, note.placed))
        }
        index::Step::Entry(entry, note) => entry_op(entry, note),
        index::Step::Other(op) => Ok(engine_op(op)),
    }).collect::<Result<Vec<_>>>().map(Lowered)
}

fn row_op_owned(table: TableName, key: Vec<u8>, edit: RowEdit, is_placed: bool) -> LoweredOp {
    let table_ref = TableRef { schema: table.schema, table: table.name };
    match edit {
        RowEdit::Put { valid, cells } => LoweredOp::Put { table: table_ref, id: EntityId::Binary(key), valid, cells },
        RowEdit::Delete { valid, units } => {
            let locality = rtdb_storage_encoding::row_key::split_key(&key)
                .filter(|_| is_placed)
                .map(|(place, _)| EntityId::Binary(place));
            LoweredOp::Delete { table: table_ref, id: EntityId::Binary(key), locality, valid, units }
        }
        RowEdit::Erase { versions, ends_visible } =>
            LoweredOp::EraseVersions { table: table_ref, id: EntityId::Binary(key), versions, ends_visible },
    }
}

fn fold_op(table: &TableName, place: &[u8], projection: [u8; 32], events: &BTreeSet<ExpiredEvent>) -> EngineOp {
    EngineOp::FoldExpired { table: table.clone(), place: place.to_vec(), projection, events: events.clone() }
}

fn table_op(op: TableOp) -> LoweredOp {
    match op {
        TableOp::Catalog(effect) => LoweredOp::Catalog(effect),
        TableOp::TypedStorage { table, columns } => LoweredOp::TypedStorage { table, columns },
        TableOp::Define { id, cells } => LoweredOp::Put { table: cells::definitions(), id: EntityId::Binary(id), valid: None, cells },
        TableOp::Undefine { id } =>
            LoweredOp::Row(RowEffect::Delete { table: cells::definitions(), ids: vec![EntityId::Binary(id)], valid: None }),
    }
}

fn engine_op(op: EngineOp) -> LoweredOp {
    match op {
        EngineOp::Table(op) => table_op(op),
        EngineOp::Bound { row, edit, placed } => row_op_owned(row.table, row.key, edit, placed),
        EngineOp::CloseUnits(units) => LoweredOp::CloseUnits(units),
        EngineOp::FoldExpired { table, place, projection, events } => LoweredOp::FoldExpired { table, place, projection, events },
    }
}

/// The write of one index entry. An entry of a placed table names the place of its row.
fn entry_put(index: TableRef, key: Vec<u8>, row: Vec<u8>, place: Vec<u8>, placed: bool) -> LoweredOp {
    let mut cells = StructFields::with_capacity(step::posting_width(placed));
    cells.insert(index::ROW_CELL.to_owned(), Value::Binary(row));
    if placed { cells.insert(typed::KEY_PREFIX.to_owned(), Value::Binary(place)); }
    LoweredOp::Put { table: index, id: EntityId::Binary(key), valid: None, cells }
}

fn entry_op(entry: rtdb_query::sections::seek::Entry, note: Placing) -> Result<LoweredOp> {
    let Placing { placed } = note;
    // The row `id` of a placed table, named with the locality value that places it: its key's place.
    let located = |id: Vec<u8>, place: Vec<u8>| PlacedEntity { id: EntityId::Binary(id), locality: EntityId::Binary(place) };
    let put_entry = |index, key, row, place| Ok(entry_put(index, key, row, place, placed));
    let erase = |index, key: Vec<u8>, place: Vec<u8>| if placed {
        LoweredOp::Row(RowEffect::ErasePlaced { table: index, rows: vec![located(key, place)] })
    } else {
        LoweredOp::Row(RowEffect::Erase { table: index, ids: vec![EntityId::Binary(key)] })
    };
    let end = |index, key: Vec<u8>, place: Vec<u8>| if placed {
        LoweredOp::Row(RowEffect::DeletePlaced {
            table: index, rows: vec![located(key, place)], valid: Some(ValidTime::Literal(rtdb_value::time::Interval::ALL)),
        })
    } else {
        LoweredOp::Row(RowEffect::Delete {
            table: index, ids: vec![EntityId::Binary(key)], valid: Some(ValidTime::Literal(rtdb_value::time::Interval::ALL)),
        })
    };
    entry.lower(put_entry, erase, end)
}

fn refusal_removal(valid: &adapter::DeleteValidTime) -> Change {
    match valid {
        adapter::DeleteValidTime::All => Change::RemoveAlways,
        adapter::DeleteValidTime::FromCommit => Change::RemoveFromCommit,
        adapter::DeleteValidTime::Interval(_) => Change::RemoveInterval,
    }
}

/// Whether the record of a refusal may hold `write`: a move in the ledger of a bound, and no change that an operation of the
/// refused arm asked for.
fn settles_a_refusal(write: &adapter::Write) -> bool {
    let (table, change, bare) = match write {
        adapter::Write::Put { table, row } => (table, Change::Put, row.units.is_empty()),
        adapter::Write::Delete { table, valid, units, .. } => (table, refusal_removal(valid), units.is_empty()),
        _ => return false,
    };
    let owner = rtdb_bounds::client_write::owner(&table.schema, &table.name);
    matches!(licensed(By::Refusal, owner, change, false, bare), Licence::Given)
}

/// Lower the escrow maintenance of a refused arm, whose complete effect set is bound by the frame.
pub(super) fn reclaim_effects(writes: &[adapter::Write], cut: Cut) -> Result<Vec<Effect>> {
    if !step::has_effects(writes.len()) {
        return Ok(Vec::new());
    }
    if !writes.iter().all(settles_a_refusal) { return Err(invalid_record()); }
    let parents = bound::bounds_table().table;
    let valid = Interval::new(cut.system_time, Timestamp::MAX)?;
    let accounts = refusal_accounts(writes, &parents)?;
    let blocks = bound::bound_blocks_table().table;
    let mut keys = BTreeSet::new();
    writes.iter().map(|write| refusal_effect(write, &parents, &blocks, &accounts, &mut keys, &cut, valid)).collect()
}

fn refusal_effect(
    write: &adapter::Write, parents: &TableName, blocks: &TableName, accounts: &Accounts,
    keys: &mut BTreeSet<(TableName, Vec<u8>)>, cut: &Cut, valid: Interval,
) -> Result<Effect> {
    match write {
        adapter::Write::Put { table, row } => {
            let id = refusal_put_key(table, row, parents, blocks, accounts, keys)?;
            refusal_put(table, row, &id, cut, valid)
        }
        adapter::Write::Delete { table, key, valid: ends, units } =>
            refusal_delete(table, key, ends, step::delete_block(table == blocks, units.len()), accounts, keys, valid),
        _ => Err(invalid_record()),
    }
}

type Accounts = BTreeMap<bound::BoundId, bound::ledger::BoundRow>;

fn refusal_accounts(writes: &[adapter::Write], parents: &TableName) -> Result<Accounts> {
    let mut accounts = BTreeMap::new();
    for write in writes {
        if let adapter::Write::Put { table, row } = write && table == parents {
            register_parent(&mut accounts, row)?;
        }
    }
    Ok(accounts)
}

fn register_parent(accounts: &mut Accounts, row: &typed::Row) -> Result<()> {
    let key = bound::read_parent_key(row).ok_or_else(invalid_record)?;
    let parent = bound::read_parent(row).ok_or_else(invalid_record)?;
    let addressed = step::parent_key(row.key() == key.parent_key(), bound::block_bound(row) == Some(key.id()));
    let balanced = step::balanced(parent.mode == bound::ledger::Mode::Exact, parent.accounts().map(|a| a.conserved()));
    if !step::admit_parent(addressed, balanced, accounts.contains_key(&key.id())) { return Err(invalid_record()); }
    accounts.insert(key.id(), parent);
    Ok(())
}

fn account_owner(place: &[u8]) -> Option<u64> {
    let owner = u64::from_be_bytes(place.try_into().ok()?);
    step::legal_owner(owner).then_some(owner)
}

fn account(key: &[u8], accounts: &Accounts) -> Option<(bound::BoundId, u64, u64)> {
    let (place, id) = rtdb_storage_encoding::row_key::split_key(key)?;
    let owner = account_owner(&place)?;
    let id = bound::BoundId::try_from(id).ok()?;
    Some((id, owner, accounts.get(&id)?.granted(owner)))
}

fn check_block(row: &typed::Row, id: &[u8], block_table: bool, accounts: &Accounts) -> Result<()> {
    let (bound_id, owner, granted) = account(id, accounts).ok_or_else(invalid_record)?;
    let block = bound::read_block(row).ok_or_else(invalid_record)?;
    if !step::block_key(block_table, bound::block_bound(row) == Some(bound_id), bound::block_owner(row), owner)
        || !step::closed(block.headroom, block.lease_until)
        || !step::fully_spent(block.spent, granted)
    {
        return Err(invalid_record());
    }
    Ok(())
}

fn refusal_put_key(
    table: &TableName, row: &typed::Row, parents: &TableName, blocks: &TableName,
    accounts: &Accounts, keys: &mut BTreeSet<(TableName, Vec<u8>)>,
) -> Result<Vec<u8>> {
    let id = row.key();
    if table != parents { check_block(row, &id, table == blocks, accounts)?; }
    if !step::permanent(row.valid == typed::ValidTime::ALWAYS, row.expires.is_some(), row.units.len())
        || !keys.insert((table.clone(), id.clone()))
    {
        return Err(invalid_record());
    }
    Ok(id)
}

fn refusal_put(table: &TableName, row: &typed::Row, id: &[u8], cut: &Cut, valid: rtdb_value::time::Interval) -> Result<Effect> {
    let mut cells = cells::cells(row)?;
    cells.insert("_id".to_owned(), entity_id(id).as_value());
    cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec()));
    Ok(Effect::Put { table: table.table_ref(), valid, cells })
}

fn refusal_delete(
    table: &TableName, key: &[u8], ends: &adapter::DeleteValidTime, bare_block: bool,
    accounts: &Accounts, keys: &mut BTreeSet<(TableName, Vec<u8>)>, valid: rtdb_value::time::Interval,
) -> Result<Effect> {
    let zero = step::zero_grant(account(key, accounts).map(|(_, _, granted)| granted));
    if !step::removable_block(bare_block, zero) || !keys.insert((table.clone(), key.to_vec()))
    {
        return Err(invalid_record());
    }
    let valid = refusal_interval(ends, valid)?;
    Ok(Effect::Delete { table: table.table_ref(), id: entity_id(key), valid, units: BTreeSet::new() })
}

fn refusal_interval(ends: &adapter::DeleteValidTime, valid: Interval) -> Result<Interval> {
    Ok(match ends {
        adapter::DeleteValidTime::All => rtdb_value::time::Interval::ALL,
        adapter::DeleteValidTime::FromCommit => valid,
        adapter::DeleteValidTime::Interval(_) => return Err(invalid_record()),
    })
}

/// The system columns every typed table declares, which redeclare a dropped table.
fn system_schema() -> StructFields<LogicalType> {
    StructFields::from([(typed::KEY_PREFIX.to_owned(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary))])
}

/// The columns of an index table's entries: the storage key of the row each names, and, where the table is placed, the
/// place cell the entry's own place is read from, as its rows' are.
fn index_schema(placed: bool) -> StructFields<LogicalType> {
    let mut schema = StructFields::from([(index::ROW_CELL.to_owned(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary))]);
    if placed {
        schema.insert(typed::KEY_PREFIX.to_owned(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary));
    }
    schema
}
