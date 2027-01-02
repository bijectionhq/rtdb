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
    TypedStorage { table: TableRef, columns: Arc<StructFields<LogicalType>> },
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
pub(in crate::transact) type TypedBatch = rtdb_query::sections::seek::RowBatch<RowEdit, Placing, EngineOp>;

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
    TypedStorage { table: TableRef, columns: Arc<StructFields<LogicalType>> },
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
    lowered(lower_batch(writes, closed, position, commit_time, placed)?)
}

/// Lowers `writes` into a [`TypedBatch`] without materializing the intermediate `Vec<LoweredOp>`.
pub(in crate::transact) fn lower_batch(
    writes: &[adapter::Write], closed: &BTreeSet<Vec<u8>>, position: u64, commit_time: Timestamp,
    placed: &dyn Fn(&TableRef) -> bool,
) -> Result<TypedBatch> {
    let mut batch = TypedBatch::with_capacity(
        position,
        writes.len().saturating_mul(4).saturating_add(usize::from(!closed.is_empty())),
    );
    if !closed.is_empty() {
        batch = batch.other(EngineOp::CloseUnits(closed.clone()));
    }
    lower_onto(batch, writes, commit_time, placed)
}

/// `batch`, then the steps of `writes` at its position.
pub(super) fn lower_onto(
    mut batch: TypedBatch, writes: &[adapter::Write], commit_time: Timestamp,
    placed: &dyn Fn(&TableRef) -> bool,
) -> Result<TypedBatch> {
    let mut lowering = Lowering {
        placed, defined_placed: BTreeSet::new(), last_placement: None, commit_time,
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
    last_placement: Option<(TableRef, bool)>,
    commit_time: Timestamp,
}

impl Lowering<'_> {
    fn is_placed(&mut self, table: &TableName) -> bool {
        let lookup = |name: &TableRef| names_place((self.placed)(name), self.defined_placed.contains(name));
        if let Some((name, placed)) = &mut self.last_placement {
            if name.schema != table.schema || name.table != table.name {
                name.schema.clone_from(&table.schema);
                name.table.clone_from(&table.name);
                *placed = lookup(name);
            }
            return *placed;
        }
        let name = table.table_ref();
        let placed = lookup(&name);
        self.last_placement = Some((name, placed));
        placed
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
        self.last_placement = None;
    }

    fn define_storage(
        mut batch: TypedBatch, name: &TableName, visibility: Option<&rtdb_domain::scope::ScopeTagColumn>, placed: bool,
    ) -> TypedBatch {
        let table = name.table_ref();
        let declaration = visibility.map(|visibility| CatalogEffect::Declare {
            table: table.clone(), change: Declaration::Visibility(visibility.clone()),
        });
        batch = batch.other(EngineOp::Table(TableOp::TypedStorage { table, columns: system_schema() }));
        if let Some(effect) = declaration {
            batch = batch.other(EngineOp::Table(TableOp::Catalog(effect)));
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
        let is_placed = self.is_placed(table);
        let note = Placing { placed: is_placed };
        rtdb_query::sections::seek::put_row_placed(batch, table, row, edit, note, is_placed)
            .ok_or_else(invalid_record)
    }

    fn lower_delete(
        &mut self, batch: TypedBatch, table: &TableName, key: &[u8], valid: &adapter::DeleteValidTime,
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
        &mut self, mut batch: TypedBatch, table: &TableName, key: &[u8], expiries: &BTreeSet<i64>,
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

/// Converts one lowered batch step directly into its [`LoweredOp`] without an intermediate `Vec`.
pub(in crate::transact) fn step_into_op(
    step: index::Step<TableName, TableRef, RowEdit, Placing, EngineOp>,
) -> LoweredOp {
    match step {
        index::Step::Row(row, edit, note) => {
            let (table, key) = row.into_parts();
            row_op_owned(table, key, edit, note.placed)
        }
        index::Step::Entry(entry, note) => entry_op(entry, note),
        index::Step::Other(op) => engine_op(op),
    }
}

/// Returns whether any step in `steps` (or `closed`) is not a plain `Put`, so every
/// table in the batch must track its own writes (`Candidate::track_own`).
pub(in crate::transact) fn steps_require_batch_own_tracking(
    steps: &[index::Step<TableName, TableRef, RowEdit, Placing, EngineOp>],
    closed: &BTreeSet<Vec<u8>>,
) -> bool {
    !closed.is_empty()
        || steps.iter().any(|step| match step {
            index::Step::Row(_, RowEdit::Put { .. }, _)
            | index::Step::Entry(rtdb_query::sections::seek::Entry::Put { .. }, _)
            | index::Step::Other(EngineOp::Bound { edit: RowEdit::Put { .. }, .. }) => false,
            _ => true,
        })
}

/// The operations of a finished batch, one for each step, in order.
pub(super) fn lowered(batch: TypedBatch) -> Result<Lowered> {
    let ops = batch.into_steps().into_iter().map(step_into_op).collect();
    Ok(Lowered(ops))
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
    // Reserve the writer's `_id` and `_written_basis` alongside the index cells.
    let mut cells = StructFields::with_capacity(step::posting_width(placed) + 2);
    if placed { cells.insert(typed::KEY_PREFIX.to_owned(), Value::Binary(place)); }
    cells.insert(index::ROW_CELL.to_owned(), Value::Binary(row));
    LoweredOp::Put { table: index, id: EntityId::Binary(key), valid: None, cells }
}

fn entry_op(entry: rtdb_query::sections::seek::Entry, note: Placing) -> LoweredOp {
    let Placing { placed } = note;
    // The row `id` of a placed table, named with the locality value that places it: its key's place.
    let located = |id: Vec<u8>, place: Vec<u8>| PlacedEntity { id: EntityId::Binary(id), locality: EntityId::Binary(place) };
    let put_entry = |index, key, row, place| Ok::<_, std::convert::Infallible>(entry_put(index, key, row, place, placed));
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
    entry.lower(put_entry, erase, end).unwrap_or_else(|never| match never {})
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
    let mut accounts = refusal_accounts(writes, &parents)?;
    let blocks = bound::bound_blocks_table().table;
    let mut effects = Vec::with_capacity(writes.len());
    for write in writes {
        effects.push(refusal_effect(write, &parents, &blocks, &mut accounts, &cut, valid)?);
    }
    Ok(effects)
}

fn refusal_effect(
    write: &adapter::Write, parents: &TableName, blocks: &TableName, accounts: &mut Accounts, cut: &Cut, valid: Interval,
) -> Result<Effect> {
    match write {
        adapter::Write::Put { table, row } => {
            if table != parents { check_block(row, table == blocks, accounts)?; }
            if !step::permanent(row.valid == typed::ValidTime::ALWAYS, row.expires.is_some(), row.units.len()) {
                return Err(invalid_record());
            }
            refusal_put(table, row, cut, valid)
        }
        adapter::Write::Delete { table, key, valid: ends, units } =>
            refusal_delete(table, key, ends, step::delete_block(table == blocks, units.len()), accounts, valid),
        _ => Err(invalid_record()),
    }
}

/// A parent is unique by bound ID. Its block keys are the ordered owner followed by that same ID.
#[derive(Default)]
struct Accounts {
    parents: BTreeMap<bound::BoundId, bound::ledger::BoundRow>,
    changed: BTreeSet<(bound::BoundId, u64)>,
}

impl Accounts {
    fn register_parent(&mut self, row: &typed::Row) -> Result<()> {
        // read_parent validates the declared bound against its full key and the row's stored bound ID.
        let parent = bound::read_parent(row).ok_or_else(invalid_record)?;
        let id = bound::block_bound(row).ok_or_else(invalid_record)?;
        let addressed = step::parent_key(row.key.prefix == bound::BOUND_PLACE, row.key.suffix.as_slice() == id);
        let balanced = step::balanced(parent.mode == bound::ledger::Mode::Exact, parent.accounts().map(|a| a.conserved()));
        if !step::admit_parent(addressed, balanced, self.parents.contains_key(&id)) { return Err(invalid_record()); }
        self.parents.insert(id, parent);
        Ok(())
    }

    fn take_block(&mut self, place: &[u8], suffix: &[u8]) -> Option<(bound::BoundId, u64, u64)> {
        let owner = account_owner(place)?;
        let id = bound::BoundId::try_from(suffix).ok()?;
        let grant = self.parents.get(&id)?.granted(owner);
        let first = self.changed.insert((id, owner));
        step::first_block_change(first, id, owner, grant)
    }
}

fn refusal_accounts(writes: &[adapter::Write], parents: &TableName) -> Result<Accounts> {
    let mut accounts = Accounts::default();
    for write in writes {
        if let adapter::Write::Put { table, row } = write && table == parents {
            accounts.register_parent(row)?;
        }
    }
    Ok(accounts)
}

fn account_owner(place: &[u8]) -> Option<u64> {
    let owner = u64::from_be_bytes(place.try_into().ok()?);
    step::legal_owner(owner).then_some(owner)
}

fn check_block(row: &typed::Row, block_table: bool, accounts: &mut Accounts) -> Result<()> {
    let (bound_id, owner, granted) = accounts.take_block(&row.key.prefix, &row.key.suffix).ok_or_else(invalid_record)?;
    let block = bound::read_block(row).ok_or_else(invalid_record)?;
    if !step::block_key(block_table, bound::block_bound(row) == Some(bound_id), bound::block_owner(row), owner)
        || !step::closed(block.headroom, block.lease_until)
        || !step::fully_spent(block.spent, granted)
    {
        return Err(invalid_record());
    }
    Ok(())
}

fn refusal_put(table: &TableName, row: &typed::Row, cut: &Cut, valid: Interval) -> Result<Effect> {
    let mut cells = cells::cells(row)?;
    cells.insert("_id".to_owned(), Value::Binary(row.key()));
    cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec()));
    Ok(Effect::Put { table: table.table_ref(), valid, cells })
}

fn refusal_delete(
    table: &TableName, key: &[u8], ends: &adapter::DeleteValidTime, bare_block: bool,
    accounts: &mut Accounts, valid: Interval,
) -> Result<Effect> {
    let grant = rtdb_storage_encoding::index_key::split_ordered_component_cow(key)
        .and_then(|(place, suffix)| accounts.take_block(&place, suffix)).map(|(_, _, granted)| granted);
    if !step::removable_block(bare_block, step::zero_grant(grant)) { return Err(invalid_record()); }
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
fn system_schema() -> Arc<StructFields<LogicalType>> {
    static SCHEMA: std::sync::OnceLock<Arc<StructFields<LogicalType>>> = std::sync::OnceLock::new();
    Arc::clone(SCHEMA.get_or_init(|| {
        Arc::new(StructFields::from([(typed::KEY_PREFIX.to_owned(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary))]))
    }))
}

/// The columns of an index table's entries: the storage key of the row each names, and, where the table is placed, the
/// place cell the entry's own place is read from, as its rows' are.
fn index_schema(placed: bool) -> Arc<StructFields<LogicalType>> {
    static UNPLACED: std::sync::OnceLock<Arc<StructFields<LogicalType>>> = std::sync::OnceLock::new();
    static PLACED: std::sync::OnceLock<Arc<StructFields<LogicalType>>> = std::sync::OnceLock::new();
    if placed {
        Arc::clone(PLACED.get_or_init(|| {
            let mut schema = StructFields::from([(index::ROW_CELL.to_owned(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary))]);
            schema.insert(typed::KEY_PREFIX.to_owned(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary));
            Arc::new(schema)
        }))
    } else {
        Arc::clone(UNPLACED.get_or_init(|| {
            Arc::new(StructFields::from([(index::ROW_CELL.to_owned(), LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Binary))]))
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placement_is_reused_until_the_name_or_its_declaration_changes() {
        let calls = std::cell::Cell::new(0);
        let placed = |table: &TableRef| {
            calls.set(calls.get() + 1);
            table.schema == "other" || table.table == "placed"
        };
        let mut lowering = Lowering {
            placed: &placed, defined_placed: BTreeSet::new(), last_placement: None, commit_time: Timestamp(10),
        };
        let table = TableName::new("app", "stock").unwrap();
        assert!(!lowering.is_placed(&table));
        assert!(!lowering.is_placed(&table.clone()));
        assert_eq!(calls.get(), 1);
        assert!(lowering.is_placed(&TableName::new("other", "stock").unwrap()));
        assert!(!lowering.is_placed(&table));
        assert!(lowering.is_placed(&TableName::new("app", "placed").unwrap()));
        assert!(!lowering.is_placed(&table));
        lowering.note_placement(&table);
        assert!(lowering.is_placed(&table));
    }

    #[test]
    fn posting_payloads_transfer_into_ordered_cells_with_space_for_identity_and_basis() {
        for placed in [false, true] {
            let (key, row, place) = (vec![1, 0, 3], vec![1, 2], vec![1]);
            let (key_ptr, row_ptr, place_ptr) = (key.as_ptr(), row.as_ptr(), place.as_ptr());
            let entry = rtdb_query::sections::seek::Entry::Put { index: TableRef::new("app", "stock$changes"), key, row, place };
            let LoweredOp::Put { id: EntityId::Binary(key), mut cells, .. } = entry_op(entry, Placing { placed }) else { panic!() };
            assert_eq!(key.as_ptr(), key_ptr);
            assert!(matches!(cells.get(index::ROW_CELL), Some(Value::Binary(row)) if row.as_ptr() == row_ptr));
            assert_eq!(cells.contains_key(typed::KEY_PREFIX), placed);
            if placed {
                assert!(matches!(cells.get(typed::KEY_PREFIX), Some(Value::Binary(place)) if place.as_ptr() == place_ptr));
            }
            assert!(cells.keys().is_sorted());
            let capacity = cells.capacity();
            cells.insert("_id".into(), Value::Binary(key));
            cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(vec![9]));
            assert_eq!(cells.capacity(), capacity);
        }
    }

    #[test]
    fn a_refusal_can_settle_each_parent_and_owner_only_once() {
        use bound::ledger::{BlockRow, BoundRow, Mode};
        let group = bound::BoundKey {
            table: TableName::new("app", "stock").unwrap(), index: "total".into(), scope: vec![0, 1],
        }.begun(3);
        let exact = BoundRow { mode: Mode::Exact, free: 0, blocks: [(1, 2)].into(), ..BoundRow::new(2) };
        let parent: adapter::Write = bound::parent_row(&group, &exact).unwrap().into();
        let block = BlockRow { spent: 2, headroom: 0, lease_until: i64::MIN, lent_under: 2 };
        let put: adapter::Write = bound::block_row(&group, 1, &block).unwrap().into();
        let end = |owner| adapter::Write::Delete {
            table: bound::bound_blocks_table().table, key: group.block_key(owner),
            valid: adapter::DeleteValidTime::All, units: BTreeSet::new(),
        };
        let cut = Cut { basis: Basis::new([1; 16], 7), system_time: Timestamp(100) };
        let effects = reclaim_effects(&[put.clone(), end(0), parent.clone(), end(2)], cut).unwrap();
        let Some(Effect::Put { cells, .. }) = effects.first() else { panic!() };
        assert_eq!(cells.get("_id"), Some(&Value::Binary(group.block_key(1))));
        assert!(reclaim_effects(&[parent.clone(), parent.clone()], cut).is_err());
        assert!(reclaim_effects(&[parent.clone(), put.clone(), put], cut).is_err());
        assert!(reclaim_effects(&[parent.clone(), end(0), end(0)], cut).is_err());
        assert!(reclaim_effects(&[parent, end(1)], cut).is_err());
    }
}
