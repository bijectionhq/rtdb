//! The rows an escrowed bound is held in (SHARD-v2 R59): `sys.bounds`, the parent of each bound, `sys.bound_blocks`, each owner's
//! block of it, and `sys.bound_times`, the timeline of each bound over a `Period` table. The laws live in [`ledger`] and
//! [`timeline`]; this module names the rows and their columns.
//!
//! A bound is a bounded total's index at one scope group ([`BoundKey`]): the values of the bound's `scope` columns in a row. The
//! quantity it holds is that of the stored rows of the group: a row past its expiry counts until the sweep removes it.
//!
//! - **The parent row** (`sys.bounds`) is keyed by the bound and holds `max`, `free`, `debt`, owner credits and outstanding blocks. Its
//!   table is placed by its key's place, so the key's cell names its owner. A bound's identity starts with its table's prefix
//!   ([`table_prefix`]) and its generation's ([`generation_prefix`]).
//! - **A block row** (`sys.bound_blocks`) is keyed by the bound at a logical place naming its owner, the shard whose rows spend it. It is shard-local: it
//!   lies at the shard its `owner` column names, which writes it in the same commit as the spend that moved it, and no placement
//!   routes it. At one owner (N = 1) the parent and the block lie together at `Home`, and every movement is a local write.
//! - **A timeline row** (`sys.bound_times`) is one node of the tree a bound over a `Period` table is held in, at `Home`. Such a bound
//!   has no parent and no block: the quantity varies over valid time, and every charge reads the tree.
//!
//! None of these tables is defined, dropped or written by a submission: the commit judge alone writes them.
//!
//! A bound lives exactly as long as the definition that declares it, and its **generation** is the log position of the define that
//! began it ([`crate::model::Defined::bounds`]). The generation is part of the identity of every row above ([`LedgerKey`]), so a
//! bound declared again never reads what an earlier declaration left. A definition commit that ends a bound writes one row of
//! `sys.bound_ends` naming the ended generation and deletes nothing. The writer later deletes the generation's rows in pages
//! ([`crate::submit::Mutation::ReclaimBounds`]), its end row with the last of them. A block row exists exactly while its
//! parent lists its owner (the judge deletes a block it empties), so the parent names every block there is. An account that
//! holds nothing has no row either, once no lease counts on its headroom.
//!
//! A bound that begins on a table with rows is **seeded** first. The stage that prepares its index begins the generation and one row
//! of `sys.bound_seeds`, which records how far, in storage key order, the ledger counts the table's rows ([`SeedRow`]). The writer
//! counts the rest in pages ([`crate::submit::Mutation::SeedBound`]), and a write to a row already counted moves the ledger in its
//! own commit. The ledger therefore holds exactly the quantity of the rows up to that key. It refuses nothing until a define declares
//! the bound, and that define is refused while any row is uncounted.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod account;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound_key;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod bound_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod exposure;
pub mod ledger;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scope;
pub mod timeline;

use std::collections::BTreeSet;

use ledger::{BlockRow, BoundRow, Mode, decode_blocks, encode_blocks};
use rtdb_value::scope::BoundAuthority;
use rtdb_value::place::row_key;
use sha2::{Digest as _, Sha256};

pub use bound_key::BoundKey;

use crate::{
    client_write::gate::Owner,
    judge::own_write::OwnTable,
    model::{ColumnDef, ColumnType, IndexDef, IndexKind, PLACE, PlaceBy, Row, StagedIndex, TableDef, TableName, TotalBound, ValidTime, Value},
    submit::{BoundGroup, Mutation, Predecessor, Refusal, Submit, SubmitSite},
};

/// The logical place both tables key their rows at.
pub const BOUND_PLACE: &[u8] = b"bound";

pub(crate) const PARENTS: &str = "bounds";
pub(crate) const BLOCKS: &str = "bound_blocks";
pub(crate) const TIMES: &str = "bound_times";
pub(crate) const ENDS: &str = "bound_ends";
pub(crate) const SEEDS: &str = "bound_seeds";

fn table(name: &str) -> TableName { TableName { schema: "sys".to_owned(), name: name.to_owned() } }

fn column(name: &str, ty: ColumnType) -> ColumnDef { ColumnDef { name: name.to_owned(), ty, nullable: false, backfill: None } }

fn def(name: &str, columns: Vec<ColumnDef>) -> TableDef {
    TableDef { table: table(name), columns, indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false }
}

/// The parents of every bound.
pub fn bounds_table() -> TableDef {
    let mut def = def(PARENTS, vec![
        column("bound", ColumnType::Id),
        column("table", ColumnType::Utf8),
        column("index", ColumnType::Utf8),
        column("generation", ColumnType::Int64),
        column("scope", ColumnType::Binary),
        column("max", ColumnType::Int64),
        column("free", ColumnType::Int64),
        column("debt", ColumnType::Int64),
        column("blocks", ColumnType::Binary),
        column("credits", ColumnType::Binary),
        column("mode", ColumnType::Int64),
    ]);
    def.place_by = Some(PlaceBy::place());
    def
}

/// Whether this reference names the intrinsic parent table.
pub fn is_parent_table(table: &rtdb_value::id::TableRef) -> bool { table.schema == "sys" && table.table == PARENTS }

/// Every owner's block of every bound, each at the shard that owns it.
pub fn bound_blocks_table() -> TableDef {
    def(BLOCKS, vec![
        column("bound", ColumnType::Id),
        column("owner", ColumnType::Int64),
        column("spent", ColumnType::Int64),
        column("headroom", ColumnType::Int64),
        column("lease_until", ColumnType::Int64),
        column("lent_under", ColumnType::Int64),
    ])
}

/// Every node of every bound's timeline.
pub fn bound_times_table() -> TableDef {
    def(TIMES, vec![column("bound", ColumnType::Id), column("table", ColumnType::Utf8), column("node", ColumnType::Binary)])
}

/// The bound generations a definition ended, whose rows no judge reads again.
pub fn bound_ends_table() -> TableDef {
    def(ENDS, vec![
        column("bound", ColumnType::Id),
        column("table", ColumnType::Utf8),
        column("index", ColumnType::Utf8),
        column("generation", ColumnType::Int64),
    ])
}

/// How far each generation begun on a table with rows has counted them.
pub fn bound_seeds_table() -> TableDef {
    def(SEEDS, vec![
        column("bound", ColumnType::Id),
        column("table", ColumnType::Utf8),
        column("index", ColumnType::Utf8),
        column("generation", ColumnType::Int64),
        column("reached", ColumnType::Binary),
        column("whole", ColumnType::Int64),
    ])
}

/// The intrinsic tables bounds are held in.
pub fn ledger_tables() -> [TableDef; 5] {
    [bounds_table(), bound_blocks_table(), bound_times_table(), bound_ends_table(), bound_seeds_table()]
}

/// Whether `table` holds bounds, which only the commit judge writes.
pub fn is_bound_table(table: &TableName) -> bool {
    OwnTable::named(table).is_some_and(|own| own.owner() == Owner::Bounds)
}

/// How many leading bytes of a bound's identity name its table ([`table_prefix`]).
const TABLE_PREFIX: usize = 16;

/// The leading bytes of the identity of every bound of `table`: a digest of the table alone, so a table's parents are one key range.
pub fn table_prefix(table: &TableName) -> [u8; TABLE_PREFIX] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.typed.v1/bound-table\0");
    let name = table.to_string();
    digest.update((name.len() as u64).to_be_bytes());
    digest.update(name.as_bytes());
    let digest: [u8; 32] = digest.finalize().into();
    let mut prefix = [0; TABLE_PREFIX];
    prefix.copy_from_slice(&digest[..TABLE_PREFIX]);
    prefix
}

/// The bounded totals of `def`: each index name with its bound.
pub fn bounded(def: &TableDef) -> impl Iterator<Item = (&str, &TotalBound)> {
    def.indexes.iter().filter_map(|index| match &index.kind {
        IndexKind::Total { bound: Some(bound), .. } => Some((index.name.as_str(), bound)),
        _ => None,
    })
}

/// Validates the exact ordered group tuple against its declaring total.
pub(crate) fn valid_group(def: &TableDef, group: &BoundGroup) -> bool {
    def.table == group.table && bounded(def).any(|(name, bound)| name == group.index && scopes(def, bound, group))
}

/// Whether `group` lies in the bound `stage` is seeding on `def`. A writer may name it before the define that enforces it.
pub(crate) fn valid_seeded_group(def: &TableDef, stage: &StagedIndex, group: &BoundGroup) -> bool {
    def.table == group.table && stage.seed.is_some() && stage.index.name == group.index
        && stage.bound().is_some_and(|bound| scopes(def, bound, group))
}

fn scopes(def: &TableDef, bound: &TotalBound, group: &BoundGroup) -> bool {
    group.scope.len() == bound.scope.len() && bound.scope.iter().zip(&group.scope).all(|(name, value)| {
        def.column(name).is_some_and(|c| bound_step::scope_value_admitted(c.ty.admits(value), c.nullable, value.is_null()))
    })
}

/// The indexes of `next` that bound a total `current` does not.
pub fn beginning<'d>(next: &'d TableDef, current: &TableDef) -> impl Iterator<Item = (&'d IndexDef, &'d TotalBound)> {
    next.indexes.iter().filter_map(|index| index.bound().map(|bound| (index, bound)))
        .filter(move |(index, _)| !bounded(current).any(|(held, _)| held == index.name))
}

/// Fit groups must exist at the authenticated predecessor and survive the selected primary candidate unchanged.
pub fn require_fit_authority(submit: &Submit, authority: BoundAuthority) -> Result<(), Refusal> {
    if submit.fit_condition().is_none() {
        return Ok(());
    }
    if authority != BoundAuthority::Write {
        return Err(Refusal::Unauthorized.at(SubmitSite::Condition));
    }
    Ok(())
}

pub fn require_admitted_fit<V: Predecessor>(submit: &Submit, view: &V) -> Result<(), Refusal> {
    let Some(condition) = submit.fit_condition() else { return Ok(()) };
    let invalid = || Refusal::InvalidMutation { mutation: 0 }.at(SubmitSite::Condition);
    for group in condition.groups() {
        let def = &view.definition(&group.table)?.ok_or_else(invalid)?.def;
        if !valid_group(def, group) { return Err(invalid()); }
        let bound = bounded(def).find_map(|(name, bound)| (name == group.index).then_some(bound)).ok_or_else(invalid)?;
        for op in &submit.ops {
            if matches!(op, Mutation::DropTable { table, .. } if *table == group.table) {
                return Err(invalid());
            }
            if let Some(next) = op.definition().filter(|next| next.table == group.table)
                && !bounded(next).any(|(name, next_bound)| name == group.index && next_bound == bound)
            {
                return Err(invalid());
            }
        }
    }
    Ok(())
}

impl BoundGroup {
    /// Equal exactly for equal groups. `None` for a scope value no bound can group by.
    pub fn bound_key(&self) -> Option<BoundKey> {
        Some(BoundKey { table: self.table.clone(), index: self.index.clone(), scope: scope_bytes(&self.scope)? })
    }
}

/// The indexes of a table whose bounds a definition ends: every bounded index of `committed` (its definition before the batch) that
/// `next` (its definition after, `None` for a drop or a define anew) no longer bounds under the same sum and scope. A redefine that
/// only moves a bound's maximum ends nothing: the judge sets the maximum at the bound's next movement ([`BoundRow::set_max`]).
pub fn ending<'d>(committed: &'d TableDef, next: Option<&TableDef>) -> impl Iterator<Item = &'d str> {
    bounded(committed).filter(move |(index, bound)| {
        !next.is_some_and(|next| bounded(next).any(|(kept, now)| kept == *index && bound.evolves_to(now)))
    }).map(|(index, _)| index)
}

/// The keys at `place` of every ledger row of the generation `prefix` names, `[lo, hi)`. The longest identity is a timeline node's.
pub fn generation_range(place: &[u8], prefix: &[u8; GENERATION_PREFIX]) -> (Vec<u8>, Vec<u8>) {
    let above: Vec<u8> = prefix.iter().copied().chain([0xFF; 58 - GENERATION_PREFIX]).collect();
    (row_key(place, prefix), row_key(place, &above))
}

/// The key of the end row of the generation the ledger row of `table` at `key` belongs to. An end row belongs to its own.
/// `None` for a key no ledger row has.
pub fn end_key(table: &TableName, key: &[u8]) -> Option<Vec<u8>> {
    if !is_bound_table(table) { return None; }
    let (place, id) = rtdb_value::place::split_key(key)?;
    let kind = match table.name.as_str() {
        PARENTS => bound_step::LedgerTableKind::Parents,
        BLOCKS => bound_step::LedgerTableKind::Blocks,
        TIMES => bound_step::LedgerTableKind::Times,
        _ => bound_step::LedgerTableKind::EndsOrSeeds,
    };
    let valid = bound_step::ledger_end_key_valid(kind, place == BOUND_PLACE, place.len(), id.len());
    id.get(..GENERATION_PREFIX).filter(|_| valid).map(|generation| row_key(BOUND_PLACE, generation))
}

/// The generation an end row's key names.
pub fn ended_generation(key: &[u8]) -> Option<[u8; GENERATION_PREFIX]> {
    let (place, id) = rtdb_value::place::split_key(key)?;
    if place != BOUND_PLACE { return None; }
    id.try_into().ok()
}

/// The values of `bound`'s scope columns in `row`, in their declared order: the scope group `row` lies in, which names the bound in
/// a capacity refusal ([`crate::submit::Capacity`]).
pub fn scope_values(bound: &TotalBound, row: &Row) -> Vec<Value> {
    bound.scope.iter().map(|name| match name.as_str() {
        PLACE => Value::Binary(row.place.clone()),
        name => row.columns.get(name).cloned().unwrap_or(Value::Null),
    }).collect()
}

impl BoundKey {
    pub fn canonical_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        for field in [self.table.schema.as_bytes(), self.table.name.as_bytes(), self.index.as_bytes(), &self.scope] {
            bytes.extend((field.len() as u64).to_be_bytes());
            bytes.extend(field);
        }
        bytes
    }

    /// The bound `bound` (index `index` of `table`) puts `row` in.
    pub fn of(table: &TableName, index: &str, bound: &TotalBound, row: &Row) -> Option<Self> {
        Some(Self { table: table.clone(), index: index.to_owned(), scope: scope_bytes(&scope_values(bound, row))? })
    }

    /// This bound as the define at log position `generation` began it.
    pub fn begun(self, generation: u64) -> LedgerKey { LedgerKey { bound: self, generation } }
}

/// How many bytes of a bound's identity name its generation ([`generation_prefix`]).
pub const GENERATION_PREFIX: usize = 32;

/// A bound's identity: its table's prefix, a digest of its index and generation, then a digest of its whole key.
pub type BoundId = [u8; 48];

/// The leading bytes of the identity of every group of the bound `index` of `table` that the define at `generation` began. In each
/// ledger table the rows of one generation at one place are one key range.
pub fn generation_prefix(table: &TableName, index: &str, generation: u64) -> [u8; GENERATION_PREFIX] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.typed.v1/bound-generation\0");
    digest.update(generation.to_be_bytes());
    for part in [table.to_string().as_bytes(), index.as_bytes()] {
        digest.update((part.len() as u64).to_be_bytes());
        digest.update(part);
    }
    let digest: [u8; 32] = digest.finalize().into();
    let mut prefix = [0; GENERATION_PREFIX];
    prefix[..TABLE_PREFIX].copy_from_slice(&table_prefix(table));
    prefix[TABLE_PREFIX..].copy_from_slice(&digest[..GENERATION_PREFIX - TABLE_PREFIX]);
    prefix
}

/// One generation of a bound: what its ledger rows are keyed by.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct LedgerKey {
    pub bound: BoundKey,
    /// The log position of the define that began the bound.
    pub generation: u64,
}

impl LedgerKey {
    pub fn id(&self) -> BoundId {
        let Self { bound: BoundKey { table, index, scope }, generation } = self;
        let mut digest = Sha256::new();
        digest.update(b"rtdb.typed.v1/bound\0");
        digest.update(generation.to_be_bytes());
        for part in [table.to_string().as_bytes(), index.as_bytes(), scope] {
            digest.update((part.len() as u64).to_be_bytes());
            digest.update(part);
        }
        let digest: [u8; 32] = digest.finalize().into();
        let mut id = [0; 48];
        id[..GENERATION_PREFIX].copy_from_slice(&generation_prefix(table, index, *generation));
        id[GENERATION_PREFIX..].copy_from_slice(&digest[..48 - GENERATION_PREFIX]);
        id
    }

    /// The storage key of the bound's parent row.
    pub fn parent_key(&self) -> Vec<u8> { parent_key_of(&self.id()) }

    /// The storage key of `owner`'s block row: its logical place is the owner, so the key names the shard the row lies at.
    pub fn block_key(&self, owner: u64) -> Vec<u8> { block_key_of(&self.id(), owner) }

    /// The storage key of the timeline node at `place`: the group, then the range of time.
    pub fn time_key(&self, place: timeline::Place) -> Vec<u8> { row_key(BOUND_PLACE, &self.time_id(place)) }

    fn time_id(&self, place: timeline::Place) -> Vec<u8> { [self.id().as_slice(), &place.to_bytes()].concat() }
}

/// The storage key of the parent row of the bound whose identity is `id`.
pub fn parent_key_of(id: &BoundId) -> Vec<u8> { row_key(BOUND_PLACE, id) }

/// The storage key of `owner`'s block row of the bound whose identity is `id`.
pub fn block_key_of(id: &BoundId, owner: u64) -> Vec<u8> { row_key(&owner.to_be_bytes(), id) }

/// The scope group's bytes: the scope columns' values in declared order. `None` for a type a total cannot group by.
pub(crate) fn scope_bytes(values: &[Value]) -> Option<Vec<u8>> {
    scope::bytes(values, &|value: &crate::model::F64| value.0.to_bits())
}

fn int(value: u64) -> Option<Value> { Some(Value::Int64(i64::try_from(value).ok()?)) }

fn read_int(row: &Row, column: &str) -> Option<u64> {
    match row.columns.get(column) {
        Some(Value::Int64(value)) => u64::try_from(*value).ok(),
        _ => None,
    }
}

/// A row that the judge puts in a ledger. Only this module makes one, so it lies in the table of its kind and names no erasure
/// unit. The check of a sweep admits a put on that ground alone.
#[derive(Clone, Debug)]
pub struct LedgerPut { table: OwnTable, row: Row }

impl LedgerPut {
    fn new(table: OwnTable, place: &[u8], id: Vec<u8>, columns: Vec<(&str, Value)>) -> Self {
        Self { table, row: Row {
            id,
            place: place.to_vec(),
            units: BTreeSet::new(),
            valid: ValidTime::ALWAYS,
            expires: None,
            columns: columns.into_iter().map(|(name, value)| (name.to_owned(), value)).collect(),
        } }
    }

    pub(crate) fn into_parts(self) -> (OwnTable, Row) { (self.table, self.row) }
    pub fn into_row(self) -> Row { self.row }
}

/// The parent row of `key` holding `bound`.
pub fn parent_row(key: &LedgerKey, bound: &BoundRow) -> Option<LedgerPut> {
    Some(LedgerPut::new(OwnTable::Parents, BOUND_PLACE, key.id().to_vec(), vec![
        ("bound", Value::Id(key.id().to_vec())),
        ("table", Value::Utf8(key.bound.table.to_string())),
        ("index", Value::Utf8(key.bound.index.clone())),
        ("generation", int(key.generation)?),
        ("scope", Value::Binary(key.bound.scope.clone())),
        ("max", int(bound.max)?),
        ("free", int(bound.free)?),
        ("debt", int(bound.debt)?),
        ("blocks", Value::Binary(encode_blocks(&bound.blocks))),
        ("credits", Value::Binary(encode_blocks(&bound.credits))),
        ("mode", Value::Int64(bound_step::parent_mode_to_i64(match bound.mode {
            Mode::Lending => bound_step::ParentModeTag::Lending,
            Mode::Exact => bound_step::ParentModeTag::Exact,
        }))),
    ]))
}

fn read_binary_blocks(row: &Row, column: &str) -> Option<std::collections::BTreeMap<u64, u64>> {
    match row.columns.get(column) {
        Some(Value::Binary(bytes)) => decode_blocks(bytes),
        _ => None,
    }
}

fn decode_parent_mode(row: &Row) -> Option<(Mode, bound_step::ParentModeTag)> {
    let Some(Value::Int64(raw)) = row.columns.get("mode") else { return None };
    match bound_step::parent_mode_from_i64(*raw)? {
        bound_step::ParentModeTag::Lending => Some((Mode::Lending, bound_step::ParentModeTag::Lending)),
        bound_step::ParentModeTag::Exact => Some((Mode::Exact, bound_step::ParentModeTag::Exact)),
    }
}

/// The parent a stored row holds, `None` for a row that is not one.
pub fn read_parent(row: &Row) -> Option<BoundRow> {
    let blocks = read_binary_blocks(row, "blocks")?;
    let credits = read_binary_blocks(row, "credits")?;
    if !credits.values().all(|&credit| bound_step::parent_credit_within_limit(credit)) { return None; }
    let (mode, tag) = decode_parent_mode(row)?;
    let overlap = credits.keys().any(|owner| blocks.contains_key(owner));
    let key = read_parent_key(row)?;
    if !bound_step::parent_exact_disjoint_ok(tag, overlap)
        || !bound_step::bound_row_identity_matches(row.key() == key.parent_key(), block_bound(row) == Some(key.id()))
    {
        return None;
    }
    let parent = BoundRow { mode, max: read_int(row, "max")?, free: read_int(row, "free")?, debt: read_int(row, "debt")?, credits, blocks };
    parent.accounts()?.conserved().then_some(parent)
}

/// The bound a stored parent row is the parent of, `None` for a row that is not one.
pub fn read_parent_key(row: &Row) -> Option<LedgerKey> {
    let (Some(Value::Utf8(table)), Some(Value::Utf8(index)), Some(Value::Binary(scope))) =
        (row.columns.get("table"), row.columns.get("index"), row.columns.get("scope")) else { return None };
    let (schema, name) = table.split_once('.')?;
    let table = TableName { schema: schema.to_owned(), name: name.to_owned() };
    Some(BoundKey { table, index: index.clone(), scope: scope.clone() }.begun(read_int(row, "generation")?))
}

/// The bound identity a stored block row names, `None` for a row that is not one.
pub fn block_bound(row: &Row) -> Option<BoundId> {
    match row.columns.get("bound") {
        Some(Value::Id(id)) => id.as_slice().try_into().ok(),
        _ => None,
    }
}

/// Every ledger row carries the originating table's prefix at the head of its `bound` column.
pub fn ledger_table_prefix(row: &Row) -> Option<[u8; TABLE_PREFIX]> {
    let Some(Value::Id(id)) = row.columns.get("bound") else { return None };
    id.get(..TABLE_PREFIX)?.try_into().ok()
}

/// The timeline node of `key` at `place`.
pub fn time_row(key: &LedgerKey, place: timeline::Place, node: &timeline::Node) -> LedgerPut {
    LedgerPut::new(OwnTable::Times, BOUND_PLACE, key.time_id(place), vec![
        ("bound", Value::Id(key.id().to_vec())),
        ("table", Value::Utf8(key.bound.table.to_string())),
        ("node", Value::Binary(node.encode())),
    ])
}

/// The node of `key`'s timeline a stored row holds at `place`, `None` for a row that is not it.
pub fn read_time(key: &LedgerKey, place: timeline::Place, row: &Row) -> Option<timeline::Node> {
    let Some(Value::Binary(bytes)) = row.columns.get("node") else { return None };
    if !bound_step::bound_row_identity_matches(row.key() == key.time_key(place), block_bound(row) == Some(key.id())) {
        return None;
    }
    timeline::Node::decode(place, bytes)
}

/// The record that a definition ended the generation of `table`'s bound `index` begun at `generation`.
pub fn end_row(table: &TableName, index: &str, generation: u64) -> Option<LedgerPut> {
    let prefix = generation_prefix(table, index, generation).to_vec();
    Some(LedgerPut::new(OwnTable::Ends, BOUND_PLACE, prefix.clone(), vec![
        ("bound", Value::Id(prefix)),
        ("table", Value::Utf8(table.to_string())),
        ("index", Value::Utf8(index.to_owned())),
        ("generation", int(generation)?),
    ]))
}

/// How far a generation begun on a table with rows has counted them: every stored row whose storage key is at most `reached`, or
/// every row of the table once `whole`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SeedRow {
    pub table: TableName,
    pub index: String,
    pub generation: u64,
    pub reached: Option<Vec<u8>>,
    pub whole: bool,
}

impl SeedRow {
    /// Whether the ledger counts the row at storage key `key`.
    pub fn counts(&self, key: &[u8]) -> bool {
        bound_step::seed_counts_key(self.whole, self.reached.is_some(), self.reached.as_deref().is_some_and(|r| key <= r))
    }

    pub fn key(&self) -> Vec<u8> { seed_key(&self.table, &self.index, self.generation) }

    /// `None` for a generation no row can name.
    pub fn row(&self) -> Option<LedgerPut> {
        let prefix = generation_prefix(&self.table, &self.index, self.generation).to_vec();
        Some(LedgerPut::new(OwnTable::Seeds, BOUND_PLACE, prefix.clone(), vec![
            ("bound", Value::Id(prefix)),
            ("table", Value::Utf8(self.table.to_string())),
            ("index", Value::Utf8(self.index.clone())),
            ("generation", int(self.generation)?),
            // No storage key is empty.
            ("reached", Value::Binary(self.reached.clone().unwrap_or_default())),
            ("whole", Value::Int64(self.whole.into())),
        ]))
    }

    /// The seed a stored row holds, `None` for a row that is not one.
    pub fn read(row: &Row) -> Option<Self> {
        let (Some(Value::Utf8(table)), Some(Value::Utf8(index)), Some(Value::Binary(reached))) =
            (row.columns.get("table"), row.columns.get("index"), row.columns.get("reached")) else { return None };
        let seed = Self {
            table: TableName::try_from(table.clone()).ok()?, index: index.clone(), generation: read_int(row, "generation")?,
            reached: (!reached.is_empty()).then(|| reached.clone()),
            whole: bound_step::seed_whole_from_u64(read_int(row, "whole")?)?,
        };
        (row.key() == seed.key()).then_some(seed)
    }
}

/// The storage key of the seed row of `table`'s bound `index` begun at `generation`.
pub fn seed_key(table: &TableName, index: &str, generation: u64) -> Vec<u8> {
    row_key(BOUND_PLACE, &generation_prefix(table, index, generation))
}

/// `owner`'s block row of `key` holding `block`.
pub fn block_row(key: &LedgerKey, owner: u64, block: &BlockRow) -> Option<LedgerPut> {
    Some(LedgerPut::new(OwnTable::Blocks, &owner.to_be_bytes(), key.id().to_vec(), vec![
        ("bound", Value::Id(key.id().to_vec())),
        ("owner", int(owner)?),
        ("spent", int(block.spent)?),
        ("headroom", int(block.headroom)?),
        ("lease_until", Value::Int64(block.lease_until)),
        ("lent_under", int(block.lent_under)?),
    ]))
}

/// The block a stored row holds, `None` for a row that is not one.
pub fn read_block(row: &Row) -> Option<BlockRow> {
    let lease_until = match row.columns.get("lease_until") {
        Some(Value::Int64(at)) => *at,
        _ => return None,
    };
    Some(BlockRow {
        spent: read_int(row, "spent")?, headroom: read_int(row, "headroom")?, lease_until, lent_under: read_int(row, "lent_under")?,
    })
}

/// The owner a block row names: the shard it lies at.
pub fn block_owner(row: &Row) -> Option<u64> { read_int(row, "owner") }

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn key() -> LedgerKey {
        BoundKey { table: TableName::new("app", "seats").unwrap(), index: "by_label".into(), scope: b"[1]".to_vec() }.begun(4)
    }

    #[test]
    fn a_parent_and_a_block_round_trip_through_their_rows_and_conform_to_their_tables() {
        for mode in [Mode::Lending, Mode::Exact] {
            let bound = BoundRow { mode, max: 10, free: 4, debt: 0, credits: BTreeMap::new(), blocks: BTreeMap::from([(0, 6)]) };
            let parent = parent_row(&key(), &bound).unwrap().into_row();
            parent.conforms(&bounds_table()).expect("a parent row conforms");
            assert_eq!(read_parent(&parent), Some(bound));
            assert_eq!(read_parent_key(&parent), Some(key()));
        }
        let block = BlockRow { spent: 5, headroom: 1, lease_until: 99, lent_under: 10 };
        let stored = block_row(&key(), 3, &block).unwrap().into_row();
        stored.conforms(&bound_blocks_table()).expect("a block row conforms");
        assert_eq!((read_block(&stored), block_owner(&stored), block_bound(&stored)), (Some(block), Some(3), Some(key().id())));
        assert_ne!(key().block_key(3), key().block_key(4), "each owner has its own block");
        assert_ne!(key().parent_key(), key().block_key(0));
        assert_eq!(stored.key(), key().block_key(3));
    }

    #[test]
    fn a_declared_total_parent_refuses_truncated_credits_and_unknown_modes() {
        let parent = parent_row(&key(), &BoundRow::new(10)).unwrap().into_row();
        assert_eq!(parent.columns.get("credits"), Some(&Value::Binary(vec![1])));

        let mut outstanding = parent.clone();
        let mut truncated = vec![1];
        truncated.extend_from_slice(&0u64.to_le_bytes());
        outstanding.columns.insert("credits".into(), Value::Binary(truncated));
        assert_eq!(read_parent(&outstanding), None);

        let mut closed = parent;
        closed.columns.insert("mode".into(), Value::Int64(2));
        assert_eq!(read_parent(&closed), None);
    }

    #[test]
    fn a_generations_rows_share_one_prefix_and_a_definition_ends_the_bounds_it_no_longer_declares() {
        let seats = key().bound.table;
        let prefix = generation_prefix(&seats, "by_label", 4);
        let later = key().bound.begun(5);
        assert!(key().id().starts_with(&prefix) && !later.id().starts_with(&prefix), "a bound begun again shares no row");
        assert_eq!(ledger_table_prefix(&end_row(&seats, "by_label", 4).unwrap().into_row()), Some(table_prefix(&seats)));
        end_row(&seats, "by_label", 4).unwrap().into_row().conforms(&bound_ends_table()).expect("an end conforms");
        let node = timeline::Node::Leaf(vec![timeline::Point { at: timeline::At::new(3), change: 1 }]);
        let stored = time_row(&key(), timeline::Place::ROOT, &node).into_row();
        stored.conforms(&bound_times_table()).expect("a timeline row conforms");
        assert_eq!(read_time(&key(), timeline::Place::ROOT, &stored), Some(node));
        assert_eq!(read_time(&later, timeline::Place::ROOT, &stored), None);
        let total = |bound: Option<TotalBound>| crate::model::IndexDef {
            name: "by_label".into(),
            kind: IndexKind::Total {
                group_by: vec!["label".into()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(),
                on_expire: Default::default(), bound,
            },
        };
        let with = |bound: Option<TotalBound>| TableDef {
            table: seats.clone(), columns: Vec::new(), indexes: vec![total(bound)], valid_mode: false.into(), expires: false, place_by: None,
            domain: None,
            rewind_exempt: false,
        };
        let bound = |max, scope: &[&str]| Some(TotalBound::new(String::new(), max, scope.iter().map(|name| (*name).to_owned()).collect()));
        let committed = with(bound(10, &["label"]));
        assert_eq!(ending(&committed, None).collect::<Vec<_>>(), ["by_label"], "a drop ends every bound");
        assert_eq!(ending(&committed, Some(&with(None))).collect::<Vec<_>>(), ["by_label"], "a redefine that lifts the bound ends it");
        let dropped = TableDef { indexes: Vec::new(), ..committed.clone() };
        assert_eq!(ending(&committed, Some(&dropped)).collect::<Vec<_>>(), ["by_label"], "so does one that drops its index");
        assert_eq!(ending(&committed, Some(&with(bound(3, &["label"])))).count(), 0, "moving the maximum ends nothing");
        assert_eq!(ending(&with(None), None).count(), 0, "an unbounded table holds no bound");
    }

    #[test]
    fn scope_bytes_keep_the_stored_layout_and_reflect_typed_equality() {
        let float = |x| Value::Float64(crate::model::F64(x));
        let samples = [
            Value::Null, Value::Bool(false), Value::Bool(true), Value::Int64(-1), Value::Int64(1), Value::Timestamp(1),
            float(-0.0), float(0.0), float(f64::INFINITY), float(f64::NAN), float(f64::from_bits(0xfff0_0000_0000_0001)),
            Value::Utf8("a".into()), Value::Binary(b"a".to_vec()), Value::Id(b"a".to_vec()), Value::Utf8(String::new()),
        ];
        assert_eq!(scope_bytes(&[]).unwrap(), bincode::serialize(&Vec::<Value>::new()).unwrap());
        for x in &samples {
            for y in &samples {
                let pair = [x.clone(), y.clone()];
                let identities: Vec<_> = pair.iter().map(Value::identity).collect();
                assert_eq!(scope_bytes(&pair).unwrap(), bincode::serialize(&identities).unwrap());
                assert_eq!(scope_bytes(&pair[..1]) == scope_bytes(&pair[1..]), x == y);
            }
        }
        assert!(scope_bytes(&[Value::Int64(1), Value::List(vec![Value::Int64(1)])]).is_none(), "no total groups by a list");
    }

    #[test]
    fn each_scope_group_is_its_own_bound() {
        let def = TotalBound::new(String::new(), 3, vec!["label".into()]);
        let mut row = LedgerPut::new(OwnTable::Parents, BOUND_PLACE, b"r".to_vec(), vec![("label", Value::Int64(1))]).into_row();
        let seats = key().bound.table;
        let id = |def: &TotalBound, row: &Row| BoundKey::of(&seats, "by_label", def, row).unwrap().begun(4).id();
        let one = id(&def, &row);
        row.columns.insert("label".into(), Value::Int64(2));
        assert_ne!(one, id(&def, &row));
        let whole = TotalBound { scope: Vec::new(), ..def };
        let two = id(&whole, &row);
        row.columns.insert("label".into(), Value::Int64(1));
        assert_eq!(two, id(&whole, &row), "an empty scope is one bound over the whole total");
    }
}
