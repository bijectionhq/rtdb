//! The rows an escrowed bound is held in (SHARD-v2 R59): `sys.bounds`, the parent of each bound, and `sys.bound_blocks`, each
//! owner's block of it. The law lives in [`rtdb_budget::escrow::bound`]; this module names the rows and their columns.
//!
//! A bound is a bounded total's index at one scope group ([`BoundKey`]): the values of the bound's `scope` columns in a row.
//!
//! - **The parent row** (`sys.bounds`) is keyed by the bound and holds `max`, `free`, `debt` and every owner's outstanding block. Its
//!   table is placed by its key's place, so the key's cell names its owner. A bound's identity starts with its table's prefix
//!   ([`table_prefix`]), so every parent of a table is one key range ([`parents_range`]).
//! - **A block row** (`sys.bound_blocks`) is keyed by the bound at a logical place naming its owner, the shard whose rows spend it. It is shard-local: it
//!   lies at the shard its `owner` column names, which writes it in the same commit as the spend that moved it, and no placement
//!   routes it. At one owner (N = 1) the parent and the block lie together at `Home`, and every movement is a local write.
//!
//! Neither table is defined, dropped or written by a submission: the commit judge alone writes them.
//!
//! A bound lives exactly as long as the definition that declares it. A drop of its table, a redefine that lifts it or drops its
//! index, deletes its parent and every block in the same definition commit ([`ending`]): each owner of the parent key range and
//! each block's holder folds its own deletes. A block row exists exactly while its
//! parent lists its owner (the judge deletes a block it empties), so the parent names every block there is. A table defined anew
//! therefore starts every bound unlent: no row of an earlier generation is left to be read as one of its own.

use std::collections::BTreeSet;

use rtdb_budget::escrow::bound::{BlockRow, BoundRow, Mode, decode_blocks, decode_owners, encode_blocks, encode_owners};
use rtdb_value::labels::BoundAuthority;
use rtdb_value::place::row_key;
use sha2::{Digest as _, Sha256};

use crate::{
    filter::{Column, Filter, Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, IndexKind, PLACE, PlaceBy, Row, TableDef, TableName, TotalBound, ValidTime, Value},
    submit::{BoundGroup, Mutation, Predecessor, Refusal, Submit, SubmitSite},
};

/// The logical place both tables key their rows at.
pub const BOUND_PLACE: &[u8] = b"bound";

fn table(name: &str) -> TableName { TableName { schema: "sys".to_owned(), name: name.to_owned() } }

fn column(name: &str, ty: ColumnType) -> ColumnDef { ColumnDef { name: name.to_owned(), ty, nullable: false, backfill: None } }

fn def(name: &str, columns: Vec<ColumnDef>) -> TableDef {
    TableDef { table: table(name), columns, indexes: Vec::new(), valid_time: false, expires: false, place_by: None }
}

/// The parents of every bound.
pub fn bounds_table() -> TableDef {
    let mut def = def("bounds", vec![
        column("bound", ColumnType::Id),
        column("table", ColumnType::Utf8),
        column("index", ColumnType::Utf8),
        column("scope", ColumnType::Binary),
        column("max", ColumnType::Int64),
        column("free", ColumnType::Int64),
        column("debt", ColumnType::Int64),
        column("blocks", ColumnType::Binary),
        column("asked", ColumnType::Binary),
        column("mode", ColumnType::Int64),
        column("external_accounts", ColumnType::Binary),
    ]);
    def.place_by = Some(PlaceBy::place());
    def
}

/// Whether this reference names the intrinsic parent table.
pub fn is_parent_table(table: &rtdb_value::id::TableRef) -> bool { table.schema == "sys" && table.table == "bounds" }

/// Every owner's block of every bound, each at the shard that owns it.
pub fn bound_blocks_table() -> TableDef {
    def("bound_blocks", vec![
        column("bound", ColumnType::Id),
        column("owner", ColumnType::Int64),
        column("spent", ColumnType::Int64),
        column("headroom", ColumnType::Int64),
        column("lease_until", ColumnType::Int64),
        column("lent_under", ColumnType::Int64),
    ])
}

/// Home's reverse index from an exact fence-owned block to its owning parent row.
pub fn fence_blocks_table() -> TableDef {
    def("fence_blocks", vec![column("parent", ColumnType::Id)])
}

pub fn is_fence_blocks_table(table: &TableName) -> bool { table.schema == "sys" && table.name == "fence_blocks" }

/// Whether `table` holds bounds, which only the commit judge writes.
pub fn is_bound_table(table: &TableName) -> bool {
    *table == bounds_table().table || *table == bound_blocks_table().table
}

pub fn fence_block_prefix(namespace: crate::fence::FenceNamespace, suffix: &[u8]) -> Vec<u8> {
    let id = [namespace.0.as_slice(), suffix].concat();
    row_key(BOUND_PLACE, &id)
}

fn fence_block_id(block: &crate::escrow::BlockKey) -> Vec<u8> {
    let owner = &block.owner;
    [owner.namespace.as_slice(), &owner.fence, &owner.incarnation, &block.canonical_bytes()].concat()
}

pub fn fence_block_row(block: &crate::escrow::BlockKey, parent: &BoundKey) -> Row {
    row(BOUND_PLACE, fence_block_id(block), vec![("parent", Value::Id(parent.id().to_vec()))])
}

pub fn fence_block_key(block: &crate::escrow::BlockKey) -> Vec<u8> {
    row_key(BOUND_PLACE, &fence_block_id(block))
}

pub fn fence_block_of_key(key: &[u8]) -> Option<crate::escrow::BlockKey> {
    const OWNER_PREFIX_LEN: usize = 32 + 32 + 24;
    let (place, id) = rtdb_value::place::split_key(key)?;
    let block = crate::escrow::BlockKey::from_canonical_bytes(id.get(OWNER_PREFIX_LEN..)?)?;
    (place == BOUND_PLACE && id == fence_block_id(&block)).then_some(block)
}

pub fn read_fence_block(row: &Row) -> Option<(crate::escrow::BlockKey, [u8; 32])> {
    let block = fence_block_of_key(&row.key())?;
    let Some(Value::Id(parent)) = row.columns.get("parent") else { return None };
    Some((block, parent.as_slice().try_into().ok()?))
}

/// A bound the shard runtime holds over a quantity no table declares (SHARD-v2 R59): volatile, its spends are admissions an owner
/// makes in memory, and only the system `Xact`s that move its blocks ([`crate::submit::SystemOrigin`]) commit its rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
pub enum RuntimeBound {
    /// The database's quota `U`: the bytes its writers hold unpublished.
    UnpublishedBytes,
}

impl RuntimeBound {
    /// Every runtime bound.
    pub const ALL: [Self; 1] = [Self::UnpublishedBytes];

    /// The bound's key: the runtime's own name under `sys`, one scope group.
    pub fn key(self) -> BoundKey {
        let index = match self {
            Self::UnpublishedBytes => "unpublished_bytes",
        };
        BoundKey { table: table(RUNTIME_TABLE), index: index.to_owned(), scope: Vec::new() }
    }

    /// The runtime bound `key` names, `None` for a declared total's.
    pub fn of(key: &BoundKey) -> Option<Self> { Self::ALL.into_iter().find(|bound| bound.key() == *key) }
}

/// The name runtime bounds are keyed under, in `sys`: no submission defines or writes a `sys` table.
const RUNTIME_TABLE: &str = "runtime";

/// How many leading bytes of a bound's identity name its table ([`table_prefix`]).
const TABLE_PREFIX: usize = 16;

/// The leading bytes of the identity of every bound of `table`: a digest of the table alone, so a table's parents are one key range.
pub fn table_prefix(table: &TableName) -> [u8; TABLE_PREFIX] {
    let mut digest = Sha256::new();
    digest.update(b"rtdb.typed.v1/bound-table\0");
    let name = table.to_string();
    digest.update((name.len() as u64).to_be_bytes());
    digest.update(name.as_bytes());
    let mut prefix = [0; TABLE_PREFIX];
    prefix.copy_from_slice(&digest.finalize()[..TABLE_PREFIX]);
    prefix
}

/// The key range of `sys.bounds` every parent of `table`'s bounds lies in, `[lo, hi)`: each parent's key is its identity at the
/// bounds' place, and every identity of `table` starts with its [`table_prefix`].
pub fn parents_range(table: &TableName) -> (Vec<u8>, Vec<u8>) {
    let prefix = table_prefix(table);
    let above: Vec<u8> = prefix.iter().copied().chain([0xFF; 33 - TABLE_PREFIX]).collect();
    (row_key(BOUND_PLACE, &prefix), row_key(BOUND_PLACE, &above))
}

/// Every parent of `table`'s bounds: the rows of `sys.bounds` whose identity starts with its [`table_prefix`].
pub fn parents_of(table: &TableName) -> Predicate {
    Predicate {
        table: bounds_table().table,
        places: BTreeSet::from([BOUND_PLACE.to_vec()]),
        families: BTreeSet::new(),
        valid: ValidSelect::All,
        filter: Some(Filter::Prefix { column: Column::Id, prefix: Value::Binary(table_prefix(table).to_vec()) }),
    }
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
    def.table == group.table && bounded(def).any(|(name, bound)| {
        name == group.index && group.scope.len() == bound.scope.len()
            && bound.scope.iter().zip(&group.scope).all(|(name, value)| {
                def.column(name).is_some_and(|column| column.ty.admits(value) || column.nullable && value.is_null())
            })
    })
}

/// Fit groups must exist at the authenticated predecessor and survive the selected primary candidate unchanged.
pub fn require_fit_authority(submit: &Submit, authority: BoundAuthority) -> Result<(), Refusal> {
    if submit.fit_condition().is_none() {
        return Ok(());
    }
    let admitted = match authority {
        BoundAuthority::Write => true,
        BoundAuthority::EscrowHold => matches!(submit.external_escrow(), Some(crate::escrow::Order::Reservation { .. })),
        BoundAuthority::None | BoundAuthority::EscrowRelease | BoundAuthority::EscrowOperator => false,
    };
    if !admitted {
        return Err(Refusal::ExternalEscrow(crate::escrow::Refusal::Unauthorized).at(SubmitSite::Condition));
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
    pub fn bound_key(&self) -> BoundKey {
        BoundKey { table: self.table.clone(), index: self.index.clone(), scope: scope_bytes(&self.scope) }
    }
}

/// Every table a definition or a drop of `submit`, in either arm, names: the tables whose bounds its commit may end, whose parents
/// the resolver reads whole before judging it.
pub fn defined_tables(submit: &crate::submit::Submit) -> BTreeSet<TableName> {
    submit.all_ops().filter_map(|op| match op {
        Mutation::Define(def) | Mutation::DefineGoverned { def, .. } | Mutation::DefineWithCoverage { def, .. } => Some(def.table.clone()),
        Mutation::DropTable { table, .. } => Some(table.clone()),
        _ => None,
    }).collect()
}

/// The indexes of a table whose bounds a definition ends: every bounded index of `committed` (its definition before the batch) that
/// `next` (its definition after, `None` for a drop or a define anew) no longer bounds under the same sum and scope. A redefine that
/// only moves a bound's maximum ends nothing: the judge sets the maximum at the bound's next movement ([`BoundRow::set_max`]).
pub fn ending<'d>(committed: &'d TableDef, next: Option<&TableDef>) -> impl Iterator<Item = &'d str> {
    bounded(committed).filter(move |(index, bound)| {
        !next.is_some_and(|next| bounded(next).any(|(kept, now)| kept == *index && bound.evolves_to(now)))
    }).map(|(index, _)| index)
}

/// The values of `bound`'s scope columns in `row`, in their declared order: the scope group `row` lies in, which names the bound in
/// a capacity refusal ([`crate::submit::Capacity`]).
pub fn scope_values(bound: &TotalBound, row: &Row) -> Vec<Value> {
    bound.scope.iter().map(|name| match name.as_str() {
        PLACE => Value::Binary(row.place.clone()),
        name => row.columns.get(name).cloned().unwrap_or(Value::Null),
    }).collect()
}

/// One bound: the bounded total `index` of `table` at one scope group, `scope` the encoded values of its scope columns.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct BoundKey {
    pub table: TableName,
    pub index: String,
    pub scope: Vec<u8>,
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
    pub fn of(table: &TableName, index: &str, bound: &TotalBound, row: &Row) -> Self {
        Self { table: table.clone(), index: index.to_owned(), scope: scope_bytes(&scope_values(bound, row)) }
    }

    /// The bound's identity: its table's prefix ([`table_prefix`]), then a digest of its table, index and scope group.
    pub fn id(&self) -> [u8; 32] {
        let mut digest = Sha256::new();
        digest.update(b"rtdb.typed.v1/bound\0");
        for part in [self.table.to_string().as_bytes(), self.index.as_bytes(), &self.scope] {
            digest.update((part.len() as u64).to_be_bytes());
            digest.update(part);
        }
        let mut id = [0; 32];
        id[..TABLE_PREFIX].copy_from_slice(&table_prefix(&self.table));
        id[TABLE_PREFIX..].copy_from_slice(&digest.finalize()[..32 - TABLE_PREFIX]);
        id
    }

    /// The storage key of the bound's parent row.
    pub fn parent_key(&self) -> Vec<u8> { parent_key_of(&self.id()) }

    /// The storage key of `owner`'s block row: its logical place is the owner, so the key names the shard the row lies at.
    pub fn block_key(&self, owner: u64) -> Vec<u8> { block_key_of(&self.id(), owner) }
}

/// The storage key of the parent row of the bound whose identity is `id`.
pub fn parent_key_of(id: &[u8; 32]) -> Vec<u8> { row_key(BOUND_PLACE, id) }

/// The storage key of `owner`'s block row of the bound whose identity is `id`.
pub fn block_key_of(id: &[u8; 32], owner: u64) -> Vec<u8> { row_key(&owner.to_be_bytes(), id) }

/// The shard a block row stored at `key` lies at: the owner its key's place names. `None` for a key that names no owner.
pub fn block_owner_of_key(key: &[u8]) -> Option<u64> {
    let (place, _) = rtdb_value::place::split_key(key)?;
    Some(u64::from_be_bytes(place.try_into().ok()?))
}

/// The scope group's bytes: the scope columns' values in declared order.
pub(crate) fn scope_bytes(values: &[Value]) -> Vec<u8> { serde_json::to_vec(values).expect("a typed value encodes") }

fn int(value: u64) -> Value { Value::Int64(i64::try_from(value).unwrap_or(i64::MAX)) }

fn read_int(row: &Row, column: &str) -> Option<u64> {
    match row.columns.get(column) {
        Some(Value::Int64(value)) => u64::try_from(*value).ok(),
        _ => None,
    }
}

fn row(place: &[u8], id: Vec<u8>, columns: Vec<(&str, Value)>) -> Row {
    Row {
        id,
        place: place.to_vec(),
        units: BTreeSet::new(),
        valid: ValidTime::ALWAYS,
        expires: None,
        columns: columns.into_iter().map(|(name, value)| (name.to_owned(), value)).collect(),
    }
}

/// The parent row of `key` holding `bound`.
pub fn parent_row(key: &BoundKey, bound: &BoundRow) -> Row {
    row(BOUND_PLACE, key.id().to_vec(), vec![
        ("bound", Value::Id(key.id().to_vec())),
        ("table", Value::Utf8(key.table.to_string())),
        ("index", Value::Utf8(key.index.clone())),
        ("scope", Value::Binary(key.scope.clone())),
        ("max", int(bound.max)),
        ("free", int(bound.free)),
        ("debt", int(bound.debt)),
        ("blocks", Value::Binary(encode_blocks(&bound.blocks))),
        ("asked", Value::Binary(encode_owners(&bound.asked))),
        ("mode", Value::Int64(match bound.mode { Mode::Lending => 0, Mode::Exact => 1, Mode::Closed => 2 })),
        ("external_accounts", Value::Binary(bound.external.encode())),
    ])
}

/// The parent a stored row holds, `None` for a row that is not one.
pub fn read_parent(row: &Row) -> Option<BoundRow> {
    let blocks = match row.columns.get("blocks") {
        Some(Value::Binary(bytes)) => decode_blocks(bytes)?,
        _ => return None,
    };
    let asked = match row.columns.get("asked") {
        Some(Value::Binary(bytes)) => decode_owners(bytes)?,
        _ => return None,
    };
    let mode = match row.columns.get("mode") {
        None | Some(Value::Null | Value::Int64(0)) if asked.is_empty() => Mode::Lending,
        None | Some(Value::Null | Value::Int64(0)) => Mode::Closed,
        Some(Value::Int64(1)) => Mode::Exact,
        Some(Value::Int64(2)) => Mode::Closed,
        _ => return None,
    };
    let external = match row.columns.get("external_accounts") {
        None | Some(Value::Null) => Default::default(),
        Some(Value::Binary(bytes)) => rtdb_budget::escrow::tenure::Accounts::decode(bytes)?,
        _ => return None,
    };
    let key = read_parent_key(row)?.canonical_bytes();
    if external.blocks().any(|block| block.grant.block.bound != key)
        || external.charges().any(|(block, _, _)| block.bound != key)
    {
        return None;
    }
    let parent = BoundRow { mode, external, max: read_int(row, "max")?, free: read_int(row, "free")?, debt: read_int(row, "debt")?, blocks, asked };
    parent.accounts()?.conserved().then_some(parent)
}

/// The bound a stored parent row is the parent of, `None` for a row that is not one.
pub fn read_parent_key(row: &Row) -> Option<BoundKey> {
    let (Some(Value::Utf8(table)), Some(Value::Utf8(index)), Some(Value::Binary(scope))) =
        (row.columns.get("table"), row.columns.get("index"), row.columns.get("scope")) else { return None };
    let (schema, name) = table.split_once('.')?;
    Some(BoundKey { table: TableName { schema: schema.to_owned(), name: name.to_owned() }, index: index.clone(), scope: scope.clone() })
}

/// The bound identity a stored block row names, `None` for a row that is not one.
pub fn block_bound(row: &Row) -> Option<[u8; 32]> {
    match row.columns.get("bound") {
        Some(Value::Id(id)) => id.as_slice().try_into().ok(),
        _ => None,
    }
}

/// `owner`'s block row of `key` holding `block`.
pub fn block_row(key: &BoundKey, owner: u64, block: &BlockRow) -> Row {
    row(&owner.to_be_bytes(), key.id().to_vec(), vec![
        ("bound", Value::Id(key.id().to_vec())),
        ("owner", int(owner)),
        ("spent", int(block.spent)),
        ("headroom", int(block.headroom)),
        ("lease_until", Value::Int64(block.lease_until)),
        ("lent_under", int(block.lent_under)),
    ])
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

    fn key() -> BoundKey { BoundKey { table: TableName::new("app", "seats").unwrap(), index: "by_label".into(), scope: b"[1]".to_vec() } }

    #[test]
    fn a_parent_and_a_block_round_trip_through_their_rows_and_conform_to_their_tables() {
        let bound = BoundRow { mode: Mode::Lending, external: Default::default(), max: 10, free: 4, debt: 0, blocks: BTreeMap::from([(0, 6)]), asked: BTreeSet::from([0]) };
        let parent = parent_row(&key(), &bound);
        parent.conforms(&bounds_table()).expect("a parent row conforms");
        assert_eq!(read_parent(&parent), Some(bound));
        assert_eq!(read_parent_key(&parent), Some(key()));
        let block = BlockRow { spent: 5, headroom: 1, lease_until: 99, lent_under: 10 };
        let stored = block_row(&key(), 3, &block);
        stored.conforms(&bound_blocks_table()).expect("a block row conforms");
        assert_eq!((read_block(&stored), block_owner(&stored), block_bound(&stored)), (Some(block), Some(3), Some(key().id())));
        assert_ne!(key().block_key(3), key().block_key(4), "each owner has its own block");
        assert_ne!(key().parent_key(), key().block_key(0));
        assert_eq!((block_owner_of_key(&key().block_key(3)), stored.key()), (Some(3), key().block_key(3)), "a block's key names the shard it lies at");
    }

    #[test]
    fn a_runtime_bound_is_keyed_under_no_table_a_client_can_define() {
        let runtime = RuntimeBound::UnpublishedBytes.key();
        assert_eq!(RuntimeBound::of(&runtime), Some(RuntimeBound::UnpublishedBytes));
        assert_eq!(runtime.table.schema, "sys");
        assert_eq!(RuntimeBound::of(&key()), None);
    }

    #[test]
    fn a_tables_parents_are_one_key_range_and_a_definition_ends_the_bounds_it_no_longer_declares() {
        let seats = key().table;
        let other = BoundKey { table: TableName::new("app", "other").unwrap(), ..key() };
        let (lo, hi) = parents_range(&seats);
        assert!(lo <= key().parent_key() && key().parent_key() < hi, "a parent lies in its table's range");
        assert!(!(lo <= other.parent_key() && other.parent_key() < hi), "and no other table's parent does");
        assert!(parents_of(&seats).matches(&parent_row(&key(), &BoundRow::new(1))));
        assert!(!parents_of(&seats).matches(&parent_row(&other, &BoundRow::new(1))));
        let total = |bound: Option<TotalBound>| crate::model::IndexDef {
            name: "by_label".into(),
            kind: IndexKind::Total {
                group_by: vec!["label".into()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(),
                on_expire: Default::default(), bound,
            },
        };
        let with = |bound: Option<TotalBound>| TableDef {
            table: seats.clone(), columns: Vec::new(), indexes: vec![total(bound)], valid_time: false, expires: false, place_by: None,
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
    fn each_scope_group_is_its_own_bound() {
        let def = TotalBound::new(String::new(), 3, vec!["label".into()]);
        let mut row = row(BOUND_PLACE, b"r".to_vec(), vec![("label", Value::Int64(1))]);
        let one = BoundKey::of(&key().table, "by_label", &def, &row);
        row.columns.insert("label".into(), Value::Int64(2));
        assert_ne!(one.id(), BoundKey::of(&key().table, "by_label", &def, &row).id());
        let whole = TotalBound { scope: Vec::new(), ..def };
        assert_eq!(BoundKey::of(&key().table, "by_label", &whole, &row).id(), {
            row.columns.insert("label".into(), Value::Int64(1));
            BoundKey::of(&key().table, "by_label", &whole, &row).id()
        }, "an empty scope is one bound over the whole total");
    }
}
