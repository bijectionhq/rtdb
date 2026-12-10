//! Typed declarations and rows as inputs to the shared index model.

use std::collections::BTreeMap;

use rtdb_index::{
    derive::{IndexTarget, ProjectableImage, signed},
    kept_total::{ErasedColumns, KeptTotal},
    projection::{Kind, Ordered, Projection, RowImage, SumColumn, VersionId},
    router::CommittedRouter,
    section::{SectionKey, Sign, SignedEntry},
};
use rtdb_value::{error::Result, index_key::{FieldValue, OrderedField, split_ordered_field}};
use sha2::{Digest, Sha256};

use crate::model::{ColumnDef, ColumnType, Defined, F64, IndexDef, IndexKind, OnExpire, Row, TableDef, Value};

/// The projection the typed store maintains for a declared or staged index.
pub fn projection(def: &TableDef, index: &IndexDef, added: &[ColumnDef]) -> Option<Projection> {
    let field = |name: &str| def.column(name).or_else(|| added.iter().find(|column| column.name == name));
    let (kind, filters, partitions, sums) = match &index.kind {
        IndexKind::Ordered { columns } => {
            let columns = columns.clone();
            let ordered = if ordered_slices(def) { Ordered::SlicedRows { columns } } else { Ordered::Rows { columns } };
            (Kind::Ordered(ordered), Vec::new(), Vec::new(), Vec::new())
        }
        IndexKind::Total { group_by, sums, keeps_erased, on_expire, .. } => {
            let group_by = group_by.clone();
            let ordered = match (on_expire, keeps_erased) {
                (OnExpire::Fold, keeps_erased) => Ordered::ExpiryFoldedTotal { group_by, keeps_erased: *keeps_erased },
                (OnExpire::Drop, true) => Ordered::KeptTotal { group_by },
                (OnExpire::Drop, false) => Ordered::Total { group_by },
            };
            let sums = sums.iter().map(|column| match field(column)?.ty {
                ColumnType::Int64 => Some(SumColumn::Int64(column.clone())),
                ColumnType::Decimal { precision, scale } => Some(SumColumn::Decimal { column: column.clone(), precision, scale }),
                _ => None,
            }).collect::<Option<_>>()?;
            (Kind::Ordered(ordered), Vec::new(), Vec::new(), sums)
        }
        IndexKind::Text { column, analyzer, filter_fields } =>
            (Kind::Text { column: column.clone(), analyzer: analyzer.0 }, filter_fields.clone(), Vec::new(), Vec::new()),
        IndexKind::Vector { column, filter_fields, model, router, .. } => {
            let ColumnType::Vector { dims } = &field(column)?.ty else { return None };
            let kind = Kind::Vector { column: column.clone(), dimensions: *dims, model: model.clone(), router: *router };
            (kind, filter_fields.clone(), Vec::new(), Vec::new())
        }
        IndexKind::Spatial { column, partition_fields } =>
            (Kind::Spatial { column: column.clone() }, Vec::new(), partition_fields.clone(), Vec::new()),
    };
    let backfills: Vec<_> = index.fields().filter_map(|name| {
        let value = field(name)?.backfill.as_ref()?;
        (*value != Value::Null).then_some((name, value))
    }).collect();
    let backfills = (!backfills.is_empty()).then(|| {
        let canonical = bincode::serialize(&backfills).expect("a typed backfill has a fixed serialization");
        Sha256::new_with_prefix(b"rtdb.index.v1/typed-backfills\0").chain_update(canonical).finalize().into()
    });
    Some(Projection { kind, filters, partitions, sums, backfills })
}

pub fn ordered_slices(def: &TableDef) -> bool { def.valid_time || def.expires }

/// Typed units cover every application column. Admission uses the same
/// projection shape that the erase path uses to construct a carry.
pub fn admit_kept_totals(def: &TableDef) -> rtdb_value::error::Result<()> {
    for (_, projection, _) in section_keys(def, 0) {
        if matches!(projection.kind, Kind::Ordered(Ordered::KeptTotal { .. } | Ordered::ExpiryFoldedTotal { .. })) {
            KeptTotal::admit(&projection, ErasedColumns::WholeRow)?;
        }
    }
    Ok(())
}

/// Every maintained index of `def`, by name, with its section key under the table's `generation`.
pub fn section_keys(def: &TableDef, generation: u64) -> impl Iterator<Item = (&str, Projection, SectionKey)> + '_ {
    let table = def.table.table_ref();
    def.indexes.iter().filter_map(move |index| {
        let projection = projection(def, index, &[])?;
        let key = SectionKey { table: table.clone(), identity: projection.identity(), generation };
        Some((index.name.as_str(), projection, key))
    })
}

/// Every index `defined` maintains, by name, with its section key under the table's `generation`: those its definition
/// declares, which reads seek, then those it stages (wave 46 I5), whose sections the writer derives from the stage on and
/// maintenance backfills before a define makes them read; one entry per projection.
pub fn maintained_keys(defined: &Defined, generation: u64) -> impl Iterator<Item = (&str, Projection, &[ColumnDef], SectionKey)> + '_ {
    let table = defined.def.table.table_ref();
    let mut seen = std::collections::BTreeSet::new();
    defined.def.indexes.iter().map(|index| (index, &[][..]))
        .chain(defined.staged.iter().map(|stage| (&stage.index, stage.added_columns.as_slice())))
        .filter_map(move |(index, added)| {
            let projection = projection(&defined.def, index, added)?;
            let key = SectionKey { table: table.clone(), identity: projection.identity(), generation };
            seen.insert(key.identity).then_some((index.name.as_str(), projection, added, key))
        })
}

/// Projections whose signed count transfers to a payload-free carry when an expired event ends.
pub fn expiry_fold_projections(defined: &Defined) -> impl Iterator<Item = [u8; 32]> + '_ {
    maintained_keys(defined, 0).filter_map(|(_, projection, _, section)| {
        matches!(projection.kind, Kind::Ordered(Ordered::ExpiryFoldedTotal { .. })).then_some(section.identity)
    })
}

/// The section key `def`'s index `name` is read under at `generation`, where the typed store maintains it.
pub fn section_key(def: &TableDef, name: &str, generation: u64) -> Option<SectionKey> {
    section_keys(def, generation).find(|(index, ..)| *index == name).map(|(.., key)| key)
}

pub(crate) fn ordered_value(key: &[u8]) -> Option<(Value, &[u8])> {
    let (field, rest) = split_ordered_field(key)?;
    let value = match field {
        OrderedField::Null => Value::Null,
        OrderedField::Bool(value) => Value::Bool(value),
        OrderedField::Int64(value) => Value::Int64(value),
        OrderedField::Float64(value) => Value::Float64(F64(value)),
        OrderedField::Utf8(value) => Value::Utf8(value),
        OrderedField::Binary(value) => Value::Binary(value),
        OrderedField::Timestamp(value) => Value::Timestamp(value),
        OrderedField::Id(value) => Value::Id(value),
    };
    Some((value, rest))
}

/// The conjuncts that can be checked using an entry's id and covered filter fields.
pub(crate) struct CoveredFilter<'a> {
    fields: &'a [String],
    terms: Vec<&'a super::filter::Filter>,
}

impl<'a> CoveredFilter<'a> {
    pub(crate) fn new(fields: &'a [String], filter: Option<&'a super::filter::Filter>) -> Self {
        use super::filter::{Column, Filter};
        let terms = match filter {
            Some(Filter::And(terms)) => terms.as_slice(),
            Some(filter) => std::slice::from_ref(filter),
            None => &[],
        };
        let covered = |column: &Column| match column {
            Column::Id => true,
            Column::Field(name) => fields.contains(name),
            _ => false,
        };
        Self { fields, terms: terms.iter().filter(|term| term.references_only(&covered)).collect() }
    }

    pub(crate) fn matches_row(&self, row: &Row) -> bool {
        self.terms.iter().all(|term| term.matches(row))
    }

    pub(crate) fn matches(&self, id: &[u8], mut payload: &[u8]) -> Option<bool> {
        use super::filter::Column;
        if self.terms.is_empty() { return Some(true); }
        let mut values = BTreeMap::new();
        for field in self.fields {
            let (value, rest) = ordered_value(payload)?;
            values.insert(field.as_str(), value);
            payload = rest;
        }
        if !payload.is_empty() { return None; }
        let read = |column: &Column| match column {
            Column::Id => Value::Id(id.to_vec()),
            Column::Field(name) => values[name.as_str()].clone(),
            _ => unreachable!("a covered predicate reads only the id and indexed fields"),
        };
        Some(self.terms.iter().all(|term| term.matches_columns(&read)))
    }
}

/// The version a stored put holds, as an index reads it.
pub struct Image {
    pub row: Row,
    pub version: VersionId,
}

impl ProjectableImage for Image {
    type Backfill = ColumnDef;

    fn project<'a>(&'a self, added: &'a [ColumnDef]) -> impl RowImage + 'a {
        IndexImage { image: self, added }
    }

    fn expires(&self) -> Option<i64> { self.row.expires }
}

struct IndexImage<'a> {
    image: &'a Image,
    added: &'a [ColumnDef],
}

impl RowImage for IndexImage<'_> {
    fn place(&self) -> &[u8] { &self.image.row.place }
    fn id(&self) -> &[u8] { &self.image.row.id }
    fn version(&self) -> VersionId { self.image.version }
    fn field(&self, column: &str) -> FieldValue<'_> {
        self.image.row.columns.get(column)
            .or_else(|| self.added.iter().find(|added| added.name == column)?.backfill.as_ref())
            .map_or(FieldValue::Null, |value| value.field())
    }
}

pub fn index_targets<'a>(defined: &'a Defined, generation: u64) -> impl Iterator<Item = IndexTarget<'a, ColumnDef>> + 'a {
    maintained_keys(defined, generation).map(|(_, projection, added, key)| IndexTarget::new(key.table, key.generation, projection, added))
}

pub fn router_target<'a>(defined: &'a Defined, router: &'a CommittedRouter) -> Result<Option<IndexTarget<'a, ColumnDef>>> {
    let scope = &router.generation.id().scope;
    if defined.def.table.table_ref() != scope.table { return Ok(None); }
    let Some((_, projection, added, _)) = maintained_keys(defined, scope.table_generation)
        .find(|(.., key)| key.identity == scope.projection) else { return Ok(None) };
    IndexTarget::new(scope.table.clone(), scope.table_generation, projection, added).with_router(router).map(Some)
}

/// Seed a live summary's clock with one visible slice from its captured cut.
pub fn summary_expiry(target: &IndexTarget<'_, ColumnDef>, row: Row, at: u64, entries: &mut Vec<SignedEntry>) {
    let Some(expires) = row.expires else { return; };
    if matches!(target.projection.kind, Kind::Ordered(Ordered::ExpiryFoldedTotal { .. })) { return; }
    let slice = (row.valid.from, row.valid.to.unwrap_or(i64::MAX));
    let image = Image { row, version: VersionId { iid: [0; 16], system_from: expires, ordinal: 0 } };
    signed(target, (at, expires), &image, Sign::Minus, &[slice], true, entries);
}
