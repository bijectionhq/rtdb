//! Derivation and decoding of typed projection keys.

use std::collections::BTreeMap;

use rtdb_value::{id::TableRef, index_key::{FieldValue, OrderedField, split_ordered_field}};
use sha2::{Digest, Sha256};

use crate::{
    index::{projection::{FlatRouting, Kind, Ordered, Projection, RowImage, SumColumn, VectorRouting, VersionId}, router::CommittedRouter, section::{IndexDelta, IndexRead, ScanDirection, SectionKey, Sign, SignedEntry, ValidSlice}},
    model::{ColumnDef, ColumnType, Defined, F64, IndexDef, IndexKind, OnExpire, Row, TableDef, Value},
};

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
    use crate::index::kept_total::{ErasedColumns, KeptTotal};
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

/// The section key `def`'s index `name` is read under at `generation`, where the typed store maintains it.
pub fn section_key(def: &TableDef, name: &str, generation: u64) -> Option<SectionKey> {
    section_keys(def, generation).find(|(index, ..)| *index == name).map(|(.., key)| key)
}

/// The storage key of the row an ordered index entry over `arity` columns names: its place, then after the values, its
/// ordered id.
pub fn entry_row(entry: &[u8], arity: usize) -> Option<Vec<u8>> {
    let (place, mut rest) = rtdb_value::index_key::split_ordered_place(entry)?;
    for _ in 0..arity {
        rest = rtdb_value::index_key::skip_ordered_field(rest)?;
    }
    let (id, trailing) = rtdb_value::index_key::split_ordered_place(rest)?;
    (trailing.is_empty() && !id.is_empty()).then(|| rtdb_value::place::row_key(&place, &id))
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

/// The ordered entry key before its version and valid-time suffix.
pub fn sliced_entry_key(entry: &[u8]) -> Option<&[u8]> {
    let (key, _) = ValidSlice::split(entry)?;
    key.get(..key.len().checked_sub(VersionId::ENCODED)?)
}

/// Streams distinct logical keys with a live version in the selected window, in index order.
pub fn ordered_keys<'section, 'read>(
    read: &'read IndexRead<'section>, range: &rtdb_value::index_key::KeyRange, direction: ScanDirection,
    temporal: Option<(super::filter::ValidSelect, i64)>,
) -> impl Iterator<Item = &'section [u8]> + use<'section, 'read> {
    let plain = temporal.is_none().then(|| read.entries(range, direction));
    let sliced = temporal.map(|(valid, now)| read.entries_valid(range, direction, valid.section_window(), now));
    let mut previous = None;
    plain.into_iter().flatten().map(|entry| entry.key.as_slice())
        .chain(sliced.into_iter().flatten().map(|entry| sliced_entry_key(&entry.key).unwrap_or(&entry.key)))
        .filter(move |key| previous.replace(*key) != Some(*key))
}

/// The version a stored put holds, as an index reads it.
pub struct Image {
    pub row: Row,
    pub version: VersionId,
}

/// Adapts a stored row version for the shared valid-time index derivation.
pub trait ProjectableImage {
    fn project<'a>(&'a self, added: &'a [ColumnDef]) -> impl RowImage + 'a;
    fn expires(&self) -> Option<i64>;
}

impl ProjectableImage for Image {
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

/// A version whose entries are asserted: what is left of its valid time.
pub struct Asserted<I> {
    pub image: I,
    pub remaining: Vec<(i64, i64)>,
}

/// What is left of `remaining` outside `[lo, hi)`.
fn outside(remaining: &[(i64, i64)], (lo, hi): (i64, i64)) -> Vec<(i64, i64)> {
    remaining.iter().flat_map(|&(start, end)| {
        [(start, end.min(lo)), (start.max(hi), end)].into_iter().filter(|(from, to)| from < to)
    }).collect()
}

pub struct IndexTarget<'a> {
    pub projection: Projection,
    added: &'a [ColumnDef],
    router: Option<&'a CommittedRouter>,
    pub key: SectionKey,
}

impl IndexTarget<'static> {
    /// A declaration with no typed column backfills or learned router.
    pub fn unrouted(table: TableRef, generation: u64, projection: Projection) -> Self {
        let key = SectionKey { table, identity: projection.identity(), generation };
        Self { projection, added: &[], router: None, key }
    }

    /// Binds a SQL projection to a matching committed place router.
    pub fn with_router<'a>(&self, router: &'a CommittedRouter) -> Result<IndexTarget<'a>> {
        let scope = &router.generation.id().scope;
        if self.key.table != scope.table || self.key.identity != scope.projection || self.key.generation != scope.table_generation {
            return Err(crate::index::router::invalid_record());
        }
        IndexTarget::routed(self.projection.clone(), self.added, router)
    }
}

impl<'a> IndexTarget<'a> {
    fn routed(projection: Projection, added: &'a [ColumnDef], router: &'a CommittedRouter) -> Result<Self> {
        if !matches!(projection.kind, Kind::Vector { dimensions, .. } if usize::from(dimensions) == router.model.dimensions()) {
            return Err(crate::index::router::invalid_record());
        }
        Ok(Self { projection, added, router: Some(router), key: router.key.clone() })
    }
}

pub fn index_targets<'a>(defined: &'a Defined, generation: u64) -> impl Iterator<Item = IndexTarget<'a>> + 'a {
    maintained_keys(defined, generation).map(|(_, projection, added, key)| IndexTarget { projection, added, router: None, key })
}

pub fn router_target<'a>(defined: &'a Defined, router: &'a CommittedRouter) -> Result<Option<IndexTarget<'a>>> {
    let scope = &router.generation.id().scope;
    if defined.def.table.table_ref() != scope.table { return Ok(None); }
    let Some((_, projection, added, _)) = maintained_keys(defined, scope.table_generation)
        .find(|(.., key)| key.identity == scope.projection) else { return Ok(None) };
    IndexTarget::routed(projection, added, router).map(Some)
}

/// Seed a live summary's clock with one visible slice from its captured cut.
pub fn summary_expiry(target: &IndexTarget<'_>, row: Row, at: u64, entries: &mut Vec<SignedEntry>) {
    let Some(expires) = row.expires else { return; };
    if matches!(target.projection.kind, Kind::Ordered(Ordered::ExpiryFoldedTotal { .. })) { return; }
    let slice = (row.valid.from, row.valid.to.unwrap_or(i64::MAX));
    let image = Image { row, version: VersionId { iid: [0; 16], system_from: expires, ordinal: 0 } };
    signed(target, (at, expires), &image, Sign::Minus, &[slice], true, entries);
}

/// One version's entries for the valid-time slices that an event asserts or ends.
pub fn signed(
    target: &IndexTarget<'_>, stamp: (u64, i64), image: &impl ProjectableImage, sign: Sign, slices: &[(i64, i64)], whole: bool,
    entries: &mut Vec<SignedEntry>,
) {
    let projected = image.project(target.added);
    let learned;
    let routing: &dyn VectorRouting = if let Some(router) = target.router {
        if projected.place() != router.generation.id().scope.place { return; }
        learned = router.model.for_generation(router.generation.id().staged_at.0);
        &learned
    } else {
        &FlatRouting
    };
    let projection = &target.projection;
    if carries_valid_slices(projection) {
        let derived = projection.derive(&projected, routing);
        let version = projected.version();
        let folded = matches!(projection.kind, Kind::Ordered(Ordered::ExpiryFoldedTotal { .. }));
        let all_time = [(i64::MIN, i64::MAX)];
        let slices = if folded { &all_time[..] } else { slices };
        let expiry = if folded { i64::MAX } else { image.expires().unwrap_or(i64::MAX) };
        for &(from, to) in slices {
            if from >= to { continue; }
            entries.extend(derived.entries.iter().map(|(key, payload, summary)| {
                let mut key = key.clone();
                version.encode(&mut key);
                ValidSlice { from, to }.append(&mut key);
                let mut payload = payload.clone();
                payload.extend_from_slice(&expiry.to_be_bytes());
                SignedEntry {
                    key, version, at: stamp.0, time: stamp.1, sign, payload, summary: summary.clone(),
                }
            }));
        }
    } else if whole {
        let (before, after) = match sign {
            Sign::Minus => (Some(&projected as &dyn RowImage), None),
            Sign::Plus => (None, Some(&projected as &dyn RowImage)),
        };
        entries.extend(projection.delta(stamp, before, after, routing));
    }
}

pub fn carries_valid_slices(projection: &Projection) -> bool {
    matches!(projection.kind, Kind::Text { .. } | Kind::Vector { .. } | Kind::Spatial { .. }) || whole_slices(projection)
}

pub fn whole_slices(projection: &Projection) -> bool {
    matches!(projection.kind, Kind::Ordered(Ordered::Total { .. } | Ordered::KeptTotal { .. }
        | Ordered::ExpiryFoldedTotal { .. } | Ordered::SlicedRows { .. } | Ordered::SqlRows { .. }))
}

/// Apply an event over the same timeline for write, history replay and file repair.
pub fn derive_event<I: ProjectableImage>(
    held: &mut Vec<Asserted<I>>, replaced: (i64, i64), put: Option<I>, stamp: Option<(u64, i64)>,
    indexes: &[IndexTarget<'_>], delta: &mut IndexDelta,
) {
    for mut version in std::mem::take(held) {
        let previous = std::mem::take(&mut version.remaining);
        version.remaining = outside(&previous, replaced);
        if let Some(stamp) = stamp {
            let ended: Vec<_> = previous.iter().map(|&(from, to)| (from.max(replaced.0), to.min(replaced.1)))
                .filter(|(from, to)| from < to).collect();
            if !ended.is_empty() {
                for target in indexes {
                    let entries = delta.entry(target.key.clone()).or_default();
                    // Every slice-keyed kind retracts the exact slices it asserted and reasserts what survives, so each
                    // minus cancels its plus by `(key, version)` in `Section::merge`: a retraction of a sub-slice never would.
                    if matches!(target.projection.kind, Kind::Ordered(Ordered::ExpiryFoldedTotal { .. })) {
                        if ended.iter().any(|&(from, to)| from <= stamp.1 && stamp.1 < to) {
                            signed(target, stamp, &version.image, Sign::Minus, &ended, true, entries);
                        }
                    } else if carries_valid_slices(&target.projection) {
                        let replaced_slices: Vec<_> = previous.iter().copied()
                            .filter(|&(from, to)| from < replaced.1 && to > replaced.0).collect();
                        let fragments = outside(&replaced_slices, replaced);
                        signed(target, stamp, &version.image, Sign::Minus, &replaced_slices, true, entries);
                        signed(target, stamp, &version.image, Sign::Plus, &fragments, true, entries);
                    } else {
                        signed(target, stamp, &version.image, Sign::Minus, &ended, version.remaining.is_empty(), entries);
                    }
                }
            }
        }
        if !version.remaining.is_empty() { held.push(version); }
    }
    if let Some(image) = put {
        let remaining = vec![replaced];
        if let Some(stamp) = stamp {
            for target in indexes {
                signed(target, stamp, &image, Sign::Plus, &remaining, true, delta.entry(target.key.clone()).or_default());
            }
        }
        held.push(Asserted { image, remaining });
    }
}

pub fn uncovered(covered: &[(i64, i64)], lo: i64, hi: i64) -> Vec<(i64, i64)> {
    let mut parts = Vec::new();
    let mut from = lo;
    for &(start, end) in covered {
        if end <= from { continue; }
        if start >= hi { break; }
        if start > from { parts.push((from, start)); }
        from = from.max(end);
        if from >= hi { break; }
    }
    if from < hi { parts.push((from, hi)); }
    parts
}

pub fn cover(covered: &mut Vec<(i64, i64)>, lo: i64, hi: i64) {
    covered.push((lo, hi));
    covered.sort_unstable();
    let mut merged: Vec<(i64, i64)> = Vec::with_capacity(covered.len());
    for &(start, end) in covered.iter() {
        match merged.last_mut() {
            Some(last) if start <= last.1 => last.1 = last.1.max(end),
            _ => merged.push((start, end)),
        }
    }
    *covered = merged;
}
