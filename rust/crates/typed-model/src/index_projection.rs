//! Typed declarations and rows as inputs to the shared index model.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod projection_step;

use rtdb_schema::model::IndexValue;
use std::collections::{BTreeMap, BTreeSet};

use rtdb_index::{
    derive::{IndexTarget, ProjectableImage, signed},
    kept_total::{AdmittedKeptTotal, ErasedColumns, KeptGroup},
    projection::{Kind, Ordered, Projection, RowImage, SpatialEncoding, SumColumn, VectorEncoding, VersionId},
    router::CommittedRouter,
    section::{SectionKey, Sign, SignedEntry},
};
use rtdb_storage_encoding::index_key::{FieldValue, KeyRange, OrderedField, ordered_component, prefix_range, retained_field, split_ordered_field, split_retained_field};
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};

use rtdb_schema::model::{ColumnDef, ColumnType, Defined, F64, IndexDef, IndexKind, OnExpire, Row, StagedIndex, TableDef, Value};

/// The projection the typed store maintains for a declared or staged index.
pub fn projection(def: &TableDef, index: &IndexDef, added: &[ColumnDef]) -> Option<Projection> {
    project(def, index, added, ordered_slices(def))
}

pub fn staged_projection(def: &TableDef, stage: &StagedIndex) -> Option<Projection> {
    project(def, &stage.index, &stage.added_columns, staged_slices(def, stage))
}

/// [`ordered_slices`] of the definition that the stage is prepared for.
pub fn staged_slices(def: &TableDef, stage: &StagedIndex) -> bool { projection_step::needs_slices(def.valid_time(), stage.target_expires) }

fn backfills<'value, 'name>(fields: impl Iterator<Item = &'name str>, field: impl Fn(&str) -> Option<&'value ColumnDef>) -> Option<[u8; 32]> {
    let values: Vec<_> = fields.filter_map(|name| {
        let value = field(name)?.backfill.as_ref()?;
        (*value != Value::Null).then_some((name, value))
    }).collect();
    projection_step::hash_backfills(values.len()).then(|| {
        let mut writer = crate::Sha256Writer::with_prefix(b"rtdb.index.v1/typed-backfills\0");
        writer.value(&values);
        writer.finalize()
    })
}

pub fn staged_projections(def: &TableDef, stage: &StagedIndex) -> impl Iterator<Item = Projection> {
    staged_projection(def, stage).into_iter()
}

fn ordered_measures<'a>(
    def: &TableDef, added: &[ColumnDef], columns: &[String], field: impl Fn(&str) -> Option<&'a ColumnDef>,
) -> Vec<String> {
    // Keep a bounded numeric sample alongside a time-ordered posting. The
    // projection identity includes the retained fields, including staged
    // additions. Six scalar tags and words plus expiry fit a 64-byte slot.
    let [.., kind, instant] = columns else { return Vec::new() };
    if !projection_step::sample_suffix(
        field(kind).is_some_and(|c| c.ty == ColumnType::Int64),
        field(instant).is_some_and(|c| c.ty == ColumnType::Timestamp),
    ) {
        return Vec::new();
    }
    let numeric: BTreeSet<_> = def.columns.iter().chain(added)
        .filter(|c| projection_step::retain_measure(
            c.ty == ColumnType::Int64, c.ty == ColumnType::Float64, columns.contains(&c.name),
        ))
        .map(|c| &c.name).collect();
    let count = projection_step::sample_count(numeric.len());
    numeric.into_iter().take(count).cloned().collect()
}

fn total_order(group_by: Vec<String>, on_expire: &OnExpire, keeps_erased: &bool) -> Ordered {
    match (on_expire, keeps_erased) {
        (OnExpire::Fold, keeps_erased) => Ordered::ExpiryFoldedTotal { group_by, keeps_erased: *keeps_erased },
        (OnExpire::Drop, true) => Ordered::KeptTotal { group_by },
        (OnExpire::Drop, false) => Ordered::Total { group_by },
    }
}

fn total_sums<'a>(sums: &[String], field: impl Fn(&str) -> Option<&'a ColumnDef>) -> Option<Vec<SumColumn>> {
    sums.iter().map(|column| match field(column)?.ty {
        ColumnType::Int64 => Some(SumColumn::Int64(column.clone())),
        ColumnType::Decimal { precision, scale } => Some(SumColumn::Decimal { column: column.clone(), precision, scale }),
        _ => None,
    }).collect()
}

fn typed_recipe<'a>(
    index: &IndexDef, filters: &[String], field: impl Fn(&str) -> Option<&'a ColumnDef> + Copy,
) -> Option<[u8; 32]> {
    let ordered = matches!(index.kind, IndexKind::Ordered { .. });
    let retained = filters.iter().filter(|_| ordered).map(String::as_str);
    let backfills = backfills(index.fields().chain(retained), field);
    if projection_step::float_recipe(
        ordered,
        matches!(index.kind, IndexKind::Spatial { .. }),
        index.fields().any(|name| field(name).is_some_and(|column| column.ty == ColumnType::Float64)),
    ) {
        let mut digest = Sha256::new_with_prefix(b"rtdb.index.v1/canonical-float-keys\0");
        if let Some(backfills) = backfills { digest.update(backfills); }
        Some(digest.finalize().into())
    } else {
        backfills
    }
}

fn row_order(columns: Vec<String>, sliced: bool) -> Ordered {
    if sliced { Ordered::SlicedRows { columns } } else { Ordered::Rows { columns } }
}

fn vector_dimensions(column: &ColumnDef) -> Option<u16> {
    match column.ty {
        ColumnType::Vector { dims } => Some(dims),
        _ => None,
    }
}

fn project(def: &TableDef, index: &IndexDef, added: &[ColumnDef], sliced: bool) -> Option<Projection> {
    let field = |name: &str| def.column(name).or_else(|| added.iter().find(|column| column.name == name));
    let (kind, filters, partitions, sums) = match &index.kind {
        IndexKind::Ordered { columns } => {
            let measures = ordered_measures(def, added, columns, field);
            let ordered = row_order(columns.clone(), sliced);
            (Kind::Ordered(ordered), measures, Vec::new(), Vec::new())
        }
        IndexKind::Total { group_by, sums, keeps_erased, on_expire, .. } => {
            let ordered = total_order(group_by.clone(), on_expire, keeps_erased);
            let sums = total_sums(sums, field)?;
            (Kind::Ordered(ordered), Vec::new(), Vec::new(), sums)
        }
        IndexKind::Text { column, analyzer, filter_fields } =>
            (Kind::Text { column: column.clone(), analyzer: analyzer.0 }, filter_fields.clone(), Vec::new(), Vec::new()),
        IndexKind::Vector { column, filter_fields, model, router, .. } => {
            let dims = vector_dimensions(field(column)?)?;
            let kind = Kind::Vector { column: column.clone(), dimensions: dims, encoding: VectorEncoding::Typed { model: model.clone() }, router: *router };
            (kind, filter_fields.clone(), Vec::new(), Vec::new())
        }
        IndexKind::Spatial { column, filter_fields } =>
            (Kind::Spatial { column: column.clone(), encoding: SpatialEncoding::TypedPoint }, filter_fields.clone(), Vec::new(), Vec::new()),
    };
    let typed_recipe = typed_recipe(index, &filters, field);
    Some(Projection { kind, filters, partitions, sums, typed_recipe })
}

pub fn ordered_slices(def: &TableDef) -> bool { projection_step::needs_slices(def.valid_time(), def.expires) }

/// Check only the names used by declarations that can retain contributions.
/// A total with an unresolved sum has no projection. Leave its diagnosis
/// to TableDef::validate while checking every other total for coverage.
pub fn reads_erased_field(def: &TableDef, uncovered: &BTreeSet<String>) -> bool {
    let erased = ErasedColumns::Except(uncovered);
    def.indexes.iter().any(|index| {
        let IndexKind::Total { group_by, sums, keeps_erased, on_expire, .. } = &index.kind else { return false };
        erased.covers_declaration(*keeps_erased, *on_expire == OnExpire::Fold, group_by, sums)
            && sums.iter().all(|name| def.column(name).is_some_and(|c| matches!(c.ty, ColumnType::Int64 | ColumnType::Decimal { .. })))
    })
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

fn projections<'a>(def: &'a TableDef, index: &'a IndexDef) -> impl Iterator<Item = Projection> + 'a {
    projection(def, index, &[]).into_iter()
}

/// Active and live staged indexes at `now_micros`, with one section key per projection.
pub fn maintained_keys(defined: &Defined, generation: u64, now_micros: i64) -> impl Iterator<Item = (&str, Projection, &[ColumnDef], SectionKey)> + '_ {
    let active = defined.def.indexes.iter().flat_map(move |index| projections(&defined.def, index).map(move |projection| {
        let key = SectionKey { table: defined.def.table.table_ref(), identity: projection.identity(), generation };
        (index.name.as_str(), projection, &[][..], key)
    }));
    let staged = defined.live_staged(now_micros).flat_map(move |stage| staged_projections(&defined.def, stage).map(move |projection| {
        let key = SectionKey { table: defined.def.table.table_ref(), identity: projection.identity(), generation };
        (stage.index.name.as_str(), projection, stage.added_columns.as_slice(), key)
    }));
    let mut seen = std::collections::BTreeSet::new();
    active.chain(staged).filter(move |(.., key)| seen.insert(key.identity))
}

/// The projections the target declares that the committed definition does not maintain.
pub fn unmaintained<'a>(next: &'a TableDef, current: &TableDef) -> impl Iterator<Item = (&'a IndexDef, [u8; 32])> {
    let held: BTreeSet<_> = current.indexes.iter().flat_map(|index| projections(current, index))
        .map(|projection| projection.identity()).collect();
    next.indexes.iter().flat_map(move |index| projections(next, index).map(move |projection| (index, projection.identity())))
        .filter(move |(_, identity)| !held.contains(identity))
}

/// Projections whose signed count transfers to a payload-free carry when an expired event ends.
pub fn expiry_fold_projections(defined: &Defined, now_micros: i64) -> impl Iterator<Item = [u8; 32]> + '_ {
    maintained_keys(defined, 0, now_micros).filter_map(|(_, projection, _, section)| {
        folds_expired(&projection).then_some(section.identity)
    })
}

/// The names of the indexes that [`expiry_fold_projections`] belong to.
pub fn expiry_fold_totals(defined: &Defined, now_micros: i64) -> impl Iterator<Item = &str> + '_ {
    maintained_keys(defined, 0, now_micros).filter_map(|(index, projection, ..)| folds_expired(&projection).then_some(index))
}

/// Derive a payload-free group from the named definition and the actual ended event.
pub fn expiry_group(defined: &Defined, identity: [u8; 32], now: i64, image: &Image) -> Result<Option<KeptGroup>> {
    let invalid = || rtdb_value::error::Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION,
        "An expired event does not match an admitted total projection");
    let (_, projection, added, _) = maintained_keys(defined, 0, now).find(|(.., key)| key.identity == identity).ok_or_else(invalid)?;
    if !folds_expired(&projection) { return Err(invalid()); }
    kept_group(defined, &projection, &image.project(added))
}

pub fn keeps_on_erase(projection: &Projection) -> bool {
    projection_step::keep_erasure(
        matches!(projection.kind, Kind::Ordered(Ordered::KeptTotal { .. })),
        matches!(projection.kind, Kind::Ordered(Ordered::ExpiryFoldedTotal { keeps_erased: true, .. })),
    )
}

pub fn folds_expired(projection: &Projection) -> bool {
    matches!(projection.kind, Kind::Ordered(Ordered::ExpiryFoldedTotal { .. }))
}

/// Whether the record of an erase at `ended_at` carries a row with this expiry for `projection`.
pub fn counts_erased(projection: &Projection, expires: Option<i64>, ended_at: i64) -> bool {
    rtdb_index::total_rule::counts_erased(keeps_on_erase(projection), expires, ended_at)
}

/// Whether `projection` goes on counting a row with this expiry after an erase at `ended_at`.
pub fn counts_ended(projection: &Projection, expires: Option<i64>, ended_at: i64) -> bool {
    rtdb_index::total_rule::counts_ended(folds_expired(projection), keeps_on_erase(projection), expires, ended_at)
}

pub fn groups_kept_erasures(projection: &Projection) -> bool {
    let group_by = match &projection.kind {
        Kind::Ordered(Ordered::KeptTotal { group_by } | Ordered::ExpiryFoldedTotal { group_by, keeps_erased: true }) => group_by,
        _ => return false,
    };
    projection_step::grouped_residue(group_by.len(), projection.sums.len())
}

pub fn kept_group(defined: &Defined, projection: &Projection, row: &dyn RowImage) -> Result<Option<KeptGroup>> {
    let invalid = || rtdb_value::error::Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION,
        "A kept event does not match an admitted total projection");
    let checked = AdmittedKeptTotal::admit(projection, ErasedColumns::Except(&defined.uncovered_fields))?;
    let carry = checked.contribution(row).ok_or_else(invalid)?;
    if projection_step::omit_group(
        carry.summary().sums.len(),
        rtdb_storage_encoding::index_key::split_ordered_component(carry.group()).is_some_and(|(_, fields)| fields.is_empty()),
    ) {
        return Ok(None);
    }
    KeptGroup::new(carry.group().to_vec(), carry.summary().sums.clone()).ok_or_else(invalid).map(Some)
}

/// The section key `def`'s index `name` is read under at `generation`, where the typed store maintains it.
pub fn section_key(def: &TableDef, name: &str, generation: u64) -> Option<SectionKey> {
    section_keys(def, generation).find(|(index, ..)| *index == name).map(|(.., key)| key)
}

/// The address range of a Total group in both signed sections and the durable residue ledger.
pub fn total_group_range(place: &[u8], group: &[Value]) -> Option<KeyRange> {
    let mut key = ordered_component(place);
    for value in group {
        if !retained_field(&value.field(), &mut key) { return None; }
    }
    Some(prefix_range(key))
}

/// The first value of an ordered key, and what follows it.
pub(crate) fn ordered_value(key: &[u8]) -> Option<(Value, &[u8])> {
    split_ordered_field(key).map(|(field, rest)| (typed_value(field), rest))
}

fn typed_value(field: OrderedField) -> Value {
    match field {
        OrderedField::Null => Value::Null,
        OrderedField::Bool(value) => Value::Bool(value),
        OrderedField::Int64(value) => Value::Int64(value),
        OrderedField::Float64(value) => Value::Float64(F64(value)),
        OrderedField::Utf8(value) => Value::Utf8(value),
        OrderedField::Binary(value) => Value::Binary(value),
        OrderedField::Timestamp(value) => Value::Timestamp(value),
        OrderedField::Id(value) => Value::Id(value),
    }
}

/// The conjuncts that can be checked using an entry's id and covered filter fields.
pub struct CoveredFilter<'a> {
    fields: &'a [String],
    terms: Vec<&'a super::filter::Filter>,
}

impl<'a> CoveredFilter<'a> {
    pub fn new(fields: &'a [String], filter: Option<&'a super::filter::Filter>) -> Self {
        use super::filter::{Column, Filter};
        let covered = |column: &Column| projection_step::covered_column(
            matches!(column, Column::Id),
            matches!(column, Column::Field(name) if fields.contains(name)),
        );
        let mut terms = match filter {
            Some(filter) if filter.has_spatial() => crate::seek::conjuncts(filter),
            Some(Filter::And(terms)) => terms.iter().collect(),
            single => single.into_iter().collect(),
        };
        terms.retain(|term| projection_step::covered_term(term.has_spatial(), term.references_only(&covered)));
        Self { fields, terms }
    }

    pub fn matches_row(&self, row: &Row) -> bool {
        self.terms.iter().all(|term| term.matches(row))
    }

    /// Peels the retained filter fields from the front of `payload`, returning whether the covered terms hold and the
    /// remaining posting payload.
    pub fn split_prefix<'p>(&self, id: &[u8], mut payload: &'p [u8]) -> Option<(bool, &'p [u8])> {
        use std::borrow::Cow;
        use super::filter::Column;
        let mut values = BTreeMap::new();
        for name in self.fields {
            let (field, rest) = split_retained_field(payload)?;
            values.insert(name.as_str(), typed_value(field));
            payload = rest;
        }
        #[allow(clippy::indexing_slicing, clippy::unreachable, reason = "`new` keeps only the terms that read the id and these fields, and each field has a value above.")]
        let read = |column: &Column| match column {
            Column::Id => Cow::Owned(Value::Id(id.to_vec())),
            Column::Field(name) => Cow::Borrowed(&values[name.as_str()]),
            _ => unreachable!("a covered predicate reads only the id and indexed fields"),
        };
        Some((self.terms.iter().all(|term| term.matches_columns(&read)), payload))
    }

    pub fn matches(&self, id: &[u8], mut payload: &[u8]) -> Option<bool> {
        use std::borrow::Cow;
        use super::filter::Column;
        if self.terms.is_empty() { return Some(true); }
        let mut values = BTreeMap::new();
        for name in self.fields {
            let (field, rest) = split_retained_field(payload)?;
            values.insert(name.as_str(), typed_value(field));
            payload = rest;
        }
        if !payload.is_empty() { return None; }
        #[allow(clippy::indexing_slicing, clippy::unreachable, reason = "`new` keeps only the terms that read the id and these fields, and each field has a value above.")]
        let read = |column: &Column| match column {
            Column::Id => Cow::Owned(Value::Id(id.to_vec())),
            Column::Field(name) => Cow::Borrowed(&values[name.as_str()]),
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
    fn place(&self) -> &[u8] { &self.image.row.key.prefix }
    fn id(&self) -> &[u8] { &self.image.row.key.suffix }
    fn version(&self) -> VersionId { self.image.version }
    fn field(&self, column: &str) -> FieldValue<'_> {
        self.image.row.columns.get(column)
            .or_else(|| self.added.iter().find(|added| added.name == column)?.backfill.as_ref())
            .map_or(FieldValue::Null, |value| value.field())
    }
}

pub fn index_targets(defined: &Defined, generation: u64, now_micros: i64) -> impl Iterator<Item = IndexTarget<'_, ColumnDef>> + '_ {
    maintained_keys(defined, generation, now_micros).map(|(_, projection, added, key)| IndexTarget::new(key.table, key.generation, projection, added))
}

pub fn router_target<'a>(defined: &'a Defined, router: &'a CommittedRouter, now_micros: i64) -> Result<Option<IndexTarget<'a, ColumnDef>>> {
    let scope = &router.generation.id().scope;
    if defined.def.table.table_ref() != scope.table { return Ok(None); }
    let Some((_, projection, added, _)) = maintained_keys(defined, scope.table_generation, now_micros)
        .find(|(.., key)| key.identity == scope.projection) else { return Ok(None) };
    IndexTarget::new(scope.table.clone(), scope.table_generation, projection, added).with_router(router).map(Some)
}

/// Seed a live summary's clock with one visible slice from its captured cut.
pub fn summary_slice(
    target: &IndexTarget<'_, ColumnDef>, row: Row, version: VersionId, cut: rtdb_storage_encoding::coord::TimedCut, entries: &mut Vec<SignedEntry>,
) {
    let slice = (row.valid.from, row.valid.to.unwrap_or(i64::MAX));
    let time = cut.system_time.0;
    let image = Image { row, version };
    signed(target, (cut.basis.position(), time), &image, Sign::Plus, &[slice], true, entries);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_payload_survives_signed_storage_with_and_without_valid_slices() {
        use rtdb_index::{encoding::{decode_ordered_entry, ordered_entry_layout}, section::Section};
        use rtdb_schema::model::ValidTime;

        let column = |name: &str, ty| ColumnDef { name: name.into(), ty, nullable: true, backfill: None };
        let index = IndexDef { name: "by_sample".into(), kind: IndexKind::Ordered {
            columns: vec!["kind".into(), "at".into()],
        } };
        for valid_time in [false, true] {
            let mut def = TableDef {
                table: rtdb_schema::model::TableName::new("app", "samples").unwrap(),
                columns: vec![column("kind", ColumnType::Int64), column("at", ColumnType::Timestamp)],
                indexes: vec![index.clone()], valid_mode: valid_time.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
            };
            let added = [column("temperature", ColumnType::Float64)];
            let staged = projection(&def, &index, &added).unwrap();
            assert_ne!(projection(&def, &index, &[]).unwrap().identity(), staged.identity());
            def.columns.extend(added);
            let held = projection(&def, &index, &[]).unwrap();
            assert_eq!(held.identity(), staged.identity());
            let target = IndexTarget::new(def.table.table_ref(), 0, held.clone(), &[]);
            let mut entries = Vec::new();
            let bits = [(-0.0_f64).to_bits(), 0x7fff_ffff_ffff_ffff, 0x7fff_ffff_ffff_fffe, 0];
            for (slot, &reading) in bits.iter().enumerate() {
                let at = 20 + slot as i64;
                let row = Row {
                    key: rtdb_schema::model::PrimaryKey { prefix: b"plant".to_vec(), suffix: vec![at as u8] }, units: BTreeSet::new(),
                    valid: ValidTime::ALWAYS, expires: None,
                    columns: BTreeMap::from([
                        ("kind".into(), Value::Int64(0)), ("at".into(), Value::Timestamp(at)),
                        ("temperature".into(), Value::Float64(F64(f64::from_bits(reading)))),
                    ]),
                };
                let version = VersionId { iid: [at as u8; 16], system_from: 7, version: 1, ordinal: 0 };
                signed(&target, (1, 7), &Image { row, version }, Sign::Plus, &[(at, at + 1)], true, &mut entries);
            }
            let bytes = Section::new(entries).encode();
            let stored = Section::decode(&bytes).unwrap();
            assert_eq!(stored.entries().len(), 4);
            for (entry, expected) in stored.entries().iter().zip(bits) {
                let (partitions, keys, form, filters, sliced) = ordered_entry_layout(&held).unwrap();
                let decoded = decode_ordered_entry(entry, partitions, keys, form, filters, sliced).unwrap();
                let [OrderedField::Float64(value)] = decoded.filter_values.as_slice() else { panic!("missing sample") };
                assert_eq!(value.to_bits(), expected);
                assert_eq!(decoded.valid.is_some(), valid_time);
            }
        }
    }

    #[test]
    fn a_posting_checks_only_covered_conjuncts_outside_spatial_alternatives() {
        use crate::{filter::{Column, Filter}, query::SpatialArea};

        let id = Filter::IsNull(Column::Id);
        let spatial = Filter::Spatial {
            column: "location".into(),
            area: SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(1.0) },
        };
        let filter = Filter::And(vec![
            Filter::And(vec![id.clone(), spatial.clone()]),
            Filter::Or(vec![id.clone(), spatial]),
            Filter::IsNull(Column::Field("missing".into())),
        ]);
        let fields = ["location".to_owned()];
        assert_eq!(CoveredFilter::new(&fields, Some(&filter)).terms, vec![&id]);
    }

    #[test]
    fn an_id_only_filter_leaves_the_entire_spatial_posting_intact() {
        use crate::filter::{Column, Compare, Filter};

        let filter = Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![1]) };
        let covered = CoveredFilter::new(&[], Some(&filter));
        let posting = &[3, 5, 7][..];
        assert_eq!(covered.split_prefix(&[1], posting), Some((true, posting)));
        assert_eq!(covered.split_prefix(&[2], posting), Some((false, posting)));
        assert_eq!(CoveredFilter::new(&[], None).split_prefix(&[2], posting), Some((true, posting)));
    }

    #[test]
    fn a_test_on_the_covered_fields_is_the_test_on_the_row() {
        use rtdb_index::projection::FlatRouting;
        use crate::filter::{Column, Compare, Filter};
        use rtdb_schema::model::ValidTime;

        let column = |name: &str, ty, backfill| ColumnDef { name: name.into(), ty, nullable: true, backfill };
        let added = [column("late", ColumnType::Float64, Some(Value::Float64(F64(-0.0))))];
        let def = TableDef {
            table: rtdb_schema::model::TableName::new("app", "notes").unwrap(),
            columns: vec![
                column("body", ColumnType::Utf8, None), column("score", ColumnType::Float64, None), column("note", ColumnType::Utf8, None),
            ],
            indexes: Vec::new(), valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        };
        let fields = ["score".to_owned(), "note".to_owned(), "late".to_owned()];
        let index = IndexDef { name: "search".into(), kind: IndexKind::Text {
            column: "body".into(), analyzer: Default::default(), filter_fields: fields.to_vec(),
        } };
        let held = projection(&def, &index, &added).unwrap();

        let floats: Vec<_> = [0, 1 << 63, 1.5_f64.to_bits(), f64::NAN.to_bits(), 0x7fff_ffff_ffff_ffff, u64::MAX].into_iter()
            .map(|bits| Value::Float64(F64(f64::from_bits(bits)))).chain([Value::Null]).collect();
        let texts = [Value::Utf8("\u{e9}".into()), Value::Utf8("e\u{301}".into()), Value::Utf8("x\0".repeat(40_000)), Value::Null];
        let mut tests = Vec::new();
        for (name, operands) in [("score", floats.as_slice()), ("late", floats.as_slice()), ("note", texts.as_slice())] {
            let column = Column::Field(name.into());
            tests.push(Filter::IsNull(column.clone()));
            for op in [Compare::Eq, Compare::Ne, Compare::Lt, Compare::Le, Compare::Gt, Compare::Ge] {
                tests.extend(operands.iter().map(|value| Filter::Compare { column: column.clone(), op, value: value.clone() }));
            }
        }
        for score in &floats {
            for note in &texts {
                let row = Row {
                    key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: vec![1] }, units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires: None,
                    columns: BTreeMap::from([("score".into(), score.clone()), ("note".into(), note.clone())]),
                };
                let mut shown = row.clone();
                shown.columns.insert("late".into(), Value::Float64(F64(-0.0)));
                let image = Image { row, version: VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 0 } };
                let entries = held.derive(&image.project(&added), &FlatRouting).entries;
                let [(_, payload, _)] = entries.as_slice() else { panic!("an empty text has one document entry") };
                for test in &tests {
                    let covered = CoveredFilter::new(&fields, Some(test));
                    assert_eq!(covered.matches(&[1], payload), Some(test.matches(&shown)), "{test:?}");
                }
            }
        }
    }

    #[test]
    fn float_sections_use_a_new_identity_and_totals_keep_their_group_addresses() {
        let rank = "rank".to_owned();
        let table = rtdb_schema::model::TableName::new("app", "scores").unwrap();
        let mut def = TableDef {
            table, columns: vec![ColumnDef { name: rank.clone(), ty: ColumnType::Float64, nullable: false, backfill: None }],
            indexes: Vec::new(), valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        };
        let index = IndexDef { name: "by_rank".into(), kind: IndexKind::Ordered { columns: vec![rank] } };
        for slices in [false, true] {
            def.valid_mode = (slices).into();
            let current = projection(&def, &index, &[]).unwrap();
            let former = Projection { typed_recipe: None, ..current.clone() };
            assert_ne!(former.identity(), current.identity());
        }

        let nan = f64::from_bits(0xfff0_0000_0000_0001);
        let group = [Value::Float64(F64(nan))];
        let (key, _) = total_group_range(b"home", &group).unwrap();
        let (_, encoded) = rtdb_storage_encoding::index_key::split_ordered_component(&key).unwrap();
        assert_eq!(encoded[0], 4);
        assert_eq!(encoded[1..], (!nan.to_bits()).to_be_bytes());

        def.columns[0].ty = ColumnType::Int64;
        assert!(projection(&def, &index, &[]).unwrap().typed_recipe.is_none());
    }
}
