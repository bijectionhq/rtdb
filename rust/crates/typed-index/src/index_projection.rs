//! Typed declarations and rows as inputs to the shared index model.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod projection_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod total_step;

use rtdb_schema::model::IndexValue;
use std::collections::BTreeSet;

use rtdb_index::{
    derive::{IndexTarget, ProjectableImage, signed},
    kept_total::{AdmittedKeptTotal, ErasedColumns, KeptGroup, total_group_key},
    projection::{Kind, Ordered, Projection, RowImage, SpatialEncoding, SumColumn, VectorEncoding, VersionId},
    router::CommittedRouter,
    section::{SectionKey, Sign, SignedEntry},
};
use rtdb_storage_encoding::index_key::{FieldValue, KeyRange, prefix_range};
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};

use rtdb_schema::model::{ColumnDef, ColumnType, Defined, IndexDef, IndexKind, OnExpire, Row, StagedIndex, TableDef, Value};

/// The projection the typed store maintains for a declared or staged index.
pub fn projection(def: &TableDef, index: &IndexDef, added: &[ColumnDef]) -> Option<Projection> {
    project(def, index, added, ordered_slices(def))
}

pub fn staged_projection(def: &TableDef, stage: &StagedIndex) -> Option<Projection> {
    project(def, &stage.index, &stage.added_columns, staged_slices(def, stage))
}

/// [`ordered_slices`] of the definition that the stage is prepared for.
pub fn staged_slices(def: &TableDef, stage: &StagedIndex) -> bool { projection_step::needs_slices(def.valid_time(), stage.target_expires) }

pub fn staged_projections(def: &TableDef, stage: &StagedIndex) -> impl Iterator<Item = Projection> {
    staged_projection(def, stage).into_iter()
}

fn sample_key<'a>(columns: &[String], field: impl Fn(&str) -> Option<&'a ColumnDef>) -> bool {
    let [.., kind, instant] = columns else { return false };
    projection_step::sample_suffix(
        field(kind).is_some_and(|c| c.ty == ColumnType::Int64),
        field(instant).is_some_and(|c| c.ty == ColumnType::Timestamp),
    )
}

fn ordered_measures<'a>(
    def: &TableDef, added: &[ColumnDef], columns: &[String], field: impl Fn(&str) -> Option<&'a ColumnDef>,
) -> Vec<String> {
    // Keep a bounded numeric sample alongside a time-ordered posting. The
    // projection identity includes the retained fields, including staged
    // additions. Six scalar tags and words plus expiry fit a 64-byte slot.
    if !sample_key(columns, field) { return Vec::new(); }
    let numeric: BTreeSet<_> = def.columns.iter().chain(added)
        .filter(|c| projection_step::retain_measure(
            c.ty == ColumnType::Int64, c.ty == ColumnType::Float64, columns.contains(&c.name),
        ))
        .map(|c| &c.name).collect();
    let count = projection_step::sample_count(numeric.len());
    numeric.into_iter().take(count).cloned().collect()
}

fn total_order(group_by: Vec<String>, on_expire: &OnExpire, keeps_erased: &bool) -> Ordered {
    use total_step::TotalOrder;
    match total_step::total_order(*on_expire, *keeps_erased) {
        TotalOrder::Folded(keeps_erased) => Ordered::ExpiryFoldedTotal { group_by, keeps_erased },
        TotalOrder::Kept => Ordered::KeptTotal { group_by },
        TotalOrder::Ordinary => Ordered::Total { group_by },
    }
}

fn total_sums<'a>(sums: &[String], field: impl Fn(&str) -> Option<&'a ColumnDef>) -> Option<Vec<SumColumn>> {
    use total_step::SumType;
    sums.iter().map(|column| Some(match total_step::sum_type(&field(column)?.ty)? {
        SumType::Int64 => SumColumn::Int64(column.clone()),
        SumType::Decimal { precision, scale } => SumColumn::Decimal { column: column.clone(), precision, scale },
    })).collect()
}

fn typed_recipe<'a>(
    index: &IndexDef, filters: &[String], field: impl Fn(&str) -> Option<&'a ColumnDef>,
) -> Option<[u8; 32]> {
    let (ordered, spatial) = total_step::recipe_inputs(&index.kind);
    let mut has_float = false;
    let declared = index.fields().filter_map(|name| {
        let column = field(name)?;
        has_float |= column.ty == ColumnType::Float64;
        Some((name, column))
    });
    // Sample measures contribute their backfills but never order a key.
    let retained = if ordered { filters } else { &[] };
    let values: Vec<_> = declared.chain(retained.iter().filter_map(|name| Some((name.as_str(), field(name)?))))
        .filter_map(|(name, column)| {
            let value = column.backfill.as_ref()?;
            (*value != Value::Null).then_some((name, value))
        }).collect();
    let backfills = projection_step::hash_backfills(values.len()).then(|| {
        let mut writer = rtdb_storage_encoding::digest::Sha256Writer::with_prefix(b"rtdb.index.v1/typed-backfills\0");
        writer.value(&values);
        writer.finalize()
    });
    if projection_step::float_recipe(ordered, spatial, has_float) {
        Some(canonical_digest(backfills))
    } else {
        backfills
    }
}

fn canonical_digest(backfills: Option<[u8; 32]>) -> [u8; 32] {
    let mut digest = Sha256::new_with_prefix(b"rtdb.index.v1/canonical-float-keys\0");
    if let Some(backfills) = backfills { digest.update(backfills); }
    digest.finalize().into()
}

fn row_order(columns: Vec<String>, sliced: bool) -> Ordered {
    if sliced { Ordered::SlicedRows { columns } } else { Ordered::Rows { columns } }
}

fn vector_dimensions(column: &ColumnDef) -> Option<u16> {
    total_step::dimensions(&column.ty)
}

fn vector_kind(
    column: &str, dimensions: u16, model: &Option<String>, router: rtdb_index::projection::RouterScheme,
) -> Kind {
    Kind::Vector { column: column.to_owned(), dimensions, encoding: VectorEncoding::Typed { model: model.clone() }, router }
}

fn projected_kind<'a>(
    def: &TableDef, index: &IndexDef, added: &[ColumnDef], sliced: bool, field: impl Fn(&str) -> Option<&'a ColumnDef>,
) -> Option<(Kind, Vec<String>, Vec<SumColumn>)> {
    let filtered = |kind, filters: &Vec<String>| (kind, filters.clone(), Vec::new());
    Some(match &index.kind {
        IndexKind::Ordered { columns } => (Kind::Ordered(row_order(columns.clone(), sliced)), ordered_measures(def, added, columns, field), Vec::new()),
        IndexKind::Total { group_by, sums, keeps_erased, on_expire, .. } =>
            (Kind::Ordered(total_order(group_by.clone(), on_expire, keeps_erased)), Vec::new(), total_sums(sums, field)?),
        IndexKind::Text { column, analyzer, filter_fields } => filtered(Kind::Text { column: column.clone(), analyzer: analyzer.0 }, filter_fields),
        IndexKind::Vector { column, filter_fields, model, router, .. } => filtered(vector_kind(column, vector_dimensions(field(column)?)?, model, *router), filter_fields),
        IndexKind::Spatial { column, filter_fields } => filtered(Kind::Spatial { column: column.clone(), encoding: SpatialEncoding::TypedPoint }, filter_fields),
    })
}

fn project(def: &TableDef, index: &IndexDef, added: &[ColumnDef], sliced: bool) -> Option<Projection> {
    let field = |name: &str| def.column(name).or_else(|| added.iter().find(|column| column.name == name));
    let (kind, filters, sums) = projected_kind(def, index, added, sliced, field)?;
    let partitions = Vec::new();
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
            && resolved_sums(def, sums)
    })
}

fn resolved_sums(def: &TableDef, sums: &[String]) -> bool {
    sums.iter().all(|name| def.column(name).is_some_and(|c| total_step::sum_type(&c.ty).is_some()))
}

fn declared_section<'a>(def: &TableDef, index: &'a IndexDef, generation: u64) -> Option<(&'a str, Projection, SectionKey)> {
    let projection = projection(def, index, &[])?;
    let key = SectionKey { table: def.table.table_ref(), identity: projection.identity(), generation };
    Some((index.name.as_str(), projection, key))
}

/// Every maintained index of `def`, by name, with its section key under the table's `generation`.
pub fn section_keys(def: &TableDef, generation: u64) -> impl Iterator<Item = (&str, Projection, SectionKey)> + '_ {
    def.indexes.iter().filter_map(move |index| declared_section(def, index, generation))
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
    if projection_step::omit_group(projection.sums.len(), checked.bare_place()) { return Ok(None); }
    checked.retained_group(row).ok_or_else(invalid).map(Some)
}

/// The section key `def`'s index `name` is read under at `generation`, where the typed store maintains it.
pub fn section_key(def: &TableDef, name: &str, generation: u64) -> Option<SectionKey> {
    def.indexes.iter().filter(|index| index.name == name)
        .find_map(|index| declared_section(def, index, generation)).map(|(.., key)| key)
}

/// The address range of a Total group in both signed sections and the durable residue ledger.
pub fn total_group_range(place: &[u8], group: &[Value]) -> Option<KeyRange> {
    total_group_key(place, group.iter().map(IndexValue::field)).map(prefix_range)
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
    use std::collections::BTreeMap;
    use rtdb_schema::model::F64;
    use rtdb_storage_encoding::index_key::OrderedField;

    #[test]
    fn kept_counts_skip_the_row_only_after_admission_and_preserve_null_group_fields() {
        struct Count;
        impl RowImage for Count {
            fn place(&self) -> &[u8] { panic!("count read a place") }
            fn id(&self) -> &[u8] { panic!("count read an id") }
            fn version(&self) -> VersionId { panic!("count read a version") }
            fn field(&self, _: &str) -> FieldValue<'_> { panic!("count read a field") }
        }
        let mut defined = Defined::fresh(TableDef {
            table: rtdb_schema::model::TableName::new("app", "totals").unwrap(),
            columns: vec![ColumnDef { name: "region".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
            indexes: vec![], valid_mode: false.into(), expires: true, primary_key: vec!["_id".into()], partition_by: None,
        });
        let mut projection = Projection {
            kind: Kind::Ordered(Ordered::ExpiryFoldedTotal { group_by: vec![], keeps_erased: true }),
            partitions: vec![], filters: vec![], sums: vec![], typed_recipe: None,
        };
        assert_eq!(kept_group(&defined, &projection, &Count).unwrap(), None);
        projection.kind = Kind::Ordered(Ordered::KeptTotal { group_by: vec!["region".into()] });
        assert!(kept_group(&defined, &projection, &Count).is_err());
        defined.uncovered_fields.insert("region".into());
        let image = Image {
            row: Row {
                key: rtdb_schema::model::PrimaryKey { prefix: b"a\0b".to_vec(), suffix: vec![1] },
                units: BTreeSet::new(), valid: rtdb_schema::model::ValidTime::ALWAYS, expires: None, columns: BTreeMap::new(),
            },
            version: VersionId { iid: [1; 16], system_from: 7, version: 1, ordinal: 0 },
        };
        let group = kept_group(&defined, &projection, &image.project(&[])).unwrap().unwrap();
        assert_eq!(group.key(), total_group_range(b"a\0b", &[Value::Null]).unwrap().0.as_slice());
        assert!(group.sums().is_empty());
    }

    #[test]
    fn recipes_resolve_each_field_once_and_distinguish_float_keys_from_samples() {
        let columns = [
            ColumnDef { name: "kind".into(), ty: ColumnType::Int64, nullable: true, backfill: Some(Value::Int64(8)) },
            ColumnDef { name: "at".into(), ty: ColumnType::Timestamp, nullable: true, backfill: Some(Value::Null) },
            ColumnDef { name: "temp".into(), ty: ColumnType::Float64, nullable: true, backfill: Some(Value::Float64(F64(1.5))) },
            ColumnDef { name: "score".into(), ty: ColumnType::Float64, nullable: true, backfill: None },
        ];
        let calls = std::cell::Cell::new(0);
        let field = |name: &str| {
            calls.set(calls.get() + 1);
            columns.iter().find(|c| c.name == name)
        };
        let mut writer = rtdb_storage_encoding::digest::Sha256Writer::with_prefix(b"rtdb.index.v1/typed-backfills\0");
        writer.value(&vec![("kind", Value::Int64(8)), ("temp", Value::Float64(F64(1.5)))]);
        let backfills = writer.finalize();
        let mut index = IndexDef { name: "series".into(), kind: IndexKind::Ordered {
            columns: vec!["kind".into(), "at".into()],
        } };
        assert_eq!(typed_recipe(&index, &["temp".into()], field), Some(backfills));
        assert_eq!(calls.replace(0), 3);
        index.kind = IndexKind::Ordered { columns: vec!["score".into(), "kind".into(), "at".into()] };
        assert_eq!(typed_recipe(&index, &["temp".into()], field), Some(canonical_digest(Some(backfills))));
        assert_eq!(calls.replace(0), 4);
        index.kind = IndexKind::Spatial { column: "missing".into(), filter_fields: vec!["kind".into(), "temp".into()] };
        assert_eq!(typed_recipe(&index, &["temp".into()], field), Some(canonical_digest(Some(backfills))));
        assert_eq!(calls.get(), 3);
    }

    #[test]
    fn a_named_section_is_the_first_resolved_declaration_of_that_name() {
        let ordered = |n| IndexDef {
            name: format!("by_{n}"), kind: IndexKind::Ordered { columns: vec![format!("c{n}")] },
        };
        let mut def = TableDef {
            table: rtdb_schema::model::TableName::new("app", "metrics").unwrap(),
            columns: (0..64).map(|n| ColumnDef {
                name: format!("c{n}"), ty: ColumnType::Int64, nullable: true, backfill: None,
            }).collect(),
            indexes: (2..64).map(ordered).collect(), valid_mode: true.into(), expires: true,
            primary_key: vec!["_id".into()], partition_by: None,
        };
        def.indexes.insert(0, IndexDef { name: "by_63".into(), kind: IndexKind::Total {
            group_by: vec![], sums: vec!["absent".into()], keeps_erased: false, overflow: Default::default(),
            on_expire: OnExpire::Drop, bound: None,
        } });
        def.indexes.push(IndexDef { name: "by_63".into(), ..ordered(0) });
        for generation in [0, u64::MAX] {
            for name in ["by_2", "by_23", "by_63", "absent"] {
                let expected = section_keys(&def, generation).find(|(index, ..)| *index == name).map(|(.., key)| key);
                assert_eq!(section_key(&def, name, generation), expected);
            }
            assert_eq!(section_key(&def, "by_63", generation).unwrap().identity, projection(&def, &ordered(63), &[]).unwrap().identity());
        }
    }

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
