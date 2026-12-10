//! Derivation and decoding of typed projection keys.

use std::collections::BTreeMap;

use rtdb_value::index_key::{OrderedField, split_ordered_field};
use sha2::{Digest, Sha256};

use crate::{
    index::{projection::{Kind, Ordered, Projection, VersionId}, section::{IndexRead, ScanDirection, SectionKey, ValidSlice}},
    model::{ColumnDef, ColumnType, Defined, F64, IndexDef, IndexKind, TableDef, Value},
};

/// The projection the typed store maintains for a declared or staged index.
pub fn projection(def: &TableDef, index: &IndexDef, added: &[ColumnDef]) -> Option<Projection> {
    let field = |name: &str| def.column(name).or_else(|| added.iter().find(|column| column.name == name));
    let (kind, filters, sums) = match &index.kind {
        IndexKind::Ordered { columns } => {
            let columns = columns.clone();
            let ordered = if ordered_slices(def) { Ordered::SlicedRows { columns } } else { Ordered::Rows { columns } };
            (Kind::Ordered(ordered), Vec::new(), Vec::new())
        }
        IndexKind::Total { group_by, sums, keeps_erased } => {
            let group_by = group_by.clone();
            let ordered = if *keeps_erased { Ordered::KeptTotal { group_by } } else { Ordered::Total { group_by } };
            (Kind::Ordered(ordered), Vec::new(), sums.clone())
        }
        IndexKind::Text { column, analyzer, filter_fields } =>
            (Kind::Text { column: column.clone(), analyzer: analyzer.0 }, filter_fields.clone(), Vec::new()),
        IndexKind::Vector { column, filter_fields, model, .. } => {
            let ColumnType::Vector { dims } = &field(column)?.ty else { return None };
            (Kind::Vector { column: column.clone(), dimensions: *dims, model: model.clone() }, filter_fields.clone(), Vec::new())
        }
        IndexKind::Spatial { column, .. } =>
            (Kind::Spatial { column: column.clone() }, Vec::new(), Vec::new()),
    };
    let backfills: Vec<_> = index.fields().filter_map(|name| {
        let value = field(name)?.backfill.as_ref()?;
        (*value != Value::Null).then_some((name, value))
    }).collect();
    let backfills = (!backfills.is_empty()).then(|| {
        let canonical = bincode::serialize(&backfills).expect("a typed backfill has a fixed serialization");
        Sha256::new_with_prefix(b"rtdb.index.v1/typed-backfills\0").chain_update(canonical).finalize().into()
    });
    Some(Projection { kind, filters, partitions: Vec::new(), sums, backfills })
}

pub fn ordered_slices(def: &TableDef) -> bool { def.valid_time || def.expires }

/// Typed units cover every application column. Admission uses the same
/// projection shape that the erase path uses to construct a carry.
pub fn admit_kept_totals(def: &TableDef) -> rtdb_value::error::Result<()> {
    use crate::index::kept_total::{ErasedColumns, KeptTotal};
    for (_, projection, _) in section_keys(def, 0) {
        if matches!(projection.kind, Kind::Ordered(Ordered::KeptTotal { .. })) {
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
