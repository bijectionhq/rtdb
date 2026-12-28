//! Scratch for a single ordered range. Keep the signed ranges beside their
//! decoded prefixes until the residual has selected the contributor set.
use rtdb_typed_model::{filter::{Column, Filter}, read::invalid_predicate};
use rtdb_typed_model::summary_witness::aggregate_prefix::AggregatePrefix;
use rtdb_budget::workspace::checked_add_bytes;
use rtdb_schema::model::{ColumnType, TableDef, Value};
use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow_buffer::BooleanBuffer;

use super::{evaluate_filter_mask, filter_supports_vectorized, Admission, KeyRange};
use rtdb_budget::workspace::{checked_mul_bytes, with_scratch};
use rtdb_value::error::Result;

#[path = "analytics_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod analytics_step;
use analytics_step as step;

pub(super) const ROWS: usize = 128;
pub(super) const BYTES: usize = 256 * 1024;

pub(super) struct Candidate<'a> {
    pub prefix: AggregatePrefix<'a>,
    pub range: KeyRange,
}

impl Candidate<'_> {
    /// An upper bound on [`Self::scratch`] known before decoding `entry`.
    /// Each ordered field encodes a tag before at least the bytes its decoded
    /// value charges, so the decoded fields charge at most the entry length.
    /// `fields` is the per-field overhead across the summary width.
    pub fn ceiling(entry: usize, remaining: &KeyRange, fields: usize) -> usize {
        step::ceiling(entry, remaining.0.len(), remaining.1.len(), fields)
    }

    pub fn scratch(&self) -> usize {
        // Both range endpoints, optional id, decoded fields, projected
        // buffers, selection and weights. Reserve once at peak occupancy.
        let mut bytes = 256 + self.range.0.capacity() + self.range.1.capacity() + self.prefix.key.len();
        for (name, value) in &self.prefix.fields {
            bytes = step::plus(bytes, step::field_charge(name.len(), value.charged_bytes()));
        }
        bytes
    }
}

pub(super) struct Selection<'a> {
    filter: Option<&'a Filter>,
    columns: Vec<(&'a str, &'a ColumnType)>,
}

impl<'a> Selection<'a> {
    pub fn new(def: &'a TableDef, filter: Option<&'a Filter>) -> Self {
        let columns = match filter {
            Some(term) if step::projectable(
                filter_supports_vectorized(term, def),
                term.references_only(&|column| matches!(column, Column::Field(_))),
            ) => projected_columns(def, term),
            Some(_) | None => Vec::new(),
        };
        Self { filter, columns }
    }

    /// Exact checked upper bound on the transient Arrow column buffers and mask
    /// allocated by [`Self::mask`] for `rows`.
    fn arrow_scratch_bytes(&self, rows: &[Candidate<'_>]) -> Result<usize> {
        let count = u64::try_from(rows.len()).map_err(|_| invalid_predicate("Arrow batch row count overflow"))?;
        let bitmap = step::bitmap_bytes(count);
        let mut total = checked_add_bytes(bitmap, 64)?; // output BooleanBuffer + alignment
        for &(name, ty) in &self.columns {
            // Validity bitmap + array header alignment per column.
            total = checked_add_bytes(total, checked_add_bytes(bitmap, 128)?)?;
            let data = column_bytes(rows, name, ty, count, bitmap)?;
            total = checked_add_bytes(total, data)?;
        }
        usize::try_from(total).map_err(|_| invalid_predicate("Arrow scratch exceeds addressable memory"))
    }

    pub fn mask(&self, def: &TableDef, rows: &[Candidate<'_>], budget: &mut impl Admission) -> Result<BooleanBuffer> {
        let Some(filter) = self.filter else { return Ok(BooleanBuffer::new_set(rows.len())); };
        if step::scalar(rows.len(), self.columns.len()) {
            return Ok(rows.iter().map(|row| row.prefix.matches(filter)).collect());
        }
        let scratch = self.arrow_scratch_bytes(rows)?;
        with_scratch(budget, scratch, |_| {
            let mut arrays = Vec::with_capacity(self.columns.len());
            for &(name, ty) in &self.columns {
                let values = rows.iter().map(|row| row.prefix.fields.get(name).unwrap_or(&Value::Null));
                arrays.push((name, project_column(ty, values)?));
            }
            let batch = RecordBatch::try_from_iter(arrays)
                .map_err(|error| invalid_predicate(error.to_string()))?;
            evaluate_filter_mask(&batch, def, filter)
                .ok_or_else(|| invalid_predicate("A column projection holds only supported filters"))
        })?
    }
}

fn projected_columns<'a>(def: &'a TableDef, term: &Filter) -> Vec<(&'a str, &'a ColumnType)> {
    let mut columns = Vec::new();
    for field in &def.columns {
        if term.references_only(&|column| !matches!(column, Column::Field(name) if name == &field.name)) {
            continue;
        }
        let supported = matches!(field.ty, ColumnType::Int64 | ColumnType::Bool | ColumnType::Utf8 | ColumnType::Binary | ColumnType::Id);
        if !step::append_column(supported, columns.len()) { return Vec::new(); }
        columns.push((field.name.as_str(), &field.ty));
    }
    columns
}

fn column_bytes(rows: &[Candidate<'_>], name: &str, ty: &ColumnType, count: u64, bitmap: u64) -> Result<u64> {
    match ty {
        ColumnType::Int64 => checked_mul_bytes(count, 8),
        ColumnType::Bool => Ok(bitmap),
        ColumnType::Utf8 | ColumnType::Binary | ColumnType::Id => {
            let offsets = checked_mul_bytes(checked_add_bytes(count, 1)?, 4)?;
            checked_add_bytes(offsets, payload_bytes(rows, name)?)
        }
        _ => Err(invalid_predicate("A column projection holds only supported fields")),
    }
}

fn payload_bytes(rows: &[Candidate<'_>], name: &str) -> Result<u64> {
    let mut payload = 0u64;
    for row in rows {
        let len = match row.prefix.fields.get(name) {
            Some(Value::Utf8(s)) => s.len(),
            Some(Value::Binary(b) | Value::Id(b)) => b.len(),
            _ => 0,
        };
        let len = u64::try_from(len).map_err(|_| invalid_predicate("Arrow column payload overflow"))?;
        payload = checked_add_bytes(payload, len)?;
    }
    Ok(payload)
}

fn project_column<'a>(ty: &ColumnType, values: impl Iterator<Item = &'a Value>) -> Result<ArrayRef> {
    macro_rules! project {
        ($array:ty, $pattern:pat => $value:expr) => {{
            let array: $array = values.map(|cell| match cell {
                Value::Null => Ok(None),
                $pattern => Ok(Some($value)),
                _ => Err(invalid_predicate("Unexpected ordered field type")),
            }).collect::<Result<_>>()?;
            Arc::new(array) as ArrayRef
        }};
    }
    Ok(match ty {
        ColumnType::Int64 => project!(Int64Array, Value::Int64(v) => *v),
        ColumnType::Bool => project!(BooleanArray, Value::Bool(v) => *v),
        ColumnType::Utf8 => project!(StringArray, Value::Utf8(v) => v.as_str()),
        ColumnType::Binary => project!(BinaryArray, Value::Binary(v) => v.as_slice()),
        ColumnType::Id => project!(BinaryArray, Value::Id(v) => v.as_slice()),
        _ => return Err(invalid_predicate("A column projection holds only supported fields")),
    })
}

#[test]
fn range_ceiling_and_bitmap_round_outwards() {
    assert_eq!(step::ceiling(5, 7, 3, 17), 256 + 7 + 6 + 20 + 17);
    assert_eq!(step::ceiling(usize::MAX, 0, 0, 0), usize::MAX);
    assert_eq!([0, 1, 8, 9, u64::MAX].map(step::bitmap_bytes), [0, 1, 1, 2, 1 << 61]);
}

#[test]
fn residual_projects_only_observed_fields_and_matches_scalar_nulls() {
    use rtdb_typed_model::{filter::{Compare, Predicate, ValidSelect}, query::{Query, Shape}};
    use rtdb_typed_model::filter::ordered_key::ordered_prefix;
    use rtdb_schema::model::{ColumnDef, IndexDef, IndexKind, TableName};
    use crate::sections::index_seek::aggregate_index;

    let def = TableDef {
        table: TableName::new("app", "docs").unwrap(),
        columns: vec![
            ColumnDef { name: "unused".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
            ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None },
        ],
        indexes: vec![IndexDef { name: "by_n".into(), kind: IndexKind::Ordered {
            columns: vec!["unused".into(), "n".into()],
        } }],
        valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
    };
    let filter = Filter::Not(Box::new(Filter::Compare {
        column: Column::Field("n".into()), op: Compare::Ge, value: Value::Int64(2),
    }));
    let query = Query {
        predicate: Predicate { table: def.table.clone(), partition_in: Default::default(), partition_prefixes: Default::default(),
            valid: ValidSelect::All, filter: Some(filter.clone()) },
        shape: Shape::Count, staged: Default::default(), section_after: None,
    };
    let plan = aggregate_index(&def, &query).unwrap();
    let ranges = [Value::Null, Value::Int64(1), Value::Int64(2)]
        .map(|n| ordered_prefix(b"p", &[Value::Utf8("unused".into()), n]).unwrap());
    let rows = ranges.iter().map(|range| Candidate {
        prefix: plan.prefix(&range.0).unwrap(), range: range.clone(),
    }).collect::<Vec<_>>();
    let selection = Selection::new(&def, Some(&filter));
    assert_eq!(selection.columns, vec![("n", &ColumnType::Int64)]);
    let mut budget = rtdb_budget::workspace::Workspace::default();
    let mask = selection.mask(&def, &rows, &mut budget).unwrap();
    assert_eq!(budget.charged(), 0);
    assert!(budget.peak() > 0);
    assert_eq!(mask.set_indices().collect::<Vec<_>>(), vec![1], "not(null >= 2) is unknown");
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(mask.value(i), row.prefix.matches(&filter));
    }
    // Tight budget smaller than Arrow column scratch refuses BEFORE allocating Arrow arrays.
    let mut tight = rtdb_budget::workspace::Workspace::new(16);
    assert!(selection.mask(&def, &rows, &mut tight).is_err());
    assert_eq!(tight.charged(), 0);
}
