//! Scratch for a single ordered range. Keep the signed ranges beside their
//! decoded prefixes until the residual has selected the contributor set.
use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, BooleanArray, Int64Array, RecordBatch, StringArray};
use arrow_buffer::BooleanBuffer;

use super::{Column, ColumnType, Filter, KeyRange, TableDef, TypedValue as Value, evaluate_filter_mask,
    filter_supports_vectorized, index::AggregatePrefix, invalid_predicate};
use rtdb_value::error::Result;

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
        256usize.saturating_add(remaining.0.len().max(entry))
            .saturating_add(remaining.1.len().max(entry.saturating_add(1)))
            .saturating_add(entry)
            .saturating_add(fields)
            .saturating_add(entry.saturating_mul(3))
    }

    pub fn scratch(&self) -> usize {
        // Both range endpoints, optional id, decoded fields, projected
        // buffers, selection and weights. Reserve once at peak occupancy.
        let mut bytes = 256 + self.range.0.capacity() + self.range.1.capacity() + self.prefix.key.len();
        for (name, value) in &self.prefix.fields {
            bytes = bytes.saturating_add(256 + name.len() + 3 * value.charged_bytes());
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
        let mut columns = Vec::new();
        if let Some(term) = filter
            && filter_supports_vectorized(term, def)
            && term.references_only(&|column| matches!(column, Column::Field(_)))
        {
            for field in &def.columns {
                if term.references_only(&|column| !matches!(column, Column::Field(name) if name == &field.name)) {
                    continue;
                }
                if !matches!(field.ty, ColumnType::Int64 | ColumnType::Bool | ColumnType::Utf8 | ColumnType::Binary | ColumnType::Id)
                    || columns.len() == 16
                {
                    columns.clear();
                    break;
                }
                columns.push((field.name.as_str(), &field.ty));
            }
        }
        Self { filter, columns }
    }

    pub fn mask(&self, def: &TableDef, rows: &[Candidate<'_>]) -> Result<BooleanBuffer> {
        let Some(filter) = self.filter else { return Ok(BooleanBuffer::new_set(rows.len())); };
        if rows.len() == 1 || self.columns.is_empty() {
            return Ok(BooleanBuffer::collect_bool(rows.len(), |i| rows[i].prefix.matches(filter)));
        }
        let mut arrays = Vec::with_capacity(self.columns.len());
        for &(name, ty) in &self.columns {
            let values = rows.iter().map(|row| row.prefix.fields.get(name).unwrap_or(&Value::Null));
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
            let array = match ty {
                ColumnType::Int64 => project!(Int64Array, Value::Int64(v) => *v),
                ColumnType::Bool => project!(BooleanArray, Value::Bool(v) => *v),
                ColumnType::Utf8 => project!(StringArray, Value::Utf8(v) => v.as_str()),
                ColumnType::Binary => project!(BinaryArray, Value::Binary(v) => v.as_slice()),
                ColumnType::Id => project!(BinaryArray, Value::Id(v) => v.as_slice()),
                _ => unreachable!("only supported projected fields"),
            };
            arrays.push((name, array));
        }
        let batch = RecordBatch::try_from_iter(arrays)
            .map_err(|error| invalid_predicate(error.to_string()))?;
        evaluate_filter_mask(&batch, def, filter).expect("selection checked the residual")
    }
}

#[test]
fn residual_projects_only_observed_fields_and_matches_scalar_nulls() {
    use crate::{filter::{Compare, Predicate, ValidSelect}, model::{ColumnDef, IndexDef, IndexKind, TableName},
        query::{Query, Shape}, seek::{aggregate_index, ordered_prefix}};

    let def = TableDef {
        table: TableName::new("app", "docs").unwrap(),
        columns: vec![
            ColumnDef { name: "unused".into(), ty: ColumnType::Utf8, nullable: true, backfill: None },
            ColumnDef { name: "n".into(), ty: ColumnType::Int64, nullable: true, backfill: None },
        ],
        indexes: vec![IndexDef { name: "by_n".into(), kind: IndexKind::Ordered {
            columns: vec!["unused".into(), "n".into()],
        } }],
        valid_time: false, expires: false, place_by: None,
        domain: None,
    };
    let filter = Filter::Not(Box::new(Filter::Compare {
        column: Column::Field("n".into()), op: Compare::Ge, value: Value::Int64(2),
    }));
    let query = Query {
        predicate: Predicate { table: def.table.clone(), places: Default::default(), families: Default::default(),
            valid: ValidSelect::All, filter: Some(filter.clone()) },
        shape: Shape::Count, staged: Default::default(), section_after: None,
    };
    let plan = aggregate_index(&def, &query, None).unwrap();
    let ranges = [Value::Null, Value::Int64(1), Value::Int64(2)]
        .map(|n| ordered_prefix(b"p", &[Value::Utf8("unused".into()), n]).unwrap());
    let rows = ranges.iter().map(|range| Candidate {
        prefix: plan.prefix(&range.0).unwrap(), range: range.clone(),
    }).collect::<Vec<_>>();
    let selection = Selection::new(&def, Some(&filter));
    assert_eq!(selection.columns, vec![("n", &ColumnType::Int64)]);
    let mask = selection.mask(&def, &rows).unwrap();
    assert_eq!(mask.set_indices().collect::<Vec<_>>(), vec![0, 1]);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(mask.value(i), row.prefix.matches(&filter));
    }
}
