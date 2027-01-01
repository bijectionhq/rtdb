//! Admission of Arrow answers for clients that keep their pages columnar.
//! Consumers still check the query's scope, origin and permitted projection.

#[path = "arrow_answer_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arrow_answer_step;

use rtdb_schema::model::{
        ColumnDef, ColumnType, EXPIRES, ID, MAX_KEY_BYTES, TableDef, UNITS, VALID_FROM, VALID_TO, ValidTime,
        Value,
    };
use rtdb_read::read::{arrow_answer::SCORE, arrow_read_schema, ARROW_ORIGIN, ARROW_ORIGIN_DATABASE};
use rtdb_read::read::arrow_value::{arrow_value_at, column_type_from_field, validate_column_array};
use arrow_array::{Array, BinaryArray, Float64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Layout { Rows, Ranked }

pub fn system_column(name: &str) -> bool {
    arrow_answer_step::reserved(
        matches!(name, ID | UNITS),
        matches!(name, VALID_FROM | VALID_TO | EXPIRES),
        matches!(name, ARROW_ORIGIN | ARROW_ORIGIN_DATABASE),
    )
}

/// Validate the declaration even if there are no record batches.
pub fn columns<'a>(
    def: &'a TableDef, schema: &Schema, layout: Layout,
) -> Result<Vec<(usize, &'a ColumnDef)>, &'static str> {
    let native = arrow_read_schema(def);
    let score = (layout == Layout::Ranked).then(|| Field::new(SCORE, DataType::Float64, true));
    let expected = native.fields().iter().map(|field| field.as_ref()).chain(score.iter());
    if !arrow_answer_step::layout_width(schema.fields().len(), native.fields().len(), score.is_some())
        || !schema.fields().iter().map(|field| field.as_ref()).eq(expected)
    {
        return Err("Arrow answer disagrees with the declared fields");
    }
    let mut fields = native.fields().iter().enumerate().filter(|(_, field)| !system_column(field.name()));
    def.columns.iter().map(|column| {
        let (index, field) = fields.next().ok_or("missing declared Arrow field")?;
        if !arrow_answer_step::declared_name(field.name() == &column.name, column.name == SCORE) {
            return Err("an Arrow field shadows a system column");
        }
        Ok((index, column))
    }).collect()
}

/// Decode with the same markers, nesting and child validity as a submitted value.
pub fn value_at(field: &Field, array: &dyn Array, index: usize) -> Result<Value, &'static str> {
    if array.data_type() != field.data_type() { return Err("Arrow field and array types disagree"); }
    arrow_value_at(&column_type_from_field(field)?, array, index)
}

/// Physical value admission is shared with the writer. Required fields depend on the caller's projection.
pub fn validate_column(ty: &ColumnType, array: &dyn Array) -> Result<(), &'static str> {
    if &rtdb_read::read::arrow_data_type(ty) != array.data_type() { return Err("wrong Arrow answer column type"); }
    validate_column_array(ty, array)
}

fn validate_address(column: &BinaryArray, row: usize) -> Result<(), &'static str> {
    let (prefix, suffix) = column.is_valid(row).then(|| column.value(row))
        .and_then(rtdb_storage_encoding::index_key::split_ordered_component_cow).ok_or("invalid Arrow row key")?;
    for length in [prefix.len(), suffix.len()] {
        if !arrow_answer_step::address(Some(length), MAX_KEY_BYTES) { return Err("invalid Arrow row address"); }
    }
    Ok(())
}

/// Both answer layouts carry an address and temporal columns at every row.
pub fn validate_rows(def: &TableDef, batch: &RecordBatch) -> Result<(), String> {
    let address = |name: &str| batch.column_by_name(name)
        .and_then(|column| column.as_any().downcast_ref::<BinaryArray>())
        .ok_or("missing binary Arrow address");
    let time = |name: &str| batch.column_by_name(name)
        .and_then(|column| column.as_any().downcast_ref::<TimestampMicrosecondArray>())
        .ok_or("missing Arrow time column");
    let ids = address(ID)?;
    let starts = time(VALID_FROM)?;
    let stops = time(VALID_TO)?;
    let expires = time(EXPIRES)?;
    for row in 0..batch.num_rows() {
        validate_address(ids, row)?;
        let from = arrow_answer_step::valid_from(starts.is_valid(row).then(|| starts.value(row)));
        let to = stops.is_valid(row).then(|| stops.value(row));
        let valid = ValidTime::new(from, to).ok_or("empty Arrow valid-time interval")?;
        def.check_row_times(valid, expires.is_valid(row).then(|| expires.value(row)))?;
    }
    Ok(())
}

pub fn scores(batch: &RecordBatch) -> Result<&[f64], &'static str> {
    let scores = batch.column_by_name(SCORE).and_then(|column| column.as_any().downcast_ref::<Float64Array>())
        .ok_or("missing ranked Arrow scores")?;
    if !arrow_answer_step::complete_scores(scores.null_count(), scores.len())
        || !scores.values().iter().all(|score| arrow_answer_step::valid_score(score.is_finite(), *score >= 0.0))
    {
        return Err("invalid ranked Arrow score");
    }
    Ok(scores.values().as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_read::read::arrow_answer::SCORE;
    use std::sync::Arc;
    use arrow_array::ArrayRef;

    #[test]
    fn address_limits_count_decoded_prefix_bytes_and_opaque_suffix_bytes() {
        use rtdb_storage_encoding::row_key::row_key;

        let keys = BinaryArray::from_iter([
            Some(row_key(b"place", b"key")),
            Some(row_key(&vec![0; MAX_KEY_BYTES], &vec![0; MAX_KEY_BYTES])),
            Some(row_key(&vec![0; MAX_KEY_BYTES + 1], b"key")),
            Some(row_key(b"place", &vec![1; MAX_KEY_BYTES + 1])),
            Some(row_key(b"", b"key")),
            Some(row_key(b"place", b"")),
            Some(b"bad\0\x02key".to_vec()),
            None,
        ]);
        assert_eq!(validate_address(&keys, 0), Ok(()));
        assert_eq!(validate_address(&keys, 1), Ok(()));
        for at in 2..6 {
            assert_eq!(validate_address(&keys, at), Err("invalid Arrow row address"));
        }
        for at in 6..8 {
            assert_eq!(validate_address(&keys, at), Err("invalid Arrow row key"));
        }
    }

    #[test]
    fn typed_markers_are_judged_before_nulls_and_out_of_bounds_cells() {
        let array = BinaryArray::from(vec![None, Some(&b"abc"[..])]);
        let field = rtdb_read::read::arrow_field("id", &ColumnType::Id, true);
        assert_eq!(value_at(&field, &array, 1), Ok(Value::Id(b"abc".to_vec())));
        assert!(value_at(&field, &array, 2).is_err());
        let bad = field.with_metadata([(rtdb_read::read::ARROW_TYPED_KEY, "unknown")]);
        assert!(value_at(&bad, &array, 0).is_err());
        assert!(validate_column(&ColumnType::Int64, &BinaryArray::from(vec![None::<&[u8]>])).is_err());
    }

    #[test]
    fn a_ranked_page_requires_every_score() {
        for score in [None, Some(-1.0), Some(f64::NAN), Some(f64::INFINITY), Some(0.0)] {
            let array: ArrayRef = Arc::new(Float64Array::from(vec![score]));
            let batch = RecordBatch::try_from_iter([(SCORE, array)]).unwrap();
            assert_eq!(scores(&batch).is_ok(), score == Some(0.0));
        }
    }
}
