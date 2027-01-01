//! What a page of puts takes in the record of its transaction, at the least.
//!
//! A record states each put with the name of its table and the raw bytes of its texts. The rest of a put counts for nothing
//! here, so a sum of these numbers never refuses a record that the log would carry.

#[path = "record_floor_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_floor_step;

use arrow_array::{Array, GenericByteArray, RecordBatch, StructArray, cast::AsArray, types::ByteArrayType};
use arrow_buffer::ArrowNativeType;
use arrow_schema::DataType;
use rtdb_storage_encoding::{byte_sum::ByteSum, id::TableRef};

/// The fewest bytes that the puts of `page`, one for each struct in its column `doc`, take in a record.
pub fn least_put_bytes(table: &TableRef, page: &RecordBatch) -> usize {
    let Some(documents) = page.column_by_name("doc").and_then(|column| column.as_struct_opt()) else { return 0 };
    let Some(rows) = record_floor_step::put_rows(documents.len(), documents.null_count()) else { return 0 };
    let names = ByteSum::of(table.schema.len()).plus(table.table.len()).times(rows);
    let texts = documents.fields().iter().zip(documents.columns())
        .filter(|(field, _)| rtdb_columnar::documents::plain_scalar_field(field))
        .fold(ByteSum::of(0), |sum, (_, column)| sum.plus(column_bytes(documents, &**column)));
    record_floor_step::least(names.with(texts).get())
}

/// The bytes that one column of texts or binaries states. A column of another type counts for nothing.
fn column_bytes(documents: &StructArray, column: &dyn Array) -> usize {
    match column.data_type() {
        DataType::Utf8 => stated(documents, column.as_string::<i32>()),
        DataType::Binary => stated(documents, column.as_binary::<i32>()),
        _ => 0,
    }
}

fn stated<T: ByteArrayType>(documents: &StructArray, texts: &GenericByteArray<T>) -> usize {
    (0..texts.len()).filter(|&row| record_floor_step::states_text(documents.is_valid(row), texts.is_valid(row)))
        .map(|row| texts.value_length(row).as_usize()).sum()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use arrow_schema::Field;
    use prost::Message;
    use {rtdb_storage_encoding::{ordered::StructFields, value::Value}, rtdb_value::time::Interval};

    use super::*;
    use crate::record_effect::Effect;

    #[test]
    fn the_floor_of_a_page_is_no_more_than_what_its_effects_take() {
        let table = TableRef::new("public", "docs");
        let texts = [Some("a note"), None, Some("")];
        let field = |name: &str, ty: DataType| Arc::new(Field::new(name, ty, true));
        let documents = StructArray::from(vec![
            (field("_id", DataType::Int64), Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
            (field("note", DataType::Utf8), Arc::new(StringArray::from(texts.to_vec())) as ArrayRef),
        ]);
        let page = RecordBatch::try_from_iter([("doc", Arc::new(documents) as ArrayRef)]).unwrap();
        let taken: usize = (1..).zip(texts).map(|(id, text)| {
            let mut cells = StructFields::from([("_id".to_owned(), Value::I64(id))]);
            if let Some(text) = text { cells.insert("note".to_owned(), Value::Utf8(text.to_owned())); }
            super::super::outcome::effect(&Effect::Put { table: table.clone(), valid: Interval::ALL, cells }).encoded_len()
        }).sum();
        assert_eq!(least_put_bytes(&table, &page), 3 * "publicdocs".len() + "a note".len());
        assert!(least_put_bytes(&table, &page) <= taken);
        assert_eq!(least_put_bytes(&table, &page.slice(0, 0)), 0);
    }
}
