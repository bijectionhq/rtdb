use std::{collections::HashMap, sync::Arc};

use arrow_array::{Array, DictionaryArray, RecordBatch, StringArray, types::Int32Type};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use rtdb_budget::credit::{Credit, FundedVec, try_push};
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{
    FundedColumn, FundedColumnBuilder, FundedFixedSizeBinaryBuilder, FundedInt32Builder,
    FundedStringBuilder,
};
use rtdb_value::error::{Anomaly, Result};
use sha2::{Digest, Sha256};

use crate::error::protocol;

use super::arrow_output_error;

const MAX_ENTRIES: usize = 4096;
const MAX_SPELLING_BYTES: usize = 4096;
const MAX_DICTIONARY_TEXT_BYTES: usize = 1 << 20;

pub(super) struct HistoryLabels {
    column: usize,
    fields: Fields,
    pub(super) schema: SchemaRef,
}

impl HistoryLabels {
    pub(super) fn for_schema(source: &Schema) -> Option<Self> {
        let (column, label) = source
            .column_with_name("label")
            .filter(|(_, label)| label.data_type() == &DataType::Utf8)?;
        let fields = Fields::from(vec![
            Field::new("id", DataType::FixedSizeBinary(16), false),
            Field::new("canonical", DataType::Utf8, false),
        ]);
        let dictionary = DataType::Dictionary(
            Box::new(DataType::Int32),
            Box::new(DataType::Struct(fields.clone())),
        );
        let mut output = source.fields().to_vec();
        output[column] = Arc::new(label.clone().with_data_type(dictionary));
        let schema = Arc::new(Schema::new(output).with_metadata(source.metadata().clone()));
        Some(Self {
            column,
            fields,
            schema,
        })
    }

    pub(super) fn encode(
        &self,
        batch: &RecordBatch,
        memory: &Arc<MemoryBudget>,
    ) -> Result<RecordBatch> {
        let labels = batch
            .column(self.column)
            .as_any()
            .downcast_ref::<StringArray>()
            .filter(|labels| labels.null_count() == 0)
            .ok_or_else(|| protocol("History label dictionary requires non-null Utf8 spellings"))?;

        struct MapCharge {
            credit: Credit,
            bytes: usize,
        }
        impl Drop for MapCharge {
            fn drop(&mut self) {
                if self.bytes != 0 {
                    self.credit.release(self.bytes);
                }
            }
        }

        let credit = Credit::with_chunk(memory, 0);
        let mut indexes = FundedInt32Builder::with_capacity(&credit, labels.len())?;
        let mut by_spelling: HashMap<&str, i32> = HashMap::new();
        let mut map_charge = MapCharge {
            credit: credit.clone(),
            bytes: 0,
        };
        let mut spellings: FundedVec<&str> = FundedVec::new_in(credit.allocator());
        let mut text_bytes = 0usize;
        let entry_bytes = std::mem::size_of::<(&str, i32)>().saturating_mul(2);
        for spelling in labels.iter().flatten() {
            let index = if let Some(&index) = by_spelling.get(spelling) {
                index
            } else {
                text_bytes += spelling.len().min(MAX_SPELLING_BYTES + 1);
                if spellings.len() == MAX_ENTRIES
                    || spelling.len() > MAX_SPELLING_BYTES
                    || text_bytes > MAX_DICTIONARY_TEXT_BYTES
                {
                    return Err(dictionary_bound());
                }
                let index = spellings.len() as i32;
                map_charge.credit.charge(entry_bytes)?;
                map_charge.bytes += entry_bytes;
                by_spelling.insert(spelling, index);
                try_push(&mut spellings, spelling)?;
                index
            };
            indexes.append_value(index)?;
        }
        drop(by_spelling);
        drop(map_charge);

        let mut ids = FundedFixedSizeBinaryBuilder::with_capacity(&credit, spellings.len(), 16)?;
        let mut text = FundedStringBuilder::with_capacity(&credit, spellings.len(), text_bytes)?;
        for &spelling in &spellings {
            ids.append_value(&label_id(spelling))?;
            text.append_value(spelling)?;
        }
        let distinct_count = spellings.len();
        drop(spellings);

        let values = FundedColumn::from_struct(
            self.fields.clone(),
            vec![ids.finish()?, text.finish()?],
            None,
            distinct_count,
        )?;
        let (keys_array, _key_owners) = indexes.finish_primitive()?;
        let labels = DictionaryArray::<Int32Type>::try_new(keys_array, Arc::clone(values.array()))
            .map_err(arrow_output_error)?;
        let mut columns = batch.columns().to_vec();
        columns[self.column] = Arc::new(labels);
        RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(arrow_output_error)
    }
}

fn dictionary_bound() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.pgwire/history-label-bound",
        "History label dictionary exceeds its bound",
    )
    .with_kind(rtdb_value::error::AnomalyKind::ProgramLimitExceeded)
}

fn label_id(spelling: &str) -> [u8; 16] {
    let mut hash = Sha256::new();
    hash.update(b"bijection.native-root-catalog.v1");
    hash.update(5u64.to_be_bytes());
    hash.update(b"label");
    hash.update((spelling.len() as u64).to_be_bytes());
    hash.update(spelling.as_bytes());
    let mut id = [0; 16];
    id.copy_from_slice(&hash.finalize()[..16]);
    id
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text_batch(spellings: &[&str]) -> RecordBatch {
        RecordBatch::try_from_iter([(
            "label",
            Arc::new(StringArray::from_iter_values(spellings.iter().copied())) as _,
        )])
        .unwrap()
    }

    #[tokio::test]
    async fn replacement_and_carried_dictionary_pages_match_writer_frames() {
        use arrow_ipc::writer::StreamWriter;

        use super::super::{
            COPY_CHUNK_BYTES, CopyArrowEncoder, Writer, send_copy_arrow, tests::assert_copy_data_frames,
        };

        let first = text_batch(&["[]", "top"]);
        let labels = HistoryLabels::for_schema(first.schema_ref()).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        for replace in [true, false] {
            let (mut encoder, header) = CopyArrowEncoder::new(&labels.schema).unwrap();
            let mut reference = StreamWriter::try_new(Vec::new(), &labels.schema).unwrap();
            let mut wire = Writer::new(Vec::new(), Arc::clone(&memory));
            send_copy_arrow(&mut wire, std::slice::from_ref(&header), usize::MAX).await.unwrap();
            let expected_header = std::mem::take(reference.get_mut());
            assert_copy_data_frames(&wire.into_inner(), [expected_header.as_slice()]);

            for input in [first.clone(), text_batch(&["top", "[]"]), text_batch(&["top", "[]"])] {
                if replace {
                    reference = StreamWriter::try_new(Vec::new(), &labels.schema).unwrap();
                    assert_eq!(std::mem::take(reference.get_mut()), expected_header);
                }
                let batch = labels.encode(&input, &memory).unwrap();
                reference.write(&batch).unwrap();
                let page = encoder.write(&batch, replace, memory.reserve(64 * 1024).unwrap()).unwrap();
                let mut wire = Writer::new(Vec::new(), Arc::clone(&memory));
                send_copy_arrow(&mut wire, &page.messages, COPY_CHUNK_BYTES).await.unwrap();
                let expected = std::mem::take(reference.get_mut());
                assert_copy_data_frames(&wire.into_inner(), expected.chunks(COPY_CHUNK_BYTES));
            }
        }
    }

    #[test]
    fn history_label_dictionary_refuses_oversized_symbols_and_budgets_allocations() {
        let batch = text_batch(&["[]", "top", "[]"]);
        let encoder = HistoryLabels::for_schema(batch.schema_ref()).unwrap();
        let denied = MemoryBudget::new(0);
        assert!(encoder.encode(&batch, &denied).is_err());
        assert_eq!(denied.used_bytes(), 0);

        let memory = MemoryBudget::new(4 << 20);
        let output = encoder.encode(&batch, &memory).unwrap();
        assert!(memory.used_bytes() > 0);
        drop(output);
        assert_eq!(memory.used_bytes(), 0);

        let long = "x".repeat(MAX_SPELLING_BYTES + 1);
        assert!(encoder.encode(&text_batch(&[&long]), &memory).is_err());
        let entries: Vec<_> = (0..=MAX_ENTRIES).map(|i| i.to_string()).collect();
        let distinct: Vec<_> = entries.iter().map(String::as_str).collect();
        assert!(
            encoder
                .encode(&text_batch(&distinct[..MAX_ENTRIES]), &memory)
                .is_ok()
        );
        assert!(encoder.encode(&text_batch(&distinct), &memory).is_err());

        let payload = "x".repeat(MAX_SPELLING_BYTES - 4);
        let entries: Vec<_> = (0..=MAX_DICTIONARY_TEXT_BYTES / MAX_SPELLING_BYTES)
            .map(|i| format!("{i:04}{payload}"))
            .collect();
        let distinct: Vec<_> = entries.iter().map(String::as_str).collect();
        let limit = MAX_DICTIONARY_TEXT_BYTES / MAX_SPELLING_BYTES;
        assert!(
            encoder
                .encode(&text_batch(&distinct[..limit]), &memory)
                .is_ok()
        );
        assert!(encoder.encode(&text_batch(&distinct), &memory).is_err());
        assert_eq!(memory.used_bytes(), 0);
    }
}
