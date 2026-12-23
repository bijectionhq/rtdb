use std::sync::{Arc, Mutex};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, StructArray, UnionArray};
use arrow_buffer::Buffer;
use arrow_schema::{DataType, Schema, SchemaRef, UnionFields, UnionMode};

use rtdb_value::error::Result;

use super::{invalid, projection::{self, ConfiguredField, Descriptors, Preparation}};
use crate::event::{COMMIT_POSITION_FIELD, ENTITY_KEY_FIELD, EVENT_ORIGIN_FIELD, DELETE_UNITS_FIELD, EVENT_POSITION_FIELD, RETRY_HORIZON_FIELD, WRITE_ADMISSION_FIELD};

pub(super) struct EventProjection {
    pub(super) schema: SchemaRef,
    fields: Vec<ConfiguredField>,
    indices: Vec<usize>,
    repeated_columns: Option<(SchemaRef, Vec<usize>)>,
    // Reuse only the fixed capacity covered by the file-opening reservation.
    descriptors: Mutex<Descriptors>,
}

impl EventProjection {
    pub(super) fn new(source: &Schema, columns: &[String], output_columns: Option<&[usize]>) -> Option<Self> {
        use ConfiguredField::{Children, Keep, Skip};
        let mut changed = false;
        let mut fields = Vec::new();
        let mut selections = Vec::new();
        for field in source.fields() {
            match field.name().as_str() {
                "op" => {
                    let DataType::Union(legs, UnionMode::Dense) = field.data_type() else { return None; };
                    let mut projected = Vec::new();
                    let mut select_legs = Vec::new();
                    for (id, leg) in legs.iter() {
                        if leg.name() != "put" {
                            projected.push((id, Arc::clone(leg)));
                            select_legs.push(Keep);
                            continue;
                        }
                        let DataType::Struct(children) = leg.data_type() else { return None; };
                        rtdb_columnar::from_field(leg).ok()?;
                        let mut select_children = Vec::new();
                        let mut retained = Vec::new();
                        for child in children {
                            if child.name() == "_id" || columns.contains(child.name()) {
                                retained.push(Arc::clone(child));
                                select_children.push(Keep);
                            } else {
                                changed = true;
                                select_children.push(Skip);
                            }
                        }
                        let leg = leg.as_ref().clone().with_data_type(DataType::Struct(retained.into()));
                        projected.push((id, Arc::new(leg)));
                        select_legs.push(Children(select_children));
                    }
                    let legs = UnionFields::try_new(projected.iter().map(|(id, _)| *id),
                        projected.iter().map(|(_, field)| Arc::clone(field))).ok()?;
                    fields.push(Arc::new(field.as_ref().clone().with_data_type(DataType::Union(legs, UnionMode::Dense))));
                    selections.push(Children(select_legs));
                }
                "_iid" | "_system_from" | "_valid_from" | "_valid_to" | "_recency" |
                    ENTITY_KEY_FIELD | COMMIT_POSITION_FIELD | DELETE_UNITS_FIELD | EVENT_ORIGIN_FIELD | EVENT_POSITION_FIELD | RETRY_HORIZON_FIELD | WRITE_ADMISSION_FIELD => {
                    fields.push(Arc::clone(field));
                    selections.push(Keep);
                }
                _ => {
                    selections.push(Skip);
                    changed = true;
                }
            }
        }
        if !changed { return None; }
        let indices: Vec<_> = selections.iter().enumerate()
            .filter_map(|(index, selection)| (!matches!(selection, Skip)).then_some(index)).collect();
        let schema = Arc::new(Schema::new_with_metadata(fields, source.metadata().clone()));
        let (schema, repeated_columns) = match output_columns {
            Some(output_columns) => {
                let mut positions = vec![None; source.fields().len()];
                for (position, &index) in indices.iter().enumerate() { *positions.get_mut(index)? = Some(position); }
                let output = output_columns.iter().map(|&index| positions.get(index).copied()).collect::<Option<Vec<_>>>()?;
                let output: Vec<_> = output.into_iter().flatten().collect();
                (Arc::new(schema.project(&output).ok()?), Some((schema, output)))
            }
            None => (schema, None),
        };
        Some(Self { schema, fields: selections, indices, repeated_columns, descriptors: Mutex::new(Descriptors::reusable()) })
    }

    pub(super) fn select_decoded(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let selected = self.repeated_columns.as_ref().map_or(&self.schema, |(schema, _)| schema);
        let columns = selected.fields().iter().zip(batch.columns().iter().zip(&self.fields)
            .filter(|(_, selection)| !matches!(selection, ConfiguredField::Skip))).map(|(field, (array, selection))| {
            let ConfiguredField::Children(legs) = selection else { return Ok(Arc::clone(array)); };
            let (Some(source), DataType::Union(fields, _)) = (array.as_any().downcast_ref::<UnionArray>(), field.data_type()) else {
                return Err(invalid("Projected event operations are not a union"));
            };
            let children = fields.iter().zip(legs).map(|((id, field), selection)| {
                let child = source.child(id);
                let ConfiguredField::Children(children) = selection else { return Ok(Arc::clone(child)); };
                let (Some(source), DataType::Struct(fields)) = (child.as_any().downcast_ref::<StructArray>(), field.data_type()) else {
                    return Err(invalid("Projected put documents are not structs"));
                };
                let arrays = source.columns().iter().zip(children)
                    .filter(|(_, selection)| !matches!(selection, ConfiguredField::Skip))
                    .map(|(array, _)| Arc::clone(array)).collect();
                StructArray::try_new_with_length(fields.clone(), arrays, source.nulls().cloned(), source.len())
                    .map(|array| Arc::new(array) as ArrayRef).map_err(invalid)
            }).collect::<Result<Vec<_>>>()?;
            UnionArray::try_new(fields.clone(), source.type_ids().clone(), source.offsets().cloned(), children)
                .map(|array| Arc::new(array) as ArrayRef).map_err(invalid)
        }).collect::<Result<Vec<_>>>()?;
        let columns = match &self.repeated_columns {
            Some((_, positions)) => positions.iter().map(|&index| columns.get(index).cloned()).collect::<Option<Vec<_>>>()
                .ok_or_else(|| invalid("Projected event page lacks a selected column"))?,
            None => columns,
        };
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options).map_err(invalid)
    }

    /// `None` where only the full decoder reads the page.
    pub(super) fn decode(
        &self, source: &SchemaRef, message: arrow_ipc::Message<'_>, body: &Buffer, native: bool,
    ) -> Result<Option<RecordBatch>> {
        let Some(batch) = message.header_as_record_batch() else { return Ok(None) };
        let version = message.version();
        let Some(plan) = projection::prepare(body, batch, source, version,
            |index, _| self.fields.get(index).map_or(projection::Selection::Keep, ConfiguredField::selection), Preparation::ReadPreparedFile, |_| Ok(()))?
            .filter(|plan| !plan.declines(native)) else { return Ok(None) };
        let indices = (self.indices.len() != source.fields().len()).then_some(self.indices.as_slice());
        plan.decode(native, source, indices, |_| Ok(Arc::clone(&self.schema)), Some(&self.descriptors)).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::Arc;

    use arrow_array::{cast::AsArray, types::TimestampMicrosecondType};
    use arrow_buffer::Buffer;
    use rtdb_value::{time::{EventPosition, Interval}, id::Iid, logical::{LogicalType, ScalarType}, ordered::StructFields, timestamp::Timestamp, position::TxId, value::Value};

    use crate::{event::{PutText, StoredEvent, StoredOperation}, batch::{EventBatch, build_event_batch}, ipc::{ArrowFile, inspect_file}};

    #[test]
    fn search_arrow_projection_decodes_only_selected_children_and_borrows_the_ipc_body() {
        let position = EventPosition { transaction: TxId(21), ordinal: 3 };
        let rows = vec![StoredEvent { admission: None, position: Some(position), iid: Iid([1; 16]), entity_key: None, origin: None, commit_position: 0,
            system_from: Timestamp(57), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(42)), ("body".into(), Value::Utf8("Indexed text".into())),
                ("embedding".into(), Value::list(vec![Value::F64(1.2); 2048])),
            ])),
        }];
        let double = LogicalType::Scalar(ScalarType::F64);
        let fields = StructFields::from([("_id".into(), LogicalType::Scalar(ScalarType::I64)),
            ("body".into(), LogicalType::Scalar(ScalarType::Utf8)), ("embedding".into(), LogicalType::list(double))]);
        let batch = build_event_batch(&rows, Some(fields), None).unwrap();
        let mut writer = arrow_ipc::writer::FileWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
        writer.write(&batch).unwrap();
        let buffer = Buffer::from(writer.into_inner().unwrap());
        let layout = inspect_file(&mut Cursor::new(buffer.as_slice())).unwrap();
        let mut file = ArrowFile::from_inspected_buffer(buffer.clone(), None, layout).unwrap();
        file.project_event_payload(&["body".into()]);

        let block = file.pages.block(0).unwrap();
        let range = file.pages.page_range(0).unwrap();
        let encoded = buffer.slice_with_length(range.start as usize, (range.end - range.start) as usize);
        let (header, body) = super::super::block_message(block, &encoded).unwrap();
        let message = arrow_ipc::root_as_message(&encoded[header]).unwrap();
        let projection = super::EventProjection::new(&file.pages.decoded_schema, &["body".into()], None).unwrap();
        let page = projection.decode(&file.pages.decoded_schema, message, &encoded.slice(body), true)
            .expect("projection must decode before falling back to full-page reads")
            .expect("a plain event layout is projected rather than declined");
        assert_eq!(page.schema(), file.schema());
        drop(file);
        let start = buffer.as_ptr() as usize;
        let timestamps = page.column_by_name("_system_from").unwrap().as_primitive::<TimestampMicrosecondType>();
        assert!((start..start + buffer.len()).contains(&(timestamps.values().as_ptr() as usize)));
        let event = EventBatch::new(page).unwrap();
        let row = event.borrow_event(0).unwrap();
        assert_eq!(event.header(0).unwrap().position, Some(position));
        assert!(matches!(row.put_text("body").unwrap(), PutText::Utf8("Indexed text")));
        assert!(matches!(row.put_text("embedding").unwrap(), PutText::Missing));
        assert!(matches!(row.put_identity().unwrap(), Some(rtdb_columnar::EntityIdRef::Integer(42))));
    }

    #[test]
    fn event_payload_projection_preserves_reordered_and_subset_file_columns() {
        let value = StoredEvent { admission: None, position: None, iid: Iid([2; 16]), entity_key: None, origin: None, commit_position: 0,
            system_from: Timestamp(14), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::I64(31)), ("body".into(), Value::Utf8("keep".into())),
                ("other".into(), Value::I64(49)),
            ])),
        };
        let fields = StructFields::from([("_id".into(), LogicalType::Scalar(ScalarType::I64)),
            ("body".into(), LogicalType::Scalar(ScalarType::Utf8)), ("other".into(), LogicalType::Scalar(ScalarType::I64))]);
        let batch = build_event_batch(&[value], Some(fields), None).unwrap();
        let schema = batch.schema();
        let projection = vec![schema.index_of("op").unwrap(), schema.index_of("_system_from").unwrap()];
        let repeated = vec![projection[0], projection[1], projection[0]];
        let reverse = (0..schema.fields().len()).rev().collect();
        let mut writer = arrow_ipc::writer::FileWriter::try_new(Vec::new(), &schema).unwrap();
        writer.write(&batch).unwrap();
        let buffer = Buffer::from(writer.into_inner().unwrap());
        let mut full = ArrowFile::from_buffer(buffer.clone(), None).unwrap();
        full.project_event_payload(&["body".into()]);
        let expected = full.read_page(0).unwrap();

        for (projection, repeats) in [(projection, false), (reverse, false), (repeated, true)] {
            let mut file = ArrowFile::from_buffer(buffer.clone(), Some(projection.clone())).unwrap();
            file.project_event_payload(&["body".into()]);
            let projected = expected.project(&projection).unwrap();

            assert_eq!(file.schema(), projected.schema());
            let page = file.read_page(0).unwrap();
            assert_eq!(page, projected);
            if repeats { assert!(Arc::ptr_eq(page.column(0), page.column(2))); }
        }
    }

}
