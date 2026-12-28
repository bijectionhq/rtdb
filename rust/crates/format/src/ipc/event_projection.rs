#[path = "event_projection_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod event_projection_step;

use std::sync::{Arc, Mutex};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, StructArray, UnionArray};
use arrow_buffer::Buffer;
use arrow_schema::{DataType, FieldRef, Schema, SchemaRef, UnionFields, UnionMode};

use rtdb_value::error::Result;

use rtdb_ipc::invalid;

use super::{
    projection::{self, ConfiguredField, Descriptors, Preparation},
    projection_step::{Step, asked, child_step, event_field, event_step, kept, source_positions},
};
use crate::batch::column_named;
use event_projection_step::{Reading, is_asked_for, leaves_out, places_within, reading};

type RepeatedColumns = (SchemaRef, Vec<usize>);

pub(super) struct EventProjection {
    pub(super) schema: SchemaRef,
    fields: Vec<ConfiguredField>,
    indices: Vec<usize>,
    repeated_columns: Option<RepeatedColumns>,
    // Reuse only the fixed capacity covered by the file-opening reservation.
    descriptors: Mutex<Descriptors>,
}

impl EventProjection {
    pub(super) fn new(source: &Schema, columns: &[String], output_columns: Option<&[usize]>) -> Option<Self> {
        let steps: Vec<_> = source.fields().iter().map(|field| event_step(column_named(field.name()))).collect();
        let mut nested = false;
        let mut fields = projection::kept_fields(source.fields(), &steps);
        let mut selections: Vec<_> = steps.iter().map(|&step| ConfiguredField::Whole(step)).collect();
        for (field, selection) in fields.iter_mut().zip(selections.iter_mut().filter(|selection| !selection.skips())) {
            if !matches!(selection, ConfiguredField::Whole(Step::Operations)) { continue; }
            let (projected, children, skipped) = projected_operations(field, columns)?;
            *field = projected;
            *selection = children;
            nested |= skipped;
        }
        if !is_asked_for(source.fields().len(), fields.len(), nested) { return None; }
        let steps = ConfiguredField::steps(&selections);
        let indices = kept(&steps);
        let schema = Arc::new(Schema::new_with_metadata(fields, source.metadata().clone()));
        let (schema, repeated_columns) = match output_columns {
            Some(output_columns) => {
                let (projected, repeat) = output_schema(schema, &steps, output_columns)?;
                (projected, Some(repeat))
            }
            None => (schema, None),
        };
        Some(Self { schema, fields: selections, indices, repeated_columns, descriptors: Mutex::new(Descriptors::reusable()) })
    }

    pub(super) fn select_decoded(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let selected = self.repeated_columns.as_ref().map_or(&self.schema, |(schema, _)| schema);
        let columns = selected.fields().iter().zip(batch.columns().iter().zip(&self.fields)
            .filter(|(_, selection)| !selection.skips())).map(|(field, (array, selection))| {
            selected_column(field, array, selection)
        }).collect::<Result<Vec<_>>>()?;
        let columns = match &self.repeated_columns {
            Some((_, positions)) => places_within(positions, &columns)
                .ok_or_else(|| invalid("Projected event page lacks a selected column"))?,
            None => columns,
        };
        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options).map_err(invalid)
    }

    /// `None` where only the full decoder reads the page.
    pub(super) fn decode(
        &self, source: &SchemaRef, message: rtdb_arrow_ipc::Message<'_>, body: &Buffer, native: bool,
    ) -> Result<Option<RecordBatch>> {
        let Some(batch) = message.header_as_record_batch() else { return Ok(None) };
        let version = message.version();
        let Some(plan) = projection::prepare(body, batch, source, version,
            |index, _| self.fields.get(index).map_or(projection::Selection::KEEP, ConfiguredField::selection), Preparation::ReadPreparedFile, |_| Ok(()))?
            .filter(|plan| !plan.declines(native)) else { return Ok(None) };
        let indices = source_positions(&self.indices, source.fields().len());
        plan.decode(native, source, indices, |_| Ok(Arc::clone(&self.schema)), Some(&self.descriptors)).map(Some)
    }
}

fn output_schema(schema: SchemaRef, steps: &[Step], columns: &[usize]) -> Option<(SchemaRef, RepeatedColumns)> {
    let output = asked(steps, columns)?;
    Some((Arc::new(schema.project(&output).ok()?), (schema, output)))
}

fn projected_leg(leg: &FieldRef, columns: &[String]) -> Option<(FieldRef, ConfiguredField, bool)> {
    if leg.name() != "put" {
        return Some((Arc::clone(leg), ConfiguredField::Whole(child_step(Step::Operations, false, false)), false));
    }
    let DataType::Struct(children) = leg.data_type() else { return None; };
    rtdb_columnar::from_field(leg).ok()?;
    let steps: Vec<_> = children.iter().map(|child| event_field(child.name(), columns)).collect();
    let retained = projection::kept_fields(children, &steps);
    let changed = leaves_out(children.len(), retained.len());
    let leg = Arc::new(leg.as_ref().clone().with_data_type(DataType::Struct(retained.into())));
    let selection = ConfiguredField::Children(steps.into_iter().map(ConfiguredField::Whole).collect());
    Some((leg, selection, changed))
}

fn projected_operations(field: &FieldRef, columns: &[String]) -> Option<(FieldRef, ConfiguredField, bool)> {
    let DataType::Union(legs, UnionMode::Dense) = field.data_type() else { return None; };
    let mut projected = Vec::new();
    let mut select_legs = Vec::new();
    let mut changed = false;
    for (id, leg) in legs.iter() {
        let (leg, selection, skipped) = projected_leg(leg, columns)?;
        projected.push((id, leg));
        select_legs.push(selection);
        changed |= skipped;
    }
    let legs = UnionFields::try_new(projected.iter().map(|(id, _)| *id),
        projected.iter().map(|(_, field)| Arc::clone(field))).ok()?;
    let field = Arc::new(field.as_ref().clone().with_data_type(DataType::Union(legs, UnionMode::Dense)));
    Some((field, ConfiguredField::Children(select_legs), changed))
}

fn selected_column(field: &FieldRef, array: &ArrayRef, selection: &ConfiguredField) -> Result<ArrayRef> {
    let parts = match selection { ConfiguredField::Children(legs) => Some(legs), ConfiguredField::Whole(_) => None };
    let form = parts.and_then(|_| {
        let DataType::Union(fields, _) = field.data_type() else { return None };
        array.as_any().downcast_ref::<UnionArray>().map(|source| (source, fields))
    });
    let (legs, (source, fields)) = match reading(parts, form) {
        Reading::Whole => return Ok(Arc::clone(array)),
        Reading::WrongForm => return Err(invalid("Projected event operations are not a union")),
        Reading::Part(legs, form) => (legs, form),
    };
    let children = fields.iter().zip(legs).map(|((id, field), selection)| {
        selected_leg(field, source.child(id), selection)
    }).collect::<Result<Vec<_>>>()?;
    UnionArray::try_new(fields.clone(), source.type_ids().clone(), source.offsets().cloned(), children)
        .map(|array| Arc::new(array) as ArrayRef).map_err(invalid)
}

fn selected_leg(field: &FieldRef, child: &ArrayRef, selection: &ConfiguredField) -> Result<ArrayRef> {
    let parts = match selection { ConfiguredField::Children(children) => Some(children), ConfiguredField::Whole(_) => None };
    let form = parts.and_then(|_| {
        let DataType::Struct(fields) = field.data_type() else { return None };
        child.as_any().downcast_ref::<StructArray>().map(|source| (source, fields))
    });
    let (children, (source, fields)) = match reading(parts, form) {
        Reading::Whole => return Ok(Arc::clone(child)),
        Reading::WrongForm => return Err(invalid("Projected put documents are not structs")),
        Reading::Part(children, form) => (children, form),
    };
    let arrays = source.columns().iter().zip(children)
        .filter(|(_, selection)| !selection.skips())
        .map(|(array, _)| Arc::clone(array)).collect();
    StructArray::try_new_with_length(fields.clone(), arrays, source.nulls().cloned(), source.len())
        .map(|array| Arc::new(array) as ArrayRef).map_err(invalid)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::sync::Arc;

    use arrow_array::{cast::AsArray, types::TimestampMicrosecondType};
    use arrow_buffer::Buffer;
    use rtdb_storage_encoding::{time::EventPosition, id::Iid, position::TxId};
    use {rtdb_value::{time::Interval, timestamp::Timestamp}, rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, ordered::StructFields, value::Value}};

    use crate::{event::{PutText, StoredEvent, StoredOperation}, batch::{EventBatch, build_event_batch}, ipc::ArrowFile};
    use rtdb_ipc::inspect_file;

    #[test]
    fn search_arrow_projection_decodes_only_selected_children_and_borrows_the_ipc_body() {
        let position = EventPosition { transaction: TxId(21), ordinal: 3 };
        let rows = vec![StoredEvent { position: Some(position), iid: Iid([1; 16]), entity_key: None, origin: None, commit_position: 0,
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
        let mut writer = rtdb_arrow_ipc::writer::FileWriter::try_new(Vec::new(), batch.schema_ref()).unwrap();
        writer.write(&batch).unwrap();
        let buffer = Buffer::from(writer.into_inner().unwrap());
        let layout = inspect_file(&mut Cursor::new(buffer.as_slice())).unwrap();
        let mut file = ArrowFile::from_inspected_buffer(buffer.clone(), None, layout).unwrap();
        file.project_event_payload(&["body".into()]);

        let block = file.pages.block(0).unwrap();
        let range = file.pages.page_range(0).unwrap();
        let encoded = buffer.slice_with_length(range.start as usize, (range.end - range.start) as usize);
        let (header, body) = rtdb_ipc::file::block_message(block, &encoded).unwrap();
        let message = rtdb_arrow_ipc::root_as_message(&encoded[header]).unwrap();
        let projection = super::EventProjection::new(file.pages.decoded_schema(), &["body".into()], None).unwrap();
        let page = projection.decode(file.pages.decoded_schema(), message, &encoded.slice(body), true)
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
        let value = StoredEvent { position: None, iid: Iid([2; 16]), entity_key: None, origin: None, commit_position: 0,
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
        let mut writer = rtdb_arrow_ipc::writer::FileWriter::try_new(Vec::new(), &schema).unwrap();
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
