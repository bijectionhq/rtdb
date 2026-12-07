use std::sync::Arc;

use arrow_array::{Array, StructArray, TimestampMicrosecondArray, UnionArray, builder::{BinaryBuilder, BooleanBuilder, Int64Builder, TimestampMicrosecondBuilder}};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_columnar::from_field;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::data::PutText;
use rtdb_fold_persisted::live::IndexBatch;
use rtdb_plan::Field;
use rtdb_query_columnar::{Column, ColumnBatch, StoredVector, gather_cells, times};
use rtdb_fold_core::temporal::ResolvedRow;
use rtdb_format::SystemColumn;
use rtdb_value::{time::EventPosition, error::{Anomaly, Result}, logical::LogicalType, timestamp::Timestamp};

fn invalid(code: &str, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

fn size_error() -> Anomaly { invalid("column-size", "Column page exceeds addressable memory") }

/// The put leg each event batch stores a resolved row's cells in.
struct Source { batch: Arc<IndexBatch>, put: StructArray }

/// Gathers the scan's columns for rows that name their batch by its place in `sources`, in the order given.
pub fn gather(rows: &[ResolvedRow<(u32, u32)>], sources_in: &[Arc<IndexBatch>], columns: &[Field], memory: &Arc<MemoryBudget>,
    mut derived: impl FnMut(usize) -> Result<Option<Column>>) -> Result<ColumnBatch> {
    gather_with_funded_columns(rows, sources_in, columns, memory, |position| Ok(derived(position)?.map(|column| (column, None))))
}

pub fn gather_with_funded_columns(rows: &[ResolvedRow<(u32, u32)>], sources_in: &[Arc<IndexBatch>], columns: &[Field],
    memory: &Arc<MemoryBudget>,
    mut derived: impl FnMut(usize) -> Result<Option<(Column, Option<Arc<MemoryReservation>>)>>) -> Result<ColumnBatch> {
    let mut sources: Vec<Source> = Vec::new();
    // Each batch's operation union, and the sources its put legs became, found once per batch rather than per row.
    let mut batches: Vec<(UnionArray, Vec<(i8, usize)>)> = Vec::new();
    let mut index = vec![usize::MAX; sources_in.len()];
    let mut cells = Vec::with_capacity(rows.len());
    for row in rows {
        let (handle, position) = (row.source.0 as usize, row.source.1 as usize);
        let row_batch = sources_in.get(handle).ok_or_else(|| invalid("column-gather", "A resolved row names no batch"))?;
        let batch = match index[handle] {
            usize::MAX => {
                batches.push((row_batch.view().operations()?.clone(), Vec::new()));
                index[handle] = batches.len() - 1;
                batches.len() - 1
            }
            batch => batch,
        };
        let (op, legs) = &mut batches[batch];
        let leg = op.type_id(position);
        let source = match legs.iter().find(|(known, _)| *known == leg) {
            Some((_, source)) => *source,
            None => {
                let put = op.child(leg).as_any().downcast_ref::<StructArray>().ok_or_else(|| invalid("event-schema", "Visible event is not a put struct"))?.clone();
                sources.push(Source { batch: Arc::clone(row_batch), put });
                legs.push((leg, sources.len() - 1));
                sources.len() - 1
            }
        };
        cells.push((source, op.value_offset(position)));
    }
    let cells = Arc::new(cells);
    let base = columns.len().checked_mul(size_of::<Column>())
        .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
    let mut reservation = memory.reserve(base)?;
    let mut output = Vec::with_capacity(columns.len());
    let mut appended = Vec::new();
    for (position, field) in columns.iter().enumerate() {
        let (column, charge) = if let Some(derived) = derived(position)? {
            derived
        } else {
            let column = match field.name.as_str() {
                "_valid_from" => times("_valid_from", rows.iter().map(|row| row.valid_time.lower()), false),
                "_valid_to" => times("_valid_to", rows.iter().map(|row| row.valid_time.upper()), true),
                "_system_from" => times("_system_from", rows.iter().map(|row| row.system_time.lower()), false),
                "_system_to" => times("_system_to", rows.iter().map(|row| row.system_time.upper()), true),
                "_iid" => {
                    let iids = rows.iter().map(|row| sources_in[row.source.0 as usize].header(row.source.1 as usize).map(|header| header.iid.0)).collect::<Result<Vec<_>>>()?;
                    let array = arrow_array::FixedSizeBinaryArray::try_from_iter(iids.iter()).map_err(|error| invalid("column-gather", error))?;
                    Column::Arrow { array: Arc::new(array), field: Arc::new(ArrowField::new("_iid", DataType::FixedSizeBinary(16), false)),
                        logical: Some(LogicalType::Scalar(rtdb_value::logical::ScalarType::FixedSizeBinary(16))) }
                }
                name => stored(&sources, &cells, name)?,
            };
            (column, None)
        };
        let lease = Arc::get_mut(&mut reservation).ok_or_else(|| invalid("column-size", "A column page's charge is shared"))?;
        match charge {
            Some(charge) => {
                if appended.is_empty() {
                    let trailing = columns.len() - position;
                    let bytes = trailing.checked_mul(size_of::<Arc<MemoryReservation>>())
                        .and_then(|bytes| lease.bytes().checked_add(bytes)).ok_or_else(size_error)?;
                    lease.grow_to(bytes)?;
                    appended.reserve_exact(trailing);
                }
                appended.push(charge);
            }
            None if appended.is_empty() => {
                lease.grow_to(lease.bytes().checked_add(column.retained_bytes()?).ok_or_else(size_error)?)?;
            }
            None => appended.push(memory.reserve(column.retained_bytes()?)?),
        }
        output.push(column);
    }
    Ok(ColumnBatch::from_funded_parts(output, rows.len(), reservation, appended))
}

fn stored(sources: &[Source], cells: &Arc<Vec<(usize, usize)>>, name: &str) -> Result<Column> {
    let children: Vec<Option<StoredVector>> = sources.iter().map(|source| {
        let DataType::Struct(fields) = source.put.data_type() else { return None };
        let index = fields.iter().position(|field| field.name() == name)?;
        Some((Arc::clone(source.put.column(index)), Arc::clone(&fields[index]), source.batch.put_field_type(index).cloned(),
            Some(Arc::clone(source.batch.arrow_reservation()))))
    }).collect();
    gather_cells(children, cells, name)
}

pub fn history_column(name: &str, rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>], archive: bool,
    evidence: bool, memory: &Arc<MemoryBudget>) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let headers = || rows.iter().map(move |row| batches[row.source.0 as usize].header(row.source.1 as usize));
    let len = rows.len();
    let temporal_bytes = size_of::<i64>() + 1;
    let column = match SystemColumn::from_name(name) {
        Some(SystemColumn::ArchiveTxFrom) if archive => history_integers(name, len, false, memory,
            rows.iter().map(|row| Ok(Some(row.system_time.lower().0))))?,
        Some(SystemColumn::ArchiveTxTo) if archive => history_integers(name, len, true, memory, rows.iter().map(|row| {
            let end = row.system_time.upper();
            Ok((end != Timestamp::MAX).then_some(end.0))
        }))?,
        Some(SystemColumn::SystemFrom) if archive => history_vector(name, len, temporal_bytes, false, memory, || {
            let mut times = TimestampMicrosecondBuilder::with_capacity(len);
            for header in headers() { times.append_value(header?.system_from.0); }
            Ok(times.finish().with_timezone("UTC"))
        })?,
        Some(SystemColumn::SystemTo) if archive => history_vector(name, len, temporal_bytes, true, memory, || {
            Ok(TimestampMicrosecondArray::from_iter((0..len).map(|_| None::<i64>)).with_timezone("UTC"))
        })?,
        Some(SystemColumn::RangeEventPosition) if !archive && evidence => {
            let width = EventPosition::WIDTH as usize;
            let max_positions = i32::MAX as usize / width;
            history_vector(name, len, width + size_of::<i32>() + 1, true, memory, || {
                let mut positions = BinaryBuilder::with_capacity(len, len.min(max_positions) * width);
                let mut present = 0;
                for header in headers() {
                    if let Some(position) = header?.position {
                        if present == max_positions {
                            return Err(invalid("column-gather", "Event position bytes exceed binary offsets"));
                        }
                        positions.append_value(position.to_bytes());
                        present += 1;
                    } else {
                        positions.append_null();
                    }
                }
                Ok(positions.finish())
            })?
        }
        _ => return Ok(None),
    };
    Ok(Some(column))
}

fn history_integers(name: &str, len: usize, nullable: bool, memory: &Arc<MemoryBudget>,
    cells: impl Iterator<Item = Result<Option<i64>>>) -> Result<(Column, Arc<MemoryReservation>)> {
    history_vector(name, len, size_of::<i64>() + 1, nullable, memory, || {
        let mut integers = Int64Builder::with_capacity(len);
        for cell in cells { integers.append_option(cell?); }
        Ok(integers.finish())
    })
}

fn history_vector<A: Array + 'static>(name: &str, len: usize, cell_bytes: usize, nullable: bool,
    memory: &Arc<MemoryBudget>, build: impl FnOnce() -> Result<A>) -> Result<(Column, Arc<MemoryReservation>)> {
    let size_error = || invalid("column-size", "History column exceeds addressable memory");
    let bound = len.checked_mul(cell_bytes).and_then(|bytes| bytes.checked_add(1024)).ok_or_else(size_error)?;
    let mut charge = memory.reserve(bound)?;
    let array = Arc::new(build()?);
    let field = Arc::new(arrow_schema::Field::new(name, array.data_type().clone(), nullable));
    let logical = from_field(&field)?;
    let logical_bytes = logical.retained_bytes()?;
    let bytes = array.get_array_memory_size().checked_add(field.size())
        .and_then(|bytes| bytes.checked_add(logical_bytes)).ok_or_else(size_error)?;
    let lease = Arc::get_mut(&mut charge).expect("The history column owns its reservation");
    if bytes <= lease.bytes() { lease.shrink_to(bytes)?; } else { lease.grow_to(bytes)?; }
    Ok((Column::Arrow { array, field, logical: Some(logical) }, charge))
}

pub fn resolved_match_column(name: &str, query: Option<&rtdb_text::Query>,
    rows: &[ResolvedRow<(u32, u32)>], batches: &[Arc<IndexBatch>], memory: &Arc<MemoryBudget>,
    answer: impl Fn(usize, &ResolvedRow<(u32, u32)>, &rtdb_text::Query) -> Option<Option<bool>>) -> Result<rtdb_query_columnar::Column> {
    let mut values = BooleanBuilder::with_capacity(rows.len());
    for (index, row) in rows.iter().enumerate() {
        let Some(query) = query else {
            values.append_null();
            continue;
        };
        if let Some(value) = answer(index, row, query) {
            values.append_option(value);
            continue;
        }
        let text = resolved_text(name, row, batches)?;
        values.append_option(match text {
            PutText::Missing => None,
            PutText::Other => Some(false),
            PutText::Utf8(text) => {
                let _tokens = memory.reserve(256usize.saturating_add(text.len().saturating_mul(32)))?;
                Some(query.matches_text(text))
            }
        });
    }
    Ok(rtdb_query_columnar::Column::Arrow {
        array: Arc::new(values.finish()),
        field: Arc::new(arrow_schema::Field::new(name, DataType::Boolean, true)),
        logical: Some(rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Bool).maybe()),
    })
}

pub fn resolved_text<'a>(name: &str, row: &ResolvedRow<(u32, u32)>, batches: &'a [Arc<IndexBatch>]) -> Result<PutText<'a>> {
    Ok(match name {
        "_valid_to" if row.valid_time.upper() == Timestamp::MAX => PutText::Missing,
        "_system_to" if row.system_time.upper() == Timestamp::MAX => PutText::Missing,
        "_iid" | "_valid_from" | "_valid_to" | "_system_from" | "_system_to" => PutText::Other,
        _ => batches[row.source.0 as usize].view().borrow_event(row.source.1 as usize)?.put_text(name)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ListArray, NullArray};
    use rtdb_query_columnar::{conform, relayout_output};
    use rtdb_value::value::Value;

    #[test]
    fn a_funded_gather_keeps_the_original_charge_through_replay() {
        let memory = MemoryBudget::new(1 << 20);
        let fields = ["_valid_from", "funded", "_system_to"].into_iter().enumerate().map(|(i, name)| Field {
            id: rtdb_plan::ColumnId(i as u32), name: name.into(), qualifier: None,
            qualified_only: false, unnamed: false, data_type: LogicalType::Null,
        }).collect::<Vec<_>>();
        let owner = memory.reserve(8192).unwrap();
        let original = Arc::downgrade(&owner);
        let mut funded = Some((Column::Arrow {
            array: Arc::new(NullArray::new(0)), field: Arc::new(ArrowField::new("funded", DataType::Null, true)),
            logical: Some(LogicalType::Null),
        }, Some(owner)));
        let output = gather_with_funded_columns(&[], &[], &fields, &memory, |i| {
            Ok(if i == 1 { funded.take() } else { None })
        }).unwrap();

        assert_eq!(Arc::as_ptr(output.column_reservation(1)), original.as_ptr());
        assert_eq!(memory.used_bytes(), 8192 + 256 + 3 * size_of::<Column>() + 2 * size_of::<Arc<MemoryReservation>>()
            + output.columns[0].retained_bytes().unwrap() + output.columns[2].retained_bytes().unwrap());
        let replay = output.try_clone(&memory).unwrap();
        drop(output);
        assert_eq!(Arc::as_ptr(replay.column_reservation(1)), original.as_ptr());
        drop(replay);
        assert!(original.upgrade().is_none());
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn stored_list_projection_uses_arrow_for_contiguous_and_sparse_rows() {
        use arrow_array::Int64Array;
        use rtdb_format::data::{StoredEvent, StoredOperation};
        use rtdb_value::{id::Iid, time::Interval, logical::ScalarType, ordered::StructFields};

        let memory = MemoryBudget::new(1 << 22);
        let logical = LogicalType::list(LogicalType::Scalar(ScalarType::I64));
        let field = Field {
            id: rtdb_plan::ColumnId(0),
            name: "items".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: logical.clone(),
        };
        let events: Vec<_> = (0..3).map(|number| StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([number as u8; 16]),
            system_from: Timestamp(10),
            valid_time: Interval::ALL,
            operation: StoredOperation::Put(StructFields::from([(
                field.name.clone(), Value::list(vec![Value::I64(number)]),
            )])),
            recency: None,
        }).collect();
        let declared = StructFields::from([(field.name.clone(), logical.clone())]);
        let source = IndexBatch::copy_events_with_put_schema(&events, &declared, &memory).unwrap();
        let ops = source.view().operations().unwrap();
        let put = ops.child(ops.type_id(0)).as_any().downcast_ref::<StructArray>().unwrap();
        let values = put.column(0).as_any().downcast_ref::<ListArray>().unwrap().values();
        let input = values.as_any().downcast_ref::<Int64Array>().unwrap().values();
        let arrow_field = rtdb_columnar::to_field(&field.name, &logical).unwrap();

        for selection in [[0, 1], [0, 2]] {
            let rows = selection.map(|row| ResolvedRow {
                source: (0, row),
                valid_time: Interval::ALL,
                system_time: Interval::ALL,
            });
            let batch = gather(&rows, std::slice::from_ref(&source), std::slice::from_ref(&field), &memory, |_| Ok(None)).unwrap();
            let array = conform(&batch.columns[0], &logical, &arrow_field).unwrap();
            let output = array.as_any().downcast_ref::<ListArray>().unwrap();
            for (index, value) in selection.into_iter().enumerate() {
                let values = output.value(index);
                assert_eq!(values.as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[i64::from(value)]);
            }
            if selection == [0, 1] {
                let output_values = output.values().as_any().downcast_ref::<Int64Array>().unwrap();
                assert_eq!(output_values.values().as_ptr(), input.as_ptr());
            }
        }
    }

    #[test]
    fn stored_nested_union_projection_keeps_arrow_for_sparse_rows() {
        use rtdb_format::data::{StoredEvent, StoredOperation};
        use rtdb_value::{id::Iid, time::Interval, ordered::StructFields};

        let memory = MemoryBudget::new(1 << 22);
        let record = Value::Struct(StructFields::from([("a".into(), Value::I64(1))]));
        let list = Value::list(vec![Value::I64(2)]);
        let logical = LogicalType::from_legs([record.logical_type(), list.logical_type(), LogicalType::Null]);
        let field = Field {
            id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None,
            qualified_only: false, unnamed: false, data_type: logical.clone(),
        };
        let events = [record.clone(), Value::Null, list.clone()].into_iter().enumerate().map(|(row, value)| StoredEvent { position: None,
            origin: None,
            commit_position: 0,
            entity_key: None,
            iid: Iid([row as u8; 16]), system_from: Timestamp(10), valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("v".into(), value)])),
        }).collect::<Vec<_>>();
        let put_types = StructFields::from([("v".into(), logical.clone())]);
        let page = IndexBatch::copy_events_with_put_schema(&events, &put_types, &memory).unwrap();
        let rows = [2, 0].map(|row| ResolvedRow { source: (0, row), valid_time: Interval::ALL, system_time: Interval::ALL });

        let batch = gather(&rows, &[page], &[field], &memory, |_| Ok(None)).unwrap();

        let Column::Arrow { array, .. } = &batch.columns[0] else { panic!("Expected a projected Arrow union"); };
        let arrow_field = rtdb_columnar::to_field("v", &logical).unwrap();
        let retained = conform(&batch.columns[0], &logical, &arrow_field).unwrap();
        assert!(Arc::ptr_eq(array, &retained));
        assert_eq!(rtdb_columnar::read_value(&arrow_field, retained.as_ref(), 0).unwrap(), list);
        assert_eq!(rtdb_columnar::read_value(&arrow_field, retained.as_ref(), 1).unwrap(), record);
    }

    #[test]
    fn a_projection_absent_from_every_page_is_an_arrow_null_array() {
        let column = stored(&[], &Arc::new(vec![(0, 0), (0, 1)]), "missing").unwrap();
        assert!(matches!(&column, Column::Arrow { array, .. } if array.data_type() == &DataType::Null && array.len() == 2));
        assert_eq!(column.value(0).unwrap(), Value::Null);
    }

    #[test]
    fn a_mixed_struct_selection_preserves_source_values_and_aligns_arrow_output() {
        use rtdb_format::data::{StoredEvent, StoredOperation};
        use rtdb_value::{id::Iid, time::Interval, ordered::StructFields};

        let memory = MemoryBudget::new(1 << 22);
        let a = Value::Struct(StructFields::from([("a".into(), Value::I64(7))]));
        let b = Value::Struct(StructFields::from([("b".into(), Value::Bool(true))]));
        let source = |id, value: Option<Value>| {
            let fields: StructFields<Value> = value.into_iter().map(|value| ("v".into(), value)).collect();
            let schema = fields.iter().map(|(name, value)| (name.clone(), value.logical_type())).collect();
            let event = StoredEvent { position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([id; 16]), system_from: Timestamp(10), valid_time: Interval::ALL,
                operation: StoredOperation::Put(fields), recency: None };
            IndexBatch::copy_events_with_put_schema(&[event], &schema, &memory).unwrap()
        };
        let sources = [source(0, Some(a.clone())), source(1, Some(b.clone())), source(2, None)];
        let logical = a.logical_type().join(&b.logical_type()).maybe();
        let field = Field { id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: logical.clone() };
        let rows = [1, 2, 0, 1].map(|source| ResolvedRow { source: (source, 0), valid_time: Interval::ALL, system_time: Interval::ALL });
        let page = gather(&rows, &sources, &[field], &memory, |_| Ok(None)).unwrap();
        let Column::Selected(selected) = &page.columns[0] else { panic!("Expected source vectors with selected positions"); };
        assert_eq!(selected.null_test(true).unwrap(), [Some(false), Some(true), Some(false), Some(false)]);
        assert_eq!(page.columns[0].value(0).unwrap(), b);
        assert_eq!(page.columns[0].value(1).unwrap(), Value::Null);
        assert_eq!(page.columns[0].bound(1).unwrap(), std::mem::size_of::<Value>());
        assert_eq!(page.columns[0].value(2).unwrap(), a);
        let page = page.select(&[true, true, true, false], &memory).unwrap();
        drop(sources);

        let arrow = rtdb_columnar::to_field("v", &logical).unwrap();
        let (result, _scratch) = relayout_output(&page.columns[0], &logical, &arrow, &memory).unwrap().unwrap();

        let structs = result.as_any().downcast_ref::<StructArray>().unwrap();
        assert_eq!(structs.column_names(), ["a", "b"]);
        assert_eq!(structs.len(), 3);
        assert!(structs.is_null(1));
        assert_eq!(structs.column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap().iter().collect::<Vec<_>>(), [None, None, Some(7)]);
        assert_eq!(structs.column(1).as_any().downcast_ref::<arrow_array::BooleanArray>().unwrap().iter().collect::<Vec<_>>(), [Some(true), None, None]);
    }
}
