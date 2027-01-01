use crate::gather::{GatherCustody, gather_column_rows, gather_rows};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, FixedSizeListArray, ListArray, MapArray, NullArray, UnionArray};
use arrow_schema::{DataType, Field as ArrowField};
use crate::copy_selected_cells;
use rtdb_budget::memory::MemoryBudget;
use rtdb_storage_encoding::{logical::{ListKind, LogicalType, ScalarType}, value::Value};

use crate::*;

#[test]
fn arrow_offset_limits_retain_the_number_and_other_errors_retain_their_wording() {
    use arrow_schema::ArrowError;

    let limit = arrow_error(ArrowError::OffsetOverflowError(0));
    assert_eq!(limit.code, crate::errors::OFFSET_OVERFLOW);
    assert_eq!(limit.message.as_deref(), Some("Offset overflow error: 0"));
    let invalid = ArrowError::InvalidArgumentError("bad offsets".into());
    let wording = invalid.to_string();
    let fault = arrow_error(invalid);
    assert_eq!(fault.code, crate::errors::RTDB_INVALID_ARROW);
    assert_eq!(fault.message.as_deref(), Some(wording.as_str()));
}

#[test]
fn nested_poll_grows_a_two_mebibyte_stack_at_the_half_mebibyte_mark() {
    assert_eq!(crate::batch_work_step::nested_stack(), (512 * 1024, 2 * 1024 * 1024));
}

#[test]
fn window_spans_keep_one_source_lease_without_cell_picks() {
    let memory = MemoryBudget::new(1 << 20);
    let mut batch = ColumnBatch::settled(Vec::new(), 4, memory.reserve(256).unwrap()).unwrap();
    let array = Arc::new(arrow_array::Int64Array::from(vec![10, 20, 30, 40]));
    let field = Arc::new(ArrowField::new("shift", DataType::Int64, false));
    let column = Column::Arrow { array, field, logical: Some(LogicalType::Scalar(ScalarType::I64)) };
    batch.append_column(column, memory.reserve(1024).unwrap(), &memory).unwrap();
    let owner = Arc::downgrade(batch.column_reservation(0));
    let (column, charge) = crate::spans::lend_column_span(&batch, 0, 1..3, &memory).unwrap().unwrap();
    let Column::Selected(selection) = &column else { panic!("Expected a funded span") };
    assert!(matches!(&selection.cells, SelectedRows::Span(rows) if *rows == (1..3)));
    drop(batch);
    assert!(owner.upgrade().is_some());
    assert_eq!(column.value(0).unwrap(), Value::I64(20));
    assert_eq!(column.value(1).unwrap(), Value::I64(30));
    drop((column, charge));
    assert!(owner.upgrade().is_none());
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn shifted_columns_share_the_input_reservations_across_appends() {
    use arrow_array::{StringArray, RecordBatch};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::Schema;

    let bytes = 1 << 20;
    let memory = MemoryBudget::new(bytes * 3);
    let child = Arc::new(ArrowField::new("item", DataType::Utf8, true));
    let array = ListArray::new(Arc::clone(&child), OffsetBuffer::new(vec![0, 1].into()),
        Arc::new(StringArray::from(vec!["x".repeat(bytes)])), None);
    let schema = Arc::new(Schema::new(vec![
        ArrowField::new("list", DataType::List(child), false),
        ArrowField::new("text", DataType::Utf8, false),
    ]));
    let input = RecordBatch::try_new(schema, vec![Arc::new(array), Arc::new(StringArray::from(vec!["y".repeat(bytes)]))]).unwrap();
    let mut batch = ColumnBatch::from_funded(crate::FundedBatch::admit_raw(input, &memory).unwrap(), &memory).unwrap();
    for _ in 0..8 {
        for position in [0, 1] {
            let (column, reservation) = gather_nullable_column(|_| &batch, &[Some((0, 0))], position, &memory).unwrap();
            batch.append_column(column, reservation, &memory).unwrap();
        }
    }
    assert_eq!(batch.working_set_bytes(&memory).unwrap(), distinct_charges(batch.page_charges(), &memory).unwrap());
    assert!(memory.used_bytes() < bytes * 2 + 64 * 1024);
    drop(batch);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn mixed_gather_retains_arrow_payloads_alongside_evaluated_cells() {
    let memory = MemoryBudget::new(1 << 20);
    let embedding = Value::list(vec![Value::F32(-0.0), Value::F32(2.0)]);
    let logical = embedding.logical_type();
    let field = Arc::new(crate::to_field("value", &logical).unwrap());
    let array = crate::copy_array(&logical, std::slice::from_ref(&embedding)).unwrap();
    let arrow = Column::Arrow { array: Arc::clone(&array), field, logical: Some(logical) };
    let (evaluated, eval_charge) = crate::pack_evaluated_column(&[Value::I64(3)], &memory).unwrap();
    let batches = [
        ColumnBatch::settled(vec![arrow], 1, memory.reserve(4096).unwrap()).unwrap(),
        ColumnBatch::settled(vec![evaluated], 1, eval_charge).unwrap(),
    ];
    let picks = [Some((1, 0)), Some((0, 0)), None, Some((0, 0))];
    let (column, _charge) = gather_column_cells(|index| &batches[index], picks.into_iter(), picks.len(), 0, true, &memory).unwrap();
    drop(batches);
    assert_eq!(column.value(0).unwrap(), Value::I64(3));
    assert_eq!(column.value(2).unwrap(), Value::Null);
    for row in [1, 3] {
        let (retained, _, _, offset) = column.arrow_cell(row).unwrap().unwrap();
        assert!(std::ptr::eq(retained, array.as_ref()));
        assert_eq!(offset, 0);
        assert_eq!(column.value(row).unwrap(), embedding);
    }
}

#[test]
fn mixed_gather_borrows_repeated_text_and_preserves_bottom_metadata() {
    let memory = MemoryBudget::new(1 << 20);
    let text = Value::Utf8("x".repeat(64 * 1024));
    let (evaluated, eval_charge) = crate::pack_evaluated_column(&[text.clone(), Value::Undefined], &memory).unwrap();
    let bottom = Column::Arrow {
        array: Arc::new(NullArray::new(1)),
        field: Arc::new(crate::to_field("value", &LogicalType::Nothing).unwrap()),
        logical: Some(LogicalType::Nothing),
    };
    let batches = [
        ColumnBatch::settled(vec![evaluated], 2, eval_charge).unwrap(),
        ColumnBatch::settled(vec![bottom], 1, memory.reserve(0).unwrap()).unwrap(),
    ];
    let scratch = memory.scope_with_limit(160 * 1024);
    let picks = [Some((0, 0)), None, Some((1, 0)), Some((0, 0))];
    let (column, charge) = gather_column_cells(|index| &batches[index], picks.into_iter(), picks.len(), 0, true, &scratch).unwrap();
    drop(batches);
    assert_eq!(column.value(0).unwrap(), text);
    assert!(matches!(column.arrow_cell(1), Some(None)));
    let (_, field, logical, _) = column.arrow_cell(2).unwrap().unwrap();
    assert!(!field.is_nullable());
    assert_eq!(logical, Some(&LogicalType::Nothing));
    assert_eq!(column.value(2).unwrap_err().code.name, "rtdb.columnar/zero-leg-read");
    assert_eq!(column.value(3).unwrap(), text);
    drop((column, charge));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn mixed_gather_packs_borrowed_records_timestamps_and_lists_in_pick_order() {
    use rtdb_storage_encoding::{list_value::ListValue, ordered::StructFields, logical::TimeUnit};

    let memory = MemoryBudget::new(1 << 20);
    let values = [
        Value::Struct(StructFields::from([("a".into(), Value::I64(42))])),
        Value::instant(-1001, TimeUnit::Millisecond, "Europe/Paris"),
        Value::List(ListValue::from_f32(arrow_array::Float32Array::from(vec![None, Some(-0.0)]))),
        Value::Struct(StructFields::from([("b".into(), Value::Null)])),
    ];
    let (column, col_charge) = crate::pack_evaluated_column(&values, &memory).unwrap();
    let batch = ColumnBatch::settled(vec![column], values.len(), col_charge).unwrap();
    let rows = [3, 1, 2, 0, 1];
    let picks = rows.into_iter().map(|row| Some((0, row)));
    let (column, charge) = gather_column_cells(|_| &batch, picks, rows.len(), 0, true, &memory).unwrap();
    drop(batch);
    for (position, source) in rows.into_iter().enumerate() {
        assert_eq!(column.value(position).unwrap(), values[source]);
    }
    drop((column, charge));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn fixed_size_vector_output_keeps_its_component_buffer() {
    let embedding = Value::FixedSizeList(rtdb_storage_encoding::list_value::ListValue::from_f32(arrow_array::Float32Array::from(vec![Some(-0.0), None, Some(f32::MAX)])));
    let logical = embedding.logical_type().maybe();
    let field = crate::to_field("embedding", &logical).unwrap();
    let array = crate::copy_array(&logical, &[embedding.clone(), Value::Null]).unwrap();
    let column = Column::Arrow { array: Arc::clone(&array), field: Arc::new(field.clone()), logical: Some(logical.clone()) };
    let kept = conform_column(&column, &logical, &field).unwrap();
    let components = |array: &ArrayRef| array.as_any().downcast_ref::<FixedSizeListArray>().unwrap().values().to_data().buffers()[0].as_ptr();
    assert_eq!(components(&kept), components(&array));
    assert_eq!(kept.null_count(), 1);
}

#[test]
fn evaluated_vectors_with_absent_rows_and_components_pack_into_one_arrow_column() {
    let memory = MemoryBudget::new(1 << 20);
    let vector = |values: Vec<Option<f32>>| Value::List(rtdb_storage_encoding::list_value::ListValue::from_f32(arrow_array::Float32Array::from(values)));
    let values = vec![vector(vec![Some(1.0), Some(-0.0)]), Value::Null, vector(vec![None, Some(f32::NAN)]), vector(vec![])];
    let (column, _charge) = pack_evaluated_column(&values, &memory).unwrap();
    let Column::Arrow { array, .. } = &column else { panic!("Expected one Arrow column") };
    let components = array.as_any().downcast_ref::<ListArray>().unwrap().values().as_any().downcast_ref::<arrow_array::Float32Array>().unwrap();
    assert_eq!(components.values().iter().map(|value| value.to_bits()).collect::<Vec<_>>()[..2], [1.0f32.to_bits(), (-0.0f32).to_bits()]);
    assert_eq!(components.values()[3].to_bits(), f32::NAN.to_bits());
    assert_eq!(column.value(1).unwrap(), Value::Null);
    assert_eq!(column.value(2).unwrap().list_view().unwrap().get(0).unwrap().into_owned(), Value::Null);
    assert_eq!(column.value(3).unwrap().list_view().unwrap().len(), 0);

    let mixed = vec![vector(vec![Some(1.0)]), Value::List(rtdb_storage_encoding::list_value::ListValue::from_f64(arrow_array::Float64Array::from(vec![2.0])))];
    let (Column::Arrow { array, .. }, _) = pack_evaluated_column(&mixed, &memory).unwrap() else {
        panic!("mixed widths share one Arrow column")
    };
    let child = array.as_any().downcast_ref::<ListArray>().unwrap().values();
    assert!(child.as_any().is::<UnionArray>());
}

#[test]
fn a_gather_retains_the_batch_reservation_for_a_repeated_vector() {
    let memory = MemoryBudget::new(1 << 20);
    let vector = Value::list((0..4096).map(|n| Value::F32(n as f32)).collect());
    let column = repeat_cell(&vector, 2).unwrap();
    let (array, ..) = column.arrow_cell(0).unwrap().unwrap();
    let bytes = array.get_array_memory_size();
    let batch = ColumnBatch::settled(vec![column], 2, memory.reserve(bytes * 2).unwrap()).unwrap();
    assert!(batch.column_reservation(0).bytes() >= bytes);
    let input = Arc::downgrade(batch.column_reservation(0));
    let (column, charge) = gather_column_rows(std::slice::from_ref(&batch), &[(0, 1)], 0, &memory).unwrap();
    drop(batch);
    assert!(input.upgrade().is_some());
    assert_eq!(column.value(0).unwrap(), vector);
    drop((column, charge));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn interleaving_a_contiguous_range_keeps_its_input_buffer() {
    let values = arrow_array::Int64Array::from(vec![10, 20, 30, 40]);
    let selected = interleave(&[&values], &[(0, 1), (0, 2)]).unwrap();
    let selected = selected.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
    assert_eq!(selected.values().as_ref(), &[20, 30]);
    assert_eq!(selected.values().as_ptr(), values.values()[1..].as_ptr());
}

#[test]
fn contiguous_fragment_selection_preserves_its_funded_source() {
    let memory = MemoryBudget::new(1 << 20);
    let array = arrow_array::Int64Array::from(vec![None, Some(20), None, Some(40)]);
    let pointer = array.values()[1..].as_ptr();
    let field = Arc::new(ArrowField::new("col", DataType::Int64, true));
    let grant = memory.reserve(array.get_array_memory_size()).unwrap();
    let selected = SelectedColumn::new(vec![Some((Arc::new(array), field, None, Some(grant)))],
        Arc::new(vec![(0, 1), (0, 2), (0, 3), (0, 0)]));
    let original = memory.used_bytes();
    let ((source, _, _), rows) = selected.fragment_source(0..3).unwrap();
    let borrowed = source.slice(rows.start, rows.len());
    let (gathered, charge) = selected.fragment_vector(0..3, &memory).unwrap();
    let borrowed = borrowed.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
    assert_eq!(borrowed.values().as_ptr(), pointer);
    assert_eq!(borrowed.iter().collect::<Vec<_>>(), vec![Some(20), None, Some(40)]);
    assert_eq!(gathered.0.as_ref(), borrowed as &dyn Array);
    drop((gathered, charge));
    assert_eq!(memory.used_bytes(), original);
    assert!(selected.fragment_source(1..4).is_none());
}

#[test]
fn ordered_gather_composes_previous_selections_and_keeps_arrow_custody() {
    use rtdb_storage_encoding::logical::ScalarType;

    let memory = MemoryBudget::new(2 << 20);
    let logical = LogicalType::list(LogicalType::Scalar(ScalarType::Binary));
    let wide = Value::list(vec![Value::Binary(vec![7; 1 << 20])]);
    let narrow = Value::list(vec![Value::Binary(vec![3; 4])]);
    let field = Arc::new(crate::to_field("payload", &logical).unwrap());
    let array = crate::build_array(&logical, std::slice::from_ref(&wide)).unwrap();
    let buffers = array.as_any().downcast_ref::<ListArray>().unwrap().values().to_data();
    let data = buffers.buffers()[1].as_ptr();
    let direct = Column::Arrow { array, field: Arc::clone(&field), logical: Some(logical.clone()) };

    let array = crate::build_array(&logical, std::slice::from_ref(&narrow)).unwrap();
    let lease = memory.reserve(array.get_array_memory_size()).unwrap();
    let selected = Column::Selected(SelectedColumn {
        sources: Arc::new(vec![None, Some((array, field, Some(logical), Some(lease)))]),
        cells: SelectedRows::Picks(Arc::new(vec![(0, 0), (1, 0)])),
    });
    let first = ColumnBatch::settled(vec![direct], 1, memory.reserve(256).unwrap()).unwrap();
    let second = ColumnBatch::settled(vec![selected], 2, memory.reserve(256).unwrap()).unwrap();
    drop(buffers);
    let inputs = [first, second];

    let gathered = gather_rows(&inputs, &[(1, 1), (0, 0), (1, 0), (1, 1), (0, 0)], &[0], GatherCustody::Compact, &memory).unwrap();
    drop(inputs);

    let Column::Selected(selected) = &gathered.columns[0] else { panic!("Expected Arrow positions") };
    let ((array, ..), row) = selected.source(1).unwrap().unwrap();
    let output = array.as_any().downcast_ref::<ListArray>().unwrap().values().to_data();
    assert_eq!(output.buffers()[1].as_ptr(), data);
    assert_eq!(row, 0);
    assert!(memory.used_bytes() >= 1 << 20);
    let payload = gathered.working_set_bytes(&memory).unwrap() - distinct_charges(gathered.page_charges(), &memory).unwrap();
    assert!(payload >= 1 << 20);
    let duplicate = ColumnBatch::settled(
        vec![gathered.columns[0].duplicate(), gathered.columns[0].duplicate()], 5, memory.reserve(256).unwrap(),
    ).unwrap();
    assert_eq!(duplicate.working_set_bytes(&memory).unwrap() - distinct_charges(duplicate.page_charges(), &memory).unwrap(), payload);
    assert_eq!((0..5).map(|row| gathered.columns[0].value(row).unwrap()).collect::<Vec<_>>(),
        [narrow.clone(), wide.clone(), Value::Null, narrow, wide]);
    drop(duplicate);
    drop((output, gathered));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn ordered_gather_keeps_missing_fixed_binary_as_positions() {
    use rtdb_storage_encoding::logical::ScalarType;

    let memory = MemoryBudget::new(2 << 20);
    let ty = LogicalType::Scalar(ScalarType::FixedSizeBinary(1 << 20));
    let value = Value::FixedSizeBinary(vec![1; 1 << 20]);
    let column = Column::Arrow {
        array: crate::build_array(&ty, std::slice::from_ref(&value)).unwrap(),
        field: Arc::new(crate::to_field("payload", &ty).unwrap()),
        logical: Some(ty),
    };
    let null = Column::Arrow {
        array: Arc::new(arrow_array::NullArray::new(1)),
        field: Arc::new(ArrowField::new("payload", DataType::Null, true)),
        logical: Some(LogicalType::Null),
    };
    let page = |column| ColumnBatch::settled(vec![column], 1, memory.reserve(256).unwrap()).unwrap();
    let inputs = [page(column), page(null)];

    let gathered = gather_rows(&inputs, &[(1, 0), (0, 0)], &[0], GatherCustody::Compact, &memory).unwrap();

    assert!(matches!(gathered.columns[0], Column::Selected(_)));
    assert_eq!(gathered.columns[0].value(0).unwrap(), Value::Null);
    assert_eq!(gathered.columns[0].value(1).unwrap(), value);
}

#[test]
fn join_build_gather_uses_page_positions_at_arrow_width() {
    let memory = MemoryBudget::new(1 << 20);
    let page = |values: Vec<Option<i64>>| {
        let len = values.len();
        let column = Column::Arrow {
            array: Arc::new(arrow_array::Int64Array::from(values)),
            field: Arc::new(ArrowField::new("value", DataType::Int64, true)),
            logical: None,
        };
        ColumnBatch::settled(vec![column], len, memory.reserve(1024).unwrap()).unwrap()
    };
    let pages = [page(vec![Some(3), None]), page(vec![Some(7)])];
    let matches = [(1, 0), (0, 1), (1, 0), (0, 0)].repeat(16_384);
    let (column, charge) = gather_column_rows(&pages, &matches, 0, &memory).unwrap();
    assert!(gather_column_rows(&pages, &[(1, 1)], 0, &memory).is_err());
    assert!(gather_column_rows(&pages, &[(2, 0)], 0, &memory).is_err());
    assert!(gather_column_rows(&pages, &[(0, 0)], 1, &memory).is_err());
    drop(pages);
    {
        let Column::Arrow { array, .. } = &column else { panic!("expected a compact build column"); };
        let result = array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
        assert!(result.iter().eq([Some(7), None, Some(7), Some(3)].into_iter().cycle().take(matches.len())));
    }
    drop((column, charge));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn a_flat_gather_admits_many_matches_at_arrow_width() {
    let memory = MemoryBudget::new(1 << 20);
    let column = Column::Arrow {
        array: Arc::new(arrow_array::Int64Array::from(vec![42])),
        field: Arc::new(ArrowField::new("value", DataType::Int64, false)),
        logical: None,
    };
    let page = ColumnBatch::settled(vec![column], 1, memory.reserve(256).unwrap()).unwrap();
    let rows = vec![(0, 0); 65_536];

    let short = MemoryBudget::new(1 << 18);
    let refused = gather_rows(&[&page], &rows, &[0], GatherCustody::Compact, &short);
    assert!(matches!(refused, Err(error) if error.is_memory_exhausted()));
    assert_eq!(short.used_bytes(), 0);

    let output = gather_rows(&[page], &rows, &[0], GatherCustody::Compact, &memory).unwrap();

    let Column::Arrow { array, .. } = &output.columns[0] else { panic!("Expected an Arrow vector") };
    let array = array.as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
    assert_eq!(array.len(), rows.len());
    assert!(array.values().iter().all(|&value| value == 42));
    drop(output);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn compact_gather_preserves_scalar_types_nulls_and_source_order() {
    let memory = MemoryBudget::new(1 << 20);
    let input = |n: i64| ColumnBatch::from_rows(&[
        vec![Value::I64(n), Value::Utf8(format!("row-{n}")), Value::Bool(n == 1)],
        vec![Value::Null, Value::Null, Value::Null],
    ], &memory).unwrap();
    let sources = [input(1), input(2)];
    let rows = [(1, 0), (0, 1), (0, 0), (1, 0), (1, 1)];
    let projection = [2, 1, 0, 1];
    for custody in [GatherCustody::Compact, GatherCustody::RetainSources] {
        let output = gather_rows(&sources, &rows, &projection, custody, &memory).unwrap();
        assert_eq!(output.len, rows.len());
        assert_eq!(output.columns.len(), projection.len());
        for (&position, column) in projection.iter().zip(&output.columns) {
            assert_eq!(matches!(column, Column::Arrow { .. }), custody == GatherCustody::Compact);
            for (index, &(source, row)) in rows.iter().enumerate() {
                assert_eq!(column.value(index).unwrap(), sources[source].columns[position].value(row).unwrap());
            }
        }
    }
    drop(sources);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn compact_gather_respects_sliced_validity_and_both_byte_offset_widths() {
    use arrow_array::{BinaryArray, LargeBinaryArray, LargeStringArray, StringArray};

    let text = vec![Some("skip"), Some("α"), None, Some(""), Some("東京"), Some("tail")];
    let bytes = text.iter().map(|value| value.map(str::as_bytes)).collect::<Vec<_>>();
    let inputs: [ArrayRef; 4] = [
        Arc::new(StringArray::from(text.clone())), Arc::new(LargeStringArray::from(text)),
        Arc::new(BinaryArray::from(bytes.clone())), Arc::new(LargeBinaryArray::from(bytes)),
    ];
    for array in inputs {
        let memory = MemoryBudget::new(1 << 20);
        let page = |start| {
            let column = Column::Arrow {
                array: array.slice(start, 3), field: Arc::new(ArrowField::new("x", array.data_type().clone(), true)),
                logical: None,
            };
            ColumnBatch::settled(vec![column], 3, memory.reserve(8192).unwrap()).unwrap()
        };
        let sources = [page(1), page(3)];
        let picks = [(1, 1), (0, 1), (0, 0), (1, 0), (1, 1), (0, 2)];
        let output = gather_rows(&sources, &picks, &[0], GatherCustody::Compact, &memory).unwrap();
        let Column::Arrow { array: gathered, .. } = &output.columns[0] else { panic!("expected compact bytes") };
        for (row, expected) in [4, 2, 1, 3, 4, 3].into_iter().enumerate() {
            assert_eq!(gathered.slice(row, 1).to_data(), array.slice(expected, 1).to_data());
        }
        drop(output);
        drop(sources);
        assert_eq!(memory.used_bytes(), 0);
    }
}

#[test]
fn compact_gather_detaches_contiguous_rows_even_when_the_source_is_already_sliced() {
    let large = "x".repeat(1 << 18);
    let input: ArrayRef = Arc::new(arrow_array::StringArray::from(vec![large.as_str(), "first", "second"]));
    for (array, start) in [(Arc::clone(&input), 1), (input.slice(1, 2), 0)] {
        let source_memory = MemoryBudget::new(1 << 20);
        let output_memory = MemoryBudget::new(1 << 14);
        let len = array.len();
        let column = Column::Arrow {
            array, field: Arc::new(ArrowField::new("text", DataType::Utf8, false)),
            logical: Some(LogicalType::Scalar(ScalarType::Utf8)),
        };
        let sources = [ColumnBatch::settled(vec![column], len, source_memory.reserve(1 << 19).unwrap()).unwrap()];
        let picks = [(0, start), (0, start + 1)];
        let output = gather_rows(&sources, &picks, &[0], GatherCustody::Compact, &output_memory).unwrap();
        drop(sources);
        assert_eq!(source_memory.used_bytes(), 0);
        let Column::Arrow { array, .. } = &output.columns[0] else { panic!("expected compact text") };
        assert!(array.get_buffer_memory_size() < 8192);
        assert_eq!(output.columns[0].value(0).unwrap(), Value::Utf8("first".into()));
        assert_eq!(output.columns[0].value(1).unwrap(), Value::Utf8("second".into()));
        drop(output);
        assert_eq!(output_memory.used_bytes(), 0);
    }
}

#[test]
fn compact_gather_keeps_positions_only_for_picked_text_with_bytes_behind_a_null() {
    use arrow_buffer::{NullBuffer, OffsetBuffer};

    let memory = MemoryBudget::new(1 << 20);
    let array = arrow_array::StringArray::new(
        OffsetBuffer::new(vec![0, 2, 8, 8].into()), b"okhidden".to_vec().into(),
        Some(NullBuffer::from(vec![true, false, false])),
    );
    let column = Column::Arrow {
        array: Arc::new(array),
        field: Arc::new(ArrowField::new("text", DataType::Utf8, true)),
        logical: None,
    };
    let sources = [ColumnBatch::settled(vec![column], 3, memory.reserve(256).unwrap()).unwrap()];
    let clean = gather_rows(&sources, &[(0, 2), (0, 0)], &[0], GatherCustody::Compact, &memory).unwrap();
    assert!(matches!(clean.columns[0], Column::Arrow { .. }));
    assert_eq!(clean.columns[0].value(0).unwrap(), Value::Null);
    assert_eq!(clean.columns[0].value(1).unwrap(), Value::Utf8("ok".into()));
    let dirty = gather_rows(&sources, &[(0, 1), (0, 0)], &[0], GatherCustody::Compact, &memory).unwrap();
    assert!(matches!(dirty.columns[0], Column::Selected(_)));
    drop(sources);
    assert_eq!(dirty.columns[0].value(0).unwrap(), Value::Null);
    assert_eq!(dirty.columns[0].value(1).unwrap(), Value::Utf8("ok".into()));
}

#[test]
fn sparse_fixed_lists_copy_only_the_active_union_children() {
    use rtdb_storage_encoding::logical::ScalarType;

    let width = 1 << 20;
    let logical = LogicalType::List { kind: ListKind::FixedSizeList(1), element: Box::new(LogicalType::from_legs([
        LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::FixedSizeBinary(width)),
    ])) };
    let values = [Value::I64(1), Value::FixedSizeBinary(vec![0; width as usize]), Value::I64(3)].into_iter()
        .map(|value| Value::FixedSizeList(vec![value].into())).collect::<Vec<_>>();
    let array = crate::build_array(&logical, &values).unwrap();

    let selected = copy_selected_cells(&[array.as_ref()], &[(0, 0), (0, 2)]).unwrap();

    let lists = selected.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
    let union = lists.values().as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(union.child(1).len(), 0);
    assert!(selected.get_array_memory_size() < width as usize);
    let field = crate::to_field("v", &logical).unwrap();
    assert_eq!(crate::read_value(&field, selected.as_ref(), 0).unwrap(), values[0]);
    assert_eq!(crate::read_value(&field, selected.as_ref(), 1).unwrap(), values[2]);
}

#[test]
fn selecting_one_map_compacts_the_source_buffers() {
    let map = |text: String| Value::Map { entries: vec![(Value::Utf8("k".into()), Value::Utf8(text))], sorted: false };
    let small = map("small".into());
    let large = map("x".repeat(1 << 20));
    let logical = small.logical_type();
    let field = Arc::new(crate::to_field("v", &logical).unwrap());
    let array = crate::build_array(&logical, &[large, small.clone()]).unwrap();
    let column = Column::Selected(SelectedColumn {
        sources: Arc::new(vec![Some((array, Arc::clone(&field), Some(logical.clone()), None))]),
        cells: SelectedRows::Picks(Arc::new(vec![(0, 1)])),
    });
    let memory = MemoryBudget::new(64 * 1024);

    let (result, _scratch) = relayout_output(&column, &logical, &field, &memory).unwrap().unwrap();

    assert!(result.as_any().is::<MapArray>());
    assert!(result.get_array_memory_size() < memory.limit_bytes());
    assert_eq!(crate::read_value(&field, result.as_ref(), 0).unwrap(), small);
}

#[test]
fn result_projection_keeps_a_scalar_union_already_in_its_output_layout() {
    use rtdb_storage_encoding::logical::ScalarType;

    let logical = LogicalType::from_legs([
        LogicalType::Scalar(ScalarType::I64),
        LogicalType::Scalar(ScalarType::Utf8),
        LogicalType::Null,
    ]);
    let field = Arc::new(crate::to_field("v", &logical).unwrap());
    let input = crate::copy_array(&logical, &[Value::I64(1), Value::Null, Value::Utf8("x".into())]).unwrap();
    let column = Column::Arrow {
        array: Arc::clone(&input),
        field: Arc::clone(&field),
        logical: Some(logical.clone()),
    };

    let result = conform_column(&column, &logical, &field).unwrap();

    assert!(Arc::ptr_eq(&input, &result));
}

#[test]
fn projections_keep_typed_arrays_when_a_page_lacks_the_column() {
    use rtdb_storage_encoding::logical::ScalarType;

    let int = LogicalType::Scalar(ScalarType::I64);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let list = LogicalType::list(int.clone());
    let column = |logical: &LogicalType, value| {
        Some((crate::copy_array(logical, &[value]).unwrap(),
            Arc::new(crate::to_field("v", logical).unwrap()), Some(logical.clone()), None))
    };

    let lists = [None, column(&list, Value::list(vec![Value::I64(2)]))];
    let (_, field, logical, _) = lists[1].as_ref().unwrap();
    let list = joined_nullable(&lists, &[(0, 0), (1, 0)], field, logical).unwrap().unwrap();
    assert!(matches!(list, Column::Arrow { .. }));
    assert_eq!(list.value(0).unwrap(), Value::Null);
    assert_eq!(list.value(1).unwrap(), Value::list(vec![Value::I64(2)]));

    let scalars = [column(&int, Value::I64(1)), None, column(&text, Value::Utf8("three".into()))];
    let union = joined_union(&scalars, &[(2, 0), (1, 0), (0, 0)], "v").unwrap().unwrap();
    assert!(matches!(union, Column::Arrow { .. }));
    assert_eq!(union.value(0).unwrap(), Value::Utf8("three".into()));
    assert_eq!(union.value(1).unwrap(), Value::Null);
    assert_eq!(union.value(2).unwrap(), Value::I64(1));
}

#[test]
fn a_union_with_two_legs_of_one_layout_is_not_joined_by_its_first() {
    use rtdb_storage_encoding::logical::ScalarType;

    let int = LogicalType::Scalar(ScalarType::I64);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let legs = arrow_schema::UnionFields::try_new([0, 1], [
        ArrowField::new("one", DataType::Int64, false), ArrowField::new("other", DataType::Int64, false),
    ]).unwrap();
    let union = UnionArray::try_new(legs, vec![0_i8, 1].into(), Some(vec![0_i32, 0].into()), vec![
        Arc::new(arrow_array::Int64Array::from(vec![1])), Arc::new(arrow_array::Int64Array::from(vec![2])),
    ]).unwrap();
    let field = Arc::new(ArrowField::new("v", union.data_type().clone(), false));
    let sources = [
        Some((Arc::new(union) as ArrayRef, field, Some(int), None)),
        Some((crate::copy_array(&text, &[Value::Utf8("three".into())]).unwrap(),
            Arc::new(crate::to_field("v", &text).unwrap()), Some(text.clone()), None)),
    ];
    assert!(joined_union(&sources, &[(0, 0), (0, 1), (1, 0)], "v").unwrap().is_none());
}

#[test]
fn selected_arrow_output_preserves_the_bottom_cell_read_error() {
    let target = LogicalType::from_legs([
        LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64),
        LogicalType::list(LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Bool)),
        LogicalType::Null,
    ]);
    let source = Arc::new(crate::to_field("v", &LogicalType::Nothing).unwrap());
    let column = Column::Selected(SelectedColumn {
        sources: Arc::new(vec![Some((Arc::new(arrow_array::NullArray::new(1)), source, Some(LogicalType::Nothing), None))]),
        cells: SelectedRows::Picks(Arc::new(vec![(0, 0)])),
    });
    let field = crate::to_field("v", &target).unwrap();
    let memory = MemoryBudget::new(1 << 20);

    assert!(relayout_output(&column, &target, &field, &memory).unwrap().is_none());
    assert_eq!(column.value(0).unwrap_err().code.name, "rtdb.columnar/zero-leg-read");
}

#[test]
fn mixed_result_gathers_an_exact_nested_leg_beside_a_fallible_cell() {
    use arrow_array::StringArray;
    use rtdb_storage_encoding::{logical::ScalarType, ordered::StructFields};

    let memory = MemoryBudget::new(1 << 20);
    let record = Value::Struct(StructFields::from([("items".into(), Value::list(vec![Value::I64(8)]))]));
    let list = Value::list(vec![Value::I64(7), Value::I64(9)]);
    let record_type = record.logical_type();
    let list_type = list.logical_type();
    let uri_type = LogicalType::Scalar(ScalarType::Uri);
    let target = LogicalType::from_legs([record_type.clone(), list_type.clone(), uri_type.clone()]);
    let field = crate::to_field("v", &target).unwrap();
    let selected = SelectedColumn::new(vec![
        Some((crate::copy_array(&record_type, std::slice::from_ref(&record)).unwrap(),
            Arc::new(crate::to_field("v", &record_type).unwrap()), Some(record_type), None)),
        Some((Arc::new(StringArray::from(vec!["https://xtdb.com", "not a URI"])),
            Arc::new(crate::to_field("v", &uri_type).unwrap()), Some(uri_type), None)),
        Some((crate::copy_array(&list_type, std::slice::from_ref(&list)).unwrap(),
            Arc::new(crate::to_field("v", &list_type).unwrap()), Some(list_type), None)),
    ], Arc::new(vec![(1, 0), (0, 0), (2, 0), (0, 0)]));
    let column = Column::Selected(selected.clone());
    let (result, _scratch) = selected.copy_mixed_result(&column, &target, &field, &memory).unwrap().unwrap();
    let expected = [Value::Uri("https://xtdb.com".into()), record.clone(), list, record];
    assert_eq!(result.to_data(), crate::copy_array(&target, &expected).unwrap().to_data());

    let invalid = SelectedColumn { cells: SelectedRows::Picks(Arc::new(vec![(0, 0), (1, 1)])), ..selected };
    let column = Column::Selected(invalid.clone());
    let expected = column.value(1).unwrap_err();
    assert_eq!(invalid.copy_mixed_result(&column, &target, &field, &memory).err(), Some(expected));
}

#[test]
fn selecting_a_list_with_an_unreadable_child_preserves_its_read_error() {
    let logical = LogicalType::list(LogicalType::Nothing);
    let field = Arc::new(crate::to_field("v", &logical).unwrap());
    let values = crate::build_array(&logical, &[Value::list(vec![Value::Undefined])]).unwrap();
    let selected = SelectedColumn {
        sources: Arc::new(vec![Some((values, Arc::clone(&field), Some(logical.clone()), None))]),
        cells: SelectedRows::Picks(Arc::new(vec![(0, 0)])),
    };
    let memory = MemoryBudget::new(1 << 20);

    assert!(selected.null_test(false).is_none());
    let column = Column::Selected(selected);
    assert!(relayout_output(&column, &logical, &field, &memory).unwrap().is_none());
    assert_eq!(column.value(0).unwrap_err().code.name, "rtdb.columnar/zero-leg-read");
}

#[test]
fn column_batch_from_funded_retains_allocation_owners_until_drop() {
    use arrow_schema::{DataType, Field, Schema};
    let memory = MemoryBudget::new(1 << 20);
    let credit = rtdb_budget::credit::Credit::with_chunk(&memory, 0);
    let mut builder = crate::FundedInt64Builder::with_capacity(&credit, 4).unwrap();
    builder.append_value(10).unwrap();
    builder.append_null().unwrap();
    builder.append_value(30).unwrap();
    let column = builder.finish().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
    let funded = crate::FundedBatch::from_columns(schema, vec![column], 3).unwrap();
    let retained = funded.retained_bytes();
    assert!(retained > 0);
    let batch = ColumnBatch::from_funded(funded, &memory).unwrap();
    assert_eq!(batch.len, 3);
    assert_eq!(batch.columns[0].value(0).unwrap(), Value::I64(10));
    assert_eq!(batch.columns[0].value(1).unwrap(), Value::Null);
    assert_eq!(batch.columns[0].value(2).unwrap(), Value::I64(30));
    assert!(memory.used_bytes() >= retained);
    drop(batch);
    assert_eq!(memory.used_bytes(), 0);
}
