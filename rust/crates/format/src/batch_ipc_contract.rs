use std::sync::Arc;

use arrow_array::{Array, FixedSizeListArray, StructArray, UnionArray};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{Column, ColumnBatch, SelectedColumn, SelectedRows, gather_cells};
use rtdb_value::{logical::{ListKind, LogicalType}, value::Value};

#[test]
fn fragment_frames_keep_source_layouts_and_selection_order() {
    use rtdb_value::ordered::StructFields;

    let memory = MemoryBudget::new(1 << 22);
    let first = Value::Struct(StructFields::from([("a".into(), Value::U64(u64::MAX))]));
    let second = Value::Struct(StructFields::from([("b".into(), Value::Utf8("two".into()))]));
    let source = |value: &Value| {
        let ty = value.logical_type();
        let field = Arc::new(rtdb_columnar::to_field("doc", &ty).unwrap());
        let data = rtdb_columnar::build_array(&ty, std::slice::from_ref(value)).unwrap();
        Some((data, field, Some(ty), None))
    };
    let sources = vec![source(&first), source(&second), source(&first), None];
    let cells = Arc::new(vec![(2, 0), (0, 0), (1, 0), (3, 0), (2, 0)]);
    let selected = gather_cells(sources, &cells, "doc").unwrap();
    assert!(matches!(selected, Column::Selected(_)));
    let ids = Column::Arrow {
        array: Arc::new(arrow_array::Int64Array::from(vec![0, 1, 2, 3, 4])),
        field: Arc::new(ArrowField::new("_id", DataType::Int64, false)),
        logical: None,
    };
    let width = 1 << 16;
    let wide = Value::FixedSizeBinary(vec![31; width]);
    let union_values = [Value::I64(11), Value::I64(22), Value::I64(33), wide.clone(), Value::I64(44)];
    let union_type = union_values[0].logical_type().join(&wide.logical_type());
    let union = Column::Arrow {
        array: rtdb_columnar::build_array(&union_type, &union_values).unwrap(),
        field: Arc::new(rtdb_columnar::to_field("union", &union_type).unwrap()),
        logical: Some(union_type),
    };
    let batch = ColumnBatch::settled(vec![ids, selected, union], cells.len(), memory.reserve(256).unwrap()).unwrap();
    let mut wire = crate::batch_ipc::FragmentBytes::new(&memory).unwrap();

    crate::batch_ipc::encode_batch(&batch, &memory, &mut wire).unwrap();
    assert!(wire.as_slice().len() < width * 2);
    let frames = crate::batch_ipc::decode_batches(wire.into_ipc_buffer(), &memory).unwrap();

    assert_eq!(frames.iter().map(|frame| frame.len).collect::<Vec<_>>(), [2, 1, 1, 1]);
    for frame in &frames {
        let field = match &frame.columns[1] {
            Column::Selected(column) => &column.source(0).unwrap().unwrap().0.1,
            Column::Arrow { field, .. } => field,
            Column::Values(_) => panic!("A selected field must remain Arrow"),
        };
        assert_eq!(field.name(), "doc");
    }
    let Column::Selected(column) = &frames[0].columns[1] else { unreachable!() };
    let ((array, ..), _) = column.source(0).unwrap().unwrap();
    let structure = array.as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(structure.column(0).data_type(), &DataType::UInt64);
    let actual = frames.iter().flat_map(|frame| {
        (0..frame.len).map(|row| {
            [frame.columns[0].value(row).unwrap(), frame.columns[1].value(row).unwrap(), frame.columns[2].value(row).unwrap()]
        })
    }).collect::<Vec<_>>();
    let expected = (0..batch.len).map(|row| {
        [batch.columns[0].value(row).unwrap(), batch.columns[1].value(row).unwrap(), batch.columns[2].value(row).unwrap()]
    }).collect::<Vec<_>>();
    assert_eq!(actual, expected);
}

#[test]
fn a_fragment_splits_repeated_positions_at_the_run_end_width() {
    use arrow_array::{RunArray, types::Int16Type};
    use rtdb_value::logical::{RunEndWidth, ScalarType};

    let memory = MemoryBudget::new(1 << 28);
    let ty = LogicalType::RunEndEncoded { width: RunEndWidth::I16, value: Box::new(LogicalType::Scalar(ScalarType::I64)) };
    let field = Arc::new(rtdb_columnar::to_field("run", &ty).unwrap());
    let array = rtdb_columnar::build_array(&ty, &[Value::I64(7)]).unwrap();
    let len = (i16::MAX as usize) + 1;
    let selected = Column::Selected(SelectedColumn {
        sources: Arc::new(vec![Some((array, field, Some(ty), None))]),
        cells: SelectedRows::Picks(Arc::new(vec![(0, 0); len])),
    });
    let batch = ColumnBatch::settled(vec![selected], len, memory.reserve(256).unwrap()).unwrap();
    let mut wire = crate::batch_ipc::FragmentBytes::new(&memory).unwrap();

    crate::batch_ipc::encode_batch(&batch, &memory, &mut wire).unwrap();
    let frames = crate::batch_ipc::decode_batches(wire.into_ipc_buffer(), &memory).unwrap();

    assert_eq!(frames.len(), 2);
    assert_eq!(frames.iter().map(|frame| frame.len).sum::<usize>(), len);
    for frame in frames {
        let Column::Selected(column) = &frame.columns[0] else { panic!("Run-end encoding must survive a fragment") };
        let ((array, ..), _) = column.source(0).unwrap().unwrap();
        let run = array.as_any().downcast_ref::<RunArray<Int16Type>>().unwrap();
        assert_eq!(run.run_ends().values(), &[frame.len as i16]);
        assert_eq!(frame.columns[0].value(frame.len - 1).unwrap(), Value::I64(7));
    }
}

#[test]
fn fragment_refiltering_retains_the_decoded_arrow_array() {
    use rtdb_value::logical::ScalarType;

    let memory = MemoryBudget::new(128 * 1024);
    let width = 1 << 20;
    let ty = LogicalType::List { kind: ListKind::FixedSizeList(1), element: Box::new(LogicalType::from_legs([
        LogicalType::Scalar(ScalarType::I64), LogicalType::Scalar(ScalarType::FixedSizeBinary(width)),
    ])) };
    let field = Arc::new(rtdb_columnar::to_field("v", &ty).unwrap());
    let values = [Value::FixedSizeList(vec![Value::I64(2)].into()), Value::FixedSizeList(vec![Value::I64(3)].into())];
    let array = rtdb_columnar::build_array(&ty, &values).unwrap();
    let column = Column::Arrow { array, field, logical: Some(ty) };
    let page = ColumnBatch::settled(vec![column], 2, memory.reserve(256).unwrap()).unwrap();
    let mut wire = crate::batch_ipc::FragmentBytes::new(&memory).unwrap();
    crate::batch_ipc::encode_batch(&page, &memory, &mut wire).unwrap();
    let mut decoded = crate::batch_ipc::decode_batches(wire.into_ipc_buffer(), &memory).unwrap();
    let page = decoded.pop().unwrap();
    let Column::Selected(column) = &page.columns[0] else { panic!("Expected a selection over the decoded array") };
    let source = Arc::as_ptr(&column.source(0).unwrap().unwrap().0.0);

    let filtered = page.select(&[false, true], &memory).unwrap();

    let Column::Selected(column) = &filtered.columns[0] else { panic!("Filtering should preserve the Arrow selection") };
    let ((array, ..), row) = column.source(0).unwrap().unwrap();
    assert!(std::ptr::addr_eq(Arc::as_ptr(array), source));
    assert_eq!(row, 1);
    let fixed = array.as_any().downcast_ref::<FixedSizeListArray>().unwrap();
    let union = fixed.values().as_any().downcast_ref::<UnionArray>().unwrap();
    assert!(union.child(1).is_empty());
    assert_eq!(filtered.columns[0].value(0).unwrap(), values[1]);
}
