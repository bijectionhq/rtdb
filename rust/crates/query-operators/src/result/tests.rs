use rtdb_columnar::gather::{GatherCustody, gather_rows};
use super::*;
use arrow_array::{Array, RecordBatch};
use rtdb_columnar::copy_array;
use rtdb_value::{logical::{ListKind, ScalarType}, value::Value};

#[test]
fn result_arrays_keep_their_projected_source_grants() -> Result<()> {
    use arrow_array::{Int64Array, ListArray};
    use arrow_buffer::OffsetBuffer;
    use rtdb_columnar::{Column, ColumnBatch};

    let memory = MemoryBudget::new(220 * 1024);
    let rows = 8192;
    let integer = LogicalType::Scalar(ScalarType::I64);
    let list = LogicalType::list(integer.clone());
    let scalar_field = Arc::new(to_field("scalar", &integer)?);
    let list_field = Arc::new(to_field("list", &list)?);
    let DataType::List(item) = list_field.data_type() else { unreachable!(); };
    let scalar = Int64Array::from(vec![11; rows]);
    let child = Int64Array::from(vec![23; rows]);
    let scalar_address = scalar.values().as_ptr();
    let child_address = child.values().as_ptr();
    let nested = ListArray::try_new(Arc::clone(item), OffsetBuffer::from_lengths(std::iter::repeat_n(1, rows)),
        Arc::new(child), None).unwrap();
    let scalar = Column::Arrow { array: Arc::new(scalar), field: scalar_field, logical: Some(integer.clone()) };
    let mut input = ColumnBatch::settled(vec![scalar], rows, memory.reserve(80 * 1024)?)?;
    let nested = Column::Arrow { array: Arc::new(nested), field: list_field, logical: Some(list.clone()) };
    input.append_column(nested, memory.reserve(112 * 1024)?, &memory)?;
    let scalar_charge = Arc::downgrade(input.column_reservation(0));
    let list_charge = Arc::downgrade(input.column_reservation(1));
    let projected = input.try_clone(&memory)?;
    drop(input);

    let schema = Schema::new([("scalar", integer), ("list", list)].into_iter().enumerate().map(|(index, (name, data_type))| {
        rtdb_plan::Field { id: rtdb_plan::ColumnId(index as u32), name: name.into(), qualifier: None,
            qualified_only: false, unnamed: false, data_type }
    }).collect())?;
    let output = column_batch(&schema, &memory, projected)?;
    let scalar = Arc::clone(output.as_record_batch().column(0));
    let list = output.as_record_batch().column(1).as_any().downcast_ref::<ListArray>().unwrap();
    let child = Arc::clone(list.values());
    drop(output);
    assert!(scalar_charge.upgrade().is_some());
    assert!(list_charge.upgrade().is_some());
    let values = |array: &ArrayRef| array.as_any().downcast_ref::<Int64Array>().unwrap().values().as_ptr();
    assert_eq!(values(&scalar), scalar_address);
    assert_eq!(values(&child), child_address);
    drop(scalar);
    assert!(scalar_charge.upgrade().is_none());
    assert!(list_charge.upgrade().is_some());
    drop(child);
    assert!(list_charge.upgrade().is_none());
    assert_eq!(memory.used_bytes(), 0);
    Ok(())
}

#[test]
fn query_output_relayouts_nested_union_children_without_copying_values() {
    use arrow_array::{Array, Int64Array, StructArray, UnionArray};
    use arrow_schema::DataType;
    use rtdb_value::{logical::ScalarType, ordered::StructFields};

    let memory = MemoryBudget::new(1 << 22);
    let integer = LogicalType::Scalar(ScalarType::I64);
    let source = LogicalType::Struct(StructFields::from([("a".into(), integer.clone())]));
    let target = LogicalType::from_legs([
        LogicalType::list(integer.clone()),
        LogicalType::Struct(StructFields::from([("a".into(), integer.clone()), ("b".into(), integer.maybe())])),
        LogicalType::Null,
    ]);
    let values = [Value::Struct(StructFields::from([("a".into(), Value::I64(5))]))];
    let column = rtdb_columnar::copy_array(&source, &values).unwrap();
    let array = column.as_any().downcast_ref::<StructArray>().unwrap();
    let original = array.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ptr();
    let field = Arc::new(to_field("v", &source).unwrap());
    let input = rtdb_columnar::ColumnBatch::settled(vec![rtdb_columnar::Column::Arrow {
        array: column, field, logical: Some(source),
    }], 1, memory.reserve(4096).unwrap()).unwrap();
    let source_charge = Arc::downgrade(input.column_reservation(0));
    let schema = Schema::new(vec![rtdb_plan::Field {
        id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None,
        qualified_only: false, unnamed: false, data_type: target,
    }]).unwrap();

    let output = column_batch(&schema, &memory, input).unwrap();

    let retained = Arc::clone(output.as_record_batch().column(0));
    drop(output);
    let array = retained.as_any().downcast_ref::<UnionArray>().unwrap();
    let DataType::Union(fields, _) = array.data_type() else { panic!("Expected the declared union"); };
    let (id, _) = fields.iter().find(|(_, field)| field.name() == "struct").unwrap();
    assert_eq!(array.type_id(0), id);
    let child = array.child(id).as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(child.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ptr(), original);
    assert!(child.column(1).is_null(0));
    assert!(source_charge.upgrade().is_some());
    let nulls = Arc::clone(child.column(1));
    drop(retained);
    assert!(source_charge.upgrade().is_none());
    assert!(memory.used_bytes() > 0);
    assert!(nulls.is_null(0));
    drop(nulls);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn spatial_probe_relayouts_only_selected_union_rows_under_a_small_grant() -> Result<()> {
    let source_memory = MemoryBudget::new(4 << 20);
    let selected_memory = MemoryBudget::new(64 << 10);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let target = LogicalType::from_legs([text.clone(), LogicalType::Scalar(ScalarType::I64)]);
    let small = Value::Utf8("selected".into());
    let values = [Value::Utf8("x".repeat(256 << 10)), small.clone()];
    let array = copy_array(&text, &values)?;
    let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![to_field("v", &text)?])), vec![array]).unwrap();
    let source = rtdb_columnar::ColumnBatch::from_funded(FundedBatch::admit_raw(batch, &source_memory)?, &source_memory)?;
    let picked = gather_rows(
        &[&source], &[(0, 1), (0, 1)], &[0], GatherCustody::RetainSources, &selected_memory,
    )?;
    let field = to_field("v", &target)?;
    let (array, _reservation) = rtdb_columnar::relayout_spatial_probe_output(
        &picked.columns[0], &target, &field, &selected_memory,
    )?.expect("selected rows fit under the narrow grant");
    assert_eq!(array.len(), 2);
    for row in 0..2 {
        assert_eq!(rtdb_columnar::read_value(&field, array.as_ref(), row)?, small);
    }
    Ok(())
}

#[test]
fn result_conformance_uses_only_active_scalar_legs_of_mixed_selections() -> Result<()> {
    use rtdb_columnar::{ColumnBatch, relayout_output};

    let source_memory = MemoryBudget::new(1 << 22);
    let output_memory = MemoryBudget::new(64 << 10);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let target = text.clone().maybe();
    let mixed = target.join(&LogicalType::Scalar(ScalarType::I64));
    let input = |logical, values: &[Value]| -> Result<ColumnBatch> {
        let field = to_field("v", &logical)?;
        let batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![field])), vec![copy_array(&logical, values)?]).unwrap();
        ColumnBatch::from_funded(FundedBatch::admit_raw(batch, &source_memory)?, &source_memory)
    };
    let first = input(mixed, &[Value::I64(19), Value::Utf8("first".into()), Value::Null])?;
    let second = input(text, &[Value::Utf8("x".repeat(1 << 20)), Value::Utf8("second".into())])?;
    let select = |rows| gather_rows(&[&first, &second], rows, &[0], GatherCustody::RetainSources, &output_memory);
    let schema = Schema::new(vec![rtdb_plan::Field {
        id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None,
        qualified_only: false, unnamed: false, data_type: target.clone(),
    }])?;
    let field = to_field("v", &target)?;

    let incompatible = select(&[(0, 0)])?;
    assert!(relayout_output(&incompatible.columns[0], &target, &field, &output_memory)?.is_none());
    assert_eq!(column_batch(&schema, &output_memory, incompatible).unwrap_err().code.name, "rtdb/column-type-mismatch");

    let selected = select(&[(1, 1), (0, 2), (0, 1), (1, 1)])?;
    assert!(relayout_output(&selected.columns[0], &target, &field, &output_memory)?.is_some());
    let output = column_batch(&schema, &output_memory, selected)?;
    assert_eq!(output.as_record_batch().schema_ref().field(0), &field);
    let values = Arc::clone(output.as_record_batch().column(0));
    drop((output, first, second));
    assert_eq!(source_memory.used_bytes(), 0);
    assert!(output_memory.used_bytes() > 0);
    let texts = values.as_any().downcast_ref::<arrow_array::StringArray>().unwrap();
    assert_eq!(texts.iter().collect::<Vec<_>>(), [Some("second"), None, Some("first"), Some("second")]);
    drop(values);
    assert_eq!(output_memory.used_bytes(), 0);
    Ok(())
}

#[test]
fn result_conformance_copies_only_declined_cells_in_a_mixed_union() -> Result<()> {
    use rtdb_columnar::{Column, ColumnBatch, SelectedColumn, relayout_output};

    let memory = MemoryBudget::new(1 << 20);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let unsigned = LogicalType::Scalar(ScalarType::U64);
    let target = text.join(&LogicalType::Scalar(ScalarType::I64));
    let field = to_field("v", &target)?;
    let text_values = [Value::Utf8("first".into()), Value::Utf8("last".into())];
    let column = Column::Selected(SelectedColumn::new(vec![
        Some((copy_array(&text, &text_values)?, Arc::new(to_field("v", &text)?), Some(text), None)),
        Some((Arc::new(arrow_array::UInt64Array::from(vec![u64::MAX])), Arc::new(to_field("v", &unsigned)?), Some(unsigned), None)),
        Some((copy_array(&target, &[Value::I64(12)])?, Arc::new(field.clone()), Some(target.clone()), None)),
    ], Arc::new(vec![(0, 1), (1, 0), (2, 0), (0, 0)])));
    assert!(relayout_output(&column, &target, &field, &memory)?.is_none());
    let Column::Selected(selected) = &column else { unreachable!() };
    let (array, scratch) = selected.copy_mixed_result(&column, &target, &field, &memory)?.unwrap();
    assert_eq!(array.data_type(), field.data_type());
    let read = |row| rtdb_columnar::read_value(&field, array.as_ref(), row);
    assert_eq!([read(0)?, read(1)?, read(2)?, read(3)?], [text_values[1].clone(), Value::I64(-1), Value::I64(12), text_values[0].clone()]);
    drop((array, scratch));

    let schema = Schema::new(vec![rtdb_plan::Field {
        id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None,
        qualified_only: false, unnamed: false, data_type: target,
    }])?;
    let page = ColumnBatch::settled(vec![column], 4, memory.reserve(0)?)?;
    let output = column_batch(&schema, &memory, page)?;
    assert_eq!(output.as_record_batch().schema_ref().field(0), &field);
    drop(output);
    assert_eq!(memory.used_bytes(), 0);
    Ok(())
}

#[test]
fn mixed_result_reports_the_original_position_of_a_declined_cell() -> Result<()> {
    use rtdb_columnar::{Column, ColumnBatch, SelectedColumn};

    let memory = MemoryBudget::new(1 << 20);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let unsigned = LogicalType::Scalar(ScalarType::U32);
    let target = text.join(&LogicalType::Scalar(ScalarType::I64));
    let column = Column::Selected(SelectedColumn::new(vec![
        Some((copy_array(&text, &[Value::Utf8("supported".into())])?, Arc::new(to_field("v", &text)?), Some(text), None)),
        Some((Arc::new(arrow_array::UInt32Array::from(vec![u32::MAX])), Arc::new(to_field("v", &unsigned)?), Some(unsigned), None)),
    ], Arc::new(vec![(0, 0), (1, 0)])));
    let schema = Schema::new(vec![rtdb_plan::Field {
        id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None,
        qualified_only: false, unnamed: false, data_type: target.clone(),
    }])?;
    let expected = copy_array(&target, &[Value::Utf8("supported".into()), Value::I32(-1)]).unwrap_err();
    let page = ColumnBatch::settled(vec![column], 2, memory.reserve(0)?)?;
    assert_eq!(column_batch(&schema, &memory, page).unwrap_err(), expected);
    assert_eq!(memory.used_bytes(), 0);
    Ok(())
}

#[test]
fn result_conformance_compacts_sparse_sources_before_widening_to_a_union() -> Result<()> {
    use rtdb_columnar::{ColumnBatch, relayout_output};

    let source_memory = MemoryBudget::new(1 << 22);
    let output_memory = MemoryBudget::new(64 << 10);
    let text = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let target = text.join(&LogicalType::Scalar(ScalarType::I64));
    let mut values = vec![Value::Null; 4096];
    values[0] = Value::Utf8("x".repeat(256 << 10));
    values[1] = Value::Utf8("winner".into());
    let input = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![to_field("v", &text)?])), vec![copy_array(&text, &values)?]).unwrap();
    let input = ColumnBatch::from_funded(FundedBatch::admit_raw(input, &source_memory)?, &source_memory)?;
    let picked = gather_rows(&[&input], &[(0, 2), (0, 1), (0, 1)], &[0], GatherCustody::RetainSources, &output_memory)?;
    let field = to_field("v", &target)?;
    let (output, _scratch) = relayout_output(&picked.columns[0], &target, &field, &output_memory)?.unwrap();
    let read = |row| rtdb_columnar::read_value(&field, output.as_ref(), row);
    assert_eq!([read(0)?, read(1)?, read(2)?], [Value::Null, values[1].clone(), values[1].clone()]);
    Ok(())
}

#[test]
fn result_conformance_preserves_decimal_parameters_when_selecting_a_union_leg() -> Result<()> {
    use rtdb_columnar::ColumnBatch;
    use rtdb_value::decimal_text::DecimalValue;

    let memory = MemoryBudget::new(1 << 20);
    let value = Value::Decimal(DecimalValue::new(123i128.to_be_bytes().to_vec(), 5, 2, 128)?);
    let decimal = value.logical_type();
    let mixed = decimal.join(&LogicalType::Scalar(ScalarType::I64));
    let source = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![to_field("v", &mixed)?])),
        vec![copy_array(&mixed, &[Value::I64(19), value.clone()])?]).unwrap();
    let source = ColumnBatch::from_funded(FundedBatch::admit_raw(source, &memory)?, &memory)?;
    let select = || gather_rows(&[&source], &[(0, 1)], &[0], GatherCustody::RetainSources, &memory);
    let schema = |data_type| Schema::new(vec![rtdb_plan::Field {
        id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None,
        qualified_only: false, unnamed: false, data_type,
    }]);
    let output = column_batch(&schema(decimal.clone())?, &memory, select()?)?;
    let field = output.as_record_batch().schema_ref().field(0);
    assert_eq!(field, &to_field("v", &decimal)?);
    assert_eq!(rtdb_columnar::read_value(field, output.as_record_batch().column(0).as_ref(), 0)?, value);

    let other_scale = LogicalType::Scalar(ScalarType::Decimal { precision: 5, scale: 3, bit_width: 128 });
    let error = column_batch(&schema(other_scale)?, &memory, select()?).unwrap_err();
    assert_eq!(error.code.name, "rtdb/column-type-mismatch");
    Ok(())
}

#[test]
fn query_output_gathers_only_selected_float_union_components_into_plain_lists() {
    use arrow_array::{Array, FixedSizeListArray, Float32Array, ListArray};
    use rtdb_value::{logical::{ListKind, ScalarType}, value::Value};

    for fixed in [false, true] {
        let memory = MemoryBudget::new(1 << 22);
        let f32_ty = LogicalType::Scalar(ScalarType::F32);
        let source_element = LogicalType::from_legs([f32_ty.clone(), LogicalType::Scalar(ScalarType::F64), LogicalType::Null]);
        let kind = if fixed { ListKind::FixedSizeList(3) } else { ListKind::List };
        let source = LogicalType::List { kind: kind.clone(), element: Box::new(source_element) }.maybe();
        let target = LogicalType::List { kind, element: Box::new(f32_ty.maybe()) }.maybe();
        let nan = f32::from_bits(0x7fc0_1234);
        let list = |values: Vec<Value>| if fixed { Value::FixedSizeList(values.into()) } else { Value::list(values) };
        let values = [list(vec![Value::F64(123.0); 3]), Value::Null, list(vec![Value::F32(-0.0), Value::Null, Value::F32(nan)])];
        let array = copy_array(&source, &values).unwrap();
        let input = RecordBatch::try_new(Arc::new(ArrowSchema::new(vec![to_field("v", &source).unwrap()])), vec![array]).unwrap();
        let input = rtdb_columnar::ColumnBatch::from_funded(FundedBatch::admit_raw(input, &memory).unwrap(), &memory).unwrap();
        let picked = gather_rows(&[&input], &[(0, 2), (0, 1)], &[0], GatherCustody::RetainSources, &memory).unwrap();
        let field = to_field("v", &target).unwrap();
        let typed = picked.columns[0].relayout_floats(picked.len, &field, &memory).unwrap();
        assert!(typed.is_some());
        drop(typed);
        let schema = Schema::new(vec![rtdb_plan::Field {
            id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None,
            qualified_only: false, unnamed: false, data_type: target,
        }]).unwrap();

        let output = column_batch(&schema, &memory, picked).unwrap();
        let array = output.as_record_batch().column(0);
        assert_eq!(array.data_type(), field.data_type());
        assert!(array.is_null(1));
        let components = if fixed {
            array.as_any().downcast_ref::<FixedSizeListArray>().unwrap().values()
        } else {
            array.as_any().downcast_ref::<ListArray>().unwrap().values()
        }.as_any().downcast_ref::<Float32Array>().unwrap();
        assert_eq!(components.value(0).to_bits(), (-0.0f32).to_bits());
        assert!(components.is_null(1));
        assert_eq!(components.value(2).to_bits(), nan.to_bits());
    }
}


#[test]
fn mixed_result_union_gathers_vectors_and_keeps_declared_scalar_legs() {
    use arrow_array::{Array, UnionArray};
    use rtdb_value::{logical::ScalarType, value::Value};

    let memory = MemoryBudget::new(1 << 20);
    let float = LogicalType::Scalar(ScalarType::F32);
    let source = LogicalType::from_legs([
        LogicalType::list(LogicalType::from_legs([float.clone(), LogicalType::Scalar(ScalarType::F64)])),
        LogicalType::Scalar(ScalarType::Utf8),
        LogicalType::Null,
    ]);
    let target = LogicalType::from_legs([
        LogicalType::Null,
        LogicalType::Scalar(ScalarType::Utf8),
        LogicalType::list(float),
    ]);
    let rows = [Value::Utf8("s".into()), Value::list(vec![Value::F32(-0.0f32)]), Value::Null];
    let source_field = Arc::new(to_field("v", &source).unwrap());
    let array = copy_array(&source, &rows).unwrap();
    let column = rtdb_columnar::Column::Arrow { array, field: source_field, logical: Some(source) };
    let field = to_field("v", &target).unwrap();
    let (typed, _scratch) = column.relayout_floats(rows.len(), &field, &memory).unwrap().unwrap();
    let typed = typed.as_any().downcast_ref::<UnionArray>().unwrap();
    assert_eq!(typed.data_type(), field.data_type());
    assert_eq!(typed.type_ids().as_ref(), &[1, 2, 0]);
    assert_eq!(typed.to_data(), copy_array(&target, &rows).unwrap().to_data());
}

#[test]
fn document_result_gathers_vectors_beside_a_selected_keyword_alias() {
    use arrow_array::{Array, StringArray, UnionArray};
    use arrow_schema::UnionFields;

    let memory = MemoryBudget::new(1 << 20);
    let keyword = LogicalType::Scalar(ScalarType::Keyword);
    let float = LogicalType::Scalar(ScalarType::F32);
    let list = LogicalType::list(LogicalType::from_legs([float.clone(), LogicalType::Scalar(ScalarType::F64)]));
    let target = LogicalType::from_legs([keyword.clone(), LogicalType::list(float)]);
    let vector = Value::list(vec![Value::F32(-0.0), Value::F32(f32::from_bits(0x7fc0_1234))]);
    let rows = [vector, Value::Keyword(rtdb_value::id::Keyword::from_name("doc/tag"))];
    let fields = UnionFields::try_new([0, 1, 2], [
        to_field("list", &list).unwrap(),
        arrow_schema::Field::new("keyword", DataType::Utf8, false),
        to_field("unused", &keyword).unwrap(),
    ]).unwrap();
    let array = Arc::new(UnionArray::try_new(fields, vec![0_i8, 1].into(), Some(vec![0_i32, 1].into()), vec![
        copy_array(&list, &rows[..1]).unwrap(),
        Arc::new(StringArray::from(vec!["unselected", "doc/tag"])),
        Arc::new(StringArray::from(Vec::<&str>::new())),
    ]).unwrap());
    let field = Arc::new(arrow_schema::Field::new("v", array.data_type().clone(), false));
    let logical = rtdb_columnar::from_field(&field).unwrap();
    let array_bytes = array.get_array_memory_size();
    let column = rtdb_columnar::Column::Arrow { array, field, logical: Some(logical) };
    let declared = to_field("v", &target).unwrap();
    let expected = copy_array(&target, &rows).unwrap();
    let (typed, custody) = column.relayout_floats(rows.len(), &declared, &memory).unwrap().unwrap();
    assert_eq!(typed.to_data(), expected.to_data());
    assert_eq!(custody.bytes(), typed.get_array_memory_size());
    drop((typed, custody));

    let input = rtdb_columnar::ColumnBatch::settled(vec![column], 2, memory.reserve(array_bytes + 4096).unwrap()).unwrap();
    let plain = rtdb_columnar::ColumnBatch::settled(vec![rtdb_columnar::Column::Arrow {
        array: copy_array(&keyword, &rows[1..]).unwrap(),
        field: Arc::new(to_field("v", &keyword).unwrap()),
        logical: Some(keyword),
    }], 1, memory.reserve(4096).unwrap()).unwrap();
    let picked = gather_rows(&[&input, &plain], &[(0, 0), (1, 0)], &[0], GatherCustody::RetainSources, &memory).unwrap();
    let schema = Schema::new(vec![rtdb_plan::Field {
        id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None,
        qualified_only: false, unnamed: false, data_type: target,
    }]).unwrap();
    assert!(crate::owned_record(&picked, &schema, &memory).unwrap().is_none());
    let output = column_batch(&schema, &memory, picked).unwrap();
    assert_eq!(output.as_record_batch().column(0).to_data(), expected.to_data());
    drop((input, plain, output));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn result_conformance_expands_only_selected_run_end_float_components() {
    use arrow_array::{Array, RunArray, make_array, new_empty_array, types::Int16Type};
    use arrow_buffer::ScalarBuffer;

    let memory = MemoryBudget::new(1 << 20);
    let float = LogicalType::Scalar(ScalarType::F32);
    let run_type = LogicalType::RunEndEncoded { width: rtdb_value::logical::RunEndWidth::I16, value: Box::new(float.clone().maybe()) };
    let runs = [Value::F32(-0.0), Value::F32(-0.0), Value::Null, Value::F32(f32::from_bits(0x7fc0_9552))];
    let elements = copy_array(&run_type, &runs).unwrap();
    assert_eq!(elements.as_any().downcast_ref::<RunArray<Int16Type>>().unwrap().values().len(), 3);
    let items = Arc::new(to_field("item", &run_type).unwrap());
    let array = make_array(new_empty_array(&DataType::List(items)).to_data().into_builder().len(2)
        .buffers(vec![ScalarBuffer::from(vec![0_i32, 1, 4]).into_inner()])
        .child_data(vec![elements.to_data()]).build().unwrap());
    let field = Arc::new(arrow_schema::Field::new("v", array.data_type().clone(), false));
    let column = rtdb_columnar::Column::Arrow { array, logical: Some(rtdb_columnar::from_field(&field).unwrap()), field };
    let target = LogicalType::list(float.maybe());
    let field = to_field("v", &target).unwrap();
    let (output, _custody) = column.relayout_floats(2, &field, &memory).unwrap().unwrap();
    let expected = copy_array(&target, &[Value::list(runs[..1].to_vec()), Value::list(runs[1..].to_vec())]).unwrap();
    assert_eq!(output.to_data(), expected.to_data());
}

#[test]
fn mixed_result_gathers_a_named_set_leg_and_float_components_without_scalar_rows() {
    use arrow_array::{Array, UnionArray};
    use arrow_schema::UnionFields;

    let memory = MemoryBudget::new(1 << 20);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let list = LogicalType::list(text.clone());
    let set = LogicalType::List { kind: ListKind::Set, element: Box::new(text) };
    let f32_list = LogicalType::list(LogicalType::Scalar(ScalarType::F32));
    let fields = UnionFields::try_new([0, 1, 2], [
        to_field("set", &list).unwrap(),
        to_field("unused", &set).unwrap(),
        to_field("floats", &f32_list).unwrap(),
    ]).unwrap();
    let elements = vec![Value::Utf8("zed".into()), Value::Utf8("a".into()), Value::Utf8("zed".into())];
    let vector = Value::list(vec![Value::F32(-0.0)]);
    let array = Arc::new(UnionArray::try_new(fields, vec![0_i8, 2].into(), Some(vec![0_i32, 0].into()), vec![
        copy_array(&list, &[Value::list(elements.clone())]).unwrap(), copy_array(&set, &[]).unwrap(),
        copy_array(&f32_list, std::slice::from_ref(&vector)).unwrap(),
    ]).unwrap());
    let field = Arc::new(arrow_schema::Field::new("v", array.data_type().clone(), false));
    let column = rtdb_columnar::Column::Arrow { array, logical: Some(rtdb_columnar::from_field(&field).unwrap()), field };
    let target = LogicalType::from_legs([f32_list, set]);
    let field = to_field("v", &target).unwrap();
    let (output, _custody) = column.relayout_floats(2, &field, &memory).unwrap().unwrap();
    assert_eq!(output.to_data(), copy_array(&target, &[Value::Set(elements), vector]).unwrap().to_data());
}

#[test]
fn incompatible_result_component_width_keeps_the_column_type_error() {
    let input_type = LogicalType::list(LogicalType::Scalar(ScalarType::F64));
    let result_type = LogicalType::list(LogicalType::Scalar(ScalarType::F32));
    let memory = MemoryBudget::new(1 << 20);
    let input = rtdb_columnar::ColumnBatch::settled(vec![rtdb_columnar::Column::Arrow {
        array: copy_array(&input_type, &[Value::list(vec![Value::F64(3.25)])]).unwrap(),
        field: Arc::new(to_field("v", &input_type).unwrap()),
        logical: Some(input_type),
    }], 1, memory.reserve(4096).unwrap()).unwrap();
    let schema = Schema::new(vec![rtdb_plan::Field {
        id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None,
        qualified_only: false, unnamed: false, data_type: result_type,
    }]).unwrap();
    let Err(error) = column_batch(&schema, &memory, input) else { panic!("Conformance coerced the active width"); };
    assert_eq!(error.code.name, "rtdb/column-type-mismatch");
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn result_expands_a_run_end_record_child_and_keeps_sibling_backing_charged() {
    use arrow_array::{Int64Array, StructArray};
    use rtdb_value::{logical::RunEndWidth, ordered::StructFields};

    let memory = MemoryBudget::new(1 << 20);
    let int = LogicalType::Scalar(ScalarType::I64);
    let text = LogicalType::Scalar(ScalarType::Utf8);
    let source = LogicalType::Struct(StructFields::from([
        ("label".into(), text.clone()),
        ("counter".into(), int.clone().run_end_encoded(RunEndWidth::I16).unwrap()),
    ]));
    let target = LogicalType::Struct(StructFields::from([
        ("counter".into(), int),
        ("label".into(), text),
    ]));
    let rows = [("earlier", 0), ("first", 7), ("second", 7)].map(|(label, counter)| {
        Value::Struct(StructFields::from([
            ("label".into(), Value::Utf8(label.into())), ("counter".into(), Value::I64(counter)),
        ]))
    });
    let array = copy_array(&source, &rows).unwrap().slice(1, 2);
    let owner = memory.reserve(array.get_array_memory_size() + 4096).unwrap();
    let labels = array.as_any().downcast_ref::<StructArray>().unwrap().column(0).to_data();
    let label_buffer = labels.buffers()[1].data_ptr();
    drop(labels);
    let input = rtdb_columnar::ColumnBatch::settled(vec![rtdb_columnar::Column::Arrow {
        field: Arc::new(to_field("v", &source).unwrap()), logical: Some(source), array,
    }], 2, owner).unwrap();
    let backing = Arc::downgrade(input.column_reservation(0));
    let schema = Schema::new(vec![rtdb_plan::Field {
        id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None,
        qualified_only: false, unnamed: false, data_type: target.clone(),
    }]).unwrap();

    let result = column_batch(&schema, &memory, input).unwrap();
    let record = result.as_record_batch().column(0).as_any().downcast_ref::<StructArray>().unwrap();
    assert_eq!(record.column_names(), ["counter", "label"]);
    assert_eq!(record.column(1).to_data().buffers()[1].data_ptr(), label_buffer);
    assert_eq!(record.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[7, 7]);
    assert_eq!(record.to_data(), copy_array(&target, &rows[1..]).unwrap().to_data());
    assert!(backing.upgrade().is_some());
    drop(result);
    assert!(backing.upgrade().is_none());
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn typed_result_writes_a_packed_component_null_under_its_numeric_tag() {
    use arrow_array::{Array, Float32Array, Float64Array, NullArray, UnionArray, make_array, new_empty_array};
    use arrow_array::cast::AsArray;
    use arrow_buffer::{NullBuffer, ScalarBuffer};

    let float = LogicalType::Scalar(ScalarType::F32);
    let double = LogicalType::Scalar(ScalarType::F64);
    let ty = LogicalType::list(LogicalType::from_legs([float, double, LogicalType::Null]));
    let field = Arc::new(to_field("v", &ty).unwrap());
    let DataType::List(item) = field.data_type() else { unreachable!(); };
    let DataType::Union(fields, _) = item.data_type() else { unreachable!(); };
    let bits = 0x8000_0000;
    let values = UnionArray::try_new(fields.clone(), vec![0_i8, 1].into(), Some(vec![0_i32, 0].into()), vec![
        Arc::new(Float32Array::new(vec![f32::from_bits(bits)].into(), Some(NullBuffer::from(vec![false])))),
        Arc::new(Float64Array::from(vec![1.0])),
        Arc::new(NullArray::new(0)),
    ]).unwrap();
    let array = make_array(new_empty_array(field.data_type()).to_data().into_builder().len(1)
        .buffers(vec![ScalarBuffer::from(vec![0_i32, 2]).into_inner()])
        .child_data(vec![values.to_data()]).build().unwrap());
    let expected = copy_array(&ty, &[rtdb_columnar::read_value(&field, array.as_ref(), 0).unwrap()]).unwrap();
    let column = rtdb_columnar::Column::Arrow { array, field: Arc::clone(&field), logical: Some(ty) };
    let memory = MemoryBudget::new(1 << 20);
    let (output, _custody) = column.relayout_floats(1, &field, &memory).unwrap().unwrap();
    let output = output.as_list::<i32>().values().as_union();
    let expected = expected.as_list::<i32>().values().as_union();
    assert_eq!(output.type_ids(), expected.type_ids());
    assert_eq!(output.type_id(0), 0);
    let values = output.child(0).as_primitive::<arrow_array::types::Float32Type>();
    assert!(values.is_null(0));
    assert_eq!(values.value(0).to_bits(), expected.child(0).as_primitive::<arrow_array::types::Float32Type>().value(0).to_bits());
}

/// (Unrun.)
#[test]
fn a_real_beside_a_widened_integer_leaves_as_a_real() {
    let memory = MemoryBudget::new(1 << 20);
    let (column, charge) = rtdb_columnar::pack_evaluated_column(&[Value::F64(4_000_000_000.5), Value::F32(1.5), Value::Null], &memory).unwrap();
    let input = rtdb_columnar::ColumnBatch::settled(vec![column], 3, charge).unwrap();
    let schema = Schema::new(vec![rtdb_plan::Field {
        id: rtdb_plan::ColumnId(0), name: "v".into(), qualifier: None,
        qualified_only: false, unnamed: false, data_type: LogicalType::Scalar(ScalarType::F32).maybe(),
    }]).unwrap();
    let output = column_batch(&schema, &memory, input).unwrap();
    let field = output.as_record_batch().schema_ref().field(0).clone();
    let read = |row| rtdb_columnar::read_value(&field, output.as_record_batch().column(0).as_ref(), row).unwrap();
    assert_eq!([read(0), read(1), read(2)], [Value::F32(4_000_000_000.0), Value::F32(1.5), Value::Null]);
}
