#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use arrow_array::{Array, StructArray};
    use arrow_schema::{DataType, Field as ArrowField};
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_storage_encoding::logical::LogicalType;
    use rtdb_plan::{Field, Schema};
    use rtdb_columnar::{ApplyPages, Column, ColumnBatch, SelectedColumn};
    use arrow_array::{Int64Array, cast::AsArray};
    use rtdb_storage_encoding::{logical::ScalarType, value::Value};

    #[test]
    fn apply_document_shares_a_declared_list_without_cached_logical_metadata() {
        let memory = MemoryBudget::new(1 << 20);
        let source_memory = MemoryBudget::new(1 << 20);
        let logical = LogicalType::list(LogicalType::Scalar(ScalarType::Utf8).maybe()).maybe();
        let field = Arc::new(rtdb_columnar::to_field("values", &logical).unwrap());
        let values = [Value::Null, Value::list(vec![Value::Utf8("text".into()), Value::Null])];
        let array = rtdb_columnar::build_array(&logical, &values).unwrap();
        let address = array.as_list::<i32>().values().as_string::<i32>().value(0).as_ptr();
        let source = ColumnBatch::settled(vec![Column::Arrow { array, field, logical: None }],
            2, source_memory.reserve(4096).unwrap()).unwrap();
        let schema = Schema::new(vec![Field {
            id: rtdb_plan::ColumnId(0), name: "values".into(), data_type: logical,
            qualifier: None, qualified_only: false, unnamed: false,
        }]).unwrap();
        let document = super::super::apply::document_batch(&source, &[0], &schema, &memory).unwrap();
        drop(source);
        let [Column::Arrow { array, .. }] = document.columns.as_slice() else { panic!("Expected a document array"); };
        let lists = array.as_struct().column(0).as_list::<i32>();
        assert!(lists.is_null(0));
        let child = lists.value(1);
        assert_eq!(child.as_string::<i32>().iter().collect::<Vec<_>>(), [Some("text"), None]);
        assert_eq!(child.as_string::<i32>().value(0).as_ptr(), address);
        assert!(source_memory.used_bytes() > 0);
        drop((child, document));
        assert_eq!(source_memory.used_bytes(), 0);
    }

    #[test]
    fn apply_document_lends_a_contiguous_selected_list_without_cached_type() {
        let memory = MemoryBudget::new(1 << 20);
        let source_memory = MemoryBudget::new(1 << 20);
        let logical = LogicalType::list(LogicalType::Scalar(ScalarType::Utf8).maybe()).maybe();
        let field = Arc::new(rtdb_columnar::to_field("values", &logical).unwrap());
        let lists = rtdb_columnar::build_array(&logical, &[
            Value::list(vec![Value::Utf8("earlier".into())]),
            Value::Null,
            Value::list(vec![Value::Utf8("selected".into()), Value::Null]),
        ]).unwrap();
        let address = lists.as_list::<i32>().values().as_string::<i32>().value(1).as_ptr();
        let owner = source_memory.reserve(lists.get_array_memory_size()).unwrap();
        let selected = SelectedColumn::new(vec![Some((lists, field, None, Some(owner)))], Arc::new(vec![(0, 1), (0, 2)]));
        let int = LogicalType::Scalar(ScalarType::I64);
        let id_field = Arc::new(rtdb_columnar::to_field("id", &int).unwrap());
        let source = ColumnBatch::settled(vec![
            Column::Selected(selected),
            Column::Arrow { array: Arc::new(Int64Array::from(vec![11, 12])), field: id_field, logical: Some(int.clone()) },
        ], 2, memory.reserve(4096).unwrap()).unwrap();
        let schema = Schema::new([("id", int), ("values", logical)].into_iter().enumerate()
            .map(|(id, (name, data_type))| Field {
                id: rtdb_plan::ColumnId(id as u32), name: name.into(), data_type,
                qualifier: None, qualified_only: false, unnamed: false,
            }).collect()).unwrap();

        let document = super::super::apply::document_batch(&source, &[1, 0], &schema, &memory).unwrap();
        drop(source);
        let [Column::Arrow { array, .. }] = document.columns.as_slice() else { panic!("Expected a document array"); };
        let record = array.as_struct();
        assert_eq!(record.column_names(), ["id", "values"]);
        assert_eq!(record.column(0).as_any().downcast_ref::<Int64Array>().unwrap().values().as_ref(), &[11, 12]);
        let lists = record.column(1).as_list::<i32>();
        assert!(lists.is_null(0));
        let child = lists.value(1);
        let strings = child.as_string::<i32>();
        assert_eq!(strings.iter().collect::<Vec<_>>(), [Some("selected"), None]);
        assert_eq!(strings.value(0).as_ptr(), address);
        assert!(source_memory.used_bytes() > 0);
        drop((child, document));
        assert_eq!(source_memory.used_bytes(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_single_apply_document_span_funds_the_collected_list_child() {
        let memory = MemoryBudget::new(1 << 20);
        let source_memory = MemoryBudget::new(1 << 20);
        let field = ArrowField::new("n", DataType::Int64, false);
        let numbers = Int64Array::from(vec![17, 19]);
        let address = numbers.values().as_ptr();
        let array = Arc::new(StructArray::new(vec![field].into(), vec![Arc::new(numbers)], None));
        let field = Arc::new(ArrowField::new("doc", array.data_type().clone(), false));
        let logical = rtdb_columnar::from_field(&field).unwrap();
        let page = ColumnBatch::settled(vec![Column::Arrow { array, field, logical: Some(logical.clone()) }],
            2, source_memory.reserve(4096).unwrap()).unwrap();
        let mut pages = ApplyPages::new(&memory).unwrap();
        pages.push(0, Some(page)).unwrap();
        let output = Field {
            id: rtdb_plan::ColumnId(0), name: "docs".into(), data_type: LogicalType::list(logical).maybe(),
            qualifier: None, qualified_only: false, unnamed: false,
        };
        let mut result = ColumnBatch::settled(Vec::new(), 1, memory.reserve(256).unwrap()).unwrap();
        pages.append_lists(&mut result, vec![0, 2], vec![true], &output.name, &output.data_type, memory.reserve(512).unwrap(), &memory).unwrap();
        drop(pages);
        let [Column::Arrow { array, .. }] = result.columns.as_slice() else { panic!("Expected a document list"); };
        let list = array.as_list::<i32>();
        let child = list.values().as_struct().column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(child.values().as_ptr(), address);
        assert_eq!(child.values().as_ref(), [17, 19]);
        assert!(source_memory.used_bytes() > 0);
        drop(result);
        assert_eq!(source_memory.used_bytes(), 0);
    }

    #[test]
    fn apply_document_conforms_a_scalar_without_cached_logical_metadata_by_sharing() {
        let memory = MemoryBudget::new(1 << 20);
        let source_memory = MemoryBudget::new(1 << 20);
        let logical = LogicalType::Scalar(ScalarType::I64).maybe();
        let field = Arc::new(rtdb_columnar::to_field("value", &logical).unwrap());
        let array = Int64Array::from(vec![Some(17), None, Some(19)]);
        let values_ptr = array.values().as_ptr();
        let source = ColumnBatch::settled(vec![Column::Arrow { array: Arc::new(array), field, logical: None }],
            3, source_memory.reserve(4096).unwrap()).unwrap();
        let schema = Schema::new(vec![Field {
            id: rtdb_plan::ColumnId(0), name: "value".into(), data_type: logical,
            qualifier: None, qualified_only: false, unnamed: false,
        }]).unwrap();
        let document = super::super::apply::document_batch(&source, &[0], &schema, &memory).unwrap();
        drop(source);
        let [Column::Arrow { array, .. }] = document.columns.as_slice() else { panic!("Expected a document array"); };
        let array = array.as_any().downcast_ref::<StructArray>().unwrap();
        let child = array.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(child.values().as_ptr(), values_ptr);
        assert_eq!(child.iter().collect::<Vec<_>>(), [Some(17), None, Some(19)]);
        assert!(source_memory.used_bytes() > 0);
        drop(document);
        assert_eq!(source_memory.used_bytes(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }
}
