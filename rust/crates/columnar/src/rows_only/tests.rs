use arrow_array::{
    BooleanArray, DictionaryArray, FixedSizeListArray, Float64Array, Int32Array, Int64Array, LargeListArray, ListArray, NullArray, RunArray,
    StringArray, StringViewArray, StructArray, UnionArray, types::Int32Type,
};
use arrow_buffer::{BooleanBuffer, Buffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{Field, UnionFields};

use super::*;

const SECRET: i64 = 0x0073_6563_7265_7421;

fn nulls(valid: &[bool]) -> Option<NullBuffer> { Some(NullBuffer::from(valid.to_vec())) }

/// Whether any buffer of the column, whole as it is allocated for its rows, has the secret in it.
fn tells(data: &ArrayData) -> bool {
    let holds = |buffer: &Buffer| {
        let bytes = buffer.as_slice();
        bytes.windows(8).any(|window| window == SECRET.to_le_bytes()) || bytes.windows(6).any(|window| window == b"secret")
    };
    data.buffers().iter().any(holds) || data.child_data().iter().any(tells)
}

/// The copy says the same of every row, passes the check and has nothing of the secret.
fn cleared(column: ArrayRef) -> ArrayRef {
    assert!(!holds_only_rows(&column.to_data()).unwrap(), "{:?}", column.data_type());
    let copy = column_rows_only(Arc::clone(&column)).unwrap();
    assert_eq!(copy.as_ref(), column.as_ref());
    assert!(holds_only_rows(&copy.to_data()).unwrap());
    assert!(!tells(&copy.to_data()), "{:?}", column.data_type());
    copy
}

#[test]
fn what_lies_under_a_null_is_cleared_in_every_flat_layout() {
    let valid = [true, false, true];
    cleared(Arc::new(Int64Array::new(vec![1, SECRET, 3].into(), nulls(&valid))));
    cleared(Arc::new(StringArray::new(OffsetBuffer::new(vec![0, 1, 7, 8].into()), Buffer::from(b"asecretb"), nulls(&valid))));
    cleared(Arc::new(StringViewArray::from(vec!["a", "a secret that is too long to lie in its view", "b"]).slice(0, 1)));
    let bits = cleared(Arc::new(BooleanArray::new(BooleanBuffer::from(vec![true; 3]), nulls(&valid))));
    assert_eq!(bits.as_boolean().values().values(), [0b101]);
}

#[test]
fn a_child_shows_nothing_where_its_parent_is_null() {
    let valid = [true, false];
    let item = |nullable| Arc::new(Field::new("item", DataType::Int64, nullable));
    let secret = || Arc::new(Int64Array::from(vec![1, SECRET])) as ArrayRef;
    cleared(Arc::new(StructArray::new(vec![Field::new("value", DataType::Int64, true)].into(), vec![secret()], nulls(&valid))));
    cleared(Arc::new(ListArray::new(item(false), OffsetBuffer::new(vec![0, 1, 2].into()), secret(), nulls(&valid))));
    cleared(Arc::new(LargeListArray::new(item(false), OffsetBuffer::new(vec![0, 1, 2].into()), secret(), nulls(&valid))));
    cleared(Arc::new(FixedSizeListArray::new(item(true), 1, secret(), nulls(&valid))));
}

#[test]
fn a_cell_that_no_row_names_is_left_out() {
    let fields = UnionFields::try_new([3, 5], [Field::new("null", DataType::Null, true), Field::new("number", DataType::Int64, false)]).unwrap();
    let numbers = Arc::new(Int64Array::from(vec![1, SECRET, 2])) as ArrayRef;
    cleared(Arc::new(UnionArray::try_new(fields.clone(), ScalarBuffer::from(vec![5, 3, 5]), Some(ScalarBuffer::from(vec![0, 0, 2])),
        vec![Arc::new(NullArray::new(1)), Arc::clone(&numbers)]).unwrap()));
    cleared(Arc::new(UnionArray::try_new(fields, ScalarBuffer::from(vec![5, 3, 5]), None,
        vec![Arc::new(NullArray::new(3)), numbers]).unwrap()));
    cleared(Arc::new(DictionaryArray::<Int32Type>::new(Int32Array::from(vec![Some(0), None, Some(2)]),
        Arc::new(StringArray::from(vec!["a", "secret", "b"])))));
}

#[test]
fn a_slice_brings_no_bit_of_the_rows_behind_it() {
    let whole = Int32Array::from(vec![None, Some(1), None, Some(2), Some(3)]);
    let slice = cleared(Arc::new(whole.slice(0, 3)));
    assert_eq!(slice.nulls().unwrap().validity(), [0b010]);
    cleared(Arc::new(BooleanArray::from(vec![true; 8]).slice(0, 3)));
}

#[test]
fn a_run_under_a_null_parent_has_no_value() {
    let runs = RunArray::<Int32Type>::try_new(&Int32Array::from(vec![1, 2]), &Int64Array::from(vec![1, SECRET])).unwrap();
    let field = Field::new("runs", runs.data_type().clone(), true);
    cleared(Arc::new(StructArray::new(vec![field].into(), vec![Arc::new(runs)], nulls(&[true, false]))));
}

#[test]
fn a_stored_page_has_nothing_outside_its_texts_and_items() {
    let judged = |column: ArrayRef| page_holds_only_rows(&RecordBatch::try_from_iter([("column", column)]).unwrap()).unwrap();
    let texts = |bytes: &[u8]| Arc::new(StringArray::new(OffsetBuffer::new(vec![0, 1].into()), Buffer::from(bytes), None)) as ArrayRef;
    assert!(judged(texts(b"a")) && judged(texts(b"a\0\0\0")) && !judged(texts(b"asecret")));
    assert!(!judged(Arc::new(StringArray::from(vec!["secret", "a"]).slice(1, 1))));
    assert!(judged(Arc::new(StringArray::from(Vec::<&str>::new()))));
    let item = Arc::new(Field::new("item", DataType::Utf8, false));
    let list = |ends: Vec<i32>| Arc::new(ListArray::new(Arc::clone(&item), OffsetBuffer::new(ends.into()),
        Arc::new(StringArray::from(vec!["a", "secret"])), None)) as ArrayRef;
    assert!(judged(list(vec![0, 2])) && !judged(list(vec![0, 1])) && !judged(list(vec![1, 2])));
}

#[test]
fn a_clear_page_is_lent_and_a_copied_column_is_paid_for() {
    let memory = MemoryBudget::new(1 << 16);
    let clear = Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef;
    let hidden = Arc::new(Float64Array::new(vec![1.0, 2.0].into(), nulls(&[true, false]))) as ArrayRef;
    let page = RecordBatch::try_from_iter([("clear", Arc::clone(&clear))]).unwrap();
    assert!(matches!(rows_only_paid(&page, &memory).unwrap().0, Cow::Borrowed(_)));
    assert!(rows_only_within(&page, &memory).unwrap().is_none());

    let page = RecordBatch::try_from_iter([("clear", Arc::clone(&clear)), ("hidden", hidden)]).unwrap();
    let (copy, charges) = rows_only_within(&page, &memory).unwrap().unwrap();
    assert!(Arc::ptr_eq(copy.column(0), &clear));
    assert_eq!(memory.used_bytes(), copy.column(1).get_array_memory_size());
    drop(charges);
    assert_eq!(memory.used_bytes(), 0);
    assert!(rows_only_within(&page, &MemoryBudget::new(64)).is_err());
}

#[test]
fn copy_charges_include_each_cell_and_refuse_overflow() {
    assert_eq!(base_charge(3, 0), Some(4120));
    assert_eq!(base_charge(3, 2), Some(4248));
    assert_eq!(base_charge(0, usize::MAX / 64), None);
    assert_eq!(base_charge(usize::MAX, 0), None);
    assert_eq!(add_estimate(4248, 7).and_then(|bytes| add_estimate(bytes, 9)), Some(4264));
    assert_eq!(add_estimate(usize::MAX - 7, 7), Some(usize::MAX));
    assert_eq!(add_estimate(usize::MAX - 7, 8), None);
    assert_eq!(add_estimate(usize::MAX, 0), Some(usize::MAX));
    assert_eq!(cell_charge(0, 7), Some(28));
    assert_eq!(cell_charge(4248, 7).and_then(|bytes| cell_charge(bytes, 9)), Some(4312));
    assert_eq!(cell_charge(usize::MAX - 4, 1), Some(usize::MAX));
    assert_eq!(cell_charge(usize::MAX - 3, 1), None);
    assert_eq!(cell_charge(0, usize::MAX), None);
}
