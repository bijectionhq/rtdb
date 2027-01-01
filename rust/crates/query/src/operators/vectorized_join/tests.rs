use super::*;
use crate::operators::aggregate::fixtures::{TestExecution, TestOptions};
use arrow_array::{ArrayRef, Int64Array, StringArray};
use arrow_schema::Field;
use rtdb_budget::memory::MemoryBudget;
use rtdb_columnar::{SelectedColumn, SelectedRows};

fn page(array: ArrayRef, memory: &Arc<MemoryBudget>) -> ColumnBatch {
    let len = array.len();
    let field = Arc::new(Field::new("key", array.data_type().clone(), true));
    let column = Column::Arrow { array, field, logical: None };
    ColumnBatch::settled(vec![column], len, memory.reserve(0).unwrap()).unwrap()
}

fn selected_page(arrays: Vec<Option<ArrayRef>>, cells: SelectedRows, memory: &Arc<MemoryBudget>) -> ColumnBatch {
    let len = cells.len();
    let sources = arrays.into_iter().map(|source| source.map(|array| {
        let field = Arc::new(Field::new("key", array.data_type().clone(), true));
        (array, field, None, None)
    })).collect();
    let column = Column::Selected(SelectedColumn { sources: Arc::new(sources), cells });
    ColumnBatch::settled(vec![column], len, memory.reserve(8192).unwrap()).unwrap()
}

#[test]
fn selected_probes_bind_all_sources_and_keep_array_offsets_and_missing_cells() {
    let exec = TestExecution::new(TestOptions::default(), 1 << 20);
    let memory = &exec.context.memory;
    let build = [page(Arc::new(Int64Array::from(vec![7, -1, 7, 5])), memory)];
    let index = FlatJoinIndex::try_build(&build, 0, 4, &exec).unwrap().unwrap();
    let original = Int64Array::from(vec![None, Some(99), Some(7), None, Some(5), Some(-1), Some(7)]);
    let keys: ArrayRef = Arc::new(original.slice(1, 6));
    let second: ArrayRef = Arc::new(Int64Array::from(vec![-1, 0, 5]));
    let before = memory.used_bytes();
    {
        let probe = selected_page(vec![Some(keys.clone())], SelectedRows::Span(1..5), memory);
        let mut sources = SourceReaders::for_keys(&probe, &[0], KeyColumn::Nulls, memory).unwrap();
        let bound = index.bind(&build, &probe, 0, &mut sources, &exec).unwrap().unwrap();
        let (values, mask) = bound.column().integer_span().unwrap();
        assert_eq!(values.as_ptr(), original.values()[2..].as_ptr());
        assert_eq!(values.len(), 4);
        let mask = mask.unwrap();
        for (row, ordinals) in [vec![0, 2], vec![], vec![3], vec![1]].into_iter().enumerate() {
            assert_eq!(mask.present(row), row != 1);
            assert_eq!(bound.find(row).into_iter().flat_map(EqualRows::rows).map(|p| p.0).collect::<Vec<_>>(), ordinals);
        }
    }
    let picks = SelectedRows::Picks(Arc::new(vec![(0, 1), (2, 0), (1, 6), (0, 2), (2, 1), (0, 1)]));
    for (last, compatible) in [
        (second, true),
        (Arc::new(Int64Array::from(vec![5])) as ArrayRef, false),
        (Arc::new(StringArray::from(vec!["-1", "5"])) as ArrayRef, false),
    ] {
        let probe = selected_page(vec![Some(keys.clone()), None, Some(last), None, None], picks.clone(), memory);
        let mut sources = SourceReaders::for_keys(&probe, &[0], KeyColumn::Nulls, memory).unwrap();
        let bound = index.bind(&build, &probe, 0, &mut sources, &exec).unwrap();
        assert_eq!(bound.is_some(), compatible);
        if let Some(bound) = bound {
            assert!(bound.column().integer_span().is_none());
            for (row, count) in [2, 1, 0, 0, 0, 2].into_iter().enumerate() {
                assert_eq!(bound.find(row).map_or(0, EqualRows::count), count);
            }
        }
    }
    assert_eq!(memory.used_bytes(), before);
}

#[test]
fn join_locations_respect_empty_pages_short_tails_and_duplicate_byte_keys() {
    let exec = TestExecution::new(TestOptions::default(), 1 << 20);
    let memory = &exec.context.memory;
    let keys = [Some("a"), None, Some("b"), Some("a"), Some("a"), None, Some("b"), Some("c"), Some("a")];
    let probe = page(Arc::new(StringArray::from(vec![Some("a"), None, Some("b"), Some("c"), Some("d")])), memory);
    let mut implicit_bytes = None;
    for (widths, implicit) in [
        (vec![0, 9, 0], true), (vec![4, 4, 1], true), (vec![4, 4, 1, 0], true),
        (vec![4, 0, 4, 1], false), (vec![3, 3, 3], false), (vec![2, 2, 5], false), (vec![0, 4, 4, 1], false),
    ] {
        let mut start = 0usize;
        let mut positions = Vec::new();
        let pages = widths.into_iter().enumerate().map(|(index, len)| {
            let cells = StringArray::from(keys[start..start + len].to_vec());
            positions.extend((0..len).map(|row| (index, row)));
            start += len;
            page(Arc::new(cells), memory)
        }).collect::<Vec<_>>();
        let before = memory.used_bytes();
        let index = FlatJoinIndex::try_build(&pages, 0, keys.len(), &exec).unwrap().unwrap();
        let retained = memory.used_bytes() - before;
        assert_eq!(index.positions.row_bytes() == 0, implicit);
        let base = *implicit_bytes.get_or_insert(retained);
        assert_eq!(retained, base + keys.len() * index.positions.row_bytes());
        let mut sources = SourceReaders::for_keys(&probe, &[0], KeyColumn::Nulls, memory).unwrap();
        let bound = index.bind(&pages, &probe, 0, &mut sources, &exec).unwrap().unwrap();
        for (row, ordinals) in [vec![0usize, 3, 4, 8], vec![], vec![2, 6], vec![7], vec![]].into_iter().enumerate() {
            let matched = bound.find(row);
            assert_eq!(matched.map_or(0, EqualRows::count), ordinals.len());
            let actual = matched.into_iter().flat_map(EqualRows::rows).collect::<Vec<_>>();
            let expected = ordinals.into_iter().map(|i| (i, positions[i])).collect::<Vec<_>>();
            assert_eq!(actual, expected);
        }
        drop(index);
        assert_eq!(memory.used_bytes(), before);
    }
}

#[test]
fn links_are_funded_only_on_the_first_repeated_non_null_key() {
    let limit = 1 << 20;
    let exec = TestExecution::new(TestOptions::default(), limit);
    let memory = &exec.context.memory;
    let input = |last| {
        let keys = vec![None, Some(i64::MAX), Some(0), None, Some(i64::MIN), Some(17), Some(22), Some(last)];
        [page(Arc::new(Int64Array::from(keys)), memory)]
    };
    let (unique, repeated) = (input(23), input(0));
    let probe = page(Arc::new(Int64Array::from(vec![Some(0), None, Some(22)])), memory);
    let before = memory.used_bytes();
    let index = FlatJoinIndex::try_build(&unique, 0, 8, &exec).unwrap().unwrap();
    assert!(matches!(index.links, BuildLinks::Unique));
    let bytes = memory.used_bytes() - before;
    let mut sources = SourceReaders::for_keys(&probe, &[0], KeyColumn::Nulls, memory).unwrap();
    let bound = index.bind(&unique, &probe, 0, &mut sources, &exec).unwrap().unwrap();
    assert_eq!(bound.find(0).unwrap().count(), 1);
    assert_eq!(bound.find(0).unwrap().rows().collect::<Vec<_>>(), [(2, (0, 2))]);
    assert!(bound.find(1).is_none());
    drop(index);

    let hold = memory.reserve(limit - before - bytes).unwrap();
    assert!(FlatJoinIndex::try_build(&repeated, 0, 8, &exec).unwrap().is_none());
    assert_eq!(memory.used_bytes(), limit - bytes);
    assert!(FlatJoinIndex::try_build(&unique, 0, 8, &exec).unwrap().is_some());
    drop(hold);
    let index = FlatJoinIndex::try_build(&repeated, 0, 8, &exec).unwrap().unwrap();
    assert_eq!(memory.used_bytes() - before, bytes + 8 * size_of::<Row<u32>>());
    let mut sources = SourceReaders::for_keys(&probe, &[0], KeyColumn::Nulls, memory).unwrap();
    let bound = index.bind(&repeated, &probe, 0, &mut sources, &exec).unwrap().unwrap();
    let zero = bound.find(0).unwrap();
    assert_eq!(zero.count(), 2);
    assert_eq!(zero.rows().collect::<Vec<_>>(), [(2, (0, 2)), (7, (0, 7))]);
    assert!(bound.find(1).is_none());
    assert_eq!(bound.find(2).unwrap().count(), 1);
    drop(index);
    assert_eq!(memory.used_bytes(), before);
}

#[test]
fn consecutive_keys_need_no_slot_array_and_refuse_out_of_range_probes() {
    let exec = TestExecution::new(TestOptions::default(), 1 << 20);
    let memory = &exec.context.memory;
    for base in [i64::MIN, -2, i64::MAX - 4] {
        let pages = [
            page(Arc::new(Int64Array::from(vec![base, base + 1])), memory),
            page(Arc::new(Int64Array::from(vec![base + 2, base + 3])), memory),
            page(Arc::new(Int64Array::from(vec![base + 4])), memory),
        ];
        let values = [None, Some(i64::MIN), Some(base), Some(base + 3), Some(base + 4), Some(i64::MAX)];
        let probe = page(Arc::new(Int64Array::from(values.to_vec())), memory);
        let before = memory.used_bytes();
        let index = FlatJoinIndex::try_build(&pages, 0, 5, &exec).unwrap().unwrap();
        assert!(matches!(index.firsts, FirstRows::Consecutive { len: 5, .. }));
        assert_eq!(memory.used_bytes() - before, index_storage(0, 0, 0, 0).unwrap());
        let mut sources = SourceReaders::for_keys(&probe, &[0], KeyColumn::Nulls, memory).unwrap();
        let bound = index.bind(&pages, &probe, 0, &mut sources, &exec).unwrap().unwrap();
        for (row, value) in values.into_iter().enumerate() {
            let expected = (0usize..5).find(|&i| value == Some(base + i as i64));
            let actual = bound.find(row).into_iter().flat_map(EqualRows::rows).collect::<Vec<_>>();
            assert_eq!(actual, expected.into_iter().map(|i| (i, (i / 2, i % 2))).collect::<Vec<_>>());
        }
    }
}

#[test]
fn dense_holes_duplicates_and_sparse_extremes_match_the_input_ordinals() {
    let exec = TestExecution::new(TestOptions::default(), 1 << 20);
    let memory = &exec.context.memory;
    for (keys, dense) in [
        (vec![Some(-2), None, Some(1), Some(-2), Some(-1), Some(-2)], true),
        (vec![Some(i64::MIN + 2), Some(i64::MIN), Some(i64::MIN + 2)], true),
        (vec![Some(i64::MAX), Some(i64::MAX - 1), None], true),
        (vec![None, None, None], true),
        (vec![Some(i64::MIN), Some(1), Some(i64::MAX), Some(1)], false),
    ] {
        let pages = [page(Arc::new(Int64Array::from(keys.clone())), memory)];
        let mut probes = keys.clone();
        probes.extend([None, Some(i64::MAX), Some(i64::MIN), Some(-3), Some(0), Some(2)]);
        let probe = page(Arc::new(Int64Array::from(probes.clone())), memory);
        let index = FlatJoinIndex::try_build(&pages, 0, keys.len(), &exec).unwrap().unwrap();
        assert_eq!(matches!(index.firsts, FirstRows::Dense { .. }), dense);
        let mut sources = SourceReaders::for_keys(&probe, &[0], KeyColumn::Nulls, memory).unwrap();
        let bound = index.bind(&pages, &probe, 0, &mut sources, &exec).unwrap().unwrap();
        for (row, value) in probes.into_iter().enumerate() {
            let expected = keys.iter().enumerate().filter_map(|(i, key)| (value.is_some() && *key == value).then_some(i));
            let matched = bound.find(row);
            let ordinals = matched.into_iter().flat_map(EqualRows::rows).map(|(i, _)| i).collect::<Vec<_>>();
            assert_eq!(ordinals, expected.collect::<Vec<_>>());
            assert_eq!(matched.map_or(0, EqualRows::count), ordinals.len());
        }
    }
}

#[test]
fn block_addressing_accepts_full_tails_and_single_row_pages() {
    assert!(vectorized_join_step::block_candidate(0, true, 1, 1));
    assert_eq!(vectorized_join_step::block_mask(1, true), Some(0));
    assert_eq!(vectorized_join_step::block_mask(0, true), None);
    assert_eq!(vectorized_join_step::block_mask(4, false), None);
}

#[test]
fn signed_join_offsets_reject_overflow_and_spans_include_both_endpoints() {
    use vectorized_join_step::{extend_span, span_slots};
    assert_eq!(direct_offset(i64::MAX, i64::MIN), None);
    assert_eq!(direct_offset(-2, -1), None);
    assert_eq!(direct_offset(-1, -2), Some(1));
    assert_eq!(extend_span(0, i64::MAX, true, i64::MIN), (i64::MIN, i64::MAX, false));
    assert_eq!(span_slots(i64::MIN, i64::MAX, usize::MAX), None);
    assert_eq!(span_slots(-1, 1, 3), Some(3));
    assert_eq!(span_slots(-1, 1, 2), None);
}
