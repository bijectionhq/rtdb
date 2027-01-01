use super::*;
use crate::operators::aggregate::fixtures::{TestExecution, TestOptions};
use arrow_array::{ArrayRef, StringArray};
use arrow_schema::Field;
use rtdb_budget::memory::MemoryBudget;

fn page(array: ArrayRef, memory: &Arc<MemoryBudget>) -> ColumnBatch {
    let len = array.len();
    let field = Arc::new(Field::new("key", array.data_type().clone(), true));
    let column = Column::Arrow { array, field, logical: None };
    ColumnBatch::settled(vec![column], len, memory.reserve(0).unwrap()).unwrap()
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
        let bound = index.bind(&pages, &probe, 0).unwrap();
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
