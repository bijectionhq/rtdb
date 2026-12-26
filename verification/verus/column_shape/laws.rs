// What a reader relies on where a message leaves out how many rows are null.

use crate::column_shape::{has_bitmap, has_offsets, concatenable, span_walk, ColumnShape};
use crate::column_type::ColumnKind;
use vstd::prelude::*;

verus! {

/// A map walks exactly the same width of offsets as a list, without qualifying for concatenation.
fn maps_keep_offsets_but_cannot_be_concatenated(sorted: bool) {
    let kind = ColumnKind::Map { sorted };
    let map = span_walk(kind, false);
    let list = span_walk(ColumnKind::List, false);
    let maps = concatenable(map);
    let lists = concatenable(list);
    assert(has_offsets(kind) && map is Map32 && list is List32);
    assert(!maps && lists);
}

/// COLUMN-SHAPE-1: where the type does not say how many rows are null, the column has a buffer that does, in a message of
/// every version.
fn a_column_without_a_stated_count_has_a_bitmap(shape: ColumnShape, rows: usize, legacy: bool, further: usize) {
    let nulls = shape.nulls_without_bitmap(rows);
    let buffers = shape.buffers(legacy, further);
    assert(nulls is None ==> has_bitmap(shape));
    assert(nulls is None ==> (buffers matches Some(count) ==> count > 0));
}

}
