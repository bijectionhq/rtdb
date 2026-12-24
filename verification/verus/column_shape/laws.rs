// What a reader relies on where a message leaves out how many rows are null.

use crate::column_shape::{has_bitmap, ColumnShape};
use vstd::prelude::*;

verus! {

/// COLUMN-SHAPE-1: where the type does not say how many rows are null, the column has a buffer that does, in a message of
/// every version.
fn a_column_without_a_stated_count_has_a_bitmap(shape: ColumnShape, rows: usize, legacy: bool, further: usize) {
    let nulls = shape.nulls_without_bitmap(rows);
    let buffers = shape.buffers(legacy, further);
    assert(nulls is None ==> has_bitmap(shape));
    assert(nulls is None ==> (buffers matches Some(count) ==> count > 0));
}

}
