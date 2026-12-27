//! Laws that hold between the decisions of tables, of the value log and of ring transfers.

use crate::{table_step, vlog_step};
use vstd::prelude::*;

verus! {

/// Every part of a file that has addresses to its end has addresses itself.
proof fn a_part_of_an_addressed_file_is_addressed(offset: int, len: int, file: int)
    requires
        offset + len <= file,
        table_step::addressed(0, file),
    ensures table_step::addressed(offset, len),
{
}

/// A block needs no less room for more rows or for a longer last key.
proof fn more_rows_and_a_longer_key_take_no_less(rows: int, more: int, key: int, longer: int)
    requires
        0 <= rows <= more,
        key <= longer,
    ensures table_step::floor_bytes(rows, key) <= table_step::floor_bytes(more, longer),
{
}

/// An index entry of a possible size states fewer rows than its block has bytes, so a block of 4 KiB bounds the walk over it.
proof fn a_stated_block_has_fewer_rows_than_bytes(rows: int, key: int, size: int)
    requires
        0 <= rows,
        0 <= key,
        table_step::floor_bytes(rows, key) <= size,
    ensures
        3 * rows < size,
        key < size,
{
}

/// A record that fits leaves the segment within its target, so the next one is judged against a true remainder.
proof fn a_record_that_fits_keeps_the_target(held: int, size: int, target: int)
    requires
        0 <= size,
        vlog_step::has_room(held, size, target),
    ensures vlog_step::has_room(held + size, 0, target),
{
}

/// Two records fit one after the other exactly when they fit as one.
proof fn records_fit_together_or_one_by_one(held: int, one: int, other: int, target: int)
    requires 0 <= other,
    ensures
        vlog_step::has_room(held, one + other, target)
            <==> vlog_step::has_room(held, one, target) && vlog_step::has_room(held + one, other, target),
{
}

/// A larger target refuses no record that a smaller one admits.
proof fn a_larger_target_admits_as_much(held: int, size: int, target: int, larger: int)
    requires
        target <= larger,
        vlog_step::has_room(held, size, target),
    ensures vlog_step::has_room(held, size, larger),
{
}

}
