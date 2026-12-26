//! What the decisions of a packed list column hold together.

use crate::{values_funded_step::{list_slots_spec, padding_spec}, values_funded_w29_step::{Cell, Plan, View, celled, packs, planned}};
use vstd::prelude::*;

verus! {

/// No value both asks for the packed layout and stands in its way, so a column of one kind of list has one answer.
proof fn a_packed_value_never_needs_the_cell_writer(view: View, numeric: bool)
    ensures !(packs(view, numeric) && celled(view)),
{
}

/// A missing row gets as many null children as every other step of the column counts for it.
proof fn a_missing_row_is_padded_to_the_counted_width<T>(width: Option<i32>)
    ensures
        planned(Cell::<T>::Missing, width) matches Plan::Pad(children) ==>
            children == padding_spec(match width { Some(most) => Some(most as int), None => None }),
        planned(Cell::<T>::Missing, width) is Pad || planned(Cell::<T>::Missing, width) is Nothing,
        planned(Cell::<T>::Missing, width) is Nothing ==>
            padding_spec(match width { Some(most) => Some(most as int), None => None }) == 0,
{
}

/// Every row that a layout of a fixed width takes has the children of that width, so no row moves the ones behind it.
proof fn a_taken_row_fills_the_fixed_width<T>(list: T, children: usize, width: i32)
    requires planned(Cell::List(list, children), Some(width)) is Take,
    ensures
        children == width,
        children == list_slots_spec(Some(children), Some(width as usize)),
{
}

/// An empty list is not left out of a layout whose every row has children.
proof fn an_empty_list_does_not_shift_a_fixed_layout<T>(list: T, width: i32)
    requires width > 0,
    ensures planned(Cell::List(list, 0usize), Some(width)) is Unpacked,
{
}

}
