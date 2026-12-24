use crate::production::{Declared, Left, Part, Taking, Version, part, takes_unnamed};
use vstd::prelude::*;

verus! {

/// LAW: an erase of a row names every label that an erase of some of its versions, a put or a delete could name.
pub fn an_erase_of_the_row_names_the_most(taking: Taking, at: Version) {
    let some = part(taking, at);
    let row = part(Taking::Row, at);
    assert(some is Labels ==> row is Labels);
}

/// LAW: a version whose content an erase removed gives no label again.
pub(crate) fn an_erased_version_has_no_label(taking: Taking, at: Version)
    requires !(at.left is Whole),
{
    let taken = part(taking, at);
    assert(!(taken is Labels));
}

/// LAW: a version that a put or a delete leaves out for its earlier table lost its readers under the unknown label, which the
/// declaration that began the new generation named.
pub(crate) fn an_earlier_table_ended_under_the_unknown_label(at: Version, same_label: bool)
    requires at.put && at.left is Whole,
{
    let slice = part(Taking::Slice, at);
    let unknown = takes_unnamed(Declared { same_label, same_generation: !at.earlier });
    assert(slice is Labels || unknown);
}

}
