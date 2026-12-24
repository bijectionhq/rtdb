use crate::coord::Version;
use crate::tail_sketches::settled;
use vstd::prelude::*;

verus! {

/// Where the sketches of a tail join, no row of the tail is as old as an erase of the table.
pub(crate) proof fn a_joined_row_is_newer_than_the_erase(lo: Version, erase: Version, row: Version)
    requires settled(Some(erase), lo), lo.0 < row.0,
    ensures erase.0 < row.0,
{
}

/// Where they are withheld for an erase, the erase reached versions of the tail.
pub(crate) proof fn a_withheld_tail_can_hold_an_erased_row(lo: Version, erase: Version)
    requires !settled(Some(erase), lo),
    ensures lo.0 < erase.0,
{
}

}
