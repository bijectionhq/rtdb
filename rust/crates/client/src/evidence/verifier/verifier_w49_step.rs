//! A regional restore names both the loss operation and the cell that was lost.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn names_loss(operation: Seq<u8>, loss: Seq<u8>, cell: Seq<u8>, lost_cell: Seq<u8>) -> bool {
    operation == loss && cell == lost_cell
}

}

/// The order supplies a fixed-width identifier. The certificate supplies untrusted bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires loss@.len() == 16,
    ensures
        out <==> names_loss(operation@, loss@, cell@, lost_cell@),
        out ==> operation@.len() == 16,
))]
pub(super) fn same_loss(operation: &[u8], loss: &[u8], cell: &[u8], lost_cell: &[u8]) -> bool {
    let same = operation == loss && cell == lost_cell;
    #[cfg(verus_keep_ghost)]
    proof! {
        if same {
            assert(operation@ =~= loss@);
            assert(cell@ =~= lost_cell@);
        }
    }
    same
}
