//! Which projected operation a scoped follower can see after a write.

#![allow(unexpected_cfgs)]

use rtdb_format::event::Operation;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Image {
    Omit,
    /// Close a readable predecessor without disclosing the new body or delete dependencies.
    Mask,
    Keep,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Omit <==> !predecessor && !(visible && op is Put),
    out is Mask <==> predecessor && !visible && (op is Put || op is Delete),
    out is Keep <==> (visible && op is Put) || (predecessor && (visible || op is Erase || op is Redacted)),
))]
pub(super) fn image<B, U>(op: &Operation<B, U>, visible: bool, predecessor: bool) -> Image {
    match op {
        Operation::Put(_) if visible => Image::Keep,
        _ if !predecessor => Image::Omit,
        Operation::Put(_) | Operation::Delete(_) if !visible => Image::Mask,
        Operation::Put(_) | Operation::Delete(_) | Operation::Erase | Operation::Redacted => Image::Keep,
    }
}

#[cfg(test)]
#[test]
fn leaving_scope_closes_only_readable_rows_and_keeps_erasure_markers() {
    let put = Operation::<u8, u8>::Put(2);
    assert_eq!(image(&put, false, false), Image::Omit);
    assert_eq!(image(&put, true, false), Image::Keep);
    assert_eq!(image(&put, false, true), Image::Mask);
    assert_eq!(image(&Operation::<u8, u8>::Delete(1), false, true), Image::Mask);
    for marker in [Operation::<u8, u8>::Erase, Operation::Redacted] {
        assert_eq!(image(&marker, false, true), Image::Keep);
        assert_eq!(image(&marker, true, false), Image::Omit);
    }
}
