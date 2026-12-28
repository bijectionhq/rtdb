//! The rights of a typed plan and the admission floor when decoding yielded no plan.
#![allow(unexpected_cfgs)]

use super::{Right, RightSet, WritePath, WriteUse};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: write_rights = RTDB.Transaction.WriteRights.typedUse
pub(crate) open spec fn typed_use_spec(erases: bool, only_erases: bool, guarded: bool, reads_rows: bool) -> WriteUse {
    WriteUse { erases: erases, writes: !only_erases, reads: guarded || reads_rows }
}

}

/// Guards already require Read, so only unguarded plans inspect the operations for row reads.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == typed_use_spec(erases, only_erases, row_reads is None, row_reads == Some(true)),
))]
pub(super) fn typed_use(erases: bool, only_erases: bool, row_reads: Option<bool>) -> WriteUse {
    WriteUse { erases, writes: !only_erases, reads: !matches!(row_reads, Some(false)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        used is None ==> forall|right: Right| #[trigger] out.holds(right) <==> right == Right::Write,
        used matches Some(plan) ==> forall|held: RightSet| #[trigger] held.covers(out) <==> {
            &&& plan.erases ==> held.holds(Right::Erase)
            &&& plan.writes ==> held.holds(Right::Write)
            &&& plan.reads ==> held.holds(Right::Read)
        },
))]
pub(super) fn required(used: Option<WriteUse>) -> RightSet {
    match used {
        None => RightSet::only(Right::Write),
        Some(plan) => RightSet::of_write(WritePath::Typed, plan),
    }
}
