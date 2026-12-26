//! Size, constancy and lowering rules for a bound expression program.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn constant(reads_column: bool, volatile: bool) -> bool {
    !reads_column && !volatile
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bytes + size <= usize::MAX { Some((bytes + size) as usize) } else { None },
))]
pub(crate) fn add_size(bytes: usize, size: usize) -> Option<usize> {
    bytes.checked_add(size)
}

/// Whether a subtree is worth a run-constant slot: one value for the whole run, and more than a leaf.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (constant(reads_column, volatile) && !leaf),
))]
pub(crate) fn run_constant(reads_column: bool, leaf: bool, volatile: bool) -> bool {
    !reads_column && !leaf && !volatile
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!left && !right),
))]
pub(crate) fn reads_column(left: bool, right: bool) -> bool {
    left || right
}

/// The index after the one just given out. A program has fewer nodes than that, and a release stops where it does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires given < usize::MAX,
    ensures out == given + 1,
))]
pub(crate) fn next_index(given: usize) -> usize {
    given + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (slots > 0),
))]
pub(crate) fn has_draws(slots: usize) -> bool {
    slots != 0
}

/// Whether a declaration of no type is planned again, now that the operands have one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (declared_nothing && !operands_nothing),
))]
pub(crate) fn plans_again(declared_nothing: bool, operands_nothing: bool) -> bool {
    declared_nothing && !operands_nothing
}

/// Whether one operator kernel runs over whole columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!untyped_operand && columnar),
))]
pub(crate) fn column_kernel(untyped_operand: bool, columnar: bool) -> bool {
    !untyped_operand && columnar
}

/// A row argument that a lowered call can take: null, a scalar, or a scalar that may be absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!plain && !nullable),
))]
pub(crate) fn scalar_argument(plain: bool, nullable: bool) -> bool {
    plain || nullable
}

/// Whether a call is lowered: by its kernel, or because each of its `args` arguments is a scalar.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kernel || scalars == args),
))]
pub(crate) fn lowers_call(kernel: bool, args: usize, scalars: usize) -> bool {
    kernel || scalars == args
}
