//! Pure verified decision steps and state machines for `eval::run::column`.
//!
//! Covers scalar materialization dispatch, index/bitmap/chunked/numeric/widening scratch
//! sizing, nullability and cancellation stride checks, unary/binary columnar kernel
//! eligibility, demand-mask fast path, chunk bounds, decimal preservation, and cast widening.
//!
//! `verification/verus/w11_ttqel_steps` mounts this file and `rust/crates/eval` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum KernelArgs<'a, T> {
    Unary(&'a T),
    Binary(&'a T, &'a T),
    Variadic(&'a [T]),
}

/// Keep one and two arguments inline without changing evaluation order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        KernelArgs::Unary(one) => args@.len() == 1 && *one == args@[0],
        KernelArgs::Binary(left, right) => args@.len() == 2
            && *left == args@[0] && *right == args@[1],
        KernelArgs::Variadic(all) => args@.len() != 1 && args@.len() != 2 && all@ == args@,
    },
))]
#[allow(clippy::indexing_slicing, reason = "Each branch checks the exact argument count before indexing.")]
pub(crate) fn kernel_args<T>(args: &[T]) -> KernelArgs<'_, T> {
    if args.len() == 1 {
        KernelArgs::Unary(&args[0])
    } else if args.len() == 2 {
        KernelArgs::Binary(&args[0], &args[1])
    } else {
        KernelArgs::Variadic(args)
    }
}

/// A list has a child too, but its elements are not values of the outer column.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum OuterLayer<T> {
    Maybe(T),
    RunEnd(T),
    List(T),
    Terminal,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        layer matches OuterLayer::Maybe(child) ==> out == Some(child),
        layer matches OuterLayer::RunEnd(child) ==> out == Some(child),
        (layer is List || layer is Terminal) ==> out is None,
))]
pub(crate) fn outer_child<T>(layer: OuterLayer<T>) -> Option<T> {
    match layer {
        OuterLayer::Maybe(child) | OuterLayer::RunEnd(child) => Some(child),
        OuterLayer::List(_) | OuterLayer::Terminal => None,
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum LayoutPlan {
    Reuse,
    Relayout,
}

#[cfg_attr(verus_keep_ghost, verus_spec(plan =>
    ensures (plan is Reuse) <==> same_physical_type,
))]
pub(crate) fn layout_plan(same_physical_type: bool) -> LayoutPlan {
    if same_physical_type { LayoutPlan::Reuse } else { LayoutPlan::Relayout }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(crate) enum PredicatePlan {
    Null,
    Compare,
    Fallback,
}

#[cfg_attr(verus_keep_ghost, verus_spec(plan =>
    ensures
        (plan is Null) <==> has_null,
        (plan is Compare) <==> (!has_null && same_type && comparable),
        (plan is Fallback) <==> (!has_null && (!same_type || !comparable)),
))]
pub(crate) fn predicate_plan(has_null: bool, same_type: bool, comparable: bool) -> PredicatePlan {
    if has_null {
        PredicatePlan::Null
    } else if same_type && comparable {
        PredicatePlan::Compare
    } else {
        PredicatePlan::Fallback
    }
}

/// Plan chosen when materializing a scalar `BatchValue` to `len` rows.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MaterializeScalarPlan {
    Empty,
    Single,
    Broadcast,
}

/// Target scalar type tag for lossless Arrow cast widening.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WidenTargetTag {
    I32,
    I64,
    F64,
    Utf8,
    Other,
}

/// Source physical Arrow type tag for lossless cast widening.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WidenSourceTag {
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Utf8,
    Other,
}

/// Computes `len * elem_size` bytes for take-index scratch buffers, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == len as int * elem_size as int),
        out is None ==> (len as int * elem_size as int > usize::MAX as int),
))]
pub(crate) fn pick_indices_bytes(len: usize, elem_size: usize) -> Option<usize> {
    len.checked_mul(elem_size)
}

/// Chooses the materialization path (`Empty`, `Single`, or `Broadcast`) for a scalar of `len` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(plan =>
    ensures
        (len == 0) ==> (plan is Empty),
        (len == 1) ==> (plan is Single),
        (len >= 2) ==> (plan is Broadcast),
))]
pub(crate) fn materialize_scalar_plan(len: usize) -> MaterializeScalarPlan {
    if len == 0 {
        MaterializeScalarPlan::Empty
    } else if len == 1 {
        MaterializeScalarPlan::Single
    } else {
        MaterializeScalarPlan::Broadcast
    }
}

/// Whether an Arrow array with `null_count` logical nulls requires a nullable logical type.
#[cfg_attr(verus_keep_ghost, verus_spec(nullable =>
    ensures
        nullable <==> (null_count != 0usize),
))]
pub(crate) fn field_is_nullable(null_count: usize) -> bool {
    null_count != 0
}

/// Whether row evaluation should poll cancellation at row `row` (every 1024 rows).
#[cfg_attr(verus_keep_ghost, verus_spec(due =>
    ensures
        due <==> (row % 1024usize == 0usize),
))]
pub(crate) fn read_vector_cancel_due(row: usize) -> bool {
    row % 1024 == 0
}

/// Whether a direct transport Arrow column needs `.maybe()` wrapping (`!is_nothing && null_count > 0`).
#[cfg_attr(verus_keep_ghost, verus_spec(wrap =>
    ensures
        wrap <==> (!is_nothing && null_count > 0usize),
))]
pub(crate) fn read_vector_direct_nullable(is_nothing: bool, null_count: usize) -> bool {
    !is_nothing && null_count > 0
}

/// Whether an `IS [NOT] NULL / IS UNKNOWN` bitmap inverts the presence mask (`!is_not_null`).
#[cfg_attr(verus_keep_ghost, verus_spec(invert =>
    ensures
        invert <==> !is_not_null,
))]
pub(crate) fn unary_is_null_inverts(is_not_null: bool) -> bool {
    !is_not_null
}

/// Whether a unary operator may invoke its columnar kernel directly.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> (has_handle && !is_polymorphic),
))]
pub(crate) fn unary_column_kernel_eligible(has_handle: bool, is_polymorphic: bool) -> bool {
    has_handle && !is_polymorphic
}

/// Whether a non-predicate binary operator may invoke its columnar kernel directly.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok <==> (!is_predicate && has_handle && !left_poly && !right_poly),
))]
pub(crate) fn binary_column_kernel_eligible(
    is_predicate: bool,
    has_handle: bool,
    left_poly: bool,
    right_poly: bool,
) -> bool {
    !is_predicate && has_handle && !left_poly && !right_poly
}

/// Whether a demand mask activates every row in `mask_len`, allowing unfiltered evaluation.
#[cfg_attr(verus_keep_ghost, verus_spec(all =>
    ensures
        all <==> (set_bits == mask_len),
))]
pub(crate) fn demand_covers_all_rows(set_bits: usize, mask_len: usize) -> bool {
    set_bits == mask_len
}

/// Computes `min(128, remaining) * value_size + ceil(remaining / 128) * vector_size`, or `None` on overflow.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (
            total as int
                == (if remaining <= 128 { remaining as int } else { 128 }) * value_size as int
                + (if remaining == 0 { 0 } else { (remaining as int - 1) / 128 + 1 }) * vector_size as int
        ),
        out is None ==> (
            (if remaining <= 128 { remaining as int } else { 128 }) * value_size as int
            + (if remaining == 0 { 0 } else { (remaining as int - 1) / 128 + 1 }) * vector_size as int
            > usize::MAX as int
        ),
))]
pub(crate) fn chunked_scratch_bytes(
    remaining: usize,
    value_size: usize,
    vector_size: usize,
) -> Option<usize> {
    let chunk_items = if remaining <= 128 { remaining } else { 128 };
    let num_chunks = if remaining == 0 { 0 } else { (remaining - 1) / 128 + 1 };
    let cells_bytes = match chunk_items.checked_mul(value_size) {
        Some(v) => v,
        None => return None,
    };
    let chunks_bytes = match num_chunks.checked_mul(vector_size) {
        Some(v) => v,
        None => return None,
    };
    cells_bytes.checked_add(chunks_bytes)
}

/// Computes the exclusive upper row bound `min(start + 128, len)` for a chunk starting at `start`.
#[cfg_attr(verus_keep_ghost, verus_spec(end =>
    requires
        start <= len,
    ensures
        start <= end && end <= len,
        (start as int + 128 <= len as int) ==> (end as int == start as int + 128),
        (start as int + 128 > len as int) ==> (end == len),
))]
pub(crate) fn chunk_end_offset(start: usize, len: usize) -> usize {
    let added = start.saturating_add(128);
    if added <= len { added } else { len }
}

/// Computes `ceil(len / 8) * 8 + 512` bytes reserved for boolean bitmap scratch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (
            total as int == (if len == 0 { 0 } else { (len as int - 1) / 8 + 1 }) * 8 + 512
        ),
        out is None ==> (
            (if len == 0 { 0 } else { (len as int - 1) / 8 + 1 }) * 8 + 512 > usize::MAX as int
        ),
))]
pub(crate) fn bitmap_scratch_bytes(len: usize) -> Option<usize> {
    let words = if len == 0 { 0 } else { (len - 1) / 8 + 1 };
    let aligned = match words.checked_mul(8) {
        Some(v) => v,
        None => return None,
    };
    aligned.checked_add(512)
}

/// Computes `len * (if is_float { 18 } else { 9 }) + 512` bytes for Arrow numeric binary kernels.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (
            total as int == len as int * (if is_float { 18int } else { 9int }) + 512
        ),
        out is None ==> (
            len as int * (if is_float { 18int } else { 9int }) + 512 > usize::MAX as int
        ),
))]
pub(crate) fn numeric_binary_scratch_bytes(len: usize, is_float: bool) -> Option<usize> {
    let per_row: usize = if is_float { 18 } else { 9 };
    let body = match len.checked_mul(per_row) {
        Some(v) => v,
        None => return None,
    };
    body.checked_add(512)
}

/// Whether an Arrow cast from `source` physical type to `target` scalar type is lossless widening.
#[cfg_attr(verus_keep_ghost, verus_spec(safe =>
    ensures
        (target is I32) ==> (safe <==> ((source is Int8) || (source is Int16) || (source is Int32))),
        (target is I64) ==> (safe <==> ((source is Int8) || (source is Int16) || (source is Int32) || (source is Int64))),
        (target is F64) ==> (safe <==> ((source is Float32) || (source is Float64))),
        (target is Utf8) ==> (safe <==> (source is Utf8)),
        (target is Other) ==> !safe,
))]
pub(crate) fn cast_widening_safe(target: WidenTargetTag, source: WidenSourceTag) -> bool {
    match target {
        WidenTargetTag::I32 => matches!(source, WidenSourceTag::Int8 | WidenSourceTag::Int16 | WidenSourceTag::Int32),
        WidenTargetTag::I64 => matches!(
            source,
            WidenSourceTag::Int8 | WidenSourceTag::Int16 | WidenSourceTag::Int32 | WidenSourceTag::Int64
        ),
        WidenTargetTag::F64 => matches!(source, WidenSourceTag::Float32 | WidenSourceTag::Float64),
        WidenTargetTag::Utf8 => matches!(source, WidenSourceTag::Utf8),
        WidenTargetTag::Other => false,
    }
}

/// Computes `len * 9 + 512` scratch bytes for Arrow widening cast output.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> (total as int == len as int * 9 + 512),
        out is None ==> (len as int * 9 + 512 > usize::MAX as int),
))]
pub(crate) fn cast_widening_scratch_bytes(len: usize) -> Option<usize> {
    let body = match len.checked_mul(9) {
        Some(v) => v,
        None => return None,
    };
    body.checked_add(512)
}

/// Whether a decimal cast is a precision/scale/width-preserving identity (or default decimal cast).
#[cfg_attr(verus_keep_ghost, verus_spec(same =>
    ensures
        same <==> (target_is_default || (src_p == dst_p && src_s == dst_s && src_w == dst_w)),
))]
pub(crate) fn decimal_cast_preserved(
    target_is_default: bool,
    src_p: i32,
    src_s: i32,
    src_w: u16,
    dst_p: i32,
    dst_s: i32,
    dst_w: u16,
) -> bool {
    target_is_default || (src_p == dst_p && src_s == dst_s && src_w == dst_w)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same && (integer || float)),
))]
pub(crate) fn numeric_pair(same: bool, integer: bool, float: bool) -> bool {
    same && (integer || float)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (boolean || null),
))]
pub(crate) fn boolean_admitted(boolean: bool, null: bool) -> bool {
    boolean || null
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same && empty),
))]
pub(crate) fn plain_metadata(same: bool, empty: bool) -> bool {
    same && empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!bit_not && !polymorphic),
))]
pub(crate) fn unary_supported(bit_not: bool, polymorphic: bool) -> bool {
    unary_column_kernel_eligible(!bit_not, polymorphic)
}

/// Only broadcast arguments can reuse their slot after the first row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (row > 0 && !is_column),
))]
pub(crate) fn refresh_argument(row: usize, is_column: bool) -> bool {
    row == 0 || is_column
}
