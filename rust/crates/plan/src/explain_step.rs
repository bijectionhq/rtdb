//! Pure work-region admission, publication, buffer-growth, hex/JSON-escaping, depth-bound,
//! and list-rendering state machines carved from `plan::explain`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MIN_OUTPUT_VEC_CAP: usize = 8;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const EXPLAIN_SCHEMA_COLS: usize = 3;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const DEPTH_BASE_BYTES: usize = 4096;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const COPY_ROW_OVERHEAD: usize = 512;

/// Lifecycle phase of an `ExplainWork` region.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WorkPhase {
    Building,
    Published,
}

/// Transition outcome when admitting `delta` buffer bytes into an `ExplainWork` region.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum AdmitStep {
    Admit { next_cumulative: usize, cover_bytes: usize },
    RegionClosed,
    SizeOverflow,
}

/// Transition outcome when publishing accumulated `WorkRows` into an `ExplainPlan`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PublishStep {
    Publish { settle_target: usize },
    RegionClosed,
    InvalidShape,
    ExceedsBound,
}

/// Capacity growth decision for `ExplainWork::push_output`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum GrowthStep {
    Keep,
    Grow(usize),
    Overflow,
}

/// Capacity growth decision for `TextSink::append`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SinkGrowth {
    Keep { required: usize },
    Grow { required: usize, next_cap: usize },
    Overflow,
}

/// Classification of one UTF-8 byte during JSON string escaping.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum JsonEscape {
    Quote,
    Backslash,
    Newline,
    CarriageReturn,
    Tab,
    Backspace,
    FormFeed,
    ControlHex,
    Plain,
}

/// Iteration step for a `RenderFrame::ListView` frame.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ListViewStep {
    Emit { next_index: usize, emit_space: bool },
    Close,
}

/// Canonical EDN operator tag for `Expr::Between`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum BetweenOpTag {
    Shared,
    SharedSymmetric,
    Sql,
    SqlSymmetric,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn max_usize(a: usize, b: usize) -> usize {
    if a >= b { a } else { b }
}

} // verus!

/// Advances cumulative buffer admission inside `ExplainWork::admit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    phase is Published ==> out is RegionClosed,
    (phase is Building && (base_bytes as int + cumulative as int + delta as int > usize::MAX as int)) ==> out is SizeOverflow,
    (phase is Building && (base_bytes as int + cumulative as int + delta as int <= usize::MAX as int)) ==> (
        out matches AdmitStep::Admit { next_cumulative, cover_bytes }
        && next_cumulative as int == cumulative as int + delta as int
        && cover_bytes as int == base_bytes as int + next_cumulative as int
    ),
))]
pub(crate) fn work_admit_step(
    phase: WorkPhase,
    base_bytes: usize,
    cumulative: usize,
    delta: usize,
) -> AdmitStep {
    match phase {
        WorkPhase::Published => return AdmitStep::RegionClosed,
        WorkPhase::Building => {}
    }
    if cumulative > usize::MAX - delta {
        return AdmitStep::SizeOverflow;
    }
    let next_cumulative = cumulative + delta;
    if base_bytes > usize::MAX - next_cumulative {
        return AdmitStep::SizeOverflow;
    }
    AdmitStep::Admit {
        next_cumulative,
        cover_bytes: base_bytes + next_cumulative,
    }
}

/// Validates shape, final-buffer monotonicity, and retained-bytes bound before publishing `ExplainPlan`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    phase is Published ==> out is RegionClosed,
    (phase is Building && (final_buffers > cumulative || !all_rows_width_three || schema_len != EXPLAIN_SCHEMA_COLS || base_bytes as int + final_buffers as int > usize::MAX as int)) ==> out is InvalidShape,
    (phase is Building && final_buffers <= cumulative && all_rows_width_three && schema_len == EXPLAIN_SCHEMA_COLS && base_bytes as int + final_buffers as int <= usize::MAX as int && retained_bytes as int > base_bytes as int + final_buffers as int) ==> out is ExceedsBound,
    (phase is Building && final_buffers <= cumulative && all_rows_width_three && schema_len == EXPLAIN_SCHEMA_COLS && base_bytes as int + final_buffers as int <= usize::MAX as int && retained_bytes as int <= base_bytes as int + final_buffers as int) ==> (
        out matches PublishStep::Publish { settle_target }
        && settle_target as int == base_bytes as int + final_buffers as int
        && retained_bytes <= settle_target
    ),
))]
pub(crate) fn work_publish_step(
    phase: WorkPhase,
    base_bytes: usize,
    cumulative: usize,
    final_buffers: usize,
    all_rows_width_three: bool,
    schema_len: usize,
    retained_bytes: usize,
) -> PublishStep {
    match phase {
        WorkPhase::Published => return PublishStep::RegionClosed,
        WorkPhase::Building => {}
    }
    if final_buffers > cumulative || !all_rows_width_three || schema_len != EXPLAIN_SCHEMA_COLS {
        return PublishStep::InvalidShape;
    }
    if base_bytes > usize::MAX - final_buffers {
        return PublishStep::InvalidShape;
    }
    let settle_target = base_bytes + final_buffers;
    if retained_bytes > settle_target {
        return PublishStep::ExceedsBound;
    }
    PublishStep::Publish { settle_target }
}

/// Computes the next vector capacity for `ExplainWork::push_output` (at least 8, doubling when full).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    len != cap ==> out is Keep,
    (len == cap && cap > usize::MAX / 2) ==> out is Overflow,
    (len == cap && cap <= usize::MAX / 2) ==> (
        out matches GrowthStep::Grow(next_cap)
        && next_cap == max_usize((cap * 2) as usize, MIN_OUTPUT_VEC_CAP)
        && next_cap >= MIN_OUTPUT_VEC_CAP
        && next_cap > cap
    ),
))]
pub(crate) fn output_vec_growth(len: usize, cap: usize) -> GrowthStep {
    if len != cap {
        return GrowthStep::Keep;
    }
    if cap > usize::MAX / 2 {
        return GrowthStep::Overflow;
    }
    let doubled = cap * 2;
    let next_cap = if doubled >= MIN_OUTPUT_VEC_CAP {
        doubled
    } else {
        MIN_OUTPUT_VEC_CAP
    };
    GrowthStep::Grow(next_cap)
}

/// Computes required length and growth capacity for `TextSink::append`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (current_len as int + add_bytes as int > usize::MAX as int) ==> out is Overflow,
    (current_len as int + add_bytes as int <= usize::MAX as int && current_len + add_bytes <= current_cap) ==> (
        out matches SinkGrowth::Keep { required }
        && required as int == current_len as int + add_bytes as int
    ),
    (current_len as int + add_bytes as int <= usize::MAX as int && current_len + add_bytes > current_cap && current_cap > usize::MAX / 2) ==> out is Overflow,
    (current_len as int + add_bytes as int <= usize::MAX as int && current_len + add_bytes > current_cap && current_cap <= usize::MAX / 2) ==> (
        out matches SinkGrowth::Grow { required, next_cap }
        && required as int == current_len as int + add_bytes as int
        && next_cap == max_usize(max_usize((current_cap * 2) as usize, MIN_OUTPUT_VEC_CAP), required)
        && next_cap >= required
    ),
))]
pub(crate) fn text_sink_growth(
    current_len: usize,
    current_cap: usize,
    add_bytes: usize,
) -> SinkGrowth {
    if current_len > usize::MAX - add_bytes {
        return SinkGrowth::Overflow;
    }
    let required = current_len + add_bytes;
    if required <= current_cap {
        return SinkGrowth::Keep { required };
    }
    if current_cap > usize::MAX / 2 {
        return SinkGrowth::Overflow;
    }
    let doubled = current_cap * 2;
    let floor = if doubled >= MIN_OUTPUT_VEC_CAP {
        doubled
    } else {
        MIN_OUTPUT_VEC_CAP
    };
    let next_cap = if floor >= required { floor } else { required };
    SinkGrowth::Grow { required, next_cap }
}

/// Updates `WorkRows::final_buffers` after pushing one row and possibly reallocating the outer Vec.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(next) ==> (
        prev_final >= old_outer
        && next as int == (prev_final as int - old_outer as int) + new_outer as int + row_buffers as int
    ),
    out is None <==> (
        prev_final < old_outer
        || new_outer as int + row_buffers as int > usize::MAX as int
        || (prev_final as int - old_outer as int) + new_outer as int + row_buffers as int > usize::MAX as int
    ),
))]
pub(crate) fn work_rows_final_buffers(
    prev_final: usize,
    old_outer: usize,
    new_outer: usize,
    row_buffers: usize,
) -> Option<usize> {
    if prev_final < old_outer {
        return None;
    }
    let without_old = prev_final - old_outer;
    if new_outer > usize::MAX - row_buffers {
        return None;
    }
    let added = new_outer + row_buffers;
    if without_old > usize::MAX - added {
        return None;
    }
    Some(without_old + added)
}

/// Whether `FillSink::append` can append `add_len` bytes without exceeding `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (current_len as int + add_len as int <= limit as int),
))]
pub(crate) fn fill_sink_can_append(current_len: usize, add_len: usize, limit: usize) -> bool {
    current_len <= usize::MAX - add_len && current_len + add_len <= limit
}

/// Computes the number of leading hex digits to skip when formatting a `u32` at `width <= 8`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(skipped) ==> (width <= 8 && skipped == 8 - width),
    out is None <==> width > 8,
))]
pub(crate) fn hex_skip_width(width: usize) -> Option<usize> {
    if width > 8 {
        None
    } else {
        Some(8 - width)
    }
}

/// Encodes a 4-bit nibble (`0..16`) into its lowercase ASCII hexadecimal byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        nibble < 16u8,
    ensures
        nibble < 10u8 ==> out == (b'0' + nibble) as u8,
        nibble >= 10u8 ==> out == (b'a' + nibble - 10) as u8,
))]
pub(crate) fn hex_nibble_ascii(nibble: u8) -> u8 {
    if nibble < 10 {
        b'0' + nibble
    } else {
        b'a' + nibble - 10
    }
}

/// Classifies one byte for JSON string literal escaping.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Quote <==> byte == b'"',
    out is Backslash <==> byte == b'\\',
    out is Newline <==> byte == b'\n',
    out is CarriageReturn <==> byte == b'\r',
    out is Tab <==> byte == b'\t',
    out is Backspace <==> byte == 8u8,
    out is FormFeed <==> byte == 12u8,
    out is ControlHex <==> (byte < 32u8 && byte != b'\n' && byte != b'\r' && byte != b'\t' && byte != 8u8 && byte != 12u8),
    out is Plain <==> (byte >= 32u8 && byte != b'"' && byte != b'\\'),
))]
pub(crate) fn json_escape_class(byte: u8) -> JsonEscape {
    match byte {
        b'"' => JsonEscape::Quote,
        b'\\' => JsonEscape::Backslash,
        b'\n' => JsonEscape::Newline,
        b'\r' => JsonEscape::CarriageReturn,
        b'\t' => JsonEscape::Tab,
        8 => JsonEscape::Backspace,
        12 => JsonEscape::FormFeed,
        b if b < 32 => JsonEscape::ControlHex,
        _ => JsonEscape::Plain,
    }
}

/// Computes the per-node depth memory bound `depth * 4 + 4096`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes as int == (depth as int) * 4 + DEPTH_BASE_BYTES as int,
    out is None <==> ((depth as int) * 4 + DEPTH_BASE_BYTES as int > usize::MAX as int),
))]
pub(crate) fn depth_bound_own(depth: usize) -> Option<usize> {
    if depth > usize::MAX / 4 {
        return None;
    }
    let scaled = depth * 4;
    if scaled > usize::MAX - DEPTH_BASE_BYTES {
        return None;
    }
    Some(scaled + DEPTH_BASE_BYTES)
}

/// Computes the initial work-region reservation `relation_bound * 8 + depth_bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes as int == (relation_bound as int) * 8 + depth_bytes as int,
    out is None <==> ((relation_bound as int) * 8 + depth_bytes as int > usize::MAX as int),
))]
pub(crate) fn explain_base_bound(relation_bound: usize, depth_bytes: usize) -> Option<usize> {
    if relation_bound > usize::MAX / 8 {
        return None;
    }
    let scaled = relation_bound * 8;
    if scaled > usize::MAX - depth_bytes {
        return None;
    }
    Some(scaled + depth_bytes)
}

/// Computes `ExplainPlan::copy_bound` as `retained_bytes * 2 + row_count * 512`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes as int == (retained_bytes as int) * 2 + (row_count as int) * COPY_ROW_OVERHEAD as int,
    out is None <==> ((retained_bytes as int) * 2 + (row_count as int) * COPY_ROW_OVERHEAD as int > usize::MAX as int),
))]
pub(crate) fn explain_copy_bound(retained_bytes: usize, row_count: usize) -> Option<usize> {
    if retained_bytes > usize::MAX / 2 {
        return None;
    }
    let r2 = retained_bytes * 2;
    if row_count > usize::MAX / COPY_ROW_OVERHEAD {
        return None;
    }
    let rows = row_count * COPY_ROW_OVERHEAD;
    if r2 > usize::MAX - rows {
        return None;
    }
    Some(r2 + rows)
}

/// Advances a `RenderFrame::ListView` cursor one element or closes the list when exhausted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Close <==> index >= len,
    (index < len) ==> (
        out matches ListViewStep::Emit { next_index, emit_space }
        && next_index == index + 1
        && emit_space == !is_first
    ),
))]
pub(crate) fn list_view_step(index: usize, len: usize, is_first: bool) -> ListViewStep {
    if index < len {
        ListViewStep::Emit {
            next_index: index + 1,
            emit_space: !is_first,
        }
    } else {
        ListViewStep::Close
    }
}

/// Selects the EDN operator spelling tag for `Expr::Between`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Shared <==> (!is_sql && !symmetric),
    out is SharedSymmetric <==> (!is_sql && symmetric),
    out is Sql <==> (is_sql && !symmetric),
    out is SqlSymmetric <==> (is_sql && symmetric),
))]
pub(crate) fn between_op_tag(is_sql: bool, symmetric: bool) -> BetweenOpTag {
    match (is_sql, symmetric) {
        (false, false) => BetweenOpTag::Shared,
        (false, true) => BetweenOpTag::SharedSymmetric,
        (true, false) => BetweenOpTag::Sql,
        (true, true) => BetweenOpTag::SqlSymmetric,
    }
}

/// A projection around a reversed Apply restores the column order of a prepared join.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match projected {
        Some((inner, true)) if join => (inner, true),
        _ => (access, false),
    },
))]
pub(crate) fn access_step<T>(join: bool, access: T, projected: Option<(T, bool)>) -> (T, bool) {
    match (join, projected) {
        (true, Some((inner, true))) => (inner, true),
        _ => (access, false),
    }
}

/// Keep EXPLAIN in prepared order while reading the corresponding claimed scan paths.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    reversed && width == 2 && index < 2 ==> out + index == 1,
    !reversed || width != 2 || index >= 2 ==> out == index,
    index < width ==> out < width,
))]
pub(crate) fn access_index_step(index: usize, width: usize, reversed: bool) -> usize {
    match (reversed, width, index) {
        (true, 2, 0) => 1,
        (true, 2, 1) => 0,
        _ => index,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_projected_apply_over_a_join_reverses_the_two_access_edges() {
    assert_eq!(access_step(true, 3, Some((4, true))), (4, true));
    assert_eq!(access_step(true, 3, Some((4, false))), (3, false));
    assert_eq!(access_step(false, 3, Some((4, true))), (3, false));
    assert_eq!(access_step(true, 3, None), (3, false));
    assert_eq!([0, 1].map(|i| access_index_step(i, 2, true)), [1, 0]);
    assert_eq!([0, 1].map(|i| access_index_step(i, 2, false)), [0, 1]);
    assert_eq!(access_index_step(0, 1, true), 0);
}
