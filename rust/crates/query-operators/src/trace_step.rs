//! Stable trace attribute names for operator counters and flags.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn byte_counter_name(spilled: bool) -> Seq<char> {
    if spilled { "cursor.spill.bytes_written"@ } else { "cursor.peak_memory_bytes"@ }
}

pub open spec fn unnest_counter_name(survived: bool) -> Seq<char> {
    if survived { "cursor.left_unnest.survivors"@ } else { "cursor.left_unnest.candidates"@ }
}

pub open spec fn window_counter_name(limited: bool) -> Seq<char> {
    if limited { "cursor.window.row_number_limit"@ } else { "cursor.window.input_order_reused"@ }
}

pub open spec fn join_replay_name(probe: bool) -> Seq<char> {
    if probe { "cursor.join_spill.probe_replay_frames"@ } else { "cursor.join_spill.build_replay_frames"@ }
}

pub open spec fn sort_flag_name(spilled: bool) -> Seq<char> {
    if spilled { "sort_columnar_spill"@ } else { "sort_columnar"@ }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == byte_counter_name(spilled),
))]
pub(crate) fn byte_counter(spilled: bool) -> &'static str {
    if spilled { "cursor.spill.bytes_written" } else { "cursor.peak_memory_bytes" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "cursor.apply.inner_executions"@,
))]
pub(crate) fn inner_executions() -> &'static str {
    "cursor.apply.inner_executions"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == unnest_counter_name(survived),
))]
pub(crate) fn unnest_counter(survived: bool) -> &'static str {
    if survived { "cursor.left_unnest.survivors" } else { "cursor.left_unnest.candidates" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == window_counter_name(limited),
))]
pub(crate) fn window_counter(limited: bool) -> &'static str {
    if limited { "cursor.window.row_number_limit" } else { "cursor.window.input_order_reused" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == join_replay_name(probe),
))]
pub(crate) fn join_replay(probe: bool) -> &'static str {
    if probe { "cursor.join_spill.probe_replay_frames" } else { "cursor.join_spill.build_replay_frames" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "cursor.join_spill.peak_build_partition_rows"@,
))]
pub(crate) fn peak_partition() -> &'static str {
    "cursor.join_spill.peak_build_partition_rows"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "cursor.mark_spill.candidate_replay_frames"@,
))]
pub(crate) fn mark_replay() -> &'static str {
    "cursor.mark_spill.candidate_replay_frames"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "union_all_columnar"@,
))]
pub(crate) fn union_flag() -> &'static str {
    "union_all_columnar"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == sort_flag_name(spilled),
))]
pub(crate) fn sort_flag(spilled: bool) -> &'static str {
    if spilled { "sort_columnar_spill" } else { "sort_columnar" }
}
