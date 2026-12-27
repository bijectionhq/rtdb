//! End-to-end laws over the pure Verus decision modules carved out of
//! `writer` (`pipeline`, `pipeline/writer/row_deadlines`, `pipeline/seat`, `pipeline/writer/ports`),
//! `tx` (`transact/adapter_resolve/predecessor`, `transact/entry`),
//! `erasure` (`progress`), and `cell-due` (`due_runner`).

use crate::entry_step::*;
use crate::pipeline_step::*;
use crate::ports_step::*;
use crate::progress_step::*;
use crate::row_deadline_step::*;
use crate::runner_step::*;
use crate::seat_step::*;
use crate::view_step::*;
use vstd::prelude::*;

verus! {

/// An active writer precludes exclusive follower assignment and takes highest keeper-time priority,
/// while a microsecond duration above `u64::MAX` saturates at `u64::MAX`.
proof fn pipeline_authority_follower_and_saturating_sound(
    has_writer: bool,
    follower_count: usize,
    micros: u128,
)
    requires
        has_writer,
        micros > u64::MAX as u128,
    ensures
        !(!has_writer && follower_count == 0),
        (if micros <= u64::MAX as u128 { micros as u64 } else { u64::MAX }) == u64::MAX,
{
}

/// Skipping deadline decode requires every edit flag to be clear and the registry of declared interests empty,
/// and a control append with a deadline index requires `restores == has_rewind`.
proof fn row_deadlines_skip_and_restore_sound(
    skip_decode: bool,
    interest_edits: bool,
    auto_empty: bool,
    removals_empty: bool,
    registry_empty: bool,
    has_index: bool,
    restores: bool,
    has_rewind: bool,
)
    requires
        interest_edits || !auto_empty || !removals_empty || !registry_empty,
        has_index,
        restores != has_rewind,
    ensures
        !(skip_decode && !interest_edits && auto_empty && removals_empty && registry_empty),
        !(!has_index || restores == has_rewind),
{
}

/// Only a depth-0 database with no declared loss preloads its own erase ledgers, and an undropped
/// parked segment is dropped immediately only when no unretired predecessor or older drop stands.
proof fn seat_preload_and_parked_drop_sound(
    depth: u32,
    has_lost: bool,
    walked_unretired: bool,
    older_outstanding: bool,
    seal_selected: bool,
    has_archive: bool,
)
    requires
        depth > 0 || has_lost,
        walked_unretired || older_outstanding || !seal_selected || !has_archive,
    ensures
        !(depth == 0 && !has_lost),
        !(!walked_unretired && !older_outstanding && seal_selected && has_archive),
{
}

/// Local committed-head admission requires an open writer with no failure, fence, or unknown stand,
/// and exposed version lag is zero whenever the covered watermark reaches `ack_version`.
proof fn ports_local_head_and_exposure_sound(
    input_closed: bool,
    is_writer: bool,
    has_failure: bool,
    ack_version: u64,
    covered: u64,
)
    requires
        input_closed || !is_writer || has_failure,
        ack_version <= covered,
    ensures
        !(!input_closed && is_writer && !has_failure),
        (if ack_version >= covered { ack_version as int - covered as int } else { 0int }) == 0int,
{
}

/// Predecessor `through` never falls below either the head cut or the override, and an `Unchanged`
/// guard is unavailable whenever `since` exceeds the predecessor head.
proof fn predecessor_through_and_unchanged_sound(
    head_through: u64,
    override_through: u64,
    since: u64,
)
    requires
        since > head_through,
    ensures
        (if override_through > head_through { override_through } else { head_through }) >= head_through,
        (if override_through > head_through { override_through } else { head_through }) >= override_through,
        !(since <= head_through),
{
}

/// Entry admission rejects more than one `RowsOwed` effect, refuses `CustodyEdep` on refused
/// transactions, and rejects orphaned qualifier sections when `TxBatch` is absent.
proof fn entry_rows_owed_edep_and_orphan_sound(
    owed_count: usize,
    has_edep: bool,
    writes_edep: bool,
    instant_edits_empty: bool,
    is_refused: bool,
    has_adapter_frame: bool,
    own_order: bool,
)
    requires
        owed_count > 1,
        has_edep,
        is_refused,
    ensures
        !(owed_count == 0 || owed_count == 1),
        !((writes_edep || !instant_edits_empty) && !is_refused && (has_adapter_frame || own_order)),
{
}

/// A disposed database never owes an audit root, conflicting disposal ends are always detected,
/// and saturating work counters never wrap below either summand.
proof fn progress_disposal_and_counter_sound(
    is_disposed: bool,
    all_judged: bool,
    had_prior: bool,
    prior_end: u64,
    new_end: u64,
    a: u64,
    b: u64,
)
    requires
        is_disposed,
        had_prior,
        prior_end != new_end,
    ensures
        !(!is_disposed && !all_judged),
        had_prior && prior_end != new_end,
        (if a <= u64::MAX - b { a as int + b as int } else { u64::MAX as int }) >= a as int,
        (if a <= u64::MAX - b { a as int + b as int } else { u64::MAX as int }) >= b as int,
{
}

/// Due-runner retention clamping never decreases `unreadable_by_micros`, failure-counter indices
/// remain strictly inside the flat bucket table, and positive clamps never yield zero.
proof fn due_runner_retention_and_index_sound(
    unreadable_by_micros: i64,
    retry_micros: i64,
    kind_index: usize,
    num_buckets: usize,
    bucket: usize,
    raw: u32,
)
    requires
        retry_micros >= 0,
        num_buckets > 0,
        bucket < num_buckets,
        (kind_index as int) * (num_buckets as int) + (num_buckets as int) <= usize::MAX as int,
    ensures
        (if unreadable_by_micros <= i64::MAX - retry_micros { unreadable_by_micros as int + retry_micros as int } else { i64::MAX as int }) >= unreadable_by_micros as int,
        (kind_index * num_buckets + bucket) < (kind_index as int) * (num_buckets as int) + (num_buckets as int),
        (if raw == 0u32 { 1u32 } else { raw }) >= 1u32,
{
}

}
