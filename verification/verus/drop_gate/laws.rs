//! No live segment loses its key while something still needs it.

use super::drop_gate::{Gate, Opening, gate, opening, owed, result_of, row_of, total};
use super::retirement::{Row, SegmentRetirementState};
use vstd::prelude::*;

verus! {

/// DROP-GATE-1: a segment above the trim basis, or over an older one that is not settled, is not sent, whatever its row says.
fn a_needed_segment_is_not_sent<D: Copy>(state: Option<SegmentRetirementState<D>>, covered: bool, oldest: bool) -> (sent: bool)
    ensures sent ==> covered && oldest && !(state matches Some(held) && (held is Settled || held is Terminal)),
{
    match opening(state) {
        Opening::Judge { prepared } => match gate(prepared, covered, oldest) {
            Gate::Retry | Gate::Admit => true,
            Gate::Follow | Gate::StillNeeded => false,
        },
        Opening::Dropped | Opening::StillNeeded | Opening::Follow => false,
    }
}

/// DROP-GATE-2: a segment that was never sent is asked for, and its archive is read, before the first send.
fn a_first_send_is_admitted<D: Copy>(state: Option<SegmentRetirementState<D>>, covered: bool, oldest: bool) -> (again: bool)
    ensures again ==> (state matches Some(held) && (held is First || held is Shared)),
{
    match opening(state) {
        Opening::Judge { prepared } => matches!(gate(prepared, covered, oldest), Gate::Retry),
        _ => false,
    }
}

/// DROP-GATE-3: a segment that stands owes its drop until a settled row names it.
fn a_standing_segment_is_not_forgotten<I: Copy, D: Copy, K: Fn(I) -> u128 + Copy>(
    standing: &[u128], rows: &[(I, Row<D>)], key: K, Ghost(segment): Ghost<u128>,
) -> (out: Vec<u128>)
    requires total(key), standing@.contains(segment), !row_of(rows@, rows@.len() as int, result_of(key), segment, true),
    ensures out@.contains(segment),
{
    owed(standing, rows, key)
}

}
