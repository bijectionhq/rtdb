//! Composition laws for bounded reads, row decoding and custody.

use crate::{fork_retention_step, fsst_step, read_tiers_step, row_step, server_step, stream, yaml_step};
use vstd::prelude::*;

verus! {

fn comparing_a_sampled_prefix_never_exceeds_either_bound(row: &[u8], literal: &[u8], budget: usize)
    -> (out: (usize, usize))
    ensures
        out.0 <= row@.len(), out.0 + out.1 == budget,
        out.0 == row@.len() || out.1 == 0,
        stream::compared(literal@, row@.take(out.0 as int), true) <= literal@.len(),
        stream::compared(literal@, row@.take(out.0 as int), true) <= budget,
{
    let size = fsst_step::sample_size(row.len(), budget);
    (size, fsst_step::unspent(budget, size))
}

/// A second registration for the same initial byte preserves the earlier candidates.
fn registration_keeps_earlier_widths(lengths: &mut [u8; 256], symbol: &stream::Symbol) {
    let bytes = symbol.slice();
    let at = bytes[0] as usize;
    let prior = lengths[at];
    fsst_step::register(lengths, symbol);
    let next = lengths[at];
    let bit = (bytes.len() - 1) as u8;
    proof {
        assert(next == (prior | (1u8 << bit)));
        assert((next & prior) == prior && (next & (1u8 << bit)) != 0u8) by (bit_vector)
            requires bit < 8, next == (prior | (1u8 << bit));
    }
}

/// M59. A row is bounded by the two recorded ends even when either neighbor or the row itself is empty.
fn adjacent_marks_recover_row(mut data: Vec<u8>, body: &[u8], following: &[u8]) {
    let mut offsets = Vec::<usize>::new();
    let start = data.len();
    fsst_step::mark(&mut offsets, data.as_slice());
    data.extend_from_slice(body);
    let _ = data.len();
    fsst_step::mark(&mut offsets, data.as_slice());
    data.extend_from_slice(following);
    proof {
        assert(offsets@.len() == 2);
        assert(offsets@[0] == start);
        assert(offsets@[1] == start + body@.len());
    }
    assert(data@.subrange(start as int, start + body@.len()) =~= body@);
    let selected = stream::row(data.as_slice(), offsets.as_slice(), 0);
    assert(selected matches Some(bytes) && bytes@ == body@);
}

proof fn a_peer_chunk_consumes_only_the_outstanding_span(at: u64, length: u64, limit: u64)
    requires at < length, limit > 0,
    ensures
        read_tiers_step::stop(at, length, limit) > at,
        read_tiers_step::span(at, read_tiers_step::stop(at, length, limit) as u64)
            + read_tiers_step::span(read_tiers_step::stop(at, length, limit) as u64, length)
            == read_tiers_step::span(at, length),
{
}

proof fn a_peer_fill_saves_the_charge_without_losing_the_object(bytes: u64)
    ensures
        read_tiers_step::effects(read_tiers_step::Fetch::PeerObject, bytes).1
            == read_tiers_step::effects(read_tiers_step::Fetch::ProviderObject, bytes).1,
        read_tiers_step::effects(read_tiers_step::Fetch::PeerObject, bytes).0 is None,
        read_tiers_step::effects(read_tiers_step::Fetch::ProviderObject, bytes).0 == Some(bytes),
{
}

proof fn configured_integers_survive_a_signed_row_word(bits: u64)
    requires yaml_step::fits(row_step::signed(bits) as i64),
    ensures (row_step::signed(bits) as i32) as int == row_step::signed(bits),
{
}

proof fn a_null_is_dropped_only_when_nullable(nullable: bool, null: bool)
    ensures !yaml_step::keep(nullable, null) <==> (nullable && null),
{
}

proof fn the_last_descent_exhausts_nesting()
    ensures row_step::child(1) == Some(0), row_step::child(0) is None,
{
}

proof fn two_preface_reads_consume_their_combined_length(needed: usize, first: usize, second: usize)
    requires first + second <= usize::MAX,
    ensures
        server_step::outstanding(server_step::outstanding(needed, first) as usize, second)
            == server_step::outstanding(needed, (first + second) as usize),
{
}

proof fn a_complete_preface_never_needs_a_deadline(needed: usize, arrived: usize, pending: bool)
    requires arrived >= needed,
    ensures !server_step::watch(server_step::outstanding(needed, arrived) as usize, pending),
{
}

proof fn empty_custody_is_a_fenced_head(ordinal: u64, floor: u64, limit: usize, zero: bool)
    requires fork_retention_step::valid(ordinal, floor, 0, limit, zero),
    ensures ordinal == 0, zero, !fork_retention_step::admitted(0, floor), fork_retention_step::admitted(floor, floor),
{
}

proof fn advancing_a_fence_never_restores_a_retired_cut(old_floor: u64, new_floor: u64, cut: u64)
    requires old_floor <= new_floor, !fork_retention_step::admitted(cut, old_floor),
    ensures !fork_retention_step::admitted(cut, new_floor),
{
}

}
