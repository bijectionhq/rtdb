// A read moves forward only over decisions that are all kept and in order.
use crate::kept_run::{after, required_count, successor, suffix_start};
use crate::window_step::{advance_span, allow_rebind, indexed_write, rebase_complete, receipt_probe, window_verdict};
use vstd::prelude::*;

verus! {

fn old_marks_die_even_for_an_empty_suffix(current: u64, position: u64) {
    match successor(current) {
        Some(next) => {
            let count = required_count(current == next, position, position);
            assert(count is None);
        },
        None => { assert(current == u64::MAX); },
    }
}

fn advancing_preserves_both_cuts(position: u64, through: u64, available: bool) {
    let retained = |start: u64, end: u64| -> (span: Option<(u64, u64)>)
        ensures span == (if available { Some((start, end)) } else { None }),
    {
        if available { Some((start, end)) } else { None }
    };
    let selected = advance_span(position, through, retained);
    assert(selected == if position < through && available { Some((position, through)) } else { None });
}

fn a_rebase_returns_only_complete_evidence(pending: Result<usize, u8>, updated: Result<u64, u8>) {
    let rebase = || -> (out: Result<u64, u8>) ensures out == updated { updated };
    let answer = rebase_complete(pending, rebase);
    assert((answer == Ok::<Option<u64>, u8>(None)) == (pending matches Ok(left) && left > 0));
    assert(answer matches Ok(Some(value)) ==> (pending == Ok::<usize, u8>(0usize) && updated == Ok::<u64, u8>(value)));
    assert(answer matches Err(error) ==> (pending == Err::<usize, u8>(error)
        || (pending == Ok::<usize, u8>(0usize) && updated == Err::<u64, u8>(error))));
}

/// Index completeness is the premise supplied by the footprint index.
/// A hit outside the retained range must neither reject this candidate nor hide a bad header.
fn receipt_index_preserves_the_exact_hit(header: Option<Result<u64, u8>>, written: u64, indexed: bool)
    requires header == Some(Ok::<u64, u8>(written)) ==> indexed,
{
    let check = |iid: u64| -> (hit: bool) ensures hit == (indexed && iid == written) {
        let scan = || -> (same: bool) ensures same == (iid == written) { iid == written };
        indexed_write(indexed, scan)
    };
    let result = receipt_probe(header, check);
    assert(result == match header {
        None => Ok::<bool, u8>(true),
        Some(Err(error)) => Err::<bool, u8>(error),
        Some(Ok(iid)) => Ok::<bool, u8>(iid == written),
    });
}

/// Exact composition of the retained-history read, receipt conflict check and visibility update.
/// A header error matters only when the receipt is the sole read needing an update.
fn receipt_admission(
    kept: Option<u64>, adrift: bool, placed: bool, touched: Option<bool>, written: Result<bool, u8>, empty: bool,
) {
    let drift = |_h: &u64| -> (b: bool) ensures b == adrift { adrift };
    let placement = |_h: &u64| -> (b: bool) ensures b == placed { placed };
    let reads = |_h: &u64| -> (b: Option<bool>) ensures b == touched { touched };
    let receipt = |_h: &u64| -> (b: Result<bool, u8>) ensures b == written { written };
    let advance = || -> (b: bool) ensures b == empty { empty };
    let judgment = window_verdict(kept, drift, placement, reads, receipt);
    let accepted = allow_rebind(judgment, advance);
    assert(accepted == if kept is None || adrift || placed || touched is None {
        Ok::<bool, u8>(false)
    } else if touched == Some(false) {
        Ok::<bool, u8>(true)
    } else {
        match written {
            Ok(hit) => Ok::<bool, u8>(!hit && empty),
            Err(error) => Err::<bool, u8>(error),
        }
    });
}

/// The selected suffix is exactly as long as the requested interval, even at either integer limit.
fn retained_span(same_generation: bool, from: u64, through: u64, end: usize) {
    match required_count(same_generation, from, through) {
        Some(count) => match suffix_start(end, count) {
            Some(start) => {
                assert(same_generation);
                assert(start <= end);
                assert(through - from == end - start);
                assert((start == end) == (through == from));
            },
            None => { assert(through - from > end); },
        },
        None => { assert(!same_generation || through < from || through - from > end); },
    }
}

/// The end of a walk from `from` over decisions at `positions`: the left fold of production's one step `KeptRun::then`.
#[verifier::opaque]
spec fn walked(from: u64, positions: Seq<u64>) -> Option<u64>
    decreases positions.len(),
{
    if positions.len() == 0 { Some(from) } else { after(walked(from, positions.drop_last()), positions.last()) }
}

/// The positions are each one above the one before, and the first is one above `from`.
spec fn unbroken(from: u64, positions: Seq<u64>) -> bool {
    forall|i: int| 0 <= i < positions.len() ==> (#[trigger] positions[i]) == from + i + 1
}

/// KEPT-RUN-1: a walk has an end exactly if no decision is missing, repeated or out of order.
proof fn a_walk_ends_only_on_an_unbroken_run(from: u64, positions: Seq<u64>)
    ensures
        walked(from, positions) is Some <==> unbroken(from, positions),
        walked(from, positions) matches Some(at) ==> at == from + positions.len(),
    decreases positions.len(),
{
    reveal(walked);
    if positions.len() > 0 {
        let head = positions.drop_last();
        let n = head.len() as int;
        a_walk_ends_only_on_an_unbroken_run(from, head);
        assert(positions.last() == positions[n]);
        if unbroken(from, positions) {
            assert forall|i: int| 0 <= i < head.len() implies (#[trigger] head[i]) == from + i + 1 by {
                assert(head[i] == positions[i]);
            }
            assert(walked(from, head) is Some);
        }
        if walked(from, positions) is Some {
            assert(walked(from, head) is Some);
            assert forall|i: int| 0 <= i < positions.len() implies (#[trigger] positions[i]) == from + i + 1 by {
                if i < n { assert(head[i] == positions[i]); }
            }
        }
    }
}

/// KEPT-RUN-2: if the walk reaches `through`, the decision at every position above `from` and up to `through` was passed.
proof fn every_decision_up_to_the_end_is_passed(from: u64, through: u64, positions: Seq<u64>, p: u64)
    requires walked(from, positions) == Some(through), from < p <= through,
    ensures positions.contains(p),
{
    a_walk_ends_only_on_an_unbroken_run(from, positions);
    let i = p - from - 1;
    assert(positions[i] == p);
}

}
