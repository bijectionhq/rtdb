use crate::{ack::{acknowledges, acknowledges_version, may_acknowledge}, ready::{Readiness, aligned_version, expected_readiness, expected_readiness_at_log_head, readiness}};
use crate::charges::{Charges, sum};
use crate::replay::Replayed;
use crate::visit::span;
use vstd::prelude::*;

verus! {

// The sum charges exactly the supplied bytes, including zero-sized inputs.
proof fn split_charges(xs: Seq<u64>, ys: Seq<u64>)
    ensures sum(xs + ys) == sum(xs) + sum(ys),
    decreases ys.len(),
{
    if ys.len() == 0 {
        assert(xs + ys =~= xs);
    } else {
        split_charges(xs, ys.drop_last());
        assert((xs + ys).drop_last() =~= xs + ys.drop_last());
        assert((xs + ys).last() == ys.last());
    }
}

// What applying the record at a visited position does to the state. A position the image holds changes nothing. That
// `Committed::fold_entry` is this step, with the log's own record at the position, is the boundary this law stands on.
pub open spec fn visit_step<S, R>(log: Seq<R>, image: u64, step: spec_fn(S, R) -> S) -> spec_fn(S, u64) -> S {
    |state: S, position: u64| if position <= image { state } else { step(state, log[position - 1]) }
}

proof fn visited_state<S, R>(
    log: Seq<R>, init: S, step: spec_fn(S, R) -> S, start: u64, image: u64, head: u64,
)
    requires start <= head <= log.len(), start <= image <= log.len(),
    ensures
        span(start, head).fold_left(log.take(image as int).fold_left(init, step), visit_step(log, image, step))
            == log.take(if head <= image { image as int } else { head as int }).fold_left(init, step),
    decreases head - start,
{
    let opened = log.take(image as int).fold_left(init, step);
    let each = visit_step(log, image, step);
    if start == head {
        assert(span(start, head).len() == 0);
    } else {
        let before = (head - 1) as u64;
        visited_state(log, init, step, start, image, before);
        assert(span(start, head).drop_last() =~= span(start, before));
        assert(span(start, head).last() == head);
        assert(span(start, head).fold_left(opened, each) == each(span(start, before).fold_left(opened, each), head));
        if head > image {
            assert(log.take(head as int).drop_last() =~= log.take(before as int));
            assert(log.take(head as int).last() == log[head - 1]);
        }
    }
}

// A finished replay's state is the fold of the whole log through its head, whatever image it opened. No position is
// missing from it: the image holds each one at or below its cut and the replay visited each one above.
pub fn visited_fold<S, R>(
    replayed: &Replayed, Ghost(log): Ghost<Seq<R>>, Ghost(init): Ghost<S>, Ghost(step): Ghost<spec_fn(S, R) -> S>,
) -> (head: u64)
    requires replayed.end() <= log.len(),
    ensures
        head == replayed.end(),
        replayed.applied().fold_left(
            log.take(replayed.cut() as int).fold_left(init, step), visit_step(log, replayed.cut(), step),
        ) == log.take(head as int).fold_left(init, step),
{
    let head = replayed.head();
    proof { visited_state(log, init, step, replayed.origin(), replayed.cut(), head); }
    head
}

// Replay can stop at any point in a group. No suffix of charges is
// visible after cancellation, a later refusal or a counter overflow.
fn replay_charges(held: &mut Charges, group: &[u64], commit: bool) -> (fits: bool)
    requires old(held).exact(),
    ensures
        final(held).exact(),
        fits == (sum(old(held).records()) + sum(group@) <= u64::MAX),
        final(held).records() == if fits && commit { old(held).records() + group@ }
            else { old(held).records() },
{
    let kept = held.len();
    let mut i = 0usize;
    assert(held.records() =~= old(held).records() + group@.take(0));
    while i < group.len()
        invariant
            kept == old(held).records().len(),
            held.exact(),
            i <= group@.len(),
            held.records() == old(held).records() + group@.take(i as int),
        decreases group@.len() - i,
    {
        if !held.add(group[i]) {
            proof {
                let prior = group@.take(i as int);
                let rest = group@.skip(i as int);
                split_charges(old(held).records(), prior);
                split_charges(prior, rest);
                assert(prior + rest =~= group@);
                let one = rest.take(1);
                split_charges(one, rest.skip(1));
                assert(one + rest.skip(1) =~= rest);
                assert(one.last() == group@[i as int]);
                assert(sum(old(held).records()) + sum(group@) > u64::MAX);
            }
            held.rollback(kept);
            assert(held.records() =~= old(held).records());
            return false;
        }
        assert(held.records() =~= old(held).records() + group@.take(i as int + 1));
        i += 1;
    }
    assert(held.records() =~= old(held).records() + group@);
    let bytes = held.bytes();
    proof { split_charges(old(held).records(), group@); }
    assert(bytes == sum(old(held).records()) + sum(group@));
    if !commit {
        held.rollback(kept);
        assert(held.records() =~= old(held).records());
    }
    true
}

// Start at the actual empty queue. Fail once, retry, then trim. The
// surviving resource cost and order agree with the untrimmed suffix.
pub fn retained_after_retry(prefix: &[u64], group: &[u64], removed: usize) {
    let mut held = crate::charges::empty();
    let prior = replay_charges(&mut held, prefix, true);
    assert(prior == (sum(prefix@) <= u64::MAX));
    let before = held.bytes();
    let ghost start = held.records();
    let attempted = replay_charges(&mut held, group, false);
    let unchanged = held.bytes();
    assert(unchanged == before && held.records() == start);
    let retried = replay_charges(&mut held, group, true);
    assert(retried == attempted);
    let bytes = held.bytes();
    proof { split_charges(start, group@); }
    assert(bytes == if retried { before + sum(group@) } else { before as int });
    let ghost all = held.records();
    let count = held.len();
    let trim = removed.min(count);
    held.trim(removed);
    let left = held.bytes();
    assert(held.records() =~= all.skip(trim as int));
    proof {
        split_charges(all.take(trim as int), all.skip(trim as int));
        assert(all.take(trim as int) + all.skip(trim as int) =~= all);
    }
    assert(left + sum(all.take(trim as int)) == bytes);
    assert(removed >= count ==> left == 0);
}

/// With `d = 0` both forms equal the existing acknowledgement spec.
pub proof fn acknowledgement_at_offset_zero_is_the_existing_spec(at: u64, durable: u64, applied: u64, readback: bool)
    ensures
        acknowledges(at, durable, applied, readback) == (at > 0 && at <= durable && at <= applied && readback),
        acknowledges_version(at, 0, durable, applied, readback) == (at > 0 && at <= durable && at <= applied && readback),
{
}

/// A version below the map's offset has no record and is refused.
pub proof fn a_version_without_a_record_is_refused(version: u64, offset: u64, durable: u64, applied: u64, readback: bool)
    requires version < offset,
    ensures !acknowledges_version(version, offset, durable, applied, readback),
{
}

/// Under `d > 0` a durable, applied record is acknowledged by its version, while comparing that version with the
/// durable log position refuses it.
pub proof fn mixing_a_version_with_a_log_position_refuses_a_durable_record(lsn: u64, offset: u64)
    requires 0 < lsn, 0 < offset, lsn + offset <= u64::MAX,
    ensures
        acknowledges_version((lsn + offset) as u64, offset, lsn, lsn, true),
        !acknowledges((lsn + offset) as u64, lsn, lsn, true),
{
}

/// With `d = 0` the head's frontier is the head, so the existing statement is the instance.
pub proof fn readiness_at_offset_zero_is_the_existing_statement(
    cut: u64, head: u64, linearizable: bool, sealed_mine: Option<u64>, target: u64, writer: bool,
)
    ensures expected_readiness_at_log_head(cut, head, 0, linearizable, sealed_mine, target, writer)
        == expected_readiness(cut, head, linearizable, sealed_mine, target, writer),
{
}

/// Under `d > 0` a linearizable reader at the head's frontier is fresh.
pub proof fn a_reader_at_the_head_frontier_is_fresh(head: u64, offset: u64)
    requires 0 < offset, head + offset <= u64::MAX,
    ensures expected_readiness_at_log_head(aligned_version(head, offset), head, offset, true, None, aligned_version(head, offset), false)
        == Readiness::Fresh(aligned_version(head, offset)),
{
}

/// Passing the raw log head under `d > 0` regresses the same reader.
pub fn the_raw_log_head_regresses_a_fresh_reader(head: u64, offset: u64)
    requires 0 < offset, head + offset <= u64::MAX,
{
    let frontier = head + offset;
    let verdict = readiness(frontier, frontier, true, None, frontier, false);
    assert(verdict == Readiness::Fresh(frontier));
    let raw = readiness(frontier, head, true, None, frontier, false);
    assert(raw is Regressed);
}

pub fn readiness_has_no_grant(cut: u64, head: u64, linearizable: bool, target: u64)
    requires !linearizable || cut <= head,
{
    let verdict = readiness(cut, head, linearizable, Some(cut), target, true);
    assert(verdict == Readiness::Writable(cut));
}

pub fn sealed_but_unapplied_is_never_writable(cut: u64, seal: u64)
    requires cut < seal,
{
    let verdict = readiness(cut, seal, true, Some(seal), seal, true);
    assert(verdict is Replaying);
}

pub fn acknowledged_head_cannot_prove_regression(cut: u64, head: u64)
    requires head < cut,
{
    let verdict = readiness(cut, head, false, None, cut, false);
    assert(verdict is AtCut);
}

pub fn unapplied_record_cannot_be_acknowledged(at: u64, durable: u64, applied: u64)
    requires applied < at,
{
    let ack = may_acknowledge(at, durable, applied, true);
    assert(!ack);
}

}
