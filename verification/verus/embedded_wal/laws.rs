use crate::wal;
use vstd::prelude::*;

verus! {

/// An issued literal spends exactly its own length, independently of predecessor coverage.
fn literal_replay(count: usize, prior: usize, remaining: usize) {
    match crate::family_step::literal_marker(count) {
        None => assert(count == 0),
        Some(marker) => {
            let span = crate::family_step::delta_span(marker, count, prior, remaining);
            assert(span is Literal || span is ShortLiteral);
            assert((span is Literal) == (count <= remaining));
        },
    }
}

/// Output space and predecessor space are independent. Neither can authorize the other.
fn copy_replay(offset: u32, count: usize, prior: usize, remaining: usize, used: usize, length: usize)
    requires offset < u32::MAX,
{
    let fits = crate::family_step::delta_extent(used, count, length);
    let span = crate::family_step::delta_span(offset, count, prior, remaining);
    assert((fits && span is Copy) == (count > 0
        && used as nat + count as nat <= length as nat
        && offset as nat + count as nat <= prior as nat));
}

/// An image bound below saturation admits exactly the pair replay can decode.
fn manifest_pair(room: usize, first: usize, second: usize) {
    let low = crate::family_step::manifest_extent(29, first);
    let high = crate::family_step::manifest_extent(29, second);
    let total = crate::family_step::manifest_extent(low, high);
    let admitted = crate::family_step::manifest_fits(Some(total), room);
    let missing = crate::family_step::manifest_fits(None, room);
    assert(!missing);
    if room < usize::MAX {
        assert(admitted <==> first as nat + second as nat + 58 <= room as nat);
        match crate::family_step::manifest_space(room, first) {
            None => assert(!admitted),
            Some(left) => {
                let rest = crate::family_step::manifest_space(left, second);
                assert(admitted <==> rest is Some);
            },
        }
    }
}

/// A preflight for expansion and a charge after decoding agree at the exact limit.
fn manifest_expansion(room: usize, decoded: usize) {
    let available = crate::family_step::manifest_space(room, 0);
    let remaining = crate::family_step::manifest_space(room, decoded);
    match available {
        None => assert(remaining is None),
        Some(limit) => {
            assert(remaining is Some <==> decoded <= limit);
            assert(remaining matches Some(left) ==> left as nat + decoded as nat == limit as nat);
        },
    }
    let empty = crate::family_step::drops_record(false, 0);
    let replaced = crate::family_step::drops_record(true, 4);
    let removed = crate::family_step::drops_record(true, 0);
    assert(!empty && !replaced && removed);
}

/// Admission and recovery share a generation limit and a byte budget.
fn extended_suffix(replace: bool, base: u64, sequence: u64, turns: u64,
                   used: u64, limit: u64, payload: u64, overhead: u64) {
    if crate::family_step::can_extend(replace, base, sequence, turns) {
        let valid = crate::family_step::journal_generation(base, sequence, turns);
        assert(!replace && valid);
        if let Some(left) = crate::family_step::suffix_space(0, used, limit) {
            if crate::family_step::record_fits(payload, overhead, left) {
                assert(used as nat + payload as nat + overhead as nat <= limit as nat);
            }
        }
    }
}

fn stationary_member(same_key: bool, born: u64, before: u64, same_root: bool,
                     position: u64, same_cut: bool) {
    let identity = crate::family_step::member_identity(same_key, born, before, same_root);
    let motion = crate::family_step::member_motion(position, position, same_cut);
    if identity && motion {
        let current = crate::family_step::published_issuer(true, Some((same_key, same_cut)));
        let stale = crate::family_step::published_issuer(false, Some((same_key, same_cut)));
        assert(born == before && same_root && current && !stale);
    }
}

/// A successful physical rotation cannot change cut admission.
fn capture_preserves_interval(floor: u64, head: u64, captured_floor: u64, captured_head: u64, cut: u64) {
    let ready = crate::checkpoint_step::capture_ready(floor, head, captured_floor, captured_head);
    assert(ready ==> ((floor <= cut && cut <= head) == (captured_floor <= cut && cut <= captured_head)));
    assert(floor < captured_floor ==> !ready);
}

/// A register accepted at the recorded instant precludes repeating that clock step.
fn installed_clock_cannot_repeat(prior: Option<i64>, offered: i64, snapshot: Option<i64>) {
    if let Some(time) = crate::clock_step::clock_move(prior, offered) {
        let valid = crate::clock_step::register_of_clock(snapshot, time);
        if valid {
            let retry = crate::clock_step::clock_move(snapshot, offered);
            assert(retry is None);
        }
    }
}

/// A stopped writer cannot finish a turn or regain authority to answer.
fn local_reply_after_turn<F: wal::Medium>(input: wal::Log<F>, clock: Option<Vec<u8>>)
    requires input.wf(),
{
    let mut log = input;
    let before = log.stopped();
    let ghost prior = log;
    let finish = log.finish_turn(&clock);
    let stopped = log.stopped();
    let ready = crate::local_step::may_answer(Some(stopped));
    assert(ready == (!before && finish is Ok));
    assert(before ==> finish is Err);
    assert(ready ==> clock is None && log.acknowledged());
    assert(ready && prior.faithful() &&
        (prior.pending().len() == 0 || log.persisted(&prior, prior.pending())) ==> log.answered());
}

/// Every decision accepted during capture belongs to the replay suffix.
fn captured_prefix_retains_suffix(previous: u64, captured: u64, accepted: u64, keeper_end: u64, number: u64) {
    let ready = crate::checkpoint_step::covers_prefix(previous, captured, accepted, keeper_end);
    if ready {
        assert(previous <= captured && captured <= keeper_end);
        assert((captured < number && number <= accepted) == (captured < number && number <= keeper_end));
        assert((previous < number && number <= accepted) ==
            ((previous < number && number <= captured) || (captured < number && number <= keeper_end)));
    }
}

/// Every attempted write fences a second attempt, even before encoding succeeds.
fn family_retry_needs_reopen(current: u64, stopped: bool) {
    let mut fence = stopped;
    let turn = crate::family_step::begin_family(&mut fence, current);
    if let crate::family_step::FamilyTurn::Write(next) = turn {
        let admissible = crate::family_step::is_published(next);
        assert(admissible && next > current);
    }
    let retry = crate::family_step::begin_family(&mut fence, current);
    assert(retry is Stopped);
}

/// A retired prefix that reappears after a crash cannot change the collection target.
fn same_collection_on_older_checkpoint(older: u64, retained: u64, recorded: u64, requested: u64, head: u64)
    requires older <= retained,
{
    let live = crate::control_step::collection_request(retained, recorded, requested, head, 0);
    let replay = crate::control_step::collection_request(older, recorded, requested, head, 0);
    if let Some(target) = live {
        assert(replay == Some(target));
        assert(recorded <= target && requested <= target && target <= head);
    }
}

}
