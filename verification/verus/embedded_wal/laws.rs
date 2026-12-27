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

/// Appending a sealed frame preserves both checks made by the opener.
fn extended_marker(replace: bool, base: u64, sequence: u64, turns: u64, checkpoint: u64,
                   committed: u64, frame: u64, suffix: u64, sealed: u64) {
    let extend = crate::family_step::can_extend(replace, base, sequence, turns);
    let marker = crate::family_step::journal_lengths(checkpoint, committed, frame, suffix);
    if extend && marker {
        let valid = crate::family_step::journal_generation(base, sequence, turns);
        assert(!replace && valid);
        let room = crate::family_step::suffix_space(checkpoint, committed, suffix);
        assert(room is Some);
        if let Some(left) = room {
            if let Some(next) = crate::family_step::append_extent(committed, sealed, left) {
                let accepted = crate::family_step::journal_lengths(checkpoint, next, frame, suffix);
                assert(committed < next && accepted);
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

fn selected_prefix(length: u64, committed: u64, limit: u64, checkpoint: u64,
                   frame: u64, suffix: u64, remaining: u64) {
    let file = crate::family_step::file_covers(length, committed, limit);
    let marker = crate::family_step::journal_lengths(checkpoint, committed, frame, suffix);
    let boundary = crate::family_step::checkpoint_end(committed, remaining, checkpoint);
    if file && marker && boundary {
        let valid = crate::family_step::sealed_size(checkpoint - 64, frame);
        assert(valid && remaining <= suffix);
        assert(checkpoint as nat + remaining as nat <= length as nat);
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
    let finish = log.finish_turn(&clock);
    let stopped = log.stopped();
    let ready = crate::local_step::may_answer(Some(stopped));
    assert(ready == (!before && finish is Ok));
    assert(before ==> finish is Err);
    assert(ready ==> clock is None && log.answered());
}

/// A possible rename and a live local reader together require a settled mirror.
fn local_reply_after_switch<F: wal::Medium>(input: wal::Log<F>, phase: crate::checkpoint_step::Publication,
    previous: u64, captured: u64)
    requires input.wf(),
{
    let mut log = input;
    let mirrored = log.mirrored();
    let switch = crate::checkpoint_step::switches(phase);
    let published = log.complete_publication(phase, previous, captured, Vec::<u64>::new());
    let stopped = log.stopped();
    let ready = crate::local_step::may_answer(Some(stopped));
    assert(switch && ready ==> mirrored && phase is Settled);
    assert(switch && ready ==> (published matches Some((at, _)) && at == captured));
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

/// Each continuous frame either belongs to the checkpoint or advances the
/// recovered sequence by exactly one. This includes the first frame after rotation.
fn replay_advances_once(previous: Option<u64>, number: u64, checkpoint: u64) {
    let before = wal::recovered_sequence(previous, checkpoint);
    let chain = wal::chain(previous, number, checkpoint);
    let covered = wal::covered(number, checkpoint);
    let after = wal::recovered_sequence(Some(number), checkpoint);
    if let wal::Chain::Continuous = chain {
        if covered {
            assert(before == checkpoint && after == before);
        } else {
            assert(after == number && after as int == before as int + 1);
        }
    }
}

/// Once the first live frame is reached, replay cannot discard any more
/// bytes as checkpointed, including when the preceding number exhausted u64.
fn live_suffix_never_reenters_prefix(prior: u64, number: u64, checkpoint: u64) {
    let earlier = wal::covered(prior, checkpoint);
    let later = wal::covered(number, checkpoint);
    let chain = wal::chain(Some(prior), number, checkpoint);
    if !earlier && later {
        assert(chain is Noncontiguous);
    }
    if prior == u64::MAX {
        assert(chain is Noncontiguous);
    }
}

/// A complete frame has room for a sequence precisely when the bounded
/// sequence read consumes all eight bytes. No short frame reads into its successor.
fn sequence_read_stays_in_frame(payload: u64, size: u64, length: u64) {
    let end = wal::frame_end(payload, size, length);
    if let Some(limit) = end {
        let width = wal::read_width(size, 8);
        assert(payload as int + width as int <= limit);
        assert((width == 8) == (payload as int + 8 <= limit));
        let remaining = size - width;
        assert(payload as int + width as int + remaining as int == limit);
    }
}

}
