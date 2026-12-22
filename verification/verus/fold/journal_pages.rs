use crate::replay_order::{
    Continuation, Delivery, PageProgress, PageStart, Pass, Resume, Span, TrimProgress,
    admits_checkpoint, admits_page_position, after_page, after_trim, deliver, following,
    observed_head, page_limit, page_start, refusal, resume, retained_next, retained_retry, retained_span,
};
use crate::checkpoint::{Extent, clip, resumable};
use crate::reading::{Reading, Settled, reaches};
use vstd::prelude::*;

verus! {

spec fn ordered(target: u64, initial: u64, records: Seq<(u64, u64, u64)>) -> bool {
    forall|i: int| 0 <= i < records.len() ==> {
        let (at, floor, page_head) = #[trigger] records[i];
        at as int == initial as int + i + 1
            && 0 < floor <= at <= page_head && at <= target
    }
}

// Quantify over an arbitrary finite prefix, including pages from quorums
// reporting different heads. The carried evidence is the maximum of exactly
// those replies that supplied a record, never the head of the final quorum.
fn admitted_page_extends_the_applied_prefix(
    target: u64,
    initial: u64,
    records: &[(u64, u64, u64)],
) -> (out: Option<(u64, Option<u64>, Option<u64>)>)
    ensures
        (out is Some) <==> (initial <= target && (initial == target || records@.len() > 0)
            && ordered(target, initial, records@)),
        out matches Some((last, cursor, promise)) ==> (
            last as int == initial as int + records@.len()
            && last <= target
            && ((cursor is None) <==> last == target)
            && (cursor matches Some(from) ==> (from as int == last as int + 1 && initial < from <= target))
            && ((promise is None) <==> records@.len() == 0)
            && (promise matches Some(head) ==> (
                (forall|i: int| 0 <= i < records@.len() ==> (#[trigger] records@[i]).2 <= head)
                && (exists|i: int| 0 <= i < records@.len() && (#[trigger] records@[i]).2 == head)
            ))
        ),
{
    let mut cursor = match resume(initial, target, false) {
        Resume::Current => None,
        Resume::Advance(from) => {
            if records.len() == 0 {
                return None;
            }
            Some(from)
        }
        _ => return None,
    };
    let mut applied = initial;
    let mut promise: Option<u64> = None;
    let mut i = 0usize;
    while i < records.len()
        invariant
            initial == target || records@.len() > 0,
            i <= records@.len(),
            applied as int == initial as int + i as int,
            applied <= target,
            (cursor is None) <==> (applied == target),
            cursor matches Some(from) ==> (from as int == applied as int + 1 && initial < from <= target),
            (promise is None) <==> i == 0,
            promise matches Some(head) ==> (
                (forall|j: int| 0 <= j < i as int ==> (#[trigger] records@[j]).2 <= head)
                && (exists|j: int| 0 <= j < i as int && (#[trigger] records@[j]).2 == head)
            ),
            forall|j: int| 0 <= j < i as int ==> {
                let (at, floor, page_head) = #[trigger] records@[j];
                at as int == initial as int + j + 1
                    && 0 < floor <= at <= page_head && at <= target
            },
        decreases records@.len() - i,
    {
        let (at, floor, page_head) = records[i];
        let Some(expected) = cursor else { return None; };
        let PageStart::Read = page_start(floor, page_head, expected, false, false, false) else { return None; };
        let Delivery::Record(payload, next) = deliver(floor, page_head, target, expected, at, i)
            else { return None; };
        assert(payload == i);
        promise = Some(observed_head(promise, page_head));
        cursor = next;
        applied = at;
        i += 1;
    }
    Some((applied, cursor, promise))
}

// A provider respecting the exact requested limit can supply any
// nonempty ordered page inside the cut up to the configured capacity.
// The bound applies to each request, including the final position.
fn bounded_response(
    prior: u64, target: u64, capacity: usize, records: &[(u64, u64, u64)],
) -> (out: Option<u64>)
    ensures
        (out is Some) <==> (
            0 < records@.len() <= capacity && ordered(target, prior, records@)
        ),
        out matches Some(last) ==> (
            prior < last <= target && last == prior + records@.len() && last <= prior + capacity
        ),
{
    if records.is_empty() {
        return None;
    }
    proof {
        if ordered(target, prior, records@) {
            let i = records@.len() - 1;
            assert(records@[i].0 == prior + i + 1);
            assert(records@[i].0 <= target);
        }
    }
    let Some(expected) = following(prior) else { return None; };
    if records.len() > page_limit(expected, target, capacity) {
        return None;
    }
    let Some((last, _, _)) = admitted_page_extends_the_applied_prefix(target, prior, records)
        else { return None; };
    Some(last)
}

spec fn promised(pass: Pass, prior: u64) -> u64 {
    match pass {
        Pass::Target(n) | Pass::Head(n) => n,
        Pass::Probe => prior,
    }
}

spec fn requested(pass: Pass, prior: u64) -> u64 {
    if pass is Probe { (prior + 1) as u64 } else { promised(pass, prior) }
}

// Compose the actual pass planner, page guard, record delivery and evidence
// maximum. No contiguity, equality with the required length or availability
// assumption is made on the replies. A missing active probe needs its own
// empty-page evidence, unlike the zero-length target at a floor predecessor.
fn retained_range(
    pass: Pass, prior: u64, newest: Option<u64>, records: &[(u64, u64, u64)],
    empty_floor: u64, empty_head: u64, active: bool,
) -> (out: Continuation)
    requires
        prior < u64::MAX,
        prior <= promised(pass, prior),
        pass != Pass::Head(prior),
    ensures
        !(out is Gap) <==> (
            if pass is Probe && records@.len() == 0 {
                active && newest is Some && newest.unwrap() <= prior + 1
                    && 0 < empty_floor <= prior + 1 && empty_floor <= empty_head + 1 && empty_head <= prior
            } else {
                prior + records@.len() == requested(pass, prior)
                    && ordered(requested(pass, prior), prior, records@)
            }
        ),
        !(out is Gap) ==> promised(pass, prior) <= prior + records@.len(),
        out is Complete ==> (
            (newest matches Some(base) ==> base <= prior + records@.len() + 1)
            && (!(pass is Head) ==> forall|i: int| 0 <= i < records@.len() ==>
                (#[trigger] records@[i]).2 <= prior + records@.len())
        ),
        out is Next ==> prior + records@.len() < u64::MAX,
        out matches Continuation::Next(next) ==> (
            !(next is Target)
            && (records@.len() == 0 ==> pass == Pass::Target(prior) && next is Probe)
            && (next matches Pass::Head(n) ==> (
                prior + records@.len() < n && !(pass is Head)
                && (forall|i: int| 0 <= i < records@.len() ==> (#[trigger] records@[i]).2 <= n)
                && (exists|i: int| 0 <= i < records@.len() && (#[trigger] records@[i]).2 == n)
            ))
        ),
{
    let Some(from) = following(prior) else { return Continuation::Gap; };
    let through = match retained_span(pass, from, newest) {
        Span::Probe => {
            if records.is_empty() {
                let PageStart::ProbeEnd = page_start(empty_floor, empty_head, from, true, active, true)
                    else { return Continuation::Gap; };
                return retained_next(pass, from, prior, None, newest);
            }
            from
        }
        Span::Through(n) => n,
    };
    assert(through == requested(pass, prior));
    let Some((last, _, head)) = admitted_page_extends_the_applied_prefix(through, prior, records)
        else { return Continuation::Gap; };
    if !records.is_empty() {
        let i = records.len() - 1;
        assert(records@[i as int].0 == last);
        assert(last <= records@[i as int].2 <= head.unwrap());
    }
    retained_next(pass, from, last, head, newest)
}

// The partial prefix can be empty, and later quorums may report less
// evidence. Any restart must retain every obligation and invent none.
fn retained_retry_covers_partial_read(
    pass: Pass, prior: u64, target: u64, trimmed: u64,
    records: &[(u64, u64, u64)],
) -> (out: Option<u64>)
    requires
        prior <= promised(pass, prior), target <= promised(pass, prior),
    ensures
        (out is Some) <==> (
            pass is Target && prior + records@.len() + 1 < trimmed && trimmed <= target + 1
            && ordered(promised(pass, prior), prior, records@)
        ),
        out matches Some(n) ==> (
            promised(pass, prior) <= n && target <= n && trimmed <= n + 1
            && (forall|i: int| 0 <= i < records@.len() ==> (#[trigger] records@[i]).2 <= n)
            && (n == promised(pass, prior) ||
                exists|i: int| 0 <= i < records@.len() && (#[trigger] records@[i]).2 == n)
        ),
{
    if records.is_empty() {
        retained_retry(pass, prior, target, trimmed, None)
    } else {
        let through = match pass {
            Pass::Target(n) | Pass::Head(n) => n,
            Pass::Probe => prior,
        };
        let Some((last, _, head)) = admitted_page_extends_the_applied_prefix(through, prior, records)
            else { return None; };
        retained_retry(pass, last, target, trimmed, head)
    }
}

enum Answer {
    Frame(u64),
    Trimmed(u64, Option<u64>),
    Extension(u64),
    Ended(Option<u64>, Option<u64>),
}

// Drive the production read over any answers in any order, as `read_retained_prefix` does. Each frame is its own
// position. A read that ends holds exactly the positions from its floor on, through the target or up to a frame it
// cannot read, and its floor leaves nothing below the target unserved. These are the clauses of
// `RTDB.Recovery.Tail.retained_range`. `clip` then never finds a hole.
fn any_answers(target: u64, answers: &[Answer]) -> (out: Option<(u64, Vec<u64>, Extent)>)
    ensures
        out matches Some((floor, frames, extent)) ==> {
            &&& 0 < floor <= target + 1
            &&& forall|i: int| 0 <= i < frames@.len() ==> #[trigger] frames@[i] == floor + i
            &&& !(extent is Gap)
            &&& extent is Complete ==> floor - 1 + frames@.len() == target
        },
{
    let mut reading = Reading::<u64>::of(target);
    let mut next = 0usize;
    while next < answers.len()
        invariant
            next <= answers.len(),
            reading.target() == target,
            0 < reading.floor(),
            reading.last() == reading.floor() - 1 + reading.frames().len(),
            forall|i: int| 0 <= i < reading.frames().len() ==> #[trigger] reading.frames()[i] == reading.floor() + i,
        decreases answers.len() - next,
    {
        match &answers[next] {
            Answer::Frame(at) => match reading.take(*at, *at) {
                Some(taken) => reading = taken,
                None => return None,
            },
            Answer::Trimmed(floor, head) => match reading.trimmed(*floor, *head) {
                Some(restarted) => reading = restarted,
                None => return None,
            },
            Answer::Extension(at) => {
                let Some((floor, frames)) = reading.stopped(*at) else { return None; };
                let mut frames = frames;
                let extent = clip(&mut frames, floor - 1, target, Some(*at));
                return Some((floor, frames, extent));
            }
            Answer::Ended(head, newest) => match reading.settle(*head, *newest) {
                Settled::Gap => return None,
                Settled::More(more) => reading = more,
                Settled::Complete(floor, frames) => {
                    assert(reaches(floor, frames@, target));
                    let mut frames = frames;
                    let extent = clip(&mut frames, floor - 1, target, None);
                    return Some((floor, frames, extent));
                }
            },
        }
        next += 1;
    }
    None
}

// On an arbitrary sequence of page deliveries, comparing the original
// positions with the target retains precisely the same records as clipping
// once by length. The position ordering comes from delivery itself.
fn clipped_deliveries(
    records: &mut Vec<(u64, u64, u64)>, prior: u64, target: u64,
    extension: Option<u64>, anchor: Option<u64>,
) -> (out: Extent)
    ensures
        !(out is Gap) <==> (
            ordered(u64::MAX, prior, old(records)@) && prior <= target
            && match extension {
                None => target <= prior + old(records)@.len(),
                Some(at) => at == prior + old(records)@.len() + 1,
            }
        ),
        !(out is Gap) ==> (
            prior + final(records)@.len() <= target
            && (forall|i: int| 0 <= i < old(records)@.len() ==>
                (i < final(records)@.len() <==> (#[trigger] old(records)@[i]).0 <= target))
            && (forall|i: int| 0 <= i < final(records)@.len() ==>
                #[trigger] final(records)@[i] == old(records)@[i])
        ),
        out is Complete ==> prior + final(records)@.len() == target,
        out is Interrupted ==> (
            extension is Some && extension.unwrap() <= target
            && prior + final(records)@.len() + 1 == extension.unwrap()
        ),
        out is Gap ==> final(records)@ == old(records)@,
{
    if !records.is_empty() {
        let Some((_, _, _)) = admitted_page_extends_the_applied_prefix(u64::MAX, prior, records.as_slice())
            else { return Extent::Gap; };
    }
    let ghost input = records@;
    assert(ordered(u64::MAX, prior, input));
    if !records.is_empty() {
        let i = records.len() - 1;
        assert(input[i as int].0 == prior + records@.len());
    }
    let verdict = clip(records, prior, target, extension);
    if let Extent::Gap = verdict { return verdict; }
    let applied = prior + records.len() as u64;
    match verdict {
        Extent::Complete(_) => {
            let done = resume(applied, target, false);
            assert(done is Current);
        }
        Extent::Interrupted => {
            let checkpoint_ready = resumable(applied, extension.unwrap(), target, anchor);
            assert(checkpoint_ready == (anchor matches Some(at) ==> at <= applied));
        }
        Extent::Gap => { assert(false); }
    }
    verdict
}

// If the caller must compare the anchor, accepting it leaves the exact
// cursor the checkpoint-only reader would use. It never advances the fold.
fn resume_preserves_the_anchor(
    applied: u64, target: u64, recorded: bool, floor: u64, head: u64, position: u64,
) {
    let action = resume(applied, target, recorded);
    assert((action is Regressed) <==> target < applied);
    assert((action is Current) <==> (!recorded && applied == target));
    assert((action is Verify) <==> (recorded && applied <= target));
    let (verify, from) = match action {
        Resume::Verify => (Some(applied), applied),
        Resume::Advance(from) => (None, from),
        _ => return,
    };
    assert(applied <= from <= target);
    assert((verify is Some) <==> from == applied);
    let record = deliver(floor, head, target, from, position, position);
    if let Delivery::Record(at, next) = record {
        assert(at == position && at == from);
        assert((at == applied) <==> recorded);
        assert(!recorded ==> at as int == applied as int + 1);
        let after = resume(at, target, false);
        assert((after is Current) <==> (next is None));
        assert((after is Advance) <==> (next is Some));
        assert(after matches Resume::Advance(n) ==> next == Some(n));
    }
}

// The unchanged-head shortcut applies no records. A successful answer
// must be the one anchor the regular warm scan would admit and release.
// Each payload below is its supplied digest. Signature checking, hashing
// and the asynchronous reads are outside this projection.
fn unchanged_verifies_one_anchor<D>(
    applied: u64, selected: u64, epoch: u64, held: [u8; 32], held_floor: u64,
    floor: u64, head: u64, records: Vec<(u64, [u8; 32])>, unavailable: D,
)
    where D: Fn() -> Result<(u64, bool, bool), u8>,
{
    let quick = resume(applied, selected, false);
    let warm = resume(applied, selected, true);
    assert((quick is Regressed) <==> (warm is Regressed));
    assert((quick is Current) <==> applied == selected);
    let Resume::Current = quick else { return; };
    assert(warm is Verify);
    let ghost page = records@;
    let ghost project = |p: u64| p;
    let position = |p: u64| -> (q: u64) ensures q == p, { p };
    let opened = #[verus_spec(with Ghost(project))]
        crate::replay_order::unchanged(applied, held_floor, floor, head, records, position);
    assert((opened is Some) <==> (page.len() == 1 && page[0].0 == applied
        && 0 < held_floor <= applied && floor == held_floor && head == selected));
    let Some(observed) = opened else { return; };
    assert(observed == page[0].1);
    let start = page_start(floor, head, applied, false, false, false);
    assert(start is Read);
    let ordinary = deliver(floor, head, selected, applied, applied, observed);
    assert(ordinary == Delivery::Record(observed, None));
    let refused: Result<(u64, bool, bool), u8> = Err(1);
    let read = #[verus_spec(with Ghost(refused))]
        crate::anchor::readback(applied, applied, epoch, Some(held), observed, unavailable);
    assert(read == if held@ == page[0].1@ { Ok(Some(observed)) } else { Ok(None) });
    let released = resume(applied, selected, !matches!(read, Ok(Some(_))));
    assert((released is Current) <==> held@ == page[0].1@);
}

// Decode an anchor for which no bytes were cached, then compare that
// byte identity on another warm read. No precondition or postcondition
// is assumed for the second decoder, so the read cannot depend on it.
fn anchor_readback_is_stable<D>(
    applied: u64, position: u64, held_epoch: u64, read_epoch: u64, record: bool, sections: bool,
    observed: [u8; 32], later: [u8; 32], unavailable: D,
)
    where D: Fn() -> Result<(u64, bool, bool), u8>,
{
    let decoded: Result<(u64, bool, bool), u8> = Ok((read_epoch, record, sections));
    let compare = || -> (out: Result<(u64, bool, bool), u8>)
        ensures out == decoded,
    { decoded };
    let checked = #[verus_spec(with Ghost(decoded))]
        crate::anchor::readback(applied, applied, held_epoch, None, observed, compare);
    assert((checked == Ok(Some(observed))) <==> (held_epoch == read_epoch && record && sections));
    let Ok(Some(digest)) = checked else {
        assert(checked == Ok(None));
        return;
    };
    assert(digest == observed);
    let refused: Result<(u64, bool, bool), u8> = Err(1);
    let again = #[verus_spec(with Ghost(refused))]
        crate::anchor::readback(applied, position, held_epoch, Some(digest), later, unavailable);
    assert(again == if applied == position && observed@ == later@ { Ok(Some(later)) } else { Ok(None) });
}

// A scan refuses an unsupported frame only where the actual delivered
// prefix stops. Independently, the cold reader checks the length of the
// retained vector. The two decisions must agree on every reported slot,
// including an empty prefix and the final machine position.
fn extension_after_prefix<E>(
    predecessor: u64, target: u64, requested: u64, reported: u64, error: E,
    anchor: Option<u64>, mut records: Vec<(u64, u64, u64)>,
) {
    if predecessor > target || predecessor >= requested || records.len() as u64 >= requested - predecessor {
        return;
    }
    let (last, expected) = if records.is_empty() {
        let Resume::Advance(from) = resume(predecessor, requested, false) else { assert(false); return; };
        (predecessor, from)
    } else {
        let Some((last, cursor, _)) = admitted_page_extends_the_applied_prefix(
            requested, predecessor, records.as_slice(),
        ) else { return; };
        let Some(from) = cursor else { assert(false); return; };
        (last, from)
    };
    assert(expected == predecessor + records@.len() + 1);
    assert(expected <= requested);
    let ghost reason = error;
    let stop = refusal(expected, reported, Some(error), None, None);
    let ghost original = records@;
    let outcome = clip(&mut records, predecessor, target, Some(reported));
    assert((stop is Some) <==> !(outcome is Gap));
    assert(stop matches Some(e) ==> e == reason);
    let resume = resumable(last, reported, target, anchor);
    assert(resume <==> (outcome is Interrupted && (anchor matches Some(at) ==> at <= last)));
    if stop.is_some() {
        assert((outcome is Complete) <==> target <= last);
        assert((outcome is Interrupted) <==> last < target);
        assert(records@ == original.take(if target <= last { target - predecessor } else { original.len() as int }));
    }
}

fn only_unpromised_tail_can_end(floor: u64, head: u64, expected: u64, probe: bool, active: bool, empty: bool) {
    let start = page_start(floor, head, expected, probe, active, empty);
    assert((start is ProbeEnd) <==> (
        0 < floor && floor <= head as int + 1 && floor <= expected && empty && probe && active && head < expected
    ));
    assert((start is Read) <==> (
        0 < floor && floor <= head as int + 1 && floor <= expected && !empty
    ));
    assert((start is Trimmed) <==> (floor <= head as int + 1 && expected < floor));
}

fn resumed_page_uses_only_the_captured_prefix() {
    let anchor = admits_page_position(38, 42, 44, 40, 40);
    let first = admits_page_position(38, 42, 44, 41, 41);
    let second = admits_page_position(38, 42, 44, 42, 42);
    let continuation = after_page(42, 42, 44);
    assert(anchor && first && second);
    assert(continuation matches PageProgress::Fetch(43));

    let first_of_suffix = admits_page_position(38, 45, 44, 43, 43);
    let last = admits_page_position(38, 45, 44, 44, 44);
    let outside = admits_page_position(38, 45, 44, 45, 45);
    let complete = after_page(44, 44, 44);
    assert(first_of_suffix && last && !outside && complete is Complete);

    let skip = admits_page_position(38, 45, 44, 43, 44);
    let past_page = admits_page_position(38, 43, 44, 44, 44);
    let trimmed_anchor = admits_page_position(41, 44, 44, 40, 40);
    let stalled = after_page(43, 42, 44);
    assert(!skip && !past_page && !trimmed_anchor && stalled is Unavailable);
}

// A trim ends the current scan. A retained anchor resumes at the first
// remaining position. A restart can skip only positions covered by its
// selected image. In both cases the next page has the same obligation.
fn trim_and_open_leave_no_hole(
    unread: u64,
    verify: Option<u64>,
    floor: u64,
    target: u64,
    through: u64,
    page_head: u64,
    position: u64,
) {
    let trim = after_trim(unread, verify, target, floor);
    assert((trim is Unavailable) <==> (floor <= unread || target as int + 1 < floor));
    if let TrimProgress::Unavailable = trim {
        return;
    }
    let predecessor = floor - 1;
    assert(unread <= predecessor <= target);
    let applied = match trim {
        TrimProgress::RetainPrefix => {
            assert(verify == Some(unread) && unread == predecessor);
            unread
        }
        TrimProgress::Restart => {
            assert(verify != Some(unread) || unread < predecessor);
            // Selection tests the image cut, even for an announcement after the target.
            if through > target || !admits_checkpoint(predecessor, through) {
                return;
            }
            through
        }
        TrimProgress::Unavailable => { assert(false); return; }
    };
    assert(predecessor <= applied <= target);
    let page = after_page(unread, applied, target);
    if applied == target {
        assert(page is Complete);
    } else {
        let next = following(applied);
        assert(page matches PageProgress::Fetch(from) ==> (
            next == Some(from) && floor <= from <= target && from as int == applied as int + 1
        ));
        let PageProgress::Fetch(from) = page else { assert(false); return; };
        let accepted = admits_page_position(floor, page_head, target, from, position);
        assert(accepted <==> (position as int == applied as int + 1 && position <= page_head));
    }
}

fn trim_through_the_anchor_preserves_the_applied_cut() {
    let trim_through_anchor = after_trim(44, Some(44), 44, 45);
    let trim_over_suffix = after_trim(44, Some(44), 47, 46);
    let foreign_anchor = after_trim(44, Some(43), 47, 45);
    // A target at the checkpoint `floor - 1` is served from it; one below it is refused.
    let trim_to_the_checkpoint = after_trim(44, None, 45, 46);
    let trim_past_target = after_trim(44, None, 44, 46);
    assert(trim_through_anchor is RetainPrefix);
    assert(trim_over_suffix is Restart && foreign_anchor is Restart && trim_to_the_checkpoint is Restart);
    assert(trim_past_target is Unavailable);
}

}
