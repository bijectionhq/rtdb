use crate::replay_order::{
    Delivery, PageProgress, PageStart, Resume, TrimProgress, admits_checkpoint, admits_page_position,
    after_page, after_trim, deliver, following, observed_head, page_start, resume,
};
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
        let PageStart::Read = page_start(floor, page_head, expected, false, false) else { return None; };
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

fn only_unpromised_tail_can_end(floor: u64, head: u64, expected: u64, probe: bool, empty: bool) {
    let start = page_start(floor, head, expected, probe, empty);
    assert((start is ProbeEnd) <==> (
        0 < floor && floor <= head as int + 1 && floor <= expected && empty && probe && head < expected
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
