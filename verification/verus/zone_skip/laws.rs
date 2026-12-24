// What a read relies on when it passes over a page.

use crate::zone_skip::*;
use vstd::prelude::*;

verus! {

/// A unit whose slot is in a set of closed slots only is closed.
proof fn a_closed_slot(slots: u64, closed: u64, slot: u64)
    requires slots & !closed == 0, slots & slot == slot, slot != 0,
    ensures closed & slot != 0,
{
    assert(slots & !closed == 0u64 && slots & slot == slot && slot != 0u64 ==> closed & slot != 0u64) by (bit_vector);
}

/// A page that describes its rows and is skipped has none that answers the question.
///
/// The read answers for its closed units and its labels: a tag that it calls closed is the tag of closed units only, a
/// closed slot is the slot of a closed unit, and labels that it says are missed are on no row it may see. The slots and
/// tags are names, so two units of one tag would break the first of these.
pub fn a_skipped_page_has_no_answer<U, L, C: Fn(&UnitTag) -> bool, M: Fn() -> bool>(
    page: &PageFacts, asked: &Asked, closes: C, misses: M,
    names: Ghost<Names<U>>, rows: Ghost<Seq<Row<U, L>>>, question: Ghost<Question<U, L>>,
) -> (out: ZoneMapDecision)
    requires
        describes(*page, names@, rows@),
        asked.window == question@.window, asked.epoch == question@.epoch,
        asked.closed_slots matches Some(closed) ==> forall|unit: U| closed & #[trigger] (names@.slot)(unit) != 0
            ==> question@.closed.contains(unit),
        forall|tag: &UnitTag| #[trigger] call_requires(closes, (tag,)),
        call_requires(misses, ()),
        forall|tag: &UnitTag, unit: U| #[trigger] call_ensures(closes, (tag,), true) && #[trigger] (names@.tag)(unit) == *tag
            ==> question@.closed.contains(unit),
        call_ensures(misses, (), true) ==> (question@.allowed matches Some(allowed) && forall|i: int, label: L|
            0 <= i < rows@.len() && (#[trigger] rows@[i]).label == Some(label) ==> !#[trigger] allowed.contains(label)),
    ensures !(out is MayMatch) ==> forall|i: int| 0 <= i < rows@.len() ==> !answers(#[trigger] rows@[i], question@),
{
    let out = decide(page, asked, closes, misses);
    proof {
        if !(out is MayMatch) {
            assert forall|i: int| 0 <= i < rows@.len() implies !answers(#[trigger] rows@[i], question@) by {
                let row = rows@[i];
                assert(covers_row(*page, names@, row));
                if out is SkipAllErased && !out_of_epoch(*page, *asked) {
                    if all_closed(*page, *asked) {
                        let unit = choose|unit: U| #[trigger] row.units.contains(unit);
                        a_closed_slot(page.slots->0, asked.closed_slots->0, (names@.slot)(unit));
                        assert(question@.closed.contains(unit));
                    } else {
                        let tag = page.common->0;
                        let unit = choose|unit: U| #[trigger] row.units.contains(unit) && (names@.tag)(unit) == tag;
                        assert(call_ensures(closes, (&tag,), true));
                        assert(question@.closed.contains(unit));
                    }
                }
                if out is SkipLabelClearance {
                    assert(!question@.allowed->0.contains(row.label->0));
                }
            }
        }
    }
    out
}

/// A page that says nothing of its rows is always opened, whatever is asked.
fn a_conservative_page_is_opened<C: Fn(&UnitTag) -> bool, M: Fn() -> bool>(asked: &Asked, closes: C, misses: M)
    requires
        asked.window matches Some(window) ==> window.0 < window.1 && window.0 < i64::MAX && i64::MIN < window.1,
        forall|tag: &UnitTag| #[trigger] call_requires(closes, (tag,)),
        call_requires(misses, ()),
{
    let page = PageFacts { empty: false, first: i64::MIN, last: i64::MAX, erased_before: None, bound: false, slots: None,
        common: None, labelled: false };
    let out = decide(&page, asked, closes, misses);
    assert(out is MayMatch);
}

}
