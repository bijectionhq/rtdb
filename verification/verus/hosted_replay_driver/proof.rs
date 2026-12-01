#[path = "../../../rust/crates/db/src/journal/replay_order.rs"]
mod replay_order;

use replay_order::{PageProgress, admits_page_position, after_page, after_trim, following};
use vstd::prelude::*;

verus! {

fn admitted_page_extends_the_applied_prefix(
    floor: u64,
    page_head: u64,
    target: u64,
    requested_from: u64,
    initial: u64,
    positions: &[u64],
) -> (out: Option<(u64, PageProgress)>)
    requires
        initial <= target,
    ensures
        out matches Some((last, progress)) ==> (
            last as int == initial as int + positions@.len()
            && last <= target
            && (forall|i: int| 0 <= i < positions@.len() ==> {
                let at = #[trigger] positions@[i];
                at as int == initial as int + i + 1
                    && 0 < floor <= at <= page_head && at <= target
            })
            && ((progress is Complete) <==> (last == target))
            && (progress matches PageProgress::Fetch(from) ==> (
                from as int == last as int + 1 && requested_from < from <= target
            ))
        ),
{
    let mut applied = initial;
    let mut i = 0usize;
    while i < positions.len()
        invariant
            i <= positions@.len(),
            applied as int == initial as int + i as int,
            applied <= target,
            forall|j: int| 0 <= j < i as int ==> {
                let at = #[trigger] positions@[j];
                at as int == initial as int + j + 1
                    && 0 < floor <= at <= page_head && at <= target
            },
        decreases positions@.len() - i,
    {
        let Some(expected) = following(applied) else { return None; };
        let at = positions[i];
        if !admits_page_position(floor, page_head, target, expected, at) {
            return None;
        }
        applied = at;
        i += 1;
    }
    Some((applied, after_page(requested_from, applied, target)))
}

fn resumed_page_uses_only_the_captured_prefix() {
    let anchor = admits_page_position(38, 42, 44, 40, 40);
    let first = admits_page_position(38, 42, 44, 41, 41);
    let second = admits_page_position(38, 42, 44, 42, 42);
    let continuation = after_page(40, 42, 44);
    assert(anchor && first && second);
    assert(continuation matches PageProgress::Fetch(43));

    let first_of_suffix = admits_page_position(38, 45, 44, 43, 43);
    let last = admits_page_position(38, 45, 44, 44, 44);
    let outside = admits_page_position(38, 45, 44, 45, 45);
    let complete = after_page(43, 44, 44);
    assert(first_of_suffix && last && !outside && complete is Complete);

    let skip = admits_page_position(38, 45, 44, 43, 44);
    let past_page = admits_page_position(38, 43, 44, 44, 44);
    let trimmed_anchor = admits_page_position(41, 44, 44, 40, 40);
    let stalled = after_page(43, 42, 44);
    assert(!skip && !past_page && !trimmed_anchor && stalled is Unavailable);
}

fn trim_through_the_anchor_preserves_the_applied_cut() {
    let trim_through_anchor = after_trim(44, Some(44), 44, 45);
    let trim_over_suffix = after_trim(44, Some(44), 47, 46);
    let foreign_anchor = after_trim(44, Some(43), 47, 45);
    let trim_past_target = after_trim(44, None, 45, 46);
    assert(trim_through_anchor is RetainPrefix);
    assert(trim_over_suffix is Restart && foreign_anchor is Restart);
    assert(trim_past_target is Unavailable);
}

}

fn main() {}
