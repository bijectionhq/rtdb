use crate::replay_order::{PageProgress, TrimProgress, admits_checkpoint, admits_page_position, after_page, after_trim, following};
use vstd::prelude::*;

verus! {

fn admitted_page_extends_the_applied_prefix(
    target: u64,
    initial: u64,
    positions_and_bounds: &[(u64, u64, u64)],
) -> (out: Option<(u64, PageProgress)>)
    requires
        initial <= target,
    ensures
        out matches Some((last, progress)) ==> (
            last as int == initial as int + positions_and_bounds@.len()
            && last <= target
            && (positions_and_bounds@.len() == 0 ==> initial == target)
            && (forall|i: int| 0 <= i < positions_and_bounds@.len() ==> {
                let (at, floor, page_head) = #[trigger] positions_and_bounds@[i];
                at as int == initial as int + i + 1
                    && 0 < floor <= at <= page_head && at <= target
            })
            && ((progress is Complete) <==> (last == target))
            && ((progress is Fetch) <==> (last < target))
            && (progress matches PageProgress::Fetch(from) ==> (
                from as int == last as int + 1 && initial < from <= target
            ))
        ),
{
    if positions_and_bounds.len() == 0 {
        return if initial == target { Some((initial, PageProgress::Complete)) } else { None };
    }
    if initial == target {
        return None;
    }
    let Some(start) = following(initial) else { return None; };
    let mut progress = PageProgress::Fetch(start);
    let mut applied = initial;
    let mut i = 0usize;
    while i < positions_and_bounds.len()
        invariant
            0 < positions_and_bounds@.len(),
            i <= positions_and_bounds@.len(),
            applied as int == initial as int + i as int,
            applied <= target,
            (progress is Complete) <==> (applied == target),
            (progress is Fetch) <==> (applied < target),
            progress matches PageProgress::Fetch(from) ==> (
                from as int == applied as int + 1 && initial < from <= target
            ),
            forall|j: int| 0 <= j < i as int ==> {
                let (at, floor, page_head) = #[trigger] positions_and_bounds@[j];
                at as int == initial as int + j + 1
                    && 0 < floor <= at <= page_head && at <= target
            },
        decreases positions_and_bounds@.len() - i,
    {
        let PageProgress::Fetch(expected) = progress else { return None; };
        let (at, floor, page_head) = positions_and_bounds[i];
        if !admits_page_position(floor, page_head, target, expected, at) {
            return None;
        }
        progress = after_page(expected, at, target);
        applied = at;
        i += 1;
    }
    Some((applied, progress))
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
