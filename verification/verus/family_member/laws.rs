use vstd::prelude::*;

verus! {

/// Each increasing edge preserves both prefix predicates used by the directory.
fn intake_and_trim_are_prefixes(earlier: u64, first: u64, later: u64, second: u64, intake: u64, floor: u64) {
    if crate::family_step::increasing_heads(earlier, first, later, second) {
        let old_visible = crate::family_step::visible_turn(earlier, intake);
        let new_visible = crate::family_step::visible_turn(later, intake);
        let old_expired = crate::family_step::retired_head(first, floor);
        let new_expired = crate::family_step::retired_head(second, floor);
        assert(new_visible ==> old_visible);
        assert(new_expired ==> old_expired);
        assert((old_visible && !new_visible && !old_expired) ==
            (earlier <= intake && intake < later && floor <= first));
    }
}

/// Retirement itself advances one tick even if a later hold delays erasure.
fn held_retirement(last: i64, nanos: u128, cap: u64) {
    let hold = crate::family_step::terminal_hold(last, nanos, cap);
    if let Some(dropped) = crate::family_step::drop_tick(last) {
        if let crate::family_step::TerminalHold::Until(until) = hold {
            let readable = crate::family_step::terminal_held(Some(until), last);
            let expired = crate::family_step::terminal_held(Some(until), until);
            assert(readable == (nanos / 1000 > 0));
            assert(!expired);
            let start = crate::family_step::retirement_base(dropped, Some(until));
            assert(start > last && start >= until);
            assert((start == dropped) == (nanos / 1000 <= 1));
        }
    }
}

/// An observation of a child cannot be followed by the birth of its ancestor.
fn no_backwards_ancestry(born: u64, epoch: u64, observed: u64, ancestor: u64) {
    let birth = crate::family_step::birth_slot(born, epoch, true);
    let head = crate::family_step::observed_at(born, observed, epoch);
    let edge = crate::family_step::live_ancestor(true, ancestor, born, true);
    if birth && head && edge {
        let back = crate::family_step::live_ancestor(true, born, ancestor, true);
        assert(!back && observed > 0 && ancestor < observed && observed <= epoch);
    }
}

fn sealing_needs_the_entire_cut(
    database: u128, position: u64, time: Option<i64>, other: u128, through: u64, reading: Option<i64>,
    same_root: bool, same_source: bool, descends: bool, sealed: bool,
    published: bool, suspended: bool, at_birth: bool,
) {
    let same = crate::family_step::same_family_cut(database, position, time, other, through, reading);
    let direct = crate::transition_w30_step::is_direct(same_root, same_source, descends, sealed);
    let successor = crate::family_step::seal(same, direct, published, suspended, at_birth);
    let eligible = same_root && same_source && descends && !sealed && published;
    assert((successor is HeadMoved) == (database != other || position != through || time != reading));
    assert((successor is WrongParent) == (same && !eligible));
    assert((successor is ChildSuspended) == (same && eligible && suspended));
    assert((successor is ChildAdvanced) == (same && eligible && !suspended && !at_birth));
    assert((successor is Admit) == (same && eligible && !suspended && at_birth));
}

/// A freeze allows reads but no fork. Expiry overrides even a request beyond the seal.
fn sealed_fork_requires_a_live_hold(cap: u64, ceiling: u64, kept: bool, expired: bool, deadline: Option<i64>, now: i64) {
    let held = crate::family_step::terminal_held(deadline, now);
    let state = crate::transition_w30_step::hold_state(kept, expired, deadline.is_some(), held);
    let forkable = crate::transition_w30_step::is_forkable(state);
    let access = crate::family_step::fork_access(cap, Some(ceiling), forkable);
    let live = kept && !expired && held;
    assert((access is HoldEnded) == !live);
    assert((access is PastSeal) == (live && cap > ceiling));
    assert((access is Open) == (live && cap <= ceiling));
}

/// Appending produces an edge admitted on reopen. A second edit of that
/// turn must replace its head, and the composed edge is still admitted.
fn successive_observations_reopen(epoch: u64, prior: u64, first: u64, second: u64, floor: u64) {
    if let Some(next) = crate::family_step::successor(epoch) {
        let edit = crate::family_step::head_edit(epoch, prior, next, first, floor);
        if let crate::family_step::HeadEdit::Append = edit {
            let edge = crate::family_step::increasing_heads(epoch, prior, next, first);
            assert(edge);
            let retired = crate::family_step::retired_head(first, floor);
            assert(!retired);
            if first < second {
                let again = crate::family_step::head_edit(next, first, next, second, floor);
                assert(again is Replace);
                let combined = crate::family_step::increasing_heads(epoch, prior, next, second);
                assert(combined);
            }
        }
    }
}

}
