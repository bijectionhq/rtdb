//! No answer that a reader may still redeem is deleted by the floor.

use super::ended::{Addressed, Fate, Redemption, addressed, ended_at, fate, redeem};
use super::held_answers_step::ends_any;
use vstd::prelude::*;

verus! {

/// Skipping the whole listing is valid exactly when even cut zero stands.
/// A purge must still visit fragments, including at floor zero.
fn skipping_the_floor_pass_loses_no_retirement(floor: u64, cut: Option<u64>) {
    let runs = ends_any(floor);
    let zero = fate(Some(0), floor, None::<()>);
    assert(runs <==> zero is Retire);
    if !runs {
        let entry = fate(cut, floor, None::<()>);
        assert(!(entry is Retire));
        let fragment = fate(None, floor, Some(()));
        assert(fragment is Retire);
    }
}

/// ENDED-ANSWERS-1: a pass for the floor deletes an answer only below it.
fn an_answer_that_stands_is_not_deleted(cut: Option<u64>, floor: u64) -> (deleted: bool)
    ensures deleted ==> (cut matches Some(at) && at < floor),
{
    matches!(fate(cut, floor, None::<()>), Fate::Retire)
}

/// ENDED-ANSWERS-2: a later entry can be older, even after a retained answer or a fragment.
fn nothing_ended_is_left_behind(cut: Option<u64>, later: u64, floor: u64) -> (out: (bool, bool))
    ensures
        out.0 <==> (cut matches Some(at) && at >= floor),
        out.1 <==> later < floor,
{
    let kept = matches!(fate(cut, floor, None::<()>), Fate::Keep);
    let retired = matches!(fate(Some(later), floor, None::<()>), Fate::Retire);
    (kept, retired)
}

/// ENDED-ANSWERS-3: a purge leaves out no answer unread.
fn a_purge_reads_what_stands<T>(cut: Option<u64>, floor: u64, judge: T) -> (out: Fate<T>)
    ensures
        out is Retire || out is Ask,
        out is Ask <==> (cut matches Some(at) && at >= floor),
        out matches Fate::Ask(at, predicate) ==> predicate == judge && cut == Some(at),
{
    fate(cut, floor, Some(judge))
}

/// A floor pass and a redemption at a later, nondecreasing floor cannot both succeed for the same cut.
fn retired_answers_cannot_return<T>(cut: u64, collected: u64, floor: u64, before: u64, after: u64, usable: bool, body: Option<Addressed<T>>)
    -> (returned: bool)
    requires collected <= floor,
    ensures !returned,
{
    matches!(fate(Some(cut), collected, None::<()>), Fate::Retire)
        && matches!(redeem(cut, floor, before, after, usable, body), Redemption::Return(_))
}

/// Even a usable lease at an unchanged generation cannot redeem a body at another address.
fn only_the_requested_body_can_return<T>(
    cut: u64, floor: u64, before: u64, after: u64, usable: bool, same_handle: bool, opened: T,
) -> (out: Redemption<T>)
    ensures
        out is Return <==> floor <= cut && before == after && usable && same_handle,
        out matches Redemption::Return(bytes) ==> bytes == opened,
        floor > cut ==> out == Redemption::Ended(floor),
{
    redeem(cut, floor, before, after, usable, addressed(same_handle, opened))
}

/// A successful read passes both fences and returns exactly the body supplied by authentication.
fn both_fences_preserve_the_authenticated_body<T>(
    cut: u64, initial: u64, floor: u64, before: u64, after: u64, usable: bool, body: Option<Addressed<T>>,
) -> (out: Redemption<T>)
    ensures
        out is Return <==> initial <= cut && floor <= cut && before == after && usable && body is Some,
        out matches Redemption::Return(bytes) ==> (body matches Some(checked) && checked.bytes() == bytes),
        initial > cut ==> out == Redemption::Ended(initial),
        initial <= cut && floor > cut ==> out == Redemption::Ended(floor),
{
    match ended_at(cut, initial) {
        Some(first) => Redemption::Ended(first),
        None => redeem(cut, floor, before, after, usable, body),
    }
}

}
