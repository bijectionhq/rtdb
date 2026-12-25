//! Laws of what a series read depends on, over the functions that say it.

use crate::instant::within;
use crate::valid::ValidSelect;
use crate::window::{ahead_of, back_of, dependency};
use vstd::prelude::*;

verus! {

/// SERIES-WINDOW-1: a change of the series outside of what the present depends on leaves the sample that it shows and the next
/// one as they were.
fn a_change_elsewhere_leaves_the_present(
    t: i64, back: Option<i64>, ahead: Option<i64>, Ghost(starts): Ghost<spec_fn(i64) -> bool>, Ghost(later): Ghost<spec_fn(i64) -> bool>,
)
    requires back_of(starts, t, back), ahead_of(starts, t, ahead),
{
    let region = dependency(ValidSelect::Present(t), back, ahead);
    proof {
        if (forall|at: i64| #[trigger] within(region, at) ==> starts(at) == later(at)) {
            if let Some(found) = back { assert(within(region, found)); }
            if let Some(found) = ahead { assert(within(region, found)); }
            assert forall|at: i64| #[trigger] later(at) implies (at <= t ==> (back matches Some(found) && at <= found))
                && (t < at ==> (ahead matches Some(found) && found <= at)) by {
                assert(within(region, at) ==> starts(at));
            }
            assert(back_of(later, t, back));
            assert(ahead_of(later, t, ahead));
        }
    }
}

/// SERIES-WINDOW-2: the same of a read at a fixed instant, which no later sample changes.
fn a_change_elsewhere_leaves_an_instant(
    t: i64, back: Option<i64>, Ghost(starts): Ghost<spec_fn(i64) -> bool>, Ghost(later): Ghost<spec_fn(i64) -> bool>,
)
    requires back_of(starts, t, back),
{
    let region = dependency(ValidSelect::At(t), back, None);
    proof {
        if (forall|at: i64| #[trigger] within(region, at) ==> starts(at) == later(at)) {
            if let Some(found) = back { assert(within(region, found)); }
            assert forall|at: i64| #[trigger] later(at) implies (at <= t ==> (back matches Some(found) && at <= found)) by {
                assert(within(region, at) ==> starts(at));
            }
            assert(back_of(later, t, back));
        }
    }
}

}
