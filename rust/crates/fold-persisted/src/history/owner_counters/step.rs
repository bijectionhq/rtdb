//! When an owner counter is due, and what a decision may do with it. The page that finds the closed counters and the settlement
//! that ends one ask the same functions, so a counter that a page gives can be settled. The Verus area is `owner_counter_step`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// When a counter is due. One that no attempt settled yet is due at once under another tenure than the one that it was opened in,
/// because no add of the old tenure can come any more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    other_tenure && attempt == 0 ==> out == i64::MIN,
    !(other_tenure && attempt == 0) ==> out == due_micros,
))]
pub(super) fn due(other_tenure: bool, due_micros: i64, attempt: u32) -> i64 {
    if other_tenure && attempt == 0 { i64::MIN } else { due_micros }
}

/// From when on a settlement may take a counter. One that `ends` the counter, by a delivery or because the caller parks it, need
/// not wait for a retry of an older tenure: no add can change a counter that was tried, and nobody of that tenure tries it again.
/// A settlement never waits longer than the page, so what a page gives can be settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    other_tenure && (ends || attempt == 0) ==> out == i64::MIN,
    !other_tenure || !(ends || attempt == 0) ==> out == due_micros,
))]
pub(super) fn settles_from(ends: bool, other_tenure: bool, due_micros: i64, attempt: u32) -> i64 {
    if ends && other_tenure { i64::MIN } else { due(other_tenure, due_micros, attempt) }
}

/// Whether a counter that is due at `due` is closed for every reader at `floor`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (due <= floor)))]
pub(super) fn closed(due: i64, floor: i64) -> bool { due <= floor }

/// What a page does with a pending counter.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stand {
    /// It is closed, and the page gives it.
    Closed,
    /// It closes within the asked time, and the page says when.
    Waits,
    /// It closes later than the page asks for.
    Later,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Later <==> due > through,
    out is Closed <==> due <= floor && due <= through,
))]
pub(super) fn stand(due: i64, floor: i64, through: i64) -> Stand {
    if due > through { Stand::Later } else if closed(due, floor) { Stand::Closed } else { Stand::Waits }
}

/// The earlier of the times that a page has seen so far and `due`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= due,
    seen matches Some(first) ==> out <= first,
    out == due || seen == Some(out),
))]
pub(super) fn earliest(seen: Option<i64>, due: i64) -> i64 {
    match seen {
        Some(first) => if first < due { first } else { due },
        None => due,
    }
}

/// When the retry `next` of a counter with `attempt` attempts is due, asked at `at`. None where it is not the next attempt or its
/// time does not fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> next == attempt + 1 && delay <= i64::MAX && at + delay <= i64::MAX,
    out matches Some(due) ==> due == at + delay,
))]
pub(super) fn retried(attempt: u32, next: u32, at: i64, delay: u64) -> Option<i64> {
    if attempt == u32::MAX || next != attempt + 1 { return None; }
    if at >= 0 {
        if delay > (i64::MAX - at) as u64 { return None; }
        return Some(at + delay as i64);
    }
    if delay > i64::MAX as u64 { return None; }
    Some(at + delay as i64)
}

/// Whether an actor that holds `held` counters may open `opened` more. Adds to counters that stand are never refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> opened == 0 || held + opened <= most))]
pub(super) fn has_room(held: usize, opened: usize, most: usize) -> bool {
    opened == 0 || (opened <= most && held <= most - opened)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_counter_of_another_tenure_is_due_at_once_until_it_was_tried() {
        assert_eq!((due(true, 9, 0), due(true, 9, 1), due(false, 9, 0)), (i64::MIN, 9, 9));
        assert_eq!((settles_from(true, true, 9, 1), settles_from(false, true, 9, 1), settles_from(true, false, 9, 1)), (i64::MIN, 9, 9));
        assert_eq!((stand(5, 5, 5), stand(6, 5, 6), stand(6, 6, 5)), (Stand::Closed, Stand::Waits, Stand::Later));
        assert_eq!((earliest(None, 4), earliest(Some(3), 4), earliest(Some(5), 4)), (4, 3, 4));
    }

    #[test]
    fn a_retry_is_the_next_attempt_at_a_time_that_fits() {
        assert_eq!((retried(1, 2, 10, 5), retried(1, 3, 10, 5), retried(u32::MAX, 0, 10, 5)), (Some(15), None, None));
        assert_eq!((retried(0, 1, i64::MAX, 0), retried(0, 1, i64::MAX, 1), retried(0, 1, -1, u64::MAX)), (Some(i64::MAX), None, None));
        assert!(has_room(3, 0, 2) && has_room(1, 1, 2) && !has_room(2, 1, 2) && !has_room(usize::MAX, 1, 2));
    }
}
