use crate::late::{LATE, Wait, age, first_late, observe, told, youngest};
use vstd::prelude::*;

verus! {

/// Dropping the youngest of two waits preserves the maximum age, even if the clock rolled back.
fn the_youngest_wait_cannot_raise_the_oldest_age(first: i64, last: i64, now: i64)
    requires first <= last,
{
    let earlier = crate::late::since(first, now);
    let both = crate::late::oldest(earlier, last, now);
    assert(both == earlier);
}

fn the_evicted_issuer_has_no_greater_age(first: Wait, second: Wait, now: i64) {
    let excluded = youngest((0u64, first), (1u64, second));
    let age_excluded = crate::late::since(excluded.1.due, now);
    let age_first = crate::late::since(first.due, now);
    let age_second = crate::late::since(second.due, now);
    assert(age_excluded <= age_first && age_excluded <= age_second);
    assert(first.due == second.due ==> excluded.0 == 1);
}

fn a_repeated_observation_is_silent(wait: Wait, now: i64)
    requires told(wait), now >= wait.reviewed,
{
    let observed = observe(Some(wait), wait.position, wait.due, now);
    assert(observed is Some);
    assert(observed matches Some((_, report)) ==> !report);
}

/// Of two reviews of one entry that both find it late, only the first tells.
fn a_late_entry_is_told_once(position: u64, due: i64, reviewed: i64, again: i64)
    requires reviewed <= again, age(due as int, reviewed as int) >= LATE,
{
    let first = Wait { position, due, reviewed };
    let tells = first_late(Some(first), Wait { position, due, reviewed: again });
    assert(!tells);
}

/// An entry that becomes late between two reviews is told by the second, and so is the next entry after a late one.
fn a_new_late_entry_is_told(before: Option<Wait>, found: Wait)
    requires
        told(found),
        before matches Some(last) ==> last.position != found.position || !told(last),
{
    let tells = first_late(before, found);
    assert(tells);
}

}
