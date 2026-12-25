//! No erase is called done while a process can still hold a key that reads what it erased.

use super::key_leases::{Lease, LeaseScope, Reading, covered, covers, erase_waits, every_erase_waits, latest, merged, projects, reaches};
use vstd::prelude::*;

verus! {

/// KEY-LEASES-1: a lease that holds an erase holds it after any later merge too, until its deadline is past. `then` is what was
/// past at the merge and `now` what is past at the question, and time does not run back.
fn a_merge_frees_no_erase<D: Copy, P: Fn(D) -> bool, Q: Fn(D) -> bool, M: Fn(D) -> i64 + Copy>(
    held: &[Lease<D>], incoming: &[Lease<D>], then: P, now: Q, micros: M, reflected_at: u64, bound: u64,
    Ghost(which): Ghost<Lease<D>>,
    Ghost(ended): Ghost<Reading<D, bool>>, Ghost(over): Ghost<Reading<D, bool>>, Ghost(at): Ghost<Reading<D, i64>>,
)
    requires
        projects(then, ended), projects(now, over), projects(micros, at),
        forall|d: D| #[trigger] ended(d) ==> over(d),
        forall|a: D, b: D| at(a) <= at(b) && #[trigger] over(b) ==> #[trigger] over(a),
        held@.contains(which) || incoming@.contains(which),
        reaches(which.scope, reflected_at, bound), !over(which.lease_deadline),
{
    let rows = merged(held, incoming, then, micros, Ghost(ended), Ghost(at));
    let waits = erase_waits(false, rows.as_slice(), reflected_at, bound, now, Ghost(over));
    proof {
        if held@.contains(which) {
            let i = choose|i: int| 0 <= i < held@.len() && held@[i] == which;
            assert(!ended(held@[i].lease_deadline));
        } else {
            let i = choose|i: int| 0 <= i < incoming@.len() && incoming@[i] == which;
            assert(incoming@[i] == which);
        }
        assert(covered(rows@, which, at));
        let j = choose|j: int| 0 <= j < rows@.len() && covers(#[trigger] rows@[j], which, at);
        assert(!over(rows@[j].lease_deadline));
        assert(reaches(rows@[j].scope, reflected_at, bound));
    }
    assert(waits);
}

/// KEY-LEASES-2: a segment key whose end nobody confirmed holds every erase, whatever the clock says.
fn an_unconfirmed_key_holds_everything<D: Copy, P: Fn(D) -> bool + Copy>(
    rows: &[Lease<D>], reflected_at: u64, bound: u64, past: P, Ghost(ended): Ghost<Reading<D, bool>>,
)
    requires projects(past, ended),
{
    let erase = erase_waits(true, rows, reflected_at, bound, past, Ghost(ended));
    let every = every_erase_waits(true, rows, past, Ghost(ended));
    assert(erase && every);
}

/// KEY-LEASES-3: whoever asks for every erase waits for each lease that a single erase waits for without knowing where it stands.
fn a_lease_without_a_place_holds_every_erase<D: Copy, P: Fn(D) -> bool + Copy>(
    rows: &[Lease<D>], reflected_at: u64, bound: u64, past: P, Ghost(ended): Ghost<Reading<D, bool>>,
)
    requires projects(past, ended),
{
    let every = every_erase_waits(false, rows, past, Ghost(ended));
    let erase = erase_waits(false, rows, reflected_at, bound, past, Ghost(ended));
    proof {
        if every {
            let i = choose|i: int| 0 <= i < rows@.len() && (#[trigger] rows@[i]).scope is Unbounded && !ended(rows@[i].lease_deadline);
            assert(reaches(rows@[i].scope, reflected_at, bound));
        }
    }
    assert(every ==> erase);
}

/// KEY-LEASES-4: after the latest deadline no lease holds anything, so a receipt that names it says when the last key is gone.
fn after_the_latest_deadline_nothing_is_held<D: Copy, P: Fn(D) -> bool, M: Fn(D) -> i64>(
    rows: &[Lease<D>], reflected_at: u64, bound: u64, past: P, micros: M,
    Ghost(ended): Ghost<Reading<D, bool>>, Ghost(at): Ghost<Reading<D, i64>>,
)
    requires
        projects(past, ended), projects(micros, at),
        forall|a: D, b: D| at(a) <= at(b) && #[trigger] ended(b) ==> #[trigger] ended(a),
{
    let last = latest(rows, micros, Ghost(at));
    let waits = erase_waits(false, rows, reflected_at, bound, past, Ghost(ended));
    assert((last matches Some(last) ==> ended(last)) ==> !waits);
}

/// KEY-LEASES-5: a caller that names no scope holds every erase.
fn no_scope_is_every_scope(named: &[LeaseScope], reflected_at: u64, bound: u64)
    requires named@.len() == 0,
{
    let scopes = LeaseScope::covering(named);
    assert(scopes@.len() == 1 && reaches(scopes@[0], reflected_at, bound));
}

}
