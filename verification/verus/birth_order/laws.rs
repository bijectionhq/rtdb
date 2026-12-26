//! What stands in the storage of a cell when an attempt to bear a database stops, wherever it stops.

use crate::birth_order::{Attempt, Done, Step};
use vstd::prelude::*;

verus! {

/// Any version at or above the log position and above the inherited bound witnesses enough room.
/// The chosen start is at most that witness, so the child misses no available version.
fn first_available_version(first: u64, inherited: Option<u64>, witness: u64) -> (out: Option<u64>)
    requires first <= witness, inherited matches Some(marker) ==> marker < witness,
    ensures
        out matches Some(start) && first <= start && start <= witness,
        inherited matches Some(marker) ==> (out matches Some(start) && marker < start),
{
    crate::line_start::line_start(first, inherited)
}

/// What is stored of one birth: each step that some attempt finished.
type Stored = spec_fn(Step) -> bool;

/// A stored root has its place, its reference and its admission, and a child is told as born only with a root. So whoever finds
/// the root can read every file it names, an erase of the family finds the child, and a birth that stopped early shows no root.
spec fn sound(attempt: Attempt, stored: Stored) -> bool {
    forall|step: Step| #[trigger] stored(step) ==> attempt.allows(stored, step)
}

spec fn also(stored: Stored, step: Step) -> Stored { |other: Step| other == step || stored(other) }

/// BIRTH-ORDER-1: an attempt begins over whatever earlier attempts left and stops after any number of steps. What is stored is
/// sound then, nothing of it was taken back, and seven rounds are enough to end with a child that is born.
fn a_stop_leaves_a_sound_birth(attempt: Attempt, settled: bool, rounds: usize, Ghost(before): Ghost<Stored>) -> (out: (Ghost<Stored>, bool))
    requires sound(attempt, before), settled ==> before(Step::Store),
    ensures
        sound(attempt, out.0@), forall|step: Step| before(step) ==> #[trigger] (out.0@)(step),
        out.1 ==> (out.0@)(Step::Store) && (out.0@)(Step::Confirm),
        7 <= rounds ==> out.1,
{
    let mut done = Done::at_start(settled);
    let mut round = 0usize;
    let ghost mut stored = before;
    proof {
        if settled { assert(attempt.allows(before, Step::Store)); }
    }
    while round < rounds
        invariant
            round <= rounds, sound(attempt, stored), 0 <= done.left(), round + done.left() <= 6,
            forall|step: Step| before(step) ==> #[trigger] stored(step),
            forall|step: Step| #[trigger] done.has(step) && attempt.asks(step) ==> stored(step),
        decreases rounds - round,
    {
        let Some(step) = attempt.next(done) else {
            proof {
                assert(done.has(Step::Store));
                assert(done.has(Step::Confirm));
            }
            return (Ghost(stored), true);
        };
        let ghost was = stored;
        let ghost known = |other: Step| done.has(other);
        proof {
            assert(attempt.allows(known, step));
            assert(known(Step::Place) == done.has(Step::Place));
            assert(known(Step::Refer) == done.has(Step::Refer));
            assert(known(Step::Recheck) == done.has(Step::Recheck));
            assert(known(Step::Admit) == done.has(Step::Admit));
            assert(known(Step::Store) == done.has(Step::Store));
            stored = also(was, step);
            assert(attempt.allows(stored, step));
            assert forall|other: Step| #[trigger] stored(other) implies attempt.allows(stored, other) by {
                if other != step { assert(was(other)); assert(attempt.allows(was, other)); }
            }
        }
        done = done.and(step);
        round += 1;
    }
    (Ghost(stored), false)
}

}
