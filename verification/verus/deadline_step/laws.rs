//! What a head names after steps from its roots.

use crate::step::{Placed, Step, exact};
use vstd::prelude::*;

verus! {

/// Two steps computed from the same roots. The head that took the first refuses the second, unless the first changed nothing.
fn the_second_of_two_steps_from_the_same_roots_is_refused<T: Copy + PartialEq>(roots: T, first: T, second: T) -> (out: (T, bool))
    requires exact::<T>(),
    ensures
        out.0 == if out.1 { second } else { first },
        out.1 <==> first == roots,
{
    let named = match Step::new(roots, first).over(roots, false) {
        Placed::Names(next) => next,
        _ => roots,
    };
    match Step::new(roots, second).over(named, false) {
        Placed::Names(next) => (next, true),
        _ => (named, false),
    }
}

/// A publication that changes no root is taken by the head that names those roots.
fn a_publication_that_changes_nothing_is_taken(roots: u64) -> (out: bool)
    requires exact::<u64>(),
    ensures out,
{
    match Step::same(roots).over(roots, false) {
        Placed::Names(next) => next == roots,
        _ => false,
    }
}

}
