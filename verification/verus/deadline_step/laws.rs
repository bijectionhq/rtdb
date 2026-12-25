//! What a head names after steps from its roots.

use crate::step::{Placed, Step, exact};
use vstd::{prelude::*, std_specs::cmp::PartialEqSpec};

verus! {

/// The two optional 32-byte digests that `RowDeadlineRoots` compares.
pub type DeadlineRootPair = (Option<[u8; 32]>, Option<[u8; 32]>);

/// Equality on two optional 32-byte digests (the fields of `RowDeadlineRoots`) is exact value equality.
proof fn digest_pairs_are_exact()
    ensures
        exact::<DeadlineRootPair>(),
        <(Option<[u8; 32]>, Option<[u8; 32]>) as PartialEqSpec<(Option<[u8; 32]>, Option<[u8; 32]>)>>::obeys_eq_spec(),
{
    assert forall|a: [u8; 32], b: [u8; 32]|
        #[trigger] <[u8; 32] as PartialEqSpec<[u8; 32]>>::eq_spec(&a, &b) <==> a == b by {
        if <[u8; 32] as PartialEqSpec<[u8; 32]>>::eq_spec(&a, &b) {
            assert forall|i: int| 0 <= i < 32 implies a@[i] == b@[i] by {
                assert(<u8 as PartialEqSpec<u8>>::eq_spec(&a@[i], &b@[i]));
            }
            assert(a@ =~= b@);
            assert(a =~= b);
        }
    }
    assert forall|a: Option<[u8; 32]>, b: Option<[u8; 32]>|
        #[trigger] a.eq_spec(&b) <==> a == b by {
        match (a, b) {
            (Some(x), Some(y)) => {
                assert(<[u8; 32] as PartialEqSpec<[u8; 32]>>::eq_spec(&x, &y) <==> x == y);
            }
            _ => {}
        }
    }
    assert forall|a: (Option<[u8; 32]>, Option<[u8; 32]>), b: (Option<[u8; 32]>, Option<[u8; 32]>)|
        #[trigger] a.eq_spec(&b) <==> a == b by {
        assert(a.0.eq_spec(&b.0) <==> a.0 == b.0);
        assert(a.1.eq_spec(&b.1) <==> a.1 == b.1);
    }
}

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
