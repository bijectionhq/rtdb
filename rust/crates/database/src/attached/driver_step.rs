//! What a request to attach a database meets, and the count that the use of the open slots is a share of.
//!
//! `verification/verus/w25_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Attaching<T> {
    /// The reservation is not from this node.
    Foreign,
    /// The database is open already.
    Confirm(T),
    Open,
}

/// A reservation of another node is refused before anything that this node holds is looked at.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !own ==> out is Foreign,
    own && held is Some ==> out == Attaching::Confirm(held->0),
    own && held is None ==> out is Open,
))]
pub(super) fn attaching<T>(own: bool, held: Option<T>) -> Attaching<T> {
    if !own {
        return Attaching::Foreign;
    }
    match held {
        Some(database) => Attaching::Confirm(database),
        None => Attaching::Open,
    }
}

/// The slots that a share is taken of: a node without any counts as one of one, never a division by zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    1 <= out,
    limit > 0 ==> out == limit,
    limit == 0 ==> out == 1,
))]
pub(super) fn counted_slots(limit: usize) -> usize {
    if limit == 0 { 1 } else { limit }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_foreign_reservation_never_confirms_an_open_database() {
    assert!(matches!(attaching(false, Some(7)), Attaching::Foreign));
    assert!(matches!(attaching(true, Some(7)), Attaching::Confirm(7)));
    assert!(matches!(attaching(true, None::<u8>), Attaching::Open));
    assert_eq!((counted_slots(0), counted_slots(1), counted_slots(8)), (1, 1, 8));
}
