//! What one commit may do with a declared change interest.
//!
//! `verification/verus/change_interest` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a declaration does at its address.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Declares {
    /// The address takes a new interest.
    New,
    /// The same interest of the same principal stands there already.
    Again,
    /// Another principal declared the interest that stands there.
    NotOwned,
    /// The interest that stands there selects something else.
    Conflict,
    Full,
}

/// The interest that stands at an address, beside the one that a request declares.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Held {
    pub owned: bool,
    pub same: bool,
}

/// `owner` and `database` count the interests of the principal and of the database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is New <==> held is None && owner < most_of_owner && database < most_of_database,
    out is Full <==> held is None && !(owner < most_of_owner && database < most_of_database),
    out is NotOwned <==> (held matches Some(held) && !held.owned),
    out is Conflict <==> (held matches Some(held) && held.owned && !held.same),
    out is Again <==> (held matches Some(held) && held.owned && held.same),
))]
pub(super) fn declares(held: Option<Held>, owner: usize, database: usize, most_of_owner: usize, most_of_database: usize) -> Declares {
    match held {
        Some(held) => if !held.owned { Declares::NotOwned } else if !held.same { Declares::Conflict } else { Declares::Again },
        None => if owner < most_of_owner && database < most_of_database { Declares::New } else { Declares::Full },
    }
}

/// Whether a selector can name a place of `len` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0 < len <= most))]
pub(super) fn names_place(len: usize, most: usize) -> bool { len > 0 && len <= most }

/// Whether an interest selects a change of a place. An interest without a selector selects each place of its table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admits != Some(false)))]
pub(super) fn selects(admits: Option<bool>) -> bool {
    match admits { Some(admits) => admits, None => true }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_declaration_stands_once_and_belongs_to_whoever_made_it() {
        let held = |owned, same| Some(Held { owned, same });
        assert_eq!(declares(None, 1, 5, 2, 6), Declares::New);
        assert_eq!([declares(None, 2, 5, 2, 6), declares(None, 1, 6, 2, 6)], [Declares::Full; 2]);
        assert_eq!(declares(held(true, true), 2, 6, 2, 6), Declares::Again);
        assert_eq!(declares(held(true, false), 0, 0, 2, 6), Declares::Conflict);
        assert_eq!(declares(held(false, true), 0, 0, 2, 6), Declares::NotOwned);
    }
}
