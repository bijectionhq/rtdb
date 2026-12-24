//! Whether a database's audience admits the caller.
//!
//! Every answer about a database asks this first, for the audience of its birth and for the one kept after its end. A
//! birth that is missing or hidden admits no one, so a caller hears of a database only if it is open or names
//! the caller.
//!
//! Verus area `audience_step` checks the decision, and `RTDB.Cell.FixedAudience.Access.admits` is its law.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whom a database admits.
#[derive(Clone, Copy)]
// lean-link: audience_step
pub enum Admission {
    Everyone,
    NoOne,
    /// The identities that the birth lists.
    Listed,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `listed` is whether the audience lists the caller, or none where no identity is proved.
// lean-link: audience_step = RTDB.Cell.FixedAudience.Access.admits
pub open spec fn admitted(admission: Admission, listed: Option<bool>) -> bool {
    match admission {
        Admission::Everyone => true,
        Admission::NoOne => false,
        Admission::Listed => match listed {
            Some(named) => named,
            None => false,
        },
    }
}

}

/// Whether the caller is admitted. `listed` is whether the audience lists it, or none where no identity is proved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted(admission, listed),
))]
pub const fn admits(admission: Admission, listed: Option<bool>) -> bool {
    match admission {
        Admission::Everyone => true,
        Admission::NoOne => false,
        Admission::Listed => matches!(listed, Some(true)),
    }
}
