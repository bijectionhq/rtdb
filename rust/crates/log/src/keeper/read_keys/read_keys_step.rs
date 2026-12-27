//! What a reader is told that it may not do, for each key operation that never reaches the provider.
//!
//! `verification/verus/w37_c08_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The key operations that a reader has no port for. The two that it has, a lease and the state of a retirement, are not
/// among them, so neither can be refused here.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Withheld {
    Create,
    Delete,
    /// The next database that owes a retirement.
    OwingDatabase,
    /// The segments of a database that owe a retirement.
    OwingSegments,
    /// Carries a retirement on.
    Follow,
    Inventory,
    /// One key of the inventory.
    Inspect,
}

/// What the provider would have done.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Act {
    Get,
    Put,
    Delete,
    List,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the operation changes what the provider keeps.
pub(super) open spec fn changes_keys(asked: Withheld) -> bool {
    asked is Create || asked is Delete || asked is Follow
}

/// Whether the act changes what the provider keeps.
pub(super) open spec fn writes(act: Act) -> bool {
    act is Put || act is Delete
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Delete <==> asked is Delete,
    out is Put <==> asked is Create || asked is Follow,
    out is Get <==> asked is Inspect,
    writes(out) <==> changes_keys(asked),
))]
pub(super) fn act_of(asked: Withheld) -> Act {
    match asked {
        Withheld::Create | Withheld::Follow => Act::Put,
        Withheld::Delete => Act::Delete,
        Withheld::OwingDatabase | Withheld::OwingSegments | Withheld::Inventory => Act::List,
        Withheld::Inspect => Act::Get,
    }
}
