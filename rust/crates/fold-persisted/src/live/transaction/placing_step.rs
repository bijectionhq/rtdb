//! Which placement class a declaration leaves a table with.
//!
//! The ids of a table's rows are derived under its class, so a table that has one keeps it. The Verus area `staged_write`
//! mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a declaration does to the class that a table holds.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Placing {
    Keep,
    Place,
    /// The table is placed, and its rows would get other ids.
    Immutable,
}

/// `same` says that the declared class is the held one. `held_home` and `home` say of each that it is `Home`, which places
/// nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Keep <==> same,
    out is Place <==> !same && held_home && !home,
))]
pub(super) fn placing(same: bool, held_home: bool, home: bool) -> Placing {
    if same { Placing::Keep } else if held_home && !home { Placing::Place } else { Placing::Immutable }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_placed_table_keeps_its_class() {
        assert_eq!((placing(true, false, false), placing(false, true, false)), (Placing::Keep, Placing::Place));
        assert_eq!((placing(false, false, false), placing(false, false, true)), (Placing::Immutable, Placing::Immutable));
    }
}
