//! Which stored versions of a row a part of an erase names.
//!
//! An erase by unit names a version by the units that it lists. A pass of the erase empties the file of a version before every
//! database that holds it has named it: a restore in place took it back in the issuer, or its reader sleeps. The emptied version
//! keeps its place, its id and its time and lists no unit. The posting still leads to its row, so the resolution names it by
//! what is left of it.
//!
//! Verus area `resolved_posting`. The caller reads the versions and the entries (`carriers.rs`).
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a stored version still says of its units.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Listed {
    /// It lists units, or it is a put without one. `sought` says that a sought one is among them.
    Units { sought: bool },
    /// A version without a row and without a unit: one that a pass or a rewrite emptied, or a delete of a row without a unit.
    Nothing,
}

/// Whether the read takes the version. `emptied` says that it asks for the ones that list nothing, as a resolution does, and
/// `named` that an entry names the version already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        emptied && !out ==> named || listed == (Listed::Units { sought: false }),
        out && listed is Nothing ==> emptied && !named,
        out && listed is Units ==> listed == (Listed::Units { sought: true }),
))]
pub(super) const fn takes(listed: Listed, emptied: bool, named: bool) -> bool {
    match listed {
        Listed::Units { sought } => sought,
        Listed::Nothing => emptied && !named,
    }
}
