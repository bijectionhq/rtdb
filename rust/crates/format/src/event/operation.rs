//! Operation of a stored event, independent of how its document and
//! deletion dependencies are represented.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Operation<Body, Units> {
    Put(Body),
    /// A delete and the erasure units it depends on.
    Delete(Units),
    Erase,
    Redacted,
}

impl<Body, Units> Operation<Body, Units> {
    /// Only a whole-history erase makes every older version inaccessible
    /// independently of valid time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self is Erase),
    ))]
    pub fn erases_history(&self) -> bool {
        matches!(self, Self::Erase)
    }

    /// The ordinary document projection is independent of occupancy.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> self is Put,
            self matches Self::Put(body) ==> out == Some(body),
    ))]
    pub fn document(&self) -> Option<&Body> {
        match self {
            Self::Put(cells) => Some(cells),
            Self::Delete(_) | Self::Erase | Self::Redacted => None,
        }
    }
}
