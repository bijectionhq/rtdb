//! An error code, and whether two are the same. Verus area `error_codes`, which takes the equality that [`Kind`] derives
//! for equality of its values.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::error::Kind;

/// An owner-declared error code bound to its `Kind` at declaration time.
/// A decoded anomaly's `Code` is its kind's own, [`Kind::code`]. A Busy refusal may also carry
/// the producer's name for display and forwarding through another protocol.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq))]
pub struct Code {
    pub name: &'static str,
    pub kind: Kind,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Code {
    /// Whether both are one code: the same name, bound to the same kind.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.name@ == other.name@ && self.kind == other.kind)))]
    pub fn is(&self, other: &Code) -> bool {
        self.name == other.name && same_kind(&self.kind, &other.kind)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*left == *right)))]
pub(super) fn same_kind(left: &Kind, right: &Kind) -> bool {
    *left == *right
}
