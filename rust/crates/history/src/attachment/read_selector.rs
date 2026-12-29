//! Statement read-cut selection (`ReadSelector`).
//!
//! The session is the sole producer of [`ReadSelector`], and the cell is its sole resolver against its held head:
//! - a `floor` that a restore undid is refused as an exact read of it is, one above the head refuses `rtdb/basis-ahead`,
//!   and one between the resolved point and the head `rtdb/snapshot-before-floor`;
//! - a resolved point below the history floor refuses `rtdb/history-window`;
//! - `AsOf` resolves through the retained batch and restore indexes;
//! - `Exact` refuses undone versions, and `AsOf` refuses times strictly between the cap and marker commit instants.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_storage_encoding::coord::Cut as Basis;
use rtdb_value::timestamp::Timestamp;
#[cfg(test)]
use rtdb_storage_encoding::coord::Version;

/// The point a statement's [`ReadSelector`] asks the cell to resolve against its held head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReadPoint {
    /// The node's current held head (`Latest` when `floor` is `None`, `AtLeast(p)` when `floor` is `Some(p)`).
    Head,
    /// A confirmed linearizable head from the writer.
    Linearizable,
    /// One exact committed cut.
    Exact(Basis),
    /// The greatest surviving version at or before a system time. The head it resolves against settles that time, or the
    /// writer confirmed it for this statement (`DatabaseHandle::statement_head`).
    AsOf(Timestamp),
}

/// Which cut a statement asks for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ReadSelector {
    pub floor: Option<Basis>,
    pub point: ReadPoint,
    pub cap: Option<Timestamp>,
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the default read point.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ReadPoint {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Head))]
    fn default() -> Self { Self::Head }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ReadSelector {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.floor is None, out.point is Head, out.cap is None,
    ))]
    fn default() -> Self { Self::latest() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReadSelector {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (ReadSelector { floor: None, point: ReadPoint::Head, cap: None })))]
    pub const fn latest() -> Self {
        Self { floor: None, point: ReadPoint::Head, cap: None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (ReadSelector { floor: None, point: ReadPoint::Linearizable, cap: None })))]
    pub const fn linearizable() -> Self {
        Self { floor: None, point: ReadPoint::Linearizable, cap: None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (ReadSelector { floor: Some(floor), point: ReadPoint::Head, cap: None })))]
    pub const fn at_least(floor: Basis) -> Self {
        Self { floor: Some(floor), point: ReadPoint::Head, cap: None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (ReadSelector { floor: None, point: ReadPoint::Exact(basis), cap: None })))]
    pub const fn exact(basis: Basis) -> Self {
        Self { floor: None, point: ReadPoint::Exact(basis), cap: None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (ReadSelector { floor: None, point: ReadPoint::AsOf(time), cap: None })))]
    pub const fn as_of(time: Timestamp) -> Self {
        Self { floor: None, point: ReadPoint::AsOf(time), cap: None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (ReadSelector { floor, ..self })))]
    pub const fn with_floor(self, floor: Option<Basis>) -> Self { Self { floor, point: self.point, cap: self.cap } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.point is Linearizable)))]
    pub const fn is_linearizable(self) -> bool {
        matches!(self.point, ReadPoint::Linearizable)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self.point {
        ReadPoint::Exact(basis) => out == Some(basis),
        _ => out is None,
    }))]
    pub const fn exact_basis(self) -> Option<Basis> {
        match self.point {
            ReadPoint::Exact(basis) => Some(basis),
            _ => None,
        }
    }

    /// The highest explicit basis required to be covered by the resolved head (either `Exact(b)` or `floor`).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None <==> self.floor is None && !(self.point is Exact),
        out matches Some(basis) ==> (self.floor == Some(basis) || self.point == ReadPoint::Exact(basis)),
        self.floor matches Some(floor) ==> (out matches Some(basis) && floor.version.0 <= basis.version.0),
        self.point matches ReadPoint::Exact(exact) ==> (out matches Some(basis) && exact.version.0 <= basis.version.0),
    ))]
    pub fn required_basis(self) -> Option<Basis> {
        match (self.floor, self.point) {
            (Some(floor), ReadPoint::Exact(exact)) => Some(if exact.position() >= floor.position() { exact } else { floor }),
            (None, ReadPoint::Exact(exact)) => Some(exact),
            (Some(floor), _) => Some(floor),
            (None, _) => None,
        }
    }

    /// The highest log version required to be covered by a sharded head.
    #[cfg(test)]
    pub fn required_version(self) -> Option<Version> {
        self.required_basis().map(|basis| Version(basis.position()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constructors_encode_pass_j_selector_laws() {
        let basis = Basis::new([1; 16], 42);
        let floor = Basis::new([1; 16], 10);
        assert_eq!(ReadPoint::default(), ReadPoint::Head);
        assert_eq!(ReadSelector::default(), ReadSelector::latest());
        assert_eq!(ReadSelector::latest(), ReadSelector { floor: None, point: ReadPoint::Head, cap: None });
        assert_eq!(ReadSelector::at_least(floor), ReadSelector { floor: Some(floor), point: ReadPoint::Head, cap: None });
        assert_eq!(ReadSelector::exact(basis), ReadSelector { floor: None, point: ReadPoint::Exact(basis), cap: None });
        assert_eq!(ReadSelector::exact(basis).with_floor(Some(floor)).required_basis(), Some(basis));
        assert_eq!(ReadSelector::exact(floor).with_floor(Some(basis)).required_basis(), Some(basis));
        assert!(ReadSelector::linearizable().is_linearizable());
        assert_eq!(ReadSelector::as_of(Timestamp(99)).required_version(), None);
    }
}
