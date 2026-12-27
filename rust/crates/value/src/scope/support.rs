//! What a decision may rest on over a table that its caller does not read whole.
//!
//! A decision inspects rows, and its answer tells of them. It is cleared before it reads one, from its request alone.
//! The Verus area is `decision_support`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Basis {
    /// The observation names every place that it reads, and the place is the label.
    Labels,
    /// The request writes each key that the observation can match.
    Written,
    Open,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn supports(basis: Basis, whole: bool, readable: bool) -> bool {
    whole || match basis {
        Basis::Labels => readable,
        Basis::Written => true,
        Basis::Open => false,
    }
}

}

/// What an observation rests on. A place that it names can be one that the caller only writes, so the written keys go first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if written { Basis::Written } else if by_place && closed { Basis::Labels } else { Basis::Open }),
))]
pub fn basis(written: bool, by_place: bool, closed: bool) -> Basis {
    if written {
        Basis::Written
    } else if by_place && closed {
        Basis::Labels
    } else {
        Basis::Open
    }
}

/// Whether the caller may decide on `basis`. `whole` says that it reads the whole table, and `readable` that it reads every
/// label that the observation names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == supports(basis, whole, readable)))]
pub fn supported(basis: Basis, whole: bool, readable: bool) -> bool {
    whole || match basis {
        Basis::Labels => readable,
        Basis::Written => true,
        Basis::Open => false,
    }
}
