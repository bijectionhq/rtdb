//! What ends a counted row version at a cut: an erase of a live row, or the expiry of its deadline.
//!
//! `verification/verus/kept_ending` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Ending {
    /// The version does not precede the cut, so nothing ends it there.
    Later,
    /// The row still counts at the cut, so an erase takes it out.
    Erase,
    /// The deadline passed by the cut, so the expiry fold takes it out.
    Expiry,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A version and a cut are each a system time and a log version, compared in that order.
pub open spec fn precedes(version: (i64, u64), cut: (i64, u64)) -> bool {
    version.0 < cut.0 || (version.0 == cut.0 && version.1 < cut.1)
}

pub open spec fn ending(version: (i64, u64), deadline: Option<i64>, cut: (i64, u64)) -> Ending {
    if !precedes(version, cut) {
        Ending::Later
    } else if deadline matches Some(at) && at <= cut.0 {
        Ending::Expiry
    } else {
        Ending::Erase
    }
}

} // verus!

/// What ends `version`, whose row expires at `deadline`, at `cut`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ending(version, deadline, cut)))]
pub fn ends(version: (i64, u64), deadline: Option<i64>, cut: (i64, u64)) -> Ending {
    let precedes = version.0 < cut.0 || (version.0 == cut.0 && version.1 < cut.1);
    if !precedes { return Ending::Later; }
    match deadline {
        Some(at) => if at <= cut.0 { Ending::Expiry } else { Ending::Erase },
        None => Ending::Erase,
    }
}
