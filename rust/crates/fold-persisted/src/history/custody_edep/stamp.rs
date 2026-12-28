//! What a custody stamp does to the register of its owner.
//!
//! A stamp says up to which erasure the custody of an object counts. The register may raise it and never lower it: a lower one
//! lets a collector take what an erasure still needs. So every stamp that is not refused is covered at its version.

#![allow(unexpected_cfgs)]

#[path = "stamp_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stamp_step;

use rtdb_storage_encoding::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::super::value_line::{Rise, ValueLine};
#[cfg(verus_keep_ghost)]
use super::super::value_line::{entered, standing};

/// Why the register refuses a stamp.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Refused {
    /// The version has a lower stamp already.
    Twice,
    /// The version is none, or lies below the last one.
    Late,
}

/// What the stamp of a birth does to the line that the birth inherits.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AtBirth {
    /// The line ends elsewhere, and the stamp joins it as any other does.
    Joins,
    /// It raises the entry that stands at the birth itself.
    Raises,
    /// The entry at the birth covers it.
    Covered,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A cut at `through` reads at least `stamp`.
pub open spec fn covers(entries: Seq<(Version, u64)>, through: u64, stamp: u64) -> bool {
    standing(entries, through) matches Some(entry) && stamp <= entry.1
}

}

/// Whether `stamp` enters the line at `at`, or the line covers it already.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ok(enters) => {
        &&& at.0 > 0
        &&& enters ==> covers(line.view().push((at, stamp)), at.0, stamp)
            && (line.view().len() > 0 ==> line.view().last().0.0 < at.0 && line.view().last().1 < stamp)
        &&& !enters ==> covers(line.view(), at.0, stamp)
    },
    Err(Refused::Twice) => line.view().len() > 0 && at.0 == line.view().last().0.0 && line.view().last().1 < stamp,
    Err(Refused::Late) => at.0 == 0 || (line.view().len() > 0 && at.0 < line.view().last().0.0),
}))]
pub(super) fn enters(line: &ValueLine<u64>, at: Version, stamp: u64) -> Result<bool, Refused> {
    #[cfg(verus_keep_ghost)]
    proof! { entered(line.view(), (at, stamp), at.0); }
    use stamp_step::Rise;
    let tip = match line.last() {
        Some(entry) => Some((entry.0.0, entry.1)),
        None => None,
    };
    match stamp_step::classify(tip, at.0, stamp) {
        Rise::Higher => Ok(true),
        Rise::Held => Ok(false),
        Rise::Twice => Err(Refused::Twice),
        Rise::Late => Err(Refused::Late),
    }
}

/// What the stamp of the birth at `at` does to the line that it inherits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        AtBirth::Joins => line.view().len() == 0 || line.view().last().0 != at,
        AtBirth::Raises => at.0 > 0 && line.view().len() > 0 && line.view().last().0 == at && line.view().last().1 < stamp
            && covers(line.view().drop_last().push((at, stamp)), at.0, stamp),
        AtBirth::Covered => line.view().len() > 0 && line.view().last().0 == at
            && (at.0 > 0 ==> stamp <= line.view().last().1 && covers(line.view(), at.0, stamp)),
    },
))]
pub(super) fn at_birth(line: &ValueLine<u64>, at: Version, stamp: u64) -> AtBirth {
    #[cfg(verus_keep_ghost)]
    proof! { entered(line.view().drop_last(), (at, stamp), at.0); }
    match line.last_version() {
        Some(last) => if last.0 != at.0 { AtBirth::Joins }
            else if matches!(line.rise(at, stamp), Rise::Twice) { AtBirth::Raises }
            else { AtBirth::Covered },
        None => AtBirth::Joins,
    }
}
