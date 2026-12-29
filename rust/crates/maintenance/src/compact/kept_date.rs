//! The date a rewrite may copy from its source.
//!
//! A row's date is the last time it can be current, given every version that closed it. A `Preserve` merge does not see
//! those versions, so it copies the date its source recorded. Under a cap some of them are hidden, and the row is current
//! again past that date: no date of a capped source may be copied. Such a source is dated again from the versions the
//! merge reads under the cap (`job::redate_capped`, `RecencyMode::Partition`).
//!
//! `verification/verus/compaction_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A date copied from a source that no cap covers. Only [`kept`] makes one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct KeptDate {
    bound: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the source recorded for a row: its own date, or the date of its file.
pub open spec fn recorded(stored: Option<i64>, source: Option<i64>) -> Option<i64> {
    match stored { Some(bound) => Some(bound), None => source }
}

/// Whether a source's date still bounds its rows: no cap hides a version that closed one, and the file the rows go to
/// ends no earlier.
pub open spec fn may_keep(capped: bool, bound: int, output: int) -> bool {
    !capped && bound <= output
}

impl KeptDate {
    pub closed spec fn at(self) -> i64 { self.bound }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(date) => recorded(stored, source) == Some(date.at()) && may_keep(capped, date.at() as int, output as int),
        None => recorded(stored, source) is None || !may_keep(capped, recorded(stored, source)->0 as int, output as int),
    },
))]
pub fn kept(capped: bool, stored: Option<i64>, source: Option<i64>, output: i64) -> Option<KeptDate> {
    let bound = match stored {
        Some(bound) => bound,
        None => match source {
            Some(bound) => bound,
            None => return None,
        },
    };
    if !capped && bound <= output { Some(KeptDate { bound }) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl KeptDate {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub fn bound(&self) -> i64 { self.bound }
}
