//! Whether a node may answer a read in a cell that takes part in regional recovery.
//!
//! A lost region can come back. Its cell was replaced by then, and the replacement orders later writes and erases that
//! the old cell never learns of. The retired writer generation in the recovery witness is what tells it, so a node of an
//! enrolled cell answers only under an observation of that witness, and only for a bounded time after it began.
//!
//! `verification/verus/region_answer` mounts this file; the link area `region_answer` proves `serves` equal to that of
//! Lean `RTDB.Read.ReturnedRegion`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RegionAnswer {
    Served,
    /// The cell's writer generation is retired: another region replaced this one, for good.
    Replaced,
    /// No observation of the witness is young enough to answer under.
    Unwitnessed,
}

/// Evidence that a cell's region was asked for and still answers. Only [`admit_region`] makes one, and each clears one
/// answer: whatever hands out a value that an erase can reach takes it by value, so a path that never asks for the
/// region does not compile. A caller asks after it computed the value.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RegionServed(());

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: region_answer = RTDB.Read.ReturnedRegion.serves
pub open spec fn serves(replaced: bool, witnessed: bool, age_us: u64, lives_us: u64) -> bool {
    witnessed && !replaced && age_us < lives_us
}

}

/// `replaced` is whether any observation showed the generation retired, `witnessed` whether one ever showed it serving,
/// and `age_us` the time since the newest of those began.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Served <==> serves(replaced, witnessed, age_us, lives_us),
        out is Replaced <==> replaced,
))]
pub fn region_answer(replaced: bool, witnessed: bool, age_us: u64, lives_us: u64) -> RegionAnswer {
    if replaced {
        RegionAnswer::Replaced
    } else if witnessed && age_us < lives_us {
        RegionAnswer::Served
    } else {
        RegionAnswer::Unwitnessed
    }
}

/// `region` is what the cell's fence says of its region, and `None` where the cell takes part in no regional recovery, so
/// that no replacement of it exists. A refusal returns the answer that refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> region is None || region == Some(RegionAnswer::Served),
        out is Err ==> region == Some(out->Err_0),
))]
pub fn admit_region(region: Option<RegionAnswer>) -> Result<RegionServed, RegionAnswer> {
    match region {
        None | Some(RegionAnswer::Served) => Ok(RegionServed(())),
        Some(refused) => Err(refused),
    }
}

/// The version and the census time that a recovery from the other region would bring back. An erase that is still open there
/// may have reached neither, so nothing is recoverable until it closes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        open_erase is Some ==> out == (None::<u64>, None::<i64>),
        open_erase is None ==> out == (covered, census_us),
))]
pub(crate) fn recoverable(covered: Option<u64>, open_erase: Option<u64>, census_us: Option<i64>) -> (Option<u64>, Option<i64>) {
    match open_erase {
        Some(_) => (None, None),
        None => (covered, census_us),
    }
}
