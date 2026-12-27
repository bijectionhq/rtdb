//! The retirement floor of a family, over times in microseconds.
//!
//! An expiry has passed once the keeper's witnessed lower bound or the recorded floor reached it (`expired`), and a floor
//! only rises (`raised`). A closure retires once the witness is strictly past every time at which work under it could still
//! be admitted (`judge_retirement`), and a sum that leaves the clock's range retires nothing.
//!
//! The Verus area `retired_floor` proves these and the seal decision at an opened target.
//! Its links bind expiry, retirement and target admission to `RTDB.Erase.FamilyHead`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Target {
    MissingWitness,
    Expired,
    Closed,
    Admit,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: retired_floor
pub(super) enum RetirementEvidence {
    Undeclared,
    Unwitnessed,
    Ready(u64, i64),
}

/// What the time evidence of a closure allows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Retirement {
    /// The closure retires and records this floor.
    Through(i64),
    /// A time is no real one, or a horizon leaves the clock's range.
    Invalid,
    /// Work under the closure could still be admitted at the witness.
    StillAdmissible,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn integral(at: Option<i64>) -> Option<int> {
    match at { Some(at) => Some(at as int), None => None }
}

/// `expiry` has passed: a time at the bound or at the floor is past.
// lean-link: retired_floor = RTDB.Erase.FamilyHead.Expired
pub(super) open spec fn past(lower: int, floor: Option<int>, expiry: int) -> bool {
    expiry <= lower || match floor { Some(floor) => expiry <= floor, None => false }
}

// lean-link: retired_floor = RTDB.Erase.FamilyHead.AdmitsTarget
pub(super) open spec fn judge_target_spec(lower: int, floor: Option<int>, expiry: int, opened: bool) -> bool {
    opened && !past(lower, floor, expiry)
}

/// The floor that a retirement at the witnessed lower bound records.
// lean-link: retired_floor = RTDB.Erase.FamilyHead.retire
pub(super) open spec fn risen(floor: Option<int>, lower: int) -> int {
    match floor { Some(floor) => if floor < lower { lower } else { floor }, None => lower }
}

/// The two ends of the clock stand for no time.
// lean-link: retired_floor
pub(super) open spec fn real(at: i64) -> bool { i64::MIN < at && at < i64::MAX }

// lean-link: retired_floor = RTDB.Erase.FamilyHead.retirementEvidence
pub(super) open spec fn retirement_evidence_spec(bound: Option<u64>, witness: Option<i64>) -> RetirementEvidence {
    match bound {
        None => RetirementEvidence::Undeclared,
        Some(limit) => match witness {
            None => RetirementEvidence::Unwitnessed,
            Some(time) => if real(time) { RetirementEvidence::Ready(limit, time) } else { RetirementEvidence::Unwitnessed },
        },
    }
}

/// The work that begins at `origin` ends at a real time.
pub(super) open spec fn ends(origin: i64, bound: u64, allowance: u64) -> bool {
    real(origin) && origin + bound + allowance < i64::MAX
}

/// Every time that a retirement reads is a real one.
pub(super) open spec fn readable(
    closed_at: i64, allowance: u64, bound: u64, mint: Option<i64>, work: Option<i64>, floor: Option<i64>,
) -> bool {
    &&& ends(closed_at, bound, allowance)
    &&& mint matches Some(mint) ==> ends(mint, bound, 0)
    &&& work matches Some(work) ==> real(work)
    &&& floor matches Some(floor) ==> real(floor)
}

/// The witness is strictly past every time at which work under the closure could be admitted.
pub(super) open spec fn settled(
    closed_at: i64, allowance: u64, bound: u64, mint: Option<i64>, work: Option<i64>, lower: i64,
) -> bool {
    &&& closed_at + bound + allowance < lower
    &&& mint matches Some(mint) ==> mint + bound < lower
    &&& work matches Some(work) ==> work < lower
}

} // verus!

/// Whether `at` is a time, and not an end of the clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == real(at)))]
pub(super) fn finite(at: i64) -> bool { i64::MIN < at && at < i64::MAX }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == retirement_evidence_spec(bound, witness)))]
pub(super) fn retirement_evidence(bound: Option<u64>, witness: Option<i64>) -> RetirementEvidence {
    let Some(limit) = bound else { return RetirementEvidence::Undeclared };
    let Some(time) = witness else { return RetirementEvidence::Unwitnessed };
    if !finite(time) { return RetirementEvidence::Unwitnessed; }
    RetirementEvidence::Ready(limit, time)
}

/// Whether `expiry` has passed at the witnessed lower bound `lower` or at the recorded floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == past(lower as int, integral(floor), expiry as int)))]
pub(super) fn expired(lower: i64, floor: Option<i64>, expiry: i64) -> bool {
    expiry <= lower || match floor {
        Some(floor) => expiry <= floor,
        None => false,
    }
}

/// A closure cannot hide missing time evidence or an expiry at the durable floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        witness is None ==> out is MissingWitness,
        witness matches Some(t) ==> (out is MissingWitness <==> !real(t)),
        witness matches Some(t) ==> (out is Expired <==> real(t) && past(t as int, integral(floor), expiry as int)),
        witness matches Some(t) ==> (out is Closed <==> real(t) && !past(t as int, integral(floor), expiry as int) && !opened),
        witness matches Some(t) ==> (out is Admit <==> real(t) && judge_target_spec(t as int, integral(floor), expiry as int, opened)),
))]
pub(super) fn judge_target(witness: Option<i64>, floor: Option<i64>, expiry: i64, opened: bool) -> Target {
    let Some(lower) = witness else { return Target::MissingWitness };
    if !finite(lower) { return Target::MissingWitness; }
    if expired(lower, floor, expiry) { return Target::Expired; }
    if opened { Target::Admit } else { Target::Closed }
}

/// The floor once a retirement at `lower` raised it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == risen(integral(floor), lower as int)))]
pub(super) fn raised(floor: Option<i64>, lower: i64) -> i64 {
    match floor {
        Some(floor) => if floor < lower { lower } else { floor },
        None => lower,
    }
}

/// When the work that begins at `origin` has ended, `None` if that is no real time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> ends(origin, bound, allowance),
        out matches Some(out) ==> out == origin + bound + allowance,
))]
fn horizon(origin: i64, bound: u64, allowance: u64) -> Option<i64> {
    if !finite(origin) {
        return None;
    }
    let end = origin as i128 + bound as i128 + allowance as i128;
    if end < i64::MAX as i128 { Some(end as i64) } else { None }
}

/// Judges the retirement of a closure of `closed_at`. Work under it lasts at most `bound`, and a clock is off by at most
/// `allowance`. `mint` is the latest mint of a dated unit, `work` the latest expiry of work that is known, `lower` the
/// keeper's witnessed lower bound and `floor` the floor recorded before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Invalid <==> !readable(closed_at, allowance, bound, mint, work, floor),
        out matches Retirement::Through(through) ==>
            settled(closed_at, allowance, bound, mint, work, lower) && through as int == risen(integral(floor), lower as int),
        out is StillAdmissible ==> !settled(closed_at, allowance, bound, mint, work, lower),
))]
pub(super) fn judge_retirement(
    closed_at: i64, allowance: u64, bound: u64, mint: Option<i64>, work: Option<i64>, lower: i64, floor: Option<i64>,
) -> Retirement {
    let Some(closure) = horizon(closed_at, bound, allowance) else { return Retirement::Invalid };
    let mut admissible = lower <= closure;
    if let Some(mint) = mint {
        let Some(end) = horizon(mint, bound, 0) else { return Retirement::Invalid };
        admissible = admissible || lower <= end;
    }
    if let Some(work) = work {
        if !finite(work) {
            return Retirement::Invalid;
        }
        admissible = admissible || lower <= work;
    }
    let floored = match floor {
        Some(floor) => finite(floor),
        None => true,
    };
    if !floored {
        return Retirement::Invalid;
    }
    if admissible { Retirement::StillAdmissible } else { Retirement::Through(raised(floor, lower)) }
}
