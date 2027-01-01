//! Pure decisions for change feed.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SealPlan<T> {
    Skip,
    Incomplete,
    Inspect(T),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn accepts_pool(same: Option<bool>) -> bool { same != Some(false) }
pub(crate) open spec fn plan<T>(evidence: bool, through: Option<T>) -> SealPlan<T> {
    if evidence {
        match through {
            Some(cut) => SealPlan::Inspect(cut),
            None => SealPlan::Incomplete,
        }
    } else { SealPlan::Skip }
}
pub(crate) open spec fn opens(position: u64) -> bool { position != 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepts_pool(same),
))]
pub(crate) fn pool_permitted(same: Option<bool>) -> bool {
    match same { Some(matches_pool) => matches_pool, None => true }
}

/// Retain the first signer, even when later authorities contribute unsigned releases.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if prior.0 || !candidate.0 { prior.1 } else { candidate.1 },
))]
pub(crate) fn floor_sealer<T>(prior: (bool, T), candidate: (bool, T)) -> T {
    if !prior.0 && candidate.0 { candidate.1 } else { prior.1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (wake matches Some(at) && at <= wall),
))]
pub(crate) fn witness_due(wake: Option<i64>, wall: i64) -> bool {
    match wake { Some(at) => at <= wall, None => false }
}

/// Translate by the full difference between clocks and clamp only the resulting instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if wall + premise - lower < i64::MIN { i64::MIN as int }
            else if wall + premise - lower > i64::MAX { i64::MAX as int }
            else { wall + premise - lower },
))]
pub(crate) fn translated_wake(wall: i64, premise: i64, lower: i64) -> i64 {
    let translated = wall as i128 + premise as i128 - lower as i128;
    if translated < i64::MIN as i128 { i64::MIN }
    else if translated > i64::MAX as i128 { i64::MAX }
    else { translated as i64 }
}

/// An unasked round keeps the same premise's wake.
/// A failed round retries after the pause unless that premise already has a future wake.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == match previous {
            Some((prior, wake)) if prior == premise && (pause is None || wake > wall) => wake as int,
            _ => match pause {
                None => wall as int,
                Some(delay) => if wall as int + delay as int > i64::MAX { i64::MAX as int }
                    else { wall as int + delay as int },
            },
        },
))]
pub(crate) fn fallback_wake(wall: i64, premise: i64, previous: Option<(i64, i64)>, pause: Option<u32>) -> i64 {
    if let Some((prior, wake)) = previous {
        if prior == premise && (pause.is_none() || wake > wall) { return wake; }
    }
    match pause {
        None => wall,
        Some(delay) => {
            let retry = wall as i128 + delay as i128;
            if retry > i64::MAX as i128 { i64::MAX } else { retry as i64 }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= cut, out >= lower, out == cut || out == lower,
))]
pub(crate) fn witness_stamp(cut: i64, lower: i64) -> i64 {
    if lower > cut { lower } else { cut }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ended > 0),
))]
pub(crate) fn lapse_redefined(ended: usize) -> bool {
    ended > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (collected > observed),
))]
pub(crate) fn floor_advanced(collected: u64, observed: u64) -> bool {
    collected > observed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == plan(evidence, through),
))]
pub(crate) fn seal_plan<T>(evidence: bool, through: Option<T>) -> SealPlan<T> {
    if !evidence { SealPlan::Skip }
    else {
        match through {
            Some(cut) => SealPlan::Inspect(cut),
            None => SealPlan::Incomplete,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == opens(position),
))]
pub(crate) fn needs_opening(position: u64) -> bool {
    position > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> member != Some(false),
))]
pub(crate) fn floor_member(member: Option<bool>) -> bool {
    !matches!(member, Some(false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match held { None => out == next.1, Some(old) => out == if old.0 || !next.0 { old.1 } else { next.1 } },
))]
pub(crate) fn choose_sealer<T>(held: Option<(bool, T)>, next: (bool, T)) -> T {
    match held { None => next.1, Some(old) => floor_sealer(old, next) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match clock { Ok(lower) => out == Some(lower), Err(_) => out is None },
))]
pub(crate) fn trusted_lower<T, E>(clock: Result<T, E>) -> Option<T> {
    match clock { Ok(lower) => Some(lower), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match read { Ok(value) => out == Ok::<Result<T, E>, E>(Ok(value)), Err(error) => out == if unknown { Ok::<Result<T, E>, E>(Err(error)) } else { Err::<Result<T, E>, E>(error) } },
))]
pub(crate) fn definition_result<T, E>(read: Result<T, E>, unknown: bool) -> Result<Result<T, E>, E> {
    match read { Ok(value) => Ok(Ok(value)), Err(error) => if unknown { Ok(Err(error)) } else { Err(error) } }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn floor_signers_and_table_failures_keep_their_scope() {
    assert!(!floor_member(Some(false)));
    assert!(floor_member(None));
    assert_eq!(choose_sealer(Some((false, 3)), (true, 4)), 4);
    assert_eq!(choose_sealer(Some((true, 3)), (true, 4)), 3);
    assert_eq!(trusted_lower::<u8, _>(Err(())), None);
    assert_eq!(definition_result::<u8, _>(Err(9), true), Ok(Err(9)));
    assert_eq!(definition_result::<u8, _>(Err(9), false), Err(9));
}
