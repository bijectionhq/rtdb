//! Outstanding receipt lines derived from durable evidence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn needs_rewrite(issuer: bool, discharged: bool) -> bool {
    !issuer && !discharged
}

pub open spec fn needs_disposal(disposed: bool) -> bool {
    disposed == false
}

// lean-link: erase_outstanding = RTDB.Erase.Outstanding.candidate
pub open spec fn candidate_spec<T, E>(reading: Result<(T, bool), (E, bool)>) -> Result<Option<T>, E> {
    match reading {
        Ok(state) => if state.1 { Ok(Some(state.0)) } else { Ok(None) },
        Err(failure) => if failure.1 { Ok(None) } else { Err(failure.0) },
    }
}

// lean-link: erase_outstanding = RTDB.Erase.Outstanding.lateDebt
pub open spec fn resolve_late_spec<T, D, E>(since: T, disposal: Result<Option<D>, E>) -> Result<Option<T>, E> {
    match disposal {
        Err(reason) => Err(reason),
        Ok(record) => match record { None => Ok(Some(since)), Some(_) => Ok(None) },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(same_bucket && settled),
))]
pub(crate) fn recovery(same_bucket: bool, settled: bool) -> bool {
    !same_bucket || !settled
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !covered,
))]
pub(crate) fn files(covered: bool) -> bool {
    !covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!audited, !retired),
))]
pub(crate) fn subject_lines(audited: bool, retired: bool) -> (bool, bool) {
    (!audited, !retired)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> needs_disposal(disposed),
))]
pub(crate) fn disposal(disposed: bool) -> bool {
    !disposed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> needs_rewrite(issuer, discharged),
))]
pub(crate) fn rewrite(issuer: bool, discharged: bool) -> bool {
    !discharged && !issuer
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held, !images_retired),
))]
pub(crate) fn log_lines(held: bool, images_retired: bool) -> (bool, bool) {
    (held, !images_retired)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (lines == 0),
))]
// lean-link: erase_outstanding = RTDB.Erase.Outstanding.NeedsUndated
pub(crate) fn undated(lines: usize) -> bool {
    lines == 0
}

/// Disposal can offer only the purged state to the archive.
/// A staging hold keeps the erase open. Other failures stop the disposal pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == candidate_spec(reading),
))]
pub(crate) fn candidate<T, E>(reading: Result<(T, bool), (E, bool)>) -> Result<Option<T>, E> {
    match reading {
        Ok((state, true)) => Ok(Some(state)),
        Ok((_, false)) | Err((_, true)) => Ok(None),
        Err((error, false)) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (count > 0),
))]
// lean-link: erase_outstanding = RTDB.Erase.Outstanding.NeedsReview
pub(crate) fn read_late_roots(count: usize) -> bool {
    count != 0
}

/// A relative with an unjudged root keeps its original date unless disposal settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == resolve_late_spec(since, disposal),
))]
pub(crate) fn resolve_late<T, D, E>(since: T, disposal: Result<Option<D>, E>) -> Result<Option<T>, E> {
    match disposal {
        Ok(Some(_)) => Ok(None),
        Ok(None) => Ok(Some(since)),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_staging_hold_turns_a_read_failure_into_a_wait() {
        assert_eq!(candidate::<_, u8>(Ok((14, true))), Ok(Some(14)));
        assert_eq!(candidate::<_, u8>(Ok((14, false))), Ok(None));
        assert_eq!(candidate::<u64, _>(Err((7, true))), Ok(None));
        assert_eq!(candidate::<u64, _>(Err((7, false))), Err(7));
        assert!(undated(0));
        assert!(!undated(1));
    }

    #[test]
    fn an_unjudged_late_root_needs_a_disposal_record() {
        assert!(!read_late_roots(0));
        assert!(read_late_roots(1));
        assert_eq!(resolve_late::<_, u64, u8>(21, Ok(None)), Ok(Some(21)));
        assert_eq!(resolve_late::<_, _, u8>(21, Ok(Some(84))), Ok(None));
        assert_eq!(resolve_late::<_, u64, _>(21, Err(7)), Err(7));
    }
}
