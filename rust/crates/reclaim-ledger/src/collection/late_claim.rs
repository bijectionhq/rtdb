//! What becomes of a claim that stands after the disposal of its database swept its names, and what the pass over those claims
//! may say in the end. Verus area `late_claim`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who wrote the claim, as far as it matters here.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: late_writes
pub(super) enum By {
    /// The cut-off writer, or a rewrite of it.
    Writer,
    EraseJob,
    LogTail,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: late_writes
pub(super) enum Step<R> {
    /// The claim goes, and nothing has to be destroyed for it.
    Release,
    /// The claim stays, and with it the keyring that it names.
    Keep(Option<R>),
    /// The claim goes once its keyring is destroyed.
    Destroy(R),
}

/// How a pass ended.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: late_writes
pub(super) enum Told<E> {
    /// Something could not be asked or destroyed. The next pass goes on.
    Again(E),
    /// Every key but those of damaged objects is destroyed.
    Damaged,
    Destroyed,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: late_writes = RTDB.Reclaim.LateWrites.claim
pub(super) open spec fn step_spec<R>(owner: By, ring: Option<R>, closed: bool) -> Step<R> {
    match owner {
        By::Writer => match ring { None => Step::Release, Some(id) => Step::Destroy(id) },
        By::LogTail => Step::Release,
        By::EraseJob => if !closed { Step::Keep(ring) } else { Step::Release },
    }
}

// lean-link: late_writes = RTDB.Reclaim.LateWrites.report
pub(super) open spec fn told_spec<E>(failed: Option<E>, damaged: bool) -> Told<E> {
    match failed {
        None => if damaged { Told::Damaged } else { Told::Destroyed },
        Some(reason) => Told::Again(reason),
    }
}
}

/// A claim sends its own ring to destruction or protection.
/// Only a closed erase mark rules out a future write under an erase job's claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == step_spec(by, ring, erases_ended),
        out is Destroy <==> by is Writer && ring is Some,
        out matches Step::Destroy(key) ==> ring == Some(key),
        out is Keep <==> by is EraseJob && !erases_ended,
        out matches Step::Keep(held) ==> held == ring,
        out is Release <==> (by is Writer && ring is None) || (by is EraseJob && erases_ended) || by is LogTail,
))]
pub(super) fn step<R>(by: By, ring: Option<R>, erases_ended: bool) -> Step<R> {
    match by {
        By::Writer => match ring { Some(key) => Step::Destroy(key), None => Step::Release },
        By::EraseJob => if erases_ended { Step::Release } else { Step::Keep(ring) },
        By::LogTail => Step::Release,
    }
}

/// Corruption identifies the object for the operator.
/// Every other error keeps the pass pending under the first such failure.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if corrupt { Some(object) } else { None },
        *final(first) == if corrupt || old(first).is_some() { *old(first) } else { Some(error) },
))]
pub(super) fn failure<O, E>(first: &mut Option<E>, corrupt: bool, object: O, error: E) -> Option<O> {
    if corrupt { return Some(object); }
    if first.is_none() { *first = Some(error); }
    None
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CutStep { Release, Damage, Retry }

/// A failed destruction keeps custody or the claim, even when a previous failure already requires another pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Release <==> result is Ok,
    out is Damage <==> result is Err && corrupt,
    out is Retry <==> result is Err && !corrupt,
    *final(first) == match result {
        Err(error) if !corrupt && old(first).is_none() => Some(error),
        _ => *old(first),
    },
))]
pub(super) fn cut_step<E>(first: &mut Option<E>, result: Result<(), E>, corrupt: bool) -> CutStep {
    match result {
        Ok(()) => CutStep::Release,
        Err(error) => match failure(first, corrupt, (), error) {
            Some(()) => CutStep::Damage,
            None => CutStep::Retry,
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == told_spec(failed, damaged),
    out is Destroyed <==> failed is None && !damaged,
    out is Damaged <==> failed is None && damaged,
    out is Again <==> failed is Some,
    out matches Told::Again(error) ==> failed == Some(error),
))]
pub(super) fn told<E>(failed: Option<E>, damaged: bool) -> Told<E> {
    match (failed, damaged) {
        (Some(error), _) => Told::Again(error),
        (None, true) => Told::Damaged,
        (None, false) => Told::Destroyed,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_success_releases_custody_and_later_cuts_preserve_the_first_retry() {
        let mut first = None;
        assert_eq!(cut_step(&mut first, Err(1), true), CutStep::Damage);
        assert_eq!(first, None);
        assert_eq!(cut_step(&mut first, Err(2), false), CutStep::Retry);
        assert_eq!(cut_step(&mut first, Err(3), false), CutStep::Retry);
        assert_eq!(cut_step(&mut first, Ok(()), false), CutStep::Release);
        assert_eq!(first, Some(2));
    }

    #[test]
    fn only_a_writer_ring_goes_to_destruction() {
        assert!(matches!(step(By::Writer, Some(7), false), Step::Destroy(7)));
        assert!(matches!(step::<u8>(By::Writer, None, true), Step::Release));
        assert!(matches!(step(By::EraseJob, Some(9), false), Step::Keep(Some(9))));
        assert!(matches!(step::<u8>(By::EraseJob, None, false), Step::Keep(None)));
        assert!(matches!(step(By::EraseJob, Some(9), true), Step::Release));
        assert!(matches!(step(By::LogTail, Some(9), false), Step::Release));
    }

    #[test]
    fn damage_and_retry_keep_their_own_evidence() {
        let mut first = None;
        assert_eq!(failure(&mut first, true, 7, 1), Some(7));
        assert!(matches!(told(first, true), Told::Damaged));
        assert_eq!(failure(&mut first, false, 8, 2), None);
        assert_eq!(failure(&mut first, true, 9, 3), Some(9));
        assert_eq!(failure(&mut first, false, 10, 4), None);
        assert!(matches!(told(first, true), Told::Again(2)));
        assert!(matches!(told(first, false), Told::Again(2)));
        assert!(matches!(told::<u8>(None, false), Told::Destroyed));
    }
}
