//! What the writer may let go and admit for a staged publication, given what is recorded.
//!
//! `verification/verus/publication_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The longest lease of a staged part, in microseconds. Every part has a lease, and one that is held longer was renewed.
pub const LONGEST_LEASE: i64 = 30_000_000;

/// Whether a staged part's lease is live at the time that the record gets.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lapse {
    Live,
    /// The lease is over, and no record of the log says so yet. The log gets one before anybody is told.
    Unrecorded,
    /// The lease is over by the time of a record that the log holds.
    Recorded,
}

/// Whether the key of a staged payload may be retired. `epoch` is the writer that claimed it, `through` the last writer that
/// the installed root speaks for, and `named` says that this root names the payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (epoch <= through && !named)))]
pub fn lets_payload_go(epoch: u64, through: u64, named: bool) -> bool { epoch <= through && !named }

/// Whether a stage may have a lease until `until`. `live` says that the deadline is later than every time that the keepers may
/// mean, and `earliest` is the earliest of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (live && until <= earliest + LONGEST_LEASE)))]
pub fn may_lease(live: bool, until: i64, earliest: i64) -> bool { live && within_longest(until, earliest) }

/// Whether a lease until `until` is no longer than the longest one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (until <= earliest + LONGEST_LEASE)))]
pub fn within_longest(until: i64, earliest: i64) -> bool {
    earliest > i64::MAX - LONGEST_LEASE || until <= earliest + LONGEST_LEASE
}

/// `at` is the time that the record gets, `cutoff` the end of the lease, and `ordered` the latest time that the log holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Live <==> at < cutoff,
        out is Recorded <==> at >= cutoff && ordered >= cutoff,
))]
pub fn lapse(at: i64, cutoff: i64, ordered: i64) -> Lapse {
    if at < cutoff {
        Lapse::Live
    } else if ordered < cutoff {
        Lapse::Unrecorded
    } else {
        Lapse::Recorded
    }
}

/// How long a key that was closed stays closed, counted from the closing, in microseconds: `window`, for which a receipt answers
/// a retry, and at least the longest lease. A Stage before the closing was told of a lease that can run that long, whatever the
/// history window of the database is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= window,
    out >= LONGEST_LEASE,
    out == window || out == LONGEST_LEASE,
))]
pub fn closed_for(window: u64) -> u64 {
    let longest = LONGEST_LEASE as u64;
    if window < longest { longest } else { window }
}

/// The release that stands for a publication's key.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Released {
    /// Its caller abandoned the publication. Otherwise a lapse, an erase or a restore took the parts.
    pub by_caller: bool,
    /// The release names the manifest that is asked for.
    pub same: bool,
}

/// What the key of a publication answers to its next Stage and Publish.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyAnswer {
    /// No part that was ever staged under the key is gone.
    Open,
    /// The caller abandoned another manifest under the key.
    Foreign,
    /// The parts of the publication are gone, and the release says why.
    Gone,
}

/// A key that lost a part takes no further Stage and no Publish, whatever manifest they name: the parts that would follow would
/// be published without the lost one and without its guards.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Open <==> released is None,
    out is Foreign <==> (released matches Some(release) && release.by_caller && !release.same),
))]
pub fn key_answer(released: Option<Released>) -> KeyAnswer {
    match released {
        None => KeyAnswer::Open,
        Some(release) => if release.by_caller && !release.same { KeyAnswer::Foreign } else { KeyAnswer::Gone },
    }
}

/// Whether a release still stands. A restore to before an Abandon undoes it, as it undoes what was published after that place.
/// It brings no part back that a lapse, an erase or an earlier restore took, so those releases stand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(by_caller && undone)))]
pub fn release_stands(by_caller: bool, undone: bool) -> bool { !by_caller || !undone }

/// Whether a staged part is over: it has a lease, and even the earliest time that the keepers may mean, `earliest`, has reached
/// its end. No Publish can take such a part.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (until matches Some(end) && end <= earliest)))]
pub fn is_over(until: Option<i64>, earliest: i64) -> bool {
    match until {
        Some(end) => end <= earliest,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_part_whose_lease_the_keepers_have_passed_is_over() {
        assert!(is_over(Some(20), 20) && is_over(Some(20), 21));
        assert!(!is_over(Some(20), 19) && !is_over(None, i64::MAX));
    }

    #[test]
    fn a_key_stays_closed_for_the_longest_lease_at_least() {
        assert_eq!([0, 29_999_999, 30_000_001].map(closed_for), [30_000_000, 30_000_000, 30_000_001]);
    }

    #[test]
    fn lapse_distinguishes_expiry_from_recording_at_the_cutoff() {
        assert_eq!(lapse(19, 20, 20), Lapse::Live);
        assert_eq!(lapse(20, 20, 19), Lapse::Unrecorded);
        assert_eq!(lapse(20, 20, 20), Lapse::Recorded);
    }

    #[test]
    fn a_key_that_lost_a_part_answers_no_manifest() {
        for same in [false, true] {
            assert_eq!(key_answer(Some(Released { by_caller: false, same })), KeyAnswer::Gone);
        }
        let abandoned = Released { by_caller: true, same: false };
        let retry = Released { same: true, ..abandoned };
        assert_ne!(abandoned, retry);
        assert_ne!(abandoned, Released { by_caller: false, ..abandoned });
        assert_eq!(key_answer(Some(abandoned)), KeyAnswer::Foreign);
        assert_eq!(key_answer(Some(retry)), KeyAnswer::Gone);
        assert_eq!(key_answer(None), KeyAnswer::Open);
        assert!(release_stands(false, true) && !release_stands(true, true));
    }
}
