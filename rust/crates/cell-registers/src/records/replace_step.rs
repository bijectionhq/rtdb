//! Which record may stand after the one that a register holds, and which receipt key is still admitted.
//! Verus area `record_replace`.

#![allow(unexpected_cfgs)]

use rtdb_store::register::Ruling;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a pool's name says, with each database by its number.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum NameState {
    Bound(u128),
    Dropped(u128),
    /// `here` says that the record names the pool that keeps it.
    Moved { db: u128, here: bool },
    Retiring(u128),
}

#[cfg(verus_keep_ghost)]
verus! {

impl NameState {
    pub(crate) open spec fn names(self) -> u128 {
        match self {
            Self::Bound(db) | Self::Dropped(db) | Self::Moved { db, .. } | Self::Retiring(db) => db,
        }
    }
}

/// What may stand after `held`.
pub(crate) open spec fn follows(held: Option<NameState>, next: NameState) -> bool {
    match held {
        None => next is Bound,
        Some(NameState::Bound(db)) => match next {
            NameState::Bound(other) => other != db,
            NameState::Dropped(same) | NameState::Retiring(same) => same == db,
            NameState::Moved { db: same, here } => same == db && !here,
        },
        Some(NameState::Dropped(db)) => match next {
            NameState::Bound(other) => other != db,
            NameState::Retiring(same) => same == db,
            _ => false,
        },
        Some(NameState::Moved { db, .. }) => match next {
            NameState::Bound(_) => true,
            NameState::Retiring(same) => same == db,
            _ => false,
        },
        Some(NameState::Retiring(_)) => false,
    }
}

/// Whether a receipt of this time is neither forgotten nor too far ahead.
// lean-link: record_replace = RTDB.Cell.ReceiptRace.checks
pub(crate) open spec fn admitted(issued: i64, now: i64, skew: i64, expired_through: i64) -> bool {
    expired_through < issued && issued <= now + skew
}

}

/// Whether `next` may replace `held` on a name of a pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == follows(held, next)))]
pub(crate) fn may_follow(held: Option<NameState>, next: NameState) -> bool {
    match (held, next) {
        (None, NameState::Bound(_)) => true,
        (Some(NameState::Bound(was)), NameState::Bound(db)) => was != db,
        (Some(NameState::Dropped(was)), NameState::Bound(db)) => was != db,
        (Some(NameState::Moved { .. }), NameState::Bound(_)) => true,
        (Some(NameState::Bound(was)), NameState::Dropped(db)) => was == db,
        (Some(NameState::Bound(was)), NameState::Moved { db, here }) => was == db && !here,
        (Some(NameState::Bound(was)), NameState::Retiring(db)) => was == db,
        (Some(NameState::Dropped(was)), NameState::Retiring(db)) => was == db,
        (Some(NameState::Moved { db: was, .. }), NameState::Retiring(db)) => was == db,
        _ => false,
    }
}

/// The kept seal of a park differs from the new one and is of its writer epoch or a later one.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct NewerPark;

/// Rules over the seal of a park, by the writer epochs. `same` says that the kept seal is the new one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    held is None ==> out == Ruling::<u64, NewerPark>::Write(epoch),
    out is Keep <==> held is Some && same,
    out matches Ruling::Write(written) ==> written == epoch && (held matches Some(held) ==> held < epoch),
    out is Refuse ==> (held matches Some(held) && !same && held >= epoch),
))]
pub(crate) fn parking(held: Option<u64>, same: bool, epoch: u64) -> Ruling<u64, NewerPark> {
    match held {
        None => Ruling::Write(epoch),
        Some(held) => if same {
            Ruling::Keep
        } else if held >= epoch {
            Ruling::Refuse(NewerPark)
        } else {
            Ruling::Write(epoch)
        },
    }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum KeyTime {
    Admitted,
    /// Its receipt may be forgotten, so nothing tells whether the order ran.
    Expired,
    /// It lies further ahead of the clock than a clock may differ.
    Ahead,
}

/// Judges the time in a receipt key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Admitted <==> admitted(issued, now, skew, expired_through),
    out is Expired <==> issued <= expired_through,
    out is Ahead <==> expired_through < issued && now + skew < issued,
))]
pub(crate) fn key_time(issued: i64, now: i64, skew: i64, expired_through: i64) -> KeyTime {
    if issued <= expired_through {
        KeyTime::Expired
    } else if issued as i128 > now as i128 + skew as i128 {
        KeyTime::Ahead
    } else {
        KeyTime::Admitted
    }
}

/// The head version that an End follows. No End is the first version, and none follows version zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> end_version > 1,
    out matches Some(predecessor) ==> predecessor + 1 == end_version && predecessor > 0,
))]
pub(crate) fn before_end(end_version: u64) -> Option<u64> {
    if end_version > 1 { Some(end_version - 1) } else { None }
}

/// A listed key outside the expected prefix provides no evidence of a version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match separated {
    Some(found) => !found,
    None => true,
}))]
// lean-link: record_replace = RTDB.Cell.Receipts.refuseEvidence
pub(crate) fn legacy_evidence(separated: Option<bool>) -> bool {
    match separated {
        Some(has_separator) => !has_separator,
        None => true,
    }
}

/// How activation handles the issue time parsed from the receipt key.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: record_replace
pub(crate) enum Probe {
    Tell,
    Skip,
    Read(i64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match issued {
    None => Probe::Tell,
    Some(stamp) => if stamp <= through { Probe::Skip } else { Probe::Read(stamp) },
}))]
// lean-link: record_replace = RTDB.Cell.Receipts.inspectKey
pub(crate) fn inspect_key(issued: Option<i64>, through: i64) -> Probe {
    match issued {
        None => Probe::Tell,
        Some(stamp) => if stamp > through { Probe::Read(stamp) } else { Probe::Skip },
    }
}

/// A terminal receipt must name an End whose evidence could actually be read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match version {
    None => true,
    Some(end_at) => end_at <= 1,
}))]
// lean-link: record_replace = RTDB.Cell.Receipts.missingPredecessor
pub(crate) fn legacy_terminal(version: Option<u64>) -> bool {
    match version {
        Some(end_at) => before_end(end_at).is_none(),
        None => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn activation_reads_only_unexpired_receipts_and_requires_a_positive_predecessor() {
        assert!(legacy_evidence(None));
        assert!(legacy_evidence(Some(false)));
        assert!(!legacy_evidence(Some(true)));
        assert_eq!(inspect_key(None, i64::MIN), Probe::Tell);
        assert_eq!(inspect_key(Some(8), 8), Probe::Skip);
        assert_eq!(inspect_key(Some(9), 8), Probe::Read(9));
        assert_eq!(inspect_key(Some(i64::MAX), i64::MIN), Probe::Read(i64::MAX));
        assert!(legacy_terminal(None));
        assert!(legacy_terminal(Some(0)));
        assert!(legacy_terminal(Some(1)));
        assert!(!legacy_terminal(Some(2)));
        assert!(!legacy_terminal(Some(u64::MAX)));
    }

    #[test]
    fn expiry_precedes_skew_and_the_skew_limit_is_inclusive() {
        assert!(matches!(key_time(11, 5, 5, 11), KeyTime::Expired));
        assert!(matches!(key_time(11, 5, 5, 9), KeyTime::Ahead));
        assert!(matches!(key_time(10, 5, 5, 9), KeyTime::Admitted));
        assert!(matches!(key_time(i64::MAX, i64::MAX, 1, 0), KeyTime::Admitted));
    }
}
