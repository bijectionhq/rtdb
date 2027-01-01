//! What a caller hears of a database that it may not read, or that does not serve it here. Verus area `database_address`.
//!
//! An id that no database has and one of another tenant get the same answer, so nobody learns from an id alone that a
//! database exists, ended or moved.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the check of a capability on a database ended.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Confirmed {
    Admitted,
    /// The audience or the grant does not admit the caller.
    Refused,
    /// A register could not be read.
    Unread,
}

/// Whether the caller hears of the database by the rule for one that does not serve it here. A register that could not be
/// read refuses nobody, and the caller gets that error.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (confirmed is Refused)))]
pub(super) fn asks_elsewhere(confirmed: Confirmed) -> bool {
    match confirmed {
        Confirmed::Refused => true,
        Confirmed::Admitted | Confirmed::Unread => false,
    }
}

/// Why the registers bind an id to nothing that the caller may read.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Unbound {
    /// No database has the id, its audience does not hold the caller, or nothing tells how it ended.
    Unknown,
    /// The audience holds the caller, and its grant says nothing of the name that the database was born with.
    Ungranted,
    /// A database that the caller may read ended, moved or is under way.
    Known,
}

/// Whether the caller is told what became of the database. Otherwise it hears that nothing is known of the id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (unbound is Known)))]
pub(super) fn tells(unbound: Unbound) -> bool {
    match unbound {
        Unbound::Known => true,
        Unbound::Unknown | Unbound::Ungranted => false,
    }
}

/// What a capability is told of the pool that serves a database which it may read.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PoolTold {
    /// Its name and route generation.
    Named,
    /// Only that it lies outside the ceiling, so that the caller can ask for a wider one.
    OutsideCeiling,
}

/// A pool is named only to a caller whose ceiling covers it. `ceiling` is absent for a configured account, whose grants name
/// databases and no pools.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Named <==> ceiling !== Some(false)))]
pub(super) fn pool_told(ceiling: Option<bool>) -> PoolTold {
    match ceiling {
        Some(false) => PoolTold::OutsideCeiling,
        None | Some(true) => PoolTold::Named,
    }
}

/// How the grants of a configured account answer for the name of a database.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum NameGrant {
    /// The database has no name that a grant could hold.
    Unnamed,
    Covered,
    /// No grant names the database.
    Ungranted,
    /// A grant names it and does not reach as far as the question, or the grants could not be judged.
    Refused,
}

/// Whether a grant names the database. `None` tells the caller the refusal itself: a refusal for a name that no grant holds
/// would show that the id has a database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (match grant {
    NameGrant::Covered => Some(true),
    NameGrant::Unnamed | NameGrant::Ungranted => Some(false),
    NameGrant::Refused => None,
})))]
pub(super) fn names(grant: NameGrant) -> Option<bool> {
    match grant {
        NameGrant::Covered => Some(true),
        NameGrant::Unnamed | NameGrant::Ungranted => Some(false),
        NameGrant::Refused => None,
    }
}

/// After authorization of the requested name, an explicit birth name must agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (agrees != Some(false))))]
pub(super) fn configured_birth(agrees: Option<bool>) -> bool {
    match agrees {
        Some(false) => false,
        Some(true) | None => true,
    }
}

/// A lost database redirects to the successor, but the shared prefix belongs to the predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == successor,
    out.1 == (match surviving {
        Some(cut) => Some((predecessor, cut)),
        None => None,
    }),
))]
pub(super) fn lost_rescope<D, C>(predecessor: D, successor: D, surviving: Option<C>) -> (D, Option<(D, C)>) {
    let prefix = match surviving {
        Some(cut) => Some((predecessor, cut)),
        None => None,
    };
    (successor, prefix)
}

/// Convert the control record's signed milliseconds to the nearest representable microsecond.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    millis * 1_000 < i64::MIN ==> out == i64::MIN,
    millis * 1_000 > i64::MAX ==> out == i64::MAX,
    i64::MIN <= millis * 1_000 <= i64::MAX ==> out == millis * 1_000,
))]
pub(super) fn end_micros(millis: i64) -> i64 {
    let micros = (millis as i128) * 1_000;
    if micros < i64::MIN as i128 { return i64::MIN; }
    if micros > i64::MAX as i128 { return i64::MAX; }
    micros as i64
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_mismatch_refuses_only_an_explicit_birth_name() {
        assert!(configured_birth(None));
        assert!(configured_birth(Some(true)));
        assert!(!configured_birth(Some(false)));
    }

    #[test]
    fn a_recorded_end_saturates_at_both_limits() {
        for ms in [i64::MIN, i64::MIN / 1_000, -1, 0, 1, i64::MAX / 1_000, i64::MAX] {
            assert_eq!(end_micros(ms), ms.saturating_mul(1_000));
        }
    }
}

/// Only the absence of a grant hides the database. A failed authorization remains an error.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match judged {
        None => out == Ok::<bool, E>(false),
        Some(Ok(_)) => out == Ok::<bool, E>(true),
        Some(Err((missing, error))) => out == if missing { Ok::<bool, E>(false) } else { Err::<bool, E>(error) },
    },
))]
pub(super) fn granted_name<T, E>(judged: Option<Result<T, (bool, E)>>) -> Result<bool, E> {
    let grant = match &judged {
        None => NameGrant::Unnamed,
        Some(Ok(_)) => NameGrant::Covered,
        Some(Err((true, _))) => NameGrant::Ungranted,
        Some(Err((false, _))) => NameGrant::Refused,
    };
    match (names(grant), judged) {
        (None, Some(Err((_, error)))) => Err(error),
        (named, _) => Ok(matches!(named, Some(true))),
    }
}

/// A fork with no point inherits only the genesis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match point { Some(cut) => cut, None => (0u64, None::<i64>) },
))]
pub(super) fn fork_floor(point: Option<(u64, Option<i64>)>) -> (u64, Option<i64>) {
    match point { Some(cut) => cut, None => (0, None) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn unavailable_name_is_distinct_from_ungranted() {
    assert_eq!(granted_name::<(), _>(Some(Err((true, 3)))), Ok(false));
    assert_eq!(granted_name::<(), _>(Some(Err((false, 3)))), Err(3));
    assert_eq!(fork_floor(None), (0, None));
    assert_eq!(fork_floor(Some((7, Some(-2)))), (7, Some(-2)));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if unknown { unspecified } else if pending { waiting } else if dropped { drop } else { ended },
))]
pub(crate) fn gone_notice<T>(unknown: bool, pending: bool, dropped: bool, unspecified: T, waiting: T, drop: T, ended: T) -> T {
    if unknown { unspecified } else if pending { waiting } else if dropped { drop } else { ended }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn plain_notices_distinguish_unknown_from_ended() {
    assert_eq!(gone_notice(true, false, false, 1, 2, 3, 4), 1);
    assert_eq!(gone_notice(false, true, false, 1, 2, 3, 4), 2);
    assert_eq!(gone_notice(false, false, true, 1, 2, 3, 4), 3);
    assert_eq!(gone_notice(false, false, false, 1, 2, 3, 4), 4);
}
