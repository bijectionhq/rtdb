//! How long a storage credential is used, and when an old one may stand in for a refresh that failed.
//!
//! All instants are microseconds since the Unix epoch. Verus area `credential_life`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CredentialLifetime {
    Unbounded,
    /// The credential ends at this instant.
    ExpiresAt(i64),
    /// The credential states no end. Its source is read again at this instant, and the old one is not used after it.
    ReadAgainAt(i64),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The instant from which the credential must not be used.
pub(crate) open spec fn end_of(life: CredentialLifetime) -> Option<i64> {
    match life {
        CredentialLifetime::Unbounded => None,
        CredentialLifetime::ExpiresAt(end) | CredentialLifetime::ReadAgainAt(end) => Some(end),
    }
}

}

/// Whether the cached credential serves at `now` without a refresh. One that expires is replaced `margin` before its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match life {
    CredentialLifetime::Unbounded => true,
    CredentialLifetime::ExpiresAt(end) => now + margin < end,
    CredentialLifetime::ReadAgainAt(end) => now < end,
}))]
pub(super) fn reuses(life: CredentialLifetime, now: i64, margin: u64) -> bool {
    match life {
        CredentialLifetime::Unbounded => true,
        CredentialLifetime::ExpiresAt(end) => now as i128 + (margin as i128) < end as i128,
        CredentialLifetime::ReadAgainAt(end) => now < end,
    }
}

/// Whether the cached credential serves after a refresh that failed. The source must have been out of reach, and not have
/// answered with a refusal, and the credential must state an end that is still ahead.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (out_of_reach && (life matches CredentialLifetime::ExpiresAt(end) && now < end)),
))]
pub(super) fn stands_in(life: CredentialLifetime, out_of_reach: bool, now: i64) -> bool {
    match life {
        CredentialLifetime::ExpiresAt(end) => out_of_reach && now < end,
        CredentialLifetime::Unbounded | CredentialLifetime::ReadAgainAt(_) => false,
    }
}

/// The life of a credential read from a file at `now`: up to the end in seconds that the file states, or else for `ttl`.
/// `None` where that is over or outside the clock's range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ({
        let end = match stated { Some(seconds) => seconds * 1_000_000, None => now + ttl };
        &&& out is Some <==> now < end <= i64::MAX
        &&& out matches Some(life) ==> end_of(life) == Some(end as i64) && (life is ExpiresAt <==> stated is Some)
    }),
))]
pub(super) fn of_file(stated: Option<u64>, now: i64, ttl: u64) -> Option<CredentialLifetime> {
    let end = match stated {
        Some(seconds) => seconds as i128 * 1_000_000,
        None => now as i128 + ttl as i128,
    };
    if end <= now as i128 || end > i64::MAX as i128 { return None; }
    Some(if stated.is_some() { CredentialLifetime::ExpiresAt(end as i64) } else { CredentialLifetime::ReadAgainAt(end as i64) })
}

/// The instant from which the credential must not be used.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == end_of(life)))]
pub(super) fn end(life: CredentialLifetime) -> Option<i64> {
    match life {
        CredentialLifetime::Unbounded => None,
        CredentialLifetime::ExpiresAt(end) | CredentialLifetime::ReadAgainAt(end) => Some(end),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_credential_without_a_stated_end_never_stands_in_for_a_failed_refresh() {
        assert!(stands_in(CredentialLifetime::ExpiresAt(2), true, 1));
        assert!(!stands_in(CredentialLifetime::ExpiresAt(2), false, 1));
        assert!(!stands_in(CredentialLifetime::ReadAgainAt(2), true, 1));
        assert!(!stands_in(CredentialLifetime::ExpiresAt(2), true, 2));
    }

    #[test]
    fn a_file_with_an_end_outside_the_clock_gives_no_credential() {
        assert_eq!(of_file(Some(2), 1_000_000, 0), Some(CredentialLifetime::ExpiresAt(2_000_000)));
        assert_eq!(of_file(None, 1, 1), Some(CredentialLifetime::ReadAgainAt(2)));
        for (stated, now, ttl) in [(Some(u64::MAX), 0, 0), (Some(1), 1_000_000, 0), (None, i64::MAX, 1)] {
            assert_eq!(of_file(stated, now, ttl), None);
        }
    }

    #[test]
    fn a_credential_is_replaced_before_it_ends() {
        assert!(reuses(CredentialLifetime::ExpiresAt(12), 1, 10));
        assert!(!reuses(CredentialLifetime::ExpiresAt(11), 1, 10));
        assert!(!reuses(CredentialLifetime::ExpiresAt(i64::MAX), i64::MAX, 0));
        assert!(!reuses(CredentialLifetime::ReadAgainAt(1), 1, 0));
    }
}
