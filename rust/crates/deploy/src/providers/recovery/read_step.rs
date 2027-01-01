//! What a read of a lost cell's history proves, and how long the session for it lasts.
//!
//! An object is told as missing only where the store said so. S3 answers `403` for an absent key to a reader without the right
//! to list, so a refusal alone says nothing, and the listing of the name decides.
//! Verus area `declared_loss_read`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an error of a read says about the object.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Unread {
    Missing,
    Denied,
    Unavailable,
}

/// The first page of a listing of the names that begin with the one that was read, one name at the most.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum FirstName {
    /// The page has no name, and `more` pages follow or not.
    None { more: bool },
    /// One name. It `begins` with the one that was read, and is `equal` to it.
    One { begins: bool, equal: bool },
    /// More names than were asked for.
    Several,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Missing <==> status == Some(404u16) && no_such_key,
    out is Denied <==> status == Some(403u16),
))]
pub(super) fn unread(status: Option<u16>, no_such_key: bool) -> Unread {
    match status {
        Some(404) if no_such_key => Unread::Missing,
        Some(403) => Unread::Denied,
        _ => Unread::Unavailable,
    }
}

/// Whether the listing shows the name, or `None` where the page doesn't establish it. Names come in order, so the name itself
/// comes before every longer one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(true) <==> (first matches FirstName::One { begins, equal } && begins && equal),
    out == Some(false) <==> (first matches FirstName::None { more } && !more) || (first matches FirstName::One { begins, equal } && begins && !equal),
))]
pub(super) fn listed(first: FirstName) -> Option<bool> {
    match first {
        FirstName::One { begins: true, equal } => Some(equal),
        FirstName::None { more: false } => Some(false),
        FirstName::One { begins: false, .. } | FirstName::None { more: true } | FirstName::Several => None,
    }
}

/// The length in seconds of a session that reads until `ends_at`, or `None` where less than a second is left. STS gives no
/// session shorter than 15 minutes. The session's own policy ends it at `ends_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> ends_at - now < 1_000_000,
    out matches Some(seconds) ==> 900 <= seconds <= 3_600
        && (900 < seconds ==> seconds * 1_000_000 <= ends_at - now)
        && (seconds < 3_600 ==> ends_at - now < (seconds + 1) * 1_000_000),
))]
pub(super) fn session_seconds(ends_at: i64, now: i64) -> Option<i32> {
    if ends_at <= now { return None; }
    let left = (ends_at as i128 - now as i128) as u64 / 1_000_000;
    if left == 0 { None } else if left <= 900 { Some(900) } else if left >= 3_600 { Some(3_600) } else { Some(left as i32) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_session_lasts_no_longer_than_the_cut_and_no_shorter_than_sts_gives() {
        for (left, expected) in [
            (-1, None), (999_999, None), (1_000_000, Some(900)), (901_500_000, Some(901)), (i64::MAX, Some(3_600)),
        ] {
            assert_eq!(session_seconds(left, 0), expected, "{left}");
        }
        assert_eq!(session_seconds(i64::MAX, i64::MIN), Some(3_600));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reason is Denied,
))]
pub(super) fn needs_listing(reason: Unread) -> bool {
    matches!(reason, Unread::Denied)
}
