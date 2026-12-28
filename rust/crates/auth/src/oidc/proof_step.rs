//! What the answers of a provider prove about an access token, and for how long.
//!
//! A token proves an account only where the provider says that it is active, and names this issuer, the client that asked and this
//! audience. Signed claims and the answer about the user must say the same. The Verus area `provider_proof` proves this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_scalar::lex;

/// What one answer says of a token. A part that is absent, empty or no text says nothing.
#[derive(Clone, Copy)]
pub struct Said<'a> {
    pub issuer: Option<&'a [u8]>,
    pub client: Option<&'a [u8]>,
    pub subject: Option<&'a [u8]>,
    /// Whether the token is for this audience.
    pub for_us: bool,
}

/// Whose word counts, and which client asked for the token.
#[derive(Clone, Copy)]
pub struct Asked<'a> {
    pub issuer: &'a [u8],
    pub client: &'a [u8],
}

/// The times of a token in microseconds, as the provider states them.
#[derive(Clone, Copy)]
pub struct Times {
    pub not_before: Option<i64>,
    pub issued: Option<i64>,
    pub expires: Option<i64>,
}

/// How long a token still proves its account.
#[derive(Clone, Copy)]
pub enum Left {
    /// It is not valid yet, or was issued later than now.
    Refused,
    /// The provider states no time, so the bound of the exchange holds.
    Unstated,
    /// At most this many microseconds.
    AtMost(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn states(text: Option<&[u8]>, wanted: Seq<u8>) -> bool {
    match text { Some(text) => text@ == wanted, None => false }
}

pub open spec fn is_ours(said: Said, asked: Asked) -> bool {
    states(said.issuer, asked.issuer@) && states(said.client, asked.client@) && said.for_us
}

pub open spec fn later(time: Option<i64>, now: i64) -> bool {
    match time { Some(time) => time > now, None => false }
}

pub open spec fn until(end: int, now: int) -> int { if end > now { end - now } else { 0 } }

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == states(text, wanted@)))]
pub fn is_text(text: Option<&[u8]>, wanted: &[u8]) -> bool {
    match text {
        Some(text) => matches!(lex::compare(text, wanted), Ordering::Equal),
        None => false,
    }
}

/// A required JSON string must have at least one byte. Preserve its exact spelling.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match field {
        Some(text) => if vstd::utf8::encode_utf8(text@).len() > 0 { Some(text) } else { None },
        None => None,
    },
))]
pub fn required_text(field: Option<&str>) -> Option<&str> {
    match field {
        Some(text) if !text.as_bytes().is_empty() => Some(text),
        _ => None,
    }
}

/// A subject identifies a grant only within the configured issuer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if issuer@ == configured@ { Some(subject) } else { None },
))]
pub fn grant_subject<T>(issuer: &[u8], configured: &[u8], subject: T) -> Option<T> {
    if is_text(Some(issuer), configured) { Some(subject) } else { None }
}

/// Replaying the same access token must never start a fresh proof lifetime.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> repeated,
        !repeated ==> out == Some(candidate),
))]
pub fn renewal_candidate<T>(repeated: bool, candidate: T) -> Option<T> {
    if repeated { None } else { Some(candidate) }
}

/// An exchange must supply a positive lifetime. The caller checks that the deadline fits its clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> seconds is None || seconds == Some(0),
        out matches Some(n) ==> n > 0 && seconds == Some(n),
))]
pub fn lifetime(seconds: Option<u64>) -> Option<u64> {
    match seconds {
        Some(0) | None => None,
        Some(n) => Some(n),
    }
}

/// A returned refresh secret supersedes the old one. Omission preserves whatever the grant retained.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if returned is Some { returned } else { retained },
))]
pub fn refresh_secret<T>(returned: Option<T>, retained: Option<T>) -> Option<T> {
    match returned {
        Some(secret) => Some(secret),
        None => retained,
    }
}

/// Only a proof for the original subject can replace the token of a live login.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if verified@ == subject@ { Some(candidate) } else { None },
))]
pub fn renewed<T>(verified: &[u8], subject: &[u8], candidate: T) -> Option<T> {
    if is_text(Some(verified), subject) { Some(candidate) } else { None }
}

/// A non-text member invalidates the entire audience, even after a match.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() == member.is_none(),
        out == Some(true) <==> (member.is_some() && (found || states(member, expected@))),
))]
pub fn audience_member(found: bool, member: Option<&[u8]>, expected: &[u8]) -> Option<bool> {
    match member {
        None => None,
        Some(text) => Some(found || is_text(Some(text), expected)),
    }
}

/// Whether the provider vouches for a token: it answered, the token is active, and it is this issuer's, this client's and for
/// this audience.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (answered && active && is_ours(said, asked))))]
pub fn vouched(answered: bool, active: bool, said: Said<'_>, asked: Asked<'_>) -> bool {
    answered && active && is_text(said.issuer, asked.issuer) && is_text(said.client, asked.client) && said.for_us
}

/// Whether the signed claims of a token say the same of it as the provider's answer, and state when it was issued and ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (times.issued is Some && times.expires is Some
        && is_ours(said, asked) && states(said.subject, subject@)),
))]
pub fn claims_agree(times: Times, said: Said<'_>, asked: Asked<'_>, subject: &[u8]) -> bool {
    times.issued.is_some() && times.expires.is_some()
        && is_text(said.issuer, asked.issuer) && is_text(said.client, asked.client)
        && said.for_us && is_text(said.subject, subject)
}

/// Whether the provider's answer about the user is about this subject and for this audience.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (answered && said.for_us && states(said.subject, subject@)),
))]
pub fn user_agrees(answered: bool, said: Said<'_>, subject: &[u8]) -> bool {
    answered && said.for_us && is_text(said.subject, subject)
}

/// The microseconds from `now` to `end`, or none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == until(end as int, now as int)))]
fn time_until(end: i64, now: i64) -> u64 {
    if end > now { (end as i128 - now as i128) as u64 } else { 0 }
}

/// How long a token still proves its account at `now`, by the times that the provider states: not past its end, and not longer
/// than `most` after it was issued.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Refused <==> later(times.not_before, now) || later(times.issued, now),
        out is Unstated <==> !later(times.not_before, now) && times.issued is None && times.expires is None,
        out matches Left::AtMost(left) ==> {
            &&& (times.expires matches Some(end) ==> left as int <= until(end as int, now as int))
            &&& (times.issued matches Some(start) ==> left as int <= until(start as int + most as int, now as int))
            &&& {
                ||| (times.expires matches Some(end) && left as int == until(end as int, now as int))
                ||| (times.issued matches Some(start) && left as int == until(start as int + most as int, now as int))
            }
        },
))]
pub fn time_left(now: i64, times: Times, most: u64) -> Left {
    if let Some(start) = times.not_before {
        if start > now {
            return Left::Refused;
        }
    }
    let of_age = match times.issued {
        Some(issued) => {
            if issued > now {
                return Left::Refused;
            }
            let age = time_until(now, issued);
            Some(if most > age { most - age } else { 0 })
        }
        None => None,
    };
    let of_end = match times.expires {
        Some(end) => Some(time_until(end, now)),
        None => None,
    };
    match (of_age, of_end) {
        (Some(age), Some(end)) => Left::AtMost(if age < end { age } else { end }),
        (Some(left), None) | (None, Some(left)) => Left::AtMost(left),
        (None, None) => Left::Unstated,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn required_text_and_grant_subject_preserve_exact_spelling() {
        assert_eq!(required_text(None), None);
        assert_eq!(required_text(Some("")), None);
        assert_eq!(required_text(Some(" é ")), Some(" é "));
        assert_eq!(grant_subject(b"issuer", b"issuer", "alice"), Some("alice"));
        assert_eq!(grant_subject(b"issuer/", b"issuer", "alice"), None);
    }

    #[test]
    fn only_a_dated_proof_for_the_original_subject_can_renew() {
        assert_eq!(renewal_candidate(true, 42), None);
        assert_eq!(renewal_candidate(false, 42), Some(42));
        let asked = Asked { issuer: b"issuer", client: b"client" };
        let said = Said { issuer: Some(asked.issuer), client: Some(asked.client), subject: Some(b"alice"), for_us: true };
        let times = Times { not_before: None, issued: Some(1), expires: Some(2) };
        assert!(claims_agree(times, said, asked, b"alice"));
        assert!(!claims_agree(Times { issued: None, ..times }, said, asked, b"alice"));
        assert!(!claims_agree(Times { expires: None, ..times }, said, asked, b"alice"));
        assert_eq!(renewed(b"alice", b"alice", 42), Some(42));
        assert_eq!(renewed(b"alice2", b"alice", 42), None);
    }

    #[test]
    fn exchange_requires_lifetime_and_prefers_rotated_secrets() {
        assert_eq!(lifetime(None), None);
        assert_eq!(lifetime(Some(0)), None);
        assert_eq!(lifetime(Some(1)), Some(1));
        assert_eq!(refresh_secret(Some(2), Some(1)), Some(2));
        assert_eq!(refresh_secret(None, Some(1)), Some(1));
        assert_eq!(refresh_secret::<u8>(None, None), None);
    }

    fn left(not_before: Option<i64>, issued: Option<i64>, expires: Option<i64>) -> Option<u64> {
        match time_left(100, Times { not_before, issued, expires }, 50) {
            Left::Refused => None,
            Left::Unstated => Some(u64::MAX),
            Left::AtMost(left) => Some(left),
        }
    }

    #[test]
    fn a_token_ends_with_the_earlier_of_its_end_and_its_age() {
        assert_eq!(left(None, None, None), Some(u64::MAX));
        assert_eq!(left(None, Some(90), Some(500)), Some(40));
        assert_eq!(left(None, Some(90), Some(120)), Some(20));
        assert_eq!(left(None, Some(10), None), Some(0));
        assert_eq!(left(None, None, Some(100)), Some(0));
        assert_eq!(left(Some(101), None, Some(500)), None);
        assert_eq!(left(None, Some(101), Some(500)), None);
        assert_eq!(left(None, Some(i64::MIN), Some(i64::MAX)), Some(0));
    }
}
