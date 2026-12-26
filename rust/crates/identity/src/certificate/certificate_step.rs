//! What a certificate must be before its names and its time count.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who issued a certificate.
#[derive(Clone, Copy)]
pub(super) enum Issuer {
    /// One of our own, whose certificates carry no name that we do not know.
    Ours,
    /// A customer's, whose certificates can carry names for other programs.
    Customer,
}

/// Why the alternative names of a certificate are not taken.
#[derive(Clone, Copy)]
pub(super) enum NameRefusal {
    Unknown,
    Unreadable,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the names of a certificate count, given whether each was understood and whether each could be read.
pub(super) open spec fn taken(issuer: Issuer, understood: bool, readable: bool) -> bool {
    match issuer {
        Issuer::Ours => understood,
        Issuer::Customer => readable,
    }
}

}

/// Whether nothing stands behind the certificate in the bytes that were given for one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rest == 0))]
pub(super) fn is_whole(rest: usize) -> bool {
    rest == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> taken(issuer, understood, readable),
        out matches Some(refusal) ==> (refusal is Unknown <==> issuer is Ours),
))]
pub(super) fn name_refusal(issuer: Issuer, understood: bool, readable: bool) -> Option<NameRefusal> {
    match issuer {
        Issuer::Ours => if understood { None } else { Some(NameRefusal::Unknown) },
        Issuer::Customer => if readable { None } else { Some(NameRefusal::Unreadable) },
    }
}

/// The seconds since 1970 of a bound of a certificate, or `None` where it is before.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(since) => since == seconds,
        None => seconds < 0,
    },
))]
pub(super) fn since_epoch(seconds: i64) -> Option<u64> {
    if seconds < 0 { None } else { Some(seconds as u64) }
}

/// Both bounds of a certificate, or `None` where one of them is before 1970.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(bounds) => bounds.0 == not_before && bounds.1 == not_after,
        None => not_before < 0 || not_after < 0,
    },
))]
pub(super) fn bounds_since_epoch(not_before: i64, not_after: i64) -> Option<(u64, u64)> {
    match (since_epoch(not_before), since_epoch(not_after)) {
        (Some(from), Some(until)) => Some((from, until)),
        _ => None,
    }
}
