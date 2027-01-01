//! Due ownership, follow-up envelopes and per-key timer reduction.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Evidence<R, F> {
    Review(u64),
    Retire,
    Rewrite(R),
    Destroy(F),
}

pub(crate) enum Owed {
    Review(u64),
    Retire,
    Rewrite,
    Destroy,
}

pub(crate) enum Deadline {
    Immediate,
    Scheduled(i64),
    Reclaim(Option<i64>),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) closed spec fn home_scope(owner: u32, home: u32, erase: u64) -> bool {
    owner == home && erase == 0
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        rewrite matches Some(owner) ==> out == owner,
        rewrite is None ==> out == database,
))]
pub(crate) fn issuer<T>(database: T, rewrite: Option<T>) -> T {
    match rewrite {
        Some(owner) => owner,
        None => database,
    }
}

/// The database that owns the due followed by the other participant named in its evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        rewrite ==> out == (member, issuer),
        !rewrite ==> out == (issuer, member),
))]
pub(crate) fn follow_up_pair<T>(issuer: T, member: T, rewrite: bool) -> (T, T) {
    if rewrite { (member, issuer) } else { (issuer, member) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        evidence matches Evidence::Review(turn) ==> out == (Owed::Review(turn), None, None),
        evidence is Retire ==> out == (Owed::Retire, None, None),
        evidence matches Evidence::Rewrite(r) ==> out == (Owed::Rewrite, Some(r), None),
        evidence matches Evidence::Destroy(f) ==> out == (Owed::Destroy, None, Some(f)),
))]
pub(crate) fn evidence_fields<R, F>(evidence: Evidence<R, F>) -> (Owed, Option<R>, Option<F>) {
    match evidence {
        Evidence::Review(turn) => (Owed::Review(turn), None, None),
        Evidence::Retire => (Owed::Retire, None, None),
        Evidence::Rewrite(r) => (Owed::Rewrite, Some(r), None),
        Evidence::Destroy(f) => (Owed::Destroy, None, Some(f)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (home_scope(owner, home, erase)),
))]
pub(crate) fn hold_close_scope(owner: u32, home: u32, erase: u64) -> bool {
    owner == home && erase == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        deadline is Immediate ==> out is None,
        deadline matches Deadline::Scheduled(time) ==> out == Some(time),
        deadline matches Deadline::Reclaim(due) ==> out == due,
))]
pub(crate) fn firing_time(deadline: Deadline) -> Option<i64> {
    match deadline {
        Deadline::Immediate => None,
        Deadline::Scheduled(time) => Some(time),
        Deadline::Reclaim(due) => due,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires current matches Some(first) ==> call_requires(join, (first, incoming)),
    ensures
        current is None ==> out == incoming,
        current matches Some(first) ==> call_ensures(join, (first, incoming), out),
))]
pub(crate) fn merge_entry<T, F: FnOnce(T, T) -> T>(current: Option<T>, incoming: T, join: F) -> T {
    match current {
        None => incoming,
        Some(first) => join(first, incoming),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (pool_job || archive_review),
))]
pub(crate) const fn pool_level(pool_job: bool, archive_review: bool) -> bool {
    pool_job || archive_review
}

/// The epoch occupies the high word so it takes precedence over every revision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >> 64 == writer_epoch as u128,
        out & 0xffff_ffff_ffff_ffffu128 == head_version as u128,
))]
pub(super) const fn report_rank(writer_epoch: u64, head_version: u64) -> u128 {
    let rank = ((writer_epoch as u128) << 64) | head_version as u128;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((((writer_epoch as u128) << 64) | head_version as u128) >> 64
            == writer_epoch as u128) by (bit_vector);
        assert((((writer_epoch as u128) << 64) | head_version as u128) & 0xffff_ffff_ffff_ffffu128
            == head_version as u128) by (bit_vector);
    }
    rank
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (seal is None),
))]
pub(crate) const fn cover(seal: Option<u64>) -> bool {
    seal.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == if sealed { Some(lsn) } else { None },
))]
pub(crate) const fn seal_position(sealed: bool, lsn: u64) -> Option<u64> {
    if sealed { Some(lsn) } else { None }
}
