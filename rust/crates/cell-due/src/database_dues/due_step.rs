//! When a due that waits comes, which database a request's dues follow, and which pool takes them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What names the pool of a database that has no route.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PoolSource {
    /// The pool that holds the head.
    Holder,
    /// The pool that the caller gave for a database that is being born.
    Caller,
    Nobody,
}

#[cfg(verus_keep_ghost)]
verus! {

/// There is a due, and each one follows `database`.
pub open spec fn all_follow(followed: Seq<Option<u128>>, database: u128) -> bool {
    followed.len() > 0 && forall|i: int| 0 <= i < followed.len() ==> #[trigger] followed[i] == Some(database)
}

/// The time that a clock can state nearest to `at`.
pub open spec fn stated(at: int) -> int {
    if at > i64::MAX { i64::MAX as int } else if at < i64::MIN { i64::MIN as int } else { at }
}

}

/// When a due that waits for `delay` from `now` comes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == stated(now as int + delay as int)))]
pub(super) fn due_at(now: i64, delay: i64) -> i64 {
    let at = now as i128 + delay as i128;
    if at > i64::MAX as i128 { i64::MAX } else if at < i64::MIN as i128 { i64::MIN } else { at as i64 }
}

/// Whether a due follows `database`. One that follows none agrees with no database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> followed == Some(database)))]
pub(super) fn follows(followed: Option<u128>, database: u128) -> bool {
    match followed {
        Some(followed) => followed == database,
        None => false,
    }
}

/// The one database that all dues of a request follow.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(database) ==> all_follow(followed@, database),
    out is None ==> forall|database: u128| !#[trigger] all_follow(followed@, database),
))]
pub(super) fn one_followed(followed: &[Option<u128>]) -> Option<u128> {
    if followed.is_empty() { return None; }
    let Some(database) = followed[0] else { return None };
    let mut at = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at <= followed@.len(),
            followed@[0] == Some(database),
            forall|i: int| 0 <= i < at ==> #[trigger] followed@[i] == Some(database),
        decreases followed@.len() - at,
    ))]
    while at < followed.len() {
        if !follows(followed[at], database) { return None; }
        at += 1;
    }
    Some(database)
}

/// The pool that holds the head goes before the one that the caller gave, which may have been true only at the birth.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Holder <==> held,
    out is Caller <==> !held && given,
))]
pub(super) fn pool_source(held: bool, given: bool) -> PoolSource {
    if held { PoolSource::Holder } else if given { PoolSource::Caller } else { PoolSource::Nobody }
}
