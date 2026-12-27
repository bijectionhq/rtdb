//! When a token key is installed, and how a reader walks to the newest one.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an install does once it has read the number that it is to fill.
pub(super) enum Start<K> {
    Held(K),
    /// The keys are of another domain.
    Foreign,
    Create,
}

/// The newest key found so far. The walk ends at the first number without a key.
pub(super) struct Walk<K> {
    pub(super) number: u64,
    pub(super) key: K,
    pub(super) open: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The number that a walk reads next.
pub(super) open spec fn following(number: u64, open: bool) -> Option<int> {
    if open && number < u64::MAX { Some(number + 1) } else { None }
}

/// The walk after it read `next`.
pub(super) open spec fn taken<K>(walk: Walk<K>, next: u64, found: Option<K>) -> Walk<K> {
    match found {
        Some(key) => Walk { number: next, key, open: walk.open },
        None => Walk { number: walk.number, key: walk.key, open: false },
    }
}

}

/// Whether an install must be refused: it finds no key, and its keys are of another domain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !held && !same_domain))]
pub(super) fn is_foreign(held: bool, same_domain: bool) -> bool {
    !held && !same_domain
}

/// A key that is there is taken as it is, whoever asks. Only the keys of the domain make a new one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        held matches Some(key) ==> out == Start::Held(key),
        held is None && same_domain ==> out is Create,
        held is None && !same_domain ==> out is Foreign,
))]
pub(super) fn start<K>(held: Option<K>, same_domain: bool) -> Start<K> {
    if is_foreign(held.is_some(), same_domain) { return Start::Foreign; }
    match held {
        Some(key) => Start::Held(key),
        None => Start::Create,
    }
}

/// What an install answers after its write. The key that stands is the answer, also where another install wrote it. Without
/// one, the error of the write is told, or nothing where the write reported none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        installed matches Some(key) ==> out == Ok::<K, Option<E>>(key),
        installed is None && written is Ok ==> out == Err::<K, Option<E>>(None),
        installed is None ==> (written matches Err(error) ==> out == Err::<K, Option<E>>(Some(error))),
))]
pub(super) fn settled<K, E>(installed: Option<K>, written: Result<(), E>) -> Result<K, Option<E>> {
    match installed {
        Some(key) => Ok(key),
        None => match written {
            Ok(()) => Err(None),
            Err(error) => Err(Some(error)),
        },
    }
}

/// A walk starts only from a key that is there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        found is None ==> out is None,
        found matches Some(key) ==> out == Some(Walk { number, key, open: true }),
))]
pub(super) fn begun<K>(number: u64, found: Option<K>) -> Option<Walk<K>> {
    match found {
        Some(key) => Some(Walk { number, key, open: true }),
        None => None,
    }
}

/// Whether a number follows the one that a walk stands at.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> following(number, open) is Some))]
pub(super) fn may_follow(number: u64, open: bool) -> bool {
    open && number < u64::MAX
}

/// The number that a walk reads next. None once it is over.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> following(walk.number, walk.open) is Some,
        out matches Some(next) ==> next == walk.number + 1,
))]
pub(super) fn next_number<K>(walk: &Walk<K>) -> Option<u64> {
    if may_follow(walk.number, walk.open) { Some(walk.number + 1) } else { None }
}

/// The walk after it read `next`. An absent key ends it, and the key before stays the newest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == taken(walk, next, found)))]
pub(super) fn walked<K>(walk: Walk<K>, next: u64, found: Option<K>) -> Walk<K> {
    match found {
        Some(key) => Walk { number: next, key, open: walk.open },
        None => Walk { number: walk.number, key: walk.key, open: false },
    }
}

/// Whether a walk went past the number that it started from, which later walks may then start from.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> reached > first))]
pub(super) fn went_on(first: u64, reached: u64) -> bool {
    first < reached
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_walk_ends_at_the_first_absent_key_and_at_the_last_number() {
        let walk = begun(1, Some('a')).unwrap();
        assert_eq!(next_number(&walk), Some(2));
        let walk = walked(walk, 2, Some('b'));
        let walk = walked(walk, 3, None);
        assert_eq!((walk.number, walk.key, next_number(&walk)), (2, 'b', None));
        assert_eq!(next_number(&begun(u64::MAX, Some('a')).unwrap()), None);
        assert!(begun::<char>(1, None).is_none());
        assert!(went_on(1, 2) && !went_on(2, 2));
    }

    #[test]
    fn an_install_takes_the_key_that_stands_and_tells_why_none_does() {
        assert!(matches!(start(Some(7), false), Start::Held(7)));
        assert!(matches!(start::<u8>(None, false), Start::Foreign));
        assert!(matches!(start::<u8>(None, true), Start::Create));
        assert_eq!(settled(Some(7), Err('e')), Ok(7));
        assert_eq!(settled::<u8, _>(None, Err('e')), Err(Some('e')));
        assert_eq!(settled::<u8, char>(None, Ok(())), Err(None));
    }
}
