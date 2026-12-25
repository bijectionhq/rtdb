//! The newest erase that a state folded and whose ledger entry it still owes. It is derived from the log alone: the writer, a
//! replay and a follower each pass every erase record to [`OwedErase::apply`], one at a time, and nothing else changes it.

#![allow(unexpected_cfgs)]

use std::sync::Arc;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One folded erase and its place among the others.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Erase<T> {
    /// The position of its record.
    pub at: u64,
    /// The erase folded before it that owed an entry.
    pub after: Option<u64>,
    /// The newest erase that the head before its record still named.
    pub before: Option<u64>,
    /// What its record owes.
    pub what: T,
}

/// The newest erase folded, or none.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone)))]
pub struct OwedErase<T> {
    newest: Option<Arc<Erase<T>>>,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn position<T>(held: Option<Erase<T>>) -> Option<u64> {
    match held { Some(erase) => Some(erase.at), None => None }
}

/// Whether a record at `at` comes after what is held.
pub open spec fn follows<T>(held: Option<Erase<T>>, at: u64) -> bool {
    held matches Some(erase) ==> erase.at < at
}

/// What is held once the record at `at` is folded over `held`.
pub open spec fn folded<T>(held: Option<Erase<T>>, at: u64, before: Option<u64>, what: T) -> Option<Erase<T>> {
    if follows(held, at) { Some(Erase { at, after: position(held), before, what }) } else { held }
}

impl<T> OwedErase<T> {
    pub closed spec fn held(self) -> Option<Erase<T>> {
        match self.newest { Some(erase) => Some(*erase), None => None }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> OwedErase<T> {
    /// A state that folded no erase.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.held() is None))]
    pub fn none() -> Self { Self { newest: None } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out { Some(erase) => self.held() == Some(*erase), None => self.held() is None },
    ))]
    pub(super) fn newest(&self) -> Option<&Erase<T>> {
        match &self.newest {
            Some(erase) => Some(erase),
            None => None,
        }
    }

    /// Folds the erase recorded at `at`, over a head that named `before` as its newest. A record that does not come after the
    /// one held is refused and changes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == follows(old(self).held(), at),
            final(self).held() == folded(old(self).held(), at, before, what),
    ))]
    pub fn apply(&mut self, at: u64, before: Option<u64>, what: T) -> bool {
        let after = match &self.newest {
            Some(earlier) => {
                if at <= earlier.at { return false; }
                Some(earlier.at)
            }
            None => None,
        };
        self.newest = Some(Arc::new(Erase { at, after, before, what }));
        true
    }
}
