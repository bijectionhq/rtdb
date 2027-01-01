//! Which publication goes first once a flush cut is published.
//!
//! Erasures go first by deadline, then the catalog root, then the other derived publications by what they give back.
//! `verification/verus/publication_turn` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What orders the waiting publications: the place of their purpose, the deadline of an erasure, and the arrival.
pub(super) type TurnKey = (u8, i64, u64);

/// The publications that wait for the cut in flight, in the order in which they go once it is published.
pub(super) struct TurnLine<T> {
    pub(super) entries: Vec<(TurnKey, T)>,
    /// The arrival of the newest, or zero before the first.
    pub(super) arrivals: u64,
}

/// What a derived publication is for.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Purpose {
    Erasure,
    RestoreIndexes,
    Compaction,
    Horizon,
    Materialize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The place of a purpose among the publications that waited.
pub(super) open spec fn place(purpose: Purpose) -> u8 {
    match purpose {
        Purpose::Erasure => 0,
        Purpose::RestoreIndexes => 1,
        Purpose::Compaction => 2,
        Purpose::Horizon => 3,
        Purpose::Materialize => 4,
    }
}

pub(super) open spec fn key_before(a: TurnKey, b: TurnKey) -> bool {
    a.0 < b.0 || (a.0 == b.0 && (a.1 < b.1 || (a.1 == b.1 && a.2 < b.2)))
}

pub(super) open spec fn leads(key: TurnKey) -> bool { key.0 == 0 }

pub(super) open spec fn arrival_of(key: TurnKey) -> u64 { key.2 }

pub(super) open spec fn key_of(purpose: Purpose, deadline: i64, arrival: int) -> TurnKey {
    (place(purpose), if purpose is Erasure { deadline } else { 0 }, arrival as u64)
}

impl<T> TurnLine<T> {
    pub(super) open spec fn ordered(self) -> bool {
        &&& forall|i: int, j: int| 0 <= i < j < self.entries@.len()
            ==> key_before((#[trigger] self.entries@[i]).0, (#[trigger] self.entries@[j]).0)
        &&& forall|i: int| 0 <= i < self.entries@.len() ==> arrival_of((#[trigger] self.entries@[i]).0) <= self.arrivals
    }
}

} // verus!

/// `erases` is a rewrite that absorbs an erase, and `rewrite` a cap rewrite that gives indexes back or not.
/// The rest describes the record: a rewrite that only removes one file the horizon emptied is `Horizon`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Erasure == erases,
        out is RestoreIndexes == (!erases && rewrite == Some(true)),
        out is Materialize == (!erases && rewrite == Some(false)),
        out is Horizon == (!erases && rewrite is None && horizon && !tail && inputs == 1 && outputs == 0),
))]
pub(super) fn purpose_of(
    erases: bool, rewrite: Option<bool>, horizon: bool, tail: bool, inputs: usize, outputs: usize,
) -> Purpose {
    if erases { return Purpose::Erasure; }
    match rewrite {
        Some(true) => Purpose::RestoreIndexes,
        Some(false) => Purpose::Materialize,
        None => if horizon && !tail && inputs == 1 && outputs == 0 { Purpose::Horizon } else { Purpose::Compaction },
    }
}

/// The erase that a record absorbs. A derived record absorbs none, whatever it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    derived ==> out is None,
    !derived ==> out == named,
))]
pub(super) fn absorbed<V>(derived: bool, named: Option<V>) -> Option<V> {
    if derived { None } else { named }
}

/// The key that orders the waiting publications, lowest first. Only an erasure has a deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == place(purpose),
        out.1 == if purpose is Erasure { deadline } else { 0 },
        out.2 == arrival,
))]
pub(super) fn turn_key(purpose: Purpose, deadline: i64, arrival: u64) -> TurnKey {
    match purpose {
        Purpose::Erasure => (0, deadline, arrival),
        Purpose::RestoreIndexes => (1, 0, arrival),
        Purpose::Compaction => (2, 0, arrival),
        Purpose::Horizon => (3, 0, arrival),
        Purpose::Materialize => (4, 0, arrival),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == key_before(a, b)))]
fn goes_before(a: TurnKey, b: TurnKey) -> bool {
    a.0 < b.0 || (a.0 == b.0 && (a.1 < b.1 || (a.1 == b.1 && a.2 < b.2)))
}

/// Whether the key is the one of an erasure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leads(key)))]
fn erases(key: TurnKey) -> bool { key.0 == 0 }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> TurnLine<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.ordered(), out.entries@.len() == 0, out.arrivals == 0))]
    pub(super) fn new() -> Self { Self { entries: Vec::new(), arrivals: 0 } }

    /// The place of a new key: behind each that goes before it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.ordered(), self.arrivals < arrival_of(key),
        ensures
            out <= self.entries@.len(),
            forall|i: int| 0 <= i < out ==> key_before((#[trigger] self.entries@[i]).0, key),
            forall|i: int| out <= i < self.entries@.len() ==> key_before(key, (#[trigger] self.entries@[i]).0),
    ))]
    fn place_of(&self, key: TurnKey) -> usize {
        let mut at = self.entries.len();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.entries@.len(),
                forall|i: int| at <= i < self.entries@.len() ==> key_before(key, (#[trigger] self.entries@[i]).0),
            decreases at
        ))]
        while at > 0 && goes_before(key, self.entries[at - 1].0) {
            at -= 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if at > 0 {
                let last = self.entries@[at - 1].0;
                assert(arrival_of(last) <= self.arrivals);
                assert(key_before(last, key));
                assert forall|i: int| 0 <= i < at implies key_before((#[trigger] self.entries@[i]).0, key) by {
                    if i < at - 1 { assert(key_before(self.entries@[i].0, self.entries@[at - 1].0)); }
                }
            }
        }
        at
    }

    /// Files `held` in its place, or hands it back where `capacity` others wait.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).ordered(),
        ensures
            final(self).ordered(),
            old(self).entries@.len() >= capacity ==> out is Err,
            out matches Err(back) ==> back == held && final(self).entries@ == old(self).entries@,
            out is Ok ==> exists|at: int| 0 <= at < final(self).entries@.len()
                && #[trigger] final(self).entries@[at] == (key_of(purpose, deadline, old(self).arrivals + 1), held)
                && final(self).entries@ == old(self).entries@.insert(at, (key_of(purpose, deadline, old(self).arrivals + 1), held)),
    ))]
    pub(super) fn offer(&mut self, purpose: Purpose, deadline: i64, capacity: usize, held: T) -> Result<(), T> {
        if self.entries.len() >= capacity || self.arrivals == u64::MAX { return Err(held); }
        let arrival = self.arrivals + 1;
        let key = turn_key(purpose, deadline, arrival);
        let at = self.place_of(key);
        self.entries.insert(at, (key, held));
        self.arrivals = arrival;
        #[cfg(verus_keep_ghost)]
        proof! {
            let was = old(self).entries@;
            let now = self.entries@;
            assert(now[at as int].0 == key);
            assert forall|i: int| 0 <= i < now.len() && i != at implies
                (#[trigger] now[i]) == was[if i < at { i } else { i - 1 }] by { }
            assert forall|i: int, j: int| 0 <= i < j < now.len() implies
                key_before((#[trigger] now[i]).0, (#[trigger] now[j]).0) by {
                if i != at { assert(now[i] == was[if i < at { i } else { i - 1 }]); }
                if j != at { assert(now[j] == was[if j < at { j } else { j - 1 }]); }
            }
            assert forall|i: int| 0 <= i < now.len() implies arrival_of((#[trigger] now[i]).0) <= arrival by {
                if i != at { assert(now[i] == was[if i < at { i } else { i - 1 }]); }
            }
        }
        Ok(())
    }

    /// How many erasures wait. They stand before the others.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.ordered(),
        ensures
            out <= self.entries@.len(),
            forall|i: int| 0 <= i < out ==> leads((#[trigger] self.entries@[i]).0),
            forall|i: int| out <= i < self.entries@.len() ==> !leads((#[trigger] self.entries@[i]).0),
    ))]
    pub(super) fn erasures(&self) -> usize {
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.entries@.len(),
                forall|i: int| 0 <= i < at ==> leads((#[trigger] self.entries@[i]).0),
            decreases self.entries@.len() - at
        ))]
        while at < self.entries.len() && erases(self.entries[at].0) {
            at += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if at < self.entries@.len() {
                assert forall|i: int| at <= i < self.entries@.len() implies !leads((#[trigger] self.entries@[i]).0) by {
                    if i > at { assert(key_before(self.entries@[at as int].0, self.entries@[i].0)); }
                }
            }
        }
        at
    }

    /// Takes every publication, in order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == old(self).entries@,
        final(self).entries@.len() == 0,
        final(self).ordered(),
    ))]
    pub(super) fn drain(&mut self) -> Vec<(TurnKey, T)> {
        let mut out = Vec::new();
        core::mem::swap(&mut self.entries, &mut out);
        out
    }
}

/// Whether foreground writes may go between the turn before and this publication. The catalog root stands before the first that lets them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(purpose is Erasure)))]
pub(super) fn lets_writes_in(purpose: Purpose) -> bool {
    match purpose {
        Purpose::Erasure => false,
        _ => true,
    }
}
