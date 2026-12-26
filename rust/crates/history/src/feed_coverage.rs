//! Passive reading obligations for one pool subscription.
//!
//! The caller supplies its authorized selection, its current interests and the
//! deadlines it will honor. Only a delivered page changes the resume position.
//! Route probes close the gaps left by idle databases and silent movements.
//! No route or position is a claim of membership outside the caller's grant.

use std::{collections::{BTreeMap, BTreeSet}, ops::Bound};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision;
pub use decision::{Commit, Interruption, Recovery, recovery};

/// An opaque feed position, including the databases for which it retains head cursors.
pub trait Position: Eq {
    type Database: Copy + Ord;
    fn valid(&self) -> bool;
    fn databases(&self) -> impl Iterator<Item = Self::Database> + '_;
}

/// Every pool page, including a replayed page, must continue the held position.
pub fn follows<P: Position>(held: &P, from: &P, next: &P) -> bool {
    decision::continues(held == from, held.valid(), next.valid())
}

/// What the reader owes after asking for routes, before it delivers another page.
#[derive(Debug, PartialEq, Eq)]
pub struct Observations<D> {
    pub read: BTreeSet<D>,
    pub departed: BTreeSet<D>,
    pub unread: BTreeSet<D>,
}

/// State for one sampled position. Dropping this value loses the entire baseline.
/// Keep only a single writer. A pending probe borrows it until delivery or cancellation.
pub struct Coverage<P: Position, T> {
    cursor: P,
    left: BTreeSet<P::Database>,
    owed: BTreeSet<P::Database>,
    again: BTreeMap<P::Database, T>,
    due: T,
    last: Option<P::Database>,
}

/// A route batch with an exclusive borrow of the exact state it was planned from.
/// Dropping it leaves the same work due.
pub struct Probe<'a, P: Position, T> {
    state: &'a mut Coverage<P, T>,
    databases: Vec<P::Database>,
    swept: BTreeSet<P::Database>,
    last: Option<P::Database>,
}

impl<P: Position, T: Copy + Ord> Coverage<P, T> {
    /// Sample the position before the route reads. Ask about every wanted database,
    /// even one already held in the sampled position.
    pub fn open(
        cursor: P, wanted: &BTreeSet<P::Database>, routes: Vec<Option<bool>>, next_probe: T,
    ) -> (Self, Observations<P::Database>) {
        let mut state = Self {
            cursor, left: BTreeSet::new(), owed: BTreeSet::new(), again: BTreeMap::new(),
            due: next_probe, last: None,
        };
        let observed = state.observe(wanted.iter().copied(), routes, &BTreeSet::new(), true);
        (state, observed)
    }

    pub fn cursor(&self) -> &P { &self.cursor }

    pub fn deadline(&self) -> T { self.again.values().copied().fold(self.due, T::min) }

    /// The next probe reads additions even when a page has already named them.
    pub fn interests(&mut self, previous: &BTreeSet<P::Database>, wanted: &BTreeSet<P::Database>, now: T) {
        self.again.retain(|d, _| wanted.contains(d));
        self.owed.retain(|d| wanted.contains(d));
        for database in wanted.difference(previous) {
            self.owed.insert(*database);
            self.due = self.due.min(now);
        }
    }

    /// Advance only on a position and selection match. A movement wins over
    /// any change on the same page. An unversioned commit may precede the head
    /// read it triggers, so a second read falls due after the last such commit.
    pub fn advance(
        &mut self, from: &P, next: P, selected: bool, wanted: &BTreeSet<P::Database>,
        changes: impl IntoIterator<Item = (P::Database, Commit)>,
        moved: impl IntoIterator<Item = P::Database>, reread: T,
    ) -> Result<(), Interruption> {
        if !decision::accepted(follows(&self.cursor, from, &next), selected) {
            return Err(Interruption::Gap);
        }
        for (database, hint) in changes {
            self.left.remove(&database);
            if decision::owes_read(hint) && wanted.contains(&database) {
                self.again.insert(database, reread);
            }
        }
        self.left.extend(moved);
        self.cursor = next;
        Ok(())
    }

    /// Probe all unconfirmed routes and rotate through the rest. The deadline
    /// moves only when the caller delivers those observations.
    pub fn probe(&mut self, wanted: &BTreeSet<P::Database>, now: T) -> Probe<'_, P, T> {
        self.again.retain(|d, at| {
            if *at > now { return true; }
            self.owed.insert(*d);
            self.due = self.due.min(now);
            false
        });
        let swept: BTreeSet<_> = self.cursor.databases().filter(|d|
            wanted.contains(d) && decision::swept(self.left.contains(d), self.owed.contains(d))
        ).collect();
        let share = swept_share(&swept, self.last);
        let last = share.last().copied().or(self.last);
        let databases = wanted.difference(&swept).copied().chain(share).collect();
        Probe { state: self, databases, swept, last }
    }

    fn observe(
        &mut self, databases: impl ExactSizeIterator<Item = P::Database>, routes: Vec<Option<bool>>,
        swept: &BTreeSet<P::Database>, opening: bool,
    ) -> Observations<P::Database> {
        let mut result = Observations { read: BTreeSet::new(), departed: BTreeSet::new(), unread: BTreeSet::new() };
        // A positional reply of the wrong length cannot identify any route.
        let mut answers = (routes.len() == databases.len()).then_some(routes).into_iter().flatten();
        for database in databases {
            let serves = answers.next().flatten();
            let set = match decision::observe(serves, opening, swept.contains(&database), self.owed.contains(&database)) {
                decision::Observation::Read => &mut result.read,
                decision::Observation::Departed => &mut result.departed,
                decision::Observation::Retry => &mut result.unread,
                decision::Observation::Quiet => continue,
            };
            set.insert(database);
        }
        self.owed.clone_from(&result.unread);
        self.left.extend(result.departed.iter().copied());
        result
    }
}

impl<P: Position, T: Copy + Ord> Probe<'_, P, T> {
    pub fn databases(&self) -> &[P::Database] { &self.databases }

    /// Each route says whether this database is in this pool. A denied or
    /// unanswered route is None, never evidence of a departure.
    pub fn complete(self, routes: Vec<Option<bool>>, next_probe: T) -> Observations<P::Database> {
        self.state.due = next_probe;
        self.state.last = self.last;
        self.state.observe(self.databases.into_iter(), routes, &self.swept, false)
    }
}

/// A stable set is covered in at most ten completed probes.
fn swept_share<D: Copy + Ord>(swept: &BTreeSet<D>, after: Option<D>) -> Vec<D> {
    let share = decision::share_size(swept.len(), swept.len().div_ceil(10), 16);
    let start = after.map_or(Bound::Unbounded, Bound::Excluded);
    swept.range((start, Bound::Unbounded)).chain(swept).copied().take(share).collect()
}

#[cfg(test)]
mod tests;
