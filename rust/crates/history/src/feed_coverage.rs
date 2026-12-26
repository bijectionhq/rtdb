//! Passive reading obligations for one pool subscription.
//!
//! The caller supplies its authorized selection, its current interests and the
//! deadlines it will honor. Only a delivered page changes the resume position.
//! Route probes close the gaps left by idle databases and silent movements.
//! No route or position is a claim of membership outside the caller's grant.

use std::collections::{BTreeMap, BTreeSet};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision;
#[path = "feed_coverage_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feed_coverage_step;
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

impl<D: Ord> Observations<D> {
    fn record(&mut self, seen: decision::Observation, database: D) {
        let set = match seen {
            decision::Observation::Read => &mut self.read,
            decision::Observation::Departed => &mut self.departed,
            decision::Observation::Retry => &mut self.unread,
            decision::Observation::Quiet => return,
        };
        set.insert(database);
    }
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
            if feed_coverage_step::rereads(decision::owes_read(hint), wanted.contains(&database)) {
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
            feed_coverage_step::takes_turns(wanted.contains(d), decision::swept(self.left.contains(d), self.owed.contains(d)))
        ).collect();
        let share = swept_share(&swept, self.last);
        let last = feed_coverage_step::sweep_place(share.last().copied(), self.last);
        let databases = wanted.difference(&swept).copied().chain(share).collect();
        Probe { state: self, databases, swept, last }
    }

    fn observe(
        &mut self, databases: impl ExactSizeIterator<Item = P::Database>, routes: Vec<Option<bool>>,
        swept: &BTreeSet<P::Database>, opening: bool,
    ) -> Observations<P::Database> {
        let mut result = Observations { read: BTreeSet::new(), departed: BTreeSet::new(), unread: BTreeSet::new() };
        let answers = if feed_coverage_step::reply_fits(routes.len(), databases.len()) { routes } else { Vec::new() };
        let mut answers = answers.into_iter();
        for database in databases {
            let serves = feed_coverage_step::told(answers.next());
            let seen = decision::observe(serves, opening, swept.contains(&database), self.owed.contains(&database));
            result.record(seen, database);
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
    let share = decision::share_size(swept.len(), feed_coverage_step::tenth(swept.len()), 16);
    let passed = after.map_or(0, |last| swept.range(..=last).count());
    let members: Vec<D> = swept.iter().copied().collect();
    (0..share).filter_map(|step| members.get(feed_coverage_step::rotation_slot(passed, step, members.len())).copied()).collect()
}

#[cfg(test)]
mod tests;
