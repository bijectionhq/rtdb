//! A generation-bound roster follows an ordered directory. Permanent removal
//! hides a commissioned entry even if the directory no longer has a live row.
//! Hosts supply the class and row identity, and bound the final grant.

use std::{collections::BTreeMap, fmt::Debug};

use super::lifecycle::{self as policy, PoolState};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod roster_step;

use roster_step::Absence;

/// Changes in a complete listing relative to the last observed directory.
/// An omitted entry invalidates a local route. It never certifies retirement.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Relisted {
    pub changed: bool,
    pub removed: Vec<String>,
}

pub trait Entry: Eq {
    type Class: Copy + Eq + Debug;

    fn name(&self) -> &str;
    fn class(&self) -> Self::Class;
    fn state(&self) -> PoolState;
    fn sequence(&self) -> u64;
}

#[derive(Debug)]
pub struct Roster<E: Entry> {
    commissioned: BTreeMap<String, E::Class>,
    charter: BTreeMap<String, Option<E>>,
}

impl<E: Entry> Default for Roster<E> {
    fn default() -> Self { Self::new(BTreeMap::new()) }
}

impl<E: Entry> Roster<E> {
    pub fn new(commissioned: BTreeMap<String, E::Class>) -> Self {
        Self { commissioned, charter: BTreeMap::new() }
    }

    /// Replace the live directory only at the end of a complete listing.
    /// Never expose a previously superseded commissioned pool after a gap.
    pub fn relist(&mut self, entries: impl IntoIterator<Item = E>) -> Relisted {
        let mut next: BTreeMap<_, _> = entries.into_iter().map(|row| (row.name().to_owned(), Some(row))).collect();
        let mut removed = Vec::new();
        for (name, row) in &self.charter {
            match roster_step::absence(next.contains_key(name), row.is_some()) {
                Absence::Listed => continue,
                Absence::Lost => removed.push(name.clone()),
                Absence::Kept => {}
            }
            next.insert(name.clone(), None);
        }
        let changed = next != self.charter;
        self.charter = next;
        Relisted { changed, removed }
    }

    /// Apply a row of the directory in observation order. The full row,
    /// including any host generation, determines whether followers wake.
    pub fn put(&mut self, row: E) -> bool {
        let name = row.name().to_owned();
        self.replace(name, Some(row))
    }

    pub fn remove(&mut self, name: String) -> bool {
        self.replace(name, None)
    }

    fn replace(&mut self, name: String, next: Option<E>) -> bool {
        let same = self.charter.get(&name).map(|held| *held == next);
        if !policy::roster_changed(same) { return false; }
        self.charter.insert(name, next);
        true
    }

    fn chartered(&self) -> impl Iterator<Item = (&str, &E)> {
        self.charter.iter().filter_map(|(name, row)| Some((name.as_str(), row.as_ref()?)))
    }

    fn commissioned_of(&self, class: E::Class) -> impl Iterator<Item = &str> {
        self.commissioned.iter()
            .filter(move |(name, held)| policy::commissioned_stands(**held == class, self.charter.contains_key(*name)))
            .map(|(name, _)| name.as_str())
    }

    pub fn serving(&self, class: E::Class) -> Vec<String> {
        self.chartered()
            .filter(|(_, row)| policy::charter_serves(row.class() == class, row.state()))
            .map(|(name, _)| name)
            .chain(self.commissioned_of(class))
            .map(str::to_owned)
            .collect()
    }

    pub fn placing(&self, class: E::Class) -> Vec<String> {
        self.chartered()
            .filter(|(_, row)| policy::pool_places(row.class() == class, row.state()))
            .map(|(name, _)| name)
            .chain(self.commissioned_of(class))
            .map(str::to_owned)
            .collect()
    }

    pub fn serves(&self, class: E::Class, pool: &str) -> bool {
        let charter = match self.charter.get(pool) {
            Some(Some(row)) => policy::CharterEntry::Live {
                serves: policy::charter_serves(row.class() == class, row.state()),
            },
            Some(None) => policy::CharterEntry::Removed,
            None => policy::CharterEntry::Unlisted,
        };
        policy::roster_serves(charter, self.commissioned.get(pool) == Some(&class))
    }

    /// Open candidates first, then closed pools still needed by a retry.
    pub fn births(&self, class: E::Class) -> Vec<String> {
        let charter = self.chartered()
            .filter(|(_, row)| policy::charter_serves(row.class() == class, row.state()))
            .map(|(name, row)| BirthPool::chartered(name, row));
        let commissioned = self.commissioned_of(class).map(BirthPool::commissioned);
        let mut pools: Vec<_> = charter.chain(commissioned).collect();
        pools.sort_unstable_by(BirthPool::order);
        pools.into_iter().map(|pool| pool.name).collect()
    }
}

/// A pool that a Create can name, with what orders it among the others.
struct BirthPool {
    open: bool,
    sequence: u64,
    name: String,
}

impl BirthPool {
    fn chartered<E: Entry>(name: &str, row: &E) -> Self {
        Self { open: policy::pool_places(true, row.state()), sequence: row.sequence(), name: name.to_owned() }
    }

    fn commissioned(name: &str) -> Self {
        let (open, sequence) = roster_step::commissioned_rank();
        Self { open, sequence, name: name.to_owned() }
    }

    /// The pool that a Create names first is less. Names break a tie, the last one first.
    fn order(&self, other: &Self) -> std::cmp::Ordering {
        match policy::birth_order(self.open, self.sequence, other.open, other.sequence) {
            policy::BirthOrder::First => std::cmp::Ordering::Less,
            policy::BirthOrder::Second => std::cmp::Ordering::Greater,
            policy::BirthOrder::Tie => other.name.cmp(&self.name),
        }
    }
}
