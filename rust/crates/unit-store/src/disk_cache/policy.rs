//! S3-FIFO over regions: which queue an extent enters, which region is evicted next, and what becomes of an evicted region's extents.

use std::{collections::{HashSet, VecDeque}, hash::{Hash, Hasher}};

use super::region::Log;
use rtdb_types::store::ObjectKey;

/// The share of the cache, in tenths, probation may hold before its oldest region goes ahead of main's.
const PROBATION_TENTHS: u64 = 1;
/// The reads beyond its first that an extent can bank against later evictions from main.
pub(super) const MAXIMUM_HITS: u8 = 3;

/// What becomes of an extent when its region is evicted.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Fate { Rewrite { hits: u8 }, Drop }

/// A region as eviction sees it.
pub(super) struct Candidate { pub id: u64, pub log: Log, pub bytes: u64, pub sealed: bool }

pub(super) struct Policy { ghosts: HashSet<u64>, order: VecDeque<u64>, capacity: usize }
impl Policy {
    /// Remembers up to `capacity` extents evicted from probation unread.
    pub fn new(capacity: usize) -> Self { Self { ghosts: HashSet::new(), order: VecDeque::new(), capacity: capacity.max(1) } }

    /// An extent enters main where it holds its object's footer or returns soon after probation evicted it unread.
    pub fn admit(&self, key: &ObjectKey, first: u64, holds_footer: bool) -> Log {
        if holds_footer || self.ghosts.contains(&fingerprint(key, first)) { Log::Main } else { Log::Probation }
    }

    /// Probation's oldest sealed region while probation holds more than its share, else main's.
    pub(crate) fn victim(regions: &[Candidate]) -> Option<u64> {
        let total: u64 = regions.iter().map(|region| region.bytes).sum();
        let probation: u64 = regions.iter().filter(|region| region.log == Log::Probation).map(|region| region.bytes).sum();
        let order = if probation * 10 > total * PROBATION_TENTHS { [Log::Probation, Log::Main] } else { [Log::Main, Log::Probation] };
        order.into_iter().find_map(|log| regions.iter().find(|region| region.sealed && region.log == log)).map(|region| region.id)
    }

    /// A probation extent read again moves to main and one read once becomes a ghost; a main extent read again is rewritten with one read fewer banked.
    pub fn evicted(&mut self, log: Log, key: &ObjectKey, first: u64, hits: u8) -> Fate {
        match (log, hits) {
            (Log::Probation, 0) => { self.remember(fingerprint(key, first)); Fate::Drop }
            (Log::Probation, _) => Fate::Rewrite { hits: 0 },
            (Log::Main, 0) => Fate::Drop,
            (Log::Main, hits) => Fate::Rewrite { hits: hits - 1 },
        }
    }

    fn remember(&mut self, fingerprint: u64) {
        if !self.ghosts.insert(fingerprint) { return; }
        self.order.push_back(fingerprint);
        while self.order.len() > self.capacity && let Some(oldest) = self.order.pop_front() { self.ghosts.remove(&oldest); }
    }
}

fn fingerprint(key: &ObjectKey, first: u64) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    key.as_str().hash(&mut hasher);
    first.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_extent_evicted_from_probation_unread_returns_to_main_and_one_read_again_is_rewritten() {
        let key = ObjectKey::new("db/file").unwrap();
        let mut policy = Policy::new(4);
        assert_eq!(policy.admit(&key, 0, false), Log::Probation);
        assert_eq!(policy.admit(&key, 9, true), Log::Main, "the extent holding the footer");
        assert_eq!(policy.evicted(Log::Probation, &key, 0, 0), Fate::Drop);
        assert_eq!(policy.admit(&key, 0, false), Log::Main, "a ghost returns to main");
        assert_eq!(policy.evicted(Log::Probation, &key, 1, 2), Fate::Rewrite { hits: 0 });
        assert_eq!(policy.evicted(Log::Main, &key, 1, 2), Fate::Rewrite { hits: 1 });
        assert_eq!(policy.evicted(Log::Main, &key, 1, 0), Fate::Drop);
    }

    #[test]
    fn probation_goes_first_only_while_it_holds_more_than_its_share() {
        let region = |id, log, bytes, sealed| Candidate { id, log, bytes, sealed };
        let mostly_main = [region(1, Log::Main, 90, true), region(2, Log::Probation, 5, true), region(3, Log::Probation, 5, false)];
        assert_eq!(Policy::victim(&mostly_main), Some(1));
        let crowded = [region(1, Log::Main, 50, true), region(2, Log::Probation, 50, true)];
        assert_eq!(Policy::victim(&crowded), Some(2));
        assert_eq!(Policy::victim(&[region(1, Log::Probation, 10, false)]), None, "an open region is never evicted");
    }
}
