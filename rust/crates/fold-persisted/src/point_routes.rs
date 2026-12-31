//! Negative point evidence for immutable, digest-bound trie routes.
//! Only a complete set of verified IID blocks or a complete legacy page walk can publish evidence.
use std::{collections::{BTreeMap, VecDeque}, sync::Arc};

use parking_lot::Mutex;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_catalog::CatalogTrie;
use rtdb_storage_encoding::id::Iid;
use super::point_evidence::{Complete, Gathered, Publication, learning_charge, publication, released};
use rtdb_format::run_index::{Membership, route_fingerprint};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct Files([u8; 32], [u8; 32]);

impl Files {
    pub(super) fn of(trie: &CatalogTrie) -> Option<Self> {
        Some(Self(trie.data_object()?.sha256, trie.metadata_object()?.sha256))
    }
}

type Key = (Files, Iid);

#[derive(Default)]
struct Entries {
    routes: BTreeMap<Key, Route>,
    order: VecDeque<Key>,
    bytes: usize,
}

/// Shared by snapshots of the same live index. No lock is held over a read.
#[derive(Default)]
pub(crate) struct PointRoutes(Mutex<Entries>);

impl std::fmt::Debug for PointRoutes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PointRoutes").finish_non_exhaustive()
    }
}

struct Route {
    upper: Iid,
    fingerprints: Complete,
    charge: Arc<MemoryReservation>,
}

pub(super) struct Learning {
    key: Key,
    upper: Iid,
    fingerprints: Gathered,
    charge: Arc<MemoryReservation>,
}

impl PointRoutes {
    pub(super) fn excludes(&self, pool: &Arc<MemoryBudget>, files: Files, iid: Iid) -> bool {
        let entries = self.0.lock();
        let Some(((_, lower), route)) = entries.routes.range((files, Iid::MIN)..=(files, iid)).next_back() else { return false };
        route.fingerprints.excludes(
            u128::from_be_bytes(lower.0), u128::from_be_bytes(route.upper.0), u128::from_be_bytes(iid.0),
            Arc::ptr_eq(pool, route.charge.budget()), route_fingerprint(iid),
        )
    }

    pub(super) fn learn(
        &self, pool: &Arc<MemoryBudget>, files: Files, iid: Iid, depth: usize, rows: usize,
    ) -> Option<Learning> {
        // Every IID sharing the deepest branch decisions takes exactly these pages, even across recency branches
        // (`page_walk::walk`).
        let (lower, upper) = rtdb_format::branch_ends(&iid.0, depth);
        let (lower, upper) = (Iid(lower), Iid(upper));
        let key = (files, lower);
        let bytes = learning_charge(pool.limit_bytes(), rows)?;
        if self.0.lock().routes.contains_key(&key) { return None; }
        let charge = pool.reserve(bytes).ok()?;
        Some(Learning { key, upper, fingerprints: Gathered::of(rows), charge })
    }

    pub(super) fn publish(&self, learned: Learning) {
        let Learning { key: learned, upper, fingerprints, charge } = learned;
        let Some(fingerprints) = fingerprints.complete() else { return };
        let route = Route { upper, fingerprints, charge };
        let mut entries = self.0.lock();
        let resident = entries.routes.contains_key(&learned);
        let pool = route.charge.budget().limit_bytes();
        let total = loop {
            match publication(resident, pool, entries.bytes, route.charge.bytes()) {
                Publication::AlreadyPresent => return,
                Publication::Insert(total) => break total,
                Publication::EvictOldest => {}
            }
            let Some(key) = entries.order.pop_front() else { return };
            if let Some(route) = entries.routes.remove(&key) { entries.bytes = released(entries.bytes, route.charge.bytes()); }
        };
        entries.bytes = total;
        entries.order.push_back(learned);
        entries.routes.insert(learned, route);
    }
}

impl Learning {
    pub(super) fn observe_block(&mut self, block: &Membership<'_>) {
        for fingerprint in block.fingerprints() { self.fingerprints.add(fingerprint); }
    }

    pub(super) fn observe_keys(&mut self, keys: &[[u8; 16]]) {
        for &key in keys { self.fingerprints.add(route_fingerprint(Iid(key))); }
    }

    pub(super) fn observe(&mut self, iid: Iid) { self.fingerprints.add(route_fingerprint(iid)); }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::point_evidence::after_insertion;

    #[test]
    fn a_late_learner_neither_replaces_the_winner_nor_evicts_its_neighbor() {
        let routes = PointRoutes::default();
        let pool = MemoryBudget::new(2048 * 64);
        let neighbor = routes.learn(&pool, FILES, Iid::MAX, 1, 0).unwrap();
        routes.publish(neighbor);
        let winner = routes.learn(&pool, FILES, Iid::MIN, 1, 0).unwrap();
        let mut late = routes.learn(&pool, FILES, Iid::MIN, 1, 1).unwrap();
        late.observe(Iid::MIN);
        routes.publish(winner);
        routes.publish(late);
        assert_eq!(pool.used_bytes(), 2048);
        assert!(routes.excludes(&pool, FILES, Iid::MIN));
        assert!(routes.excludes(&pool, FILES, Iid::MAX));
    }

    const FILES: Files = Files([1; 32], [2; 32]);

    #[test]
    fn point_evidence_is_local_to_the_deepest_prefix_file_pair_and_pool() {
        let routes = PointRoutes::default();
        let pool = MemoryBudget::new(1 << 20);
        let point = Iid([0x42; 16]);
        let present = Iid([0x43; 16]);
        let mut learned = routes.learn(&pool, FILES, point, 3, 1).unwrap();
        learned.observe(present);
        routes.publish(learned);
        assert!(routes.excludes(&pool, FILES, point));
        assert!(routes.excludes(&pool, FILES, Iid([0x40; 16])));
        let mut upper = Iid::MAX;
        upper.0[0] = 0x43;
        assert!(routes.excludes(&pool, FILES, upper));
        assert!(!routes.excludes(&pool, FILES, Iid([0x44; 16])));
        assert!(!routes.excludes(&pool, FILES, Iid([0x3f; 16])));
        assert!(!routes.excludes(&pool, FILES, present));
        let mut collision = present;
        collision.0[7] ^= 1;
        assert!(!routes.excludes(&pool, FILES, collision));
        assert!(!routes.excludes(&pool, Files([3; 32], FILES.1), point));
        assert!(!routes.excludes(&pool, Files(FILES.0, [3; 32]), point));
        assert!(!routes.excludes(&MemoryBudget::new(1 << 20), FILES, point));
    }

    #[test]
    fn route_charges_fit_both_caps_without_wrapping() {
        assert_eq!(released(1028, 1028), 0);
        assert_eq!(released(usize::MAX, usize::MAX - 1), 1);
        assert_eq!(learning_charge(1028 * 64, 1), Some(1028));
        assert_eq!(learning_charge(1028 * 64 - 1, 1), None);
        assert_eq!(learning_charge(usize::MAX, usize::MAX), None);
        assert_eq!(after_insertion(usize::MAX, 4_194_303, 1), Some(4_194_304));
        assert_eq!(after_insertion(usize::MAX, 4_194_304, 1), None);
        assert_eq!(after_insertion(usize::MAX, usize::MAX, 1), None);
    }

    #[test]
    fn point_evidence_requires_complete_pages_and_releases_evicted_reservations() {
        let routes = PointRoutes::default();
        let pool = MemoryBudget::new(1 << 17);
        for rows in [0, 2] {
            let mut learned = routes.learn(&pool, FILES, Iid::MIN, 0, rows).unwrap();
            learned.observe(Iid::MAX);
            routes.publish(learned);
            assert!(!routes.excludes(&pool, FILES, Iid::MIN));
            assert_eq!(pool.used_bytes(), 0);
        }
        assert!(routes.learn(&pool, FILES, Iid::MIN, 0, 1024).is_none());
        let mut first = routes.learn(&pool, FILES, Iid::MIN, 1, 1).unwrap();
        first.observe(Iid::MIN);
        routes.publish(first);
        assert!(routes.excludes(&pool, FILES, Iid([1; 16])));
        let last = routes.learn(&pool, FILES, Iid::MAX, 64, 0).unwrap();
        routes.publish(last);
        assert!(!routes.excludes(&pool, FILES, Iid([1; 16])));
        assert!(routes.excludes(&pool, FILES, Iid::MAX));
        assert!(!routes.excludes(&pool, FILES, Iid([0xfe; 16])));
        drop(routes);
        assert_eq!(pool.used_bytes(), 0);
    }
}
