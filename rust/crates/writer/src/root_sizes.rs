//! How large the sections of the roots are that this node writes, for the operator's gauge.

#[path = "root_sizes_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_sizes_step;

use std::{collections::BTreeMap, sync::{Arc, Mutex, MutexGuard, PoisonError}};

use rtdb_fold_persisted::catalog::{RootSection, SectionSizes};

/// Passive: each root that is written sets the sizes of its database, and the metrics read the largest.
#[derive(Default)]
pub struct RootSizes(Mutex<Open>);

#[derive(Default)]
struct Open {
    next: u64,
    /// By opened state, not by database: a writer that opens after another keeps its own sizes when the other ends.
    sizes: BTreeMap<u64, SectionSizes>,
}

impl RootSizes {
    /// The place of one opened database. It counts from its first root until it is dropped.
    pub fn enter(self: &Arc<Self>) -> DatabaseRootSizes {
        let mut open = self.open();
        let (id, next) = root_sizes_step::reserve(open.next);
        open.next = next;
        DatabaseRootSizes { node: Arc::clone(self), id }
    }

    /// The bytes of `section` in the root where it is largest, of the newest root of each database that is open to write here.
    pub fn largest(&self, section: RootSection) -> usize {
        let open = self.open();
        let mut held = None;
        for sizes in open.sizes.values() {
            held = root_sizes_step::observe(held, sizes.bytes(section));
            if root_sizes_step::complete(held) { break; }
        }
        root_sizes_step::gauge(held)
    }

    fn open(&self) -> MutexGuard<'_, Open> { self.0.lock().unwrap_or_else(PoisonError::into_inner) }
}

/// Passive: what one opened database tells of its newest root.
pub struct DatabaseRootSizes {
    node: Arc<RootSizes>,
    id: u64,
}

impl DatabaseRootSizes {
    pub(crate) fn set(&self, sizes: SectionSizes) { self.node.open().sizes.insert(self.id, sizes); }
}

impl Drop for DatabaseRootSizes {
    fn drop(&mut self) { self.node.open().sizes.remove(&self.id); }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_section_is_as_large_as_in_the_largest_open_database() {
        let node = Arc::new(RootSizes::default());
        let (first, second) = (node.enter(), node.enter());
        let addresses = |bytes| SectionSizes::fixture([(RootSection::RowAddresses, bytes)]);
        assert_eq!(node.largest(RootSection::RowAddresses), 0);
        first.set(addresses(9));
        second.set(addresses(4));
        assert_eq!(node.largest(RootSection::RowAddresses), 9);
        assert_eq!(node.largest(RootSection::Globals), 0);
        first.set(addresses(1));
        assert_eq!(node.largest(RootSection::RowAddresses), 4);
        drop(second);
        assert_eq!(node.largest(RootSection::RowAddresses), 1);
    }
}
