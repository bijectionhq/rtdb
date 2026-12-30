//! What an opened head takes of the node's execution memory.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use std::sync::Arc;

use parking_lot::Mutex;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::RootSection;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if 2 * encoded > usize::MAX { usize::MAX as int } else { 2 * encoded },
))]
fn sketch_charge(encoded: usize) -> usize {
    encoded.saturating_mul(2)
}

/// Passive: the charge for the registers, the schema page and the statistics page of one opened root. Every catalog derived
/// from the opened one shares it, and it ends with the last of them. Series reserve their decoded indexes, other sections their stored bytes.
#[derive(Debug)]
pub struct HeadMemory {
    database: Uuid,
    node: Arc<MemoryBudget>,
    held: Mutex<Option<Arc<MemoryReservation>>>,
}

impl HeadMemory {
    pub fn new(database: Uuid, node: Arc<MemoryBudget>) -> Arc<Self> {
        Arc::new(Self { database, node, held: Mutex::default() })
    }

    pub(super) fn series_budget(&self) -> &Arc<MemoryBudget> { &self.node }

    /// The active schema keeps decoded registers alongside their encoded sketch for publication.
    /// Each page owns its charge independently of the root so replacing one releases only that page.
    pub(super) fn retain_sketch(&self, bytes: bytes::Bytes) -> Result<bytes::Bytes> {
        let reservation = self.node.reserve(sketch_charge(bytes.len()))?;
        Ok(crate::series_pages::Buffered::hold(bytes, reservation))
    }

    /// Makes the charge `bytes`. Where the node has no room for them it stays as it was, and the answer is false.
    pub(super) fn hold(&self, bytes: usize) -> bool {
        let mut held = self.held.lock();
        if held.is_none() { *held = self.node.try_reserve(0); }
        let Some(charge) = held.as_mut().and_then(Arc::get_mut) else { return false };
        charge.settle_to(bytes).is_ok()
    }

    /// Makes the charge `bytes`, or refuses the opening that needs them. `largest` is known once the root is read.
    pub(super) fn require(&self, bytes: usize, largest: Option<(RootSection, usize)>) -> Result<()> {
        if self.hold(bytes) { return Ok(()); }
        let most = largest.map(|(section, most)| format!(" The largest section is {} with {most} bytes.", section.name())).unwrap_or_default();
        Err(Anomaly::from_code(rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED, format!(
            "Database {} does not open on this node. The registers, the schema page and the statistics page of its root take \
             {bytes} bytes of execution memory, and {} of {} bytes are free.{most} Its records are whole. Nothing makes the root \
             smaller while the database is closed. If this lasts, only more memory on the node helps.",
            self.database, self.node.available_bytes(), self.node.limit_bytes())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sketch_charge_saturates_at_the_first_unrepresentable_double() {
        assert_eq!(sketch_charge(usize::MAX / 2), usize::MAX - 1);
        assert_eq!(sketch_charge(usize::MAX / 2 + 1), usize::MAX);
    }

    #[test]
    fn sketch_bytes_keep_both_charges_until_the_last_copy_drops() {
        let node = MemoryBudget::new(6);
        let memory = HeadMemory::new(Uuid::from_u128(7), Arc::clone(&node));
        let sketch = memory.retain_sketch(bytes::Bytes::from_static(b"abc")).unwrap();
        let copy = sketch.clone();
        drop(sketch);
        drop(memory);
        assert_eq!(node.used_bytes(), 6);
        drop(copy);
        assert_eq!(node.used_bytes(), 0);
    }

    #[test]
    fn a_charge_follows_the_root_and_ends_with_it() {
        let node = MemoryBudget::new(100);
        let memory = HeadMemory::new(Uuid::from_u128(7), Arc::clone(&node));
        assert!(memory.hold(60) && memory.hold(90) && memory.hold(40));
        assert_eq!(node.used_bytes(), 40);
        assert!(!memory.hold(101));
        assert_eq!(node.used_bytes(), 40, "a root that grew beyond the node keeps what it held");
        drop(memory);
        assert_eq!(node.used_bytes(), 0);
    }

    #[test]
    fn a_refused_opening_names_the_database_the_bytes_and_the_largest_section() {
        let database = Uuid::from_u128(7);
        let refused = HeadMemory::new(database, MemoryBudget::new(100)).require(101, Some((RootSection::TextCounts, 77))).unwrap_err();
        assert_eq!(refused.code, rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED);
        let said = refused.to_string();
        for part in [database.to_string().as_str(), "101 bytes", "text_counts with 77 bytes", "only more memory on the node helps"] {
            assert!(said.contains(part), "{said}");
        }
    }
}
