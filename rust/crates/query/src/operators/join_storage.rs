use super::invalid;
use std::{mem::size_of, sync::Arc};

use super::flat_keys::{HashedPlace, Place};
use super::hash_split::{JoinParts, join_parts};
use super::row_chains::{Chains, Row, Runs};
use super::slot_table::{SlotTable, size_for, slot_hash, word_hash};
use super::vectorized_join::{HashChain, array_bytes, hash_chain, hash_matches, index_storage, indexed_rows};
use {rtdb_budget::memory::{MemoryBudget, MemoryReservation}, rtdb_value::error::Result};

pub(crate) fn partition_count(blocks: usize, minimum: usize) -> Result<usize> {
    match join_parts(blocks, minimum) {
        JoinParts::InvalidMinimum => Err(invalid(super::errors::JOIN_PARTITIONS, "Minimum join partitions must be a positive signed power of two")),
        JoinParts::Oversized => Err(size_error()),
        JoinParts::Count(count) => Ok(count),
    }
}

/// The rows of a join side by the hash of their keys.
pub(crate) struct HashIndex {
    firsts: SlotTable<HashedPlace>,
    rows: Chains<()>,
    _reservation: Arc<MemoryReservation>,
}

/// The rows of one spilled part share the low bits of their hashes, so the slot is chosen by a mix of all bits.
fn slot_of(hash: u32) -> u32 { slot_hash(word_hash(u64::from(hash))) }

impl HashIndex {
    pub(crate) fn new(hashes: &[u32], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let count = indexed_rows(hashes.len()).ok_or_else(size_error)?;
        let size = size_for(count).ok_or_else(size_error)?;
        let bytes = index_storage(hashes.len(), size_of::<Row<()>>(), size, size_of::<Option<HashedPlace>>())
            .ok_or_else(size_error)?;
        let reservation = memory.reserve(bytes)?;
        let _temporary = memory.reserve(array_bytes(hashes.len(), size_of::<u32>()).ok_or_else(size_error)?)?;
        let mut firsts = SlotTable::sized(size);
        let mut rows = Runs::new();
        rows.reserve(hashes.len());
        for (row, &hash) in hashes.iter().enumerate() {
            let found = firsts.find(slot_of(hash), |held: HashedPlace| hash_matches(held.hash, hash));
            let appended = match hash_chain(found.map(|held| held.place.number()), hash, row) {
                HashChain::Extend(head) => rows.extend(head, ()),
                HashChain::Start { vacancy, hash, first } => {
                    let place = Place::new(first).ok_or_else(size_error)?;
                    if !firsts.store(vacancy, HashedPlace { hash, place }) { return Err(super::broken("The slot of a new hash is taken")); }
                    rows.start(())
                }
            };
            appended.ok_or_else(size_error)?;
        }
        Ok(Self { firsts, rows: rows.finish(), _reservation: reservation })
    }

    /// The rows with this hash, in input order.
    pub(crate) fn candidates(&self, hash: u32) -> impl Iterator<Item = usize> + '_ {
        let first = self.firsts.find(slot_of(hash), |held: HashedPlace| hash_matches(held.hash, hash)).ok();
        std::iter::successors(first.map(|held| held.place.number()), move |&row| self.rows.after(row))
    }
}

fn size_error() -> rtdb_value::error::Anomaly { invalid(rtdb_columnar::errors::JOIN_SIZE,"Join rows, partitions or index exceed supported allocation bounds") }

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn partition_count_uses_reference_signed_shift_and_probe_minimum() {
        for (blocks,minimum,expected) in [(0,1,1),(1,1,2),(2,1,4),(3,1,4),(4,1,8),(1,8,8),(0,8,8),(1usize << 30,1,1)] {
            assert_eq!(partition_count(blocks,minimum).unwrap(),expected);
        }
        assert!(partition_count(1,3).is_err());assert!(partition_count(1,0).is_err());
    }

    #[test]
    fn signed_partition_overflow_returns_the_minimum_and_preserves_refusal_precedence() {
        let last = 1usize << 30;
        assert_eq!(partition_count(last - 1, 8).unwrap(), last);
        assert_eq!(partition_count(last, 8).unwrap(), 8);
        assert_eq!(partition_count(i32::MAX as usize, 8).unwrap(), 8);
        assert_eq!(partition_count(last * 2, 8).unwrap_err().code, rtdb_columnar::errors::JOIN_SIZE);
        assert_eq!(partition_count(last * 2, 3).unwrap_err().code, super::super::errors::JOIN_PARTITIONS);
        assert_eq!(partition_count(0, last * 2).unwrap_err().code, super::super::errors::JOIN_PARTITIONS);
    }

    #[test]
    fn hash_index_candidates_keep_insertion_order_through_wrapped_collisions() {
        let memory = MemoryBudget::new(1 << 20);
        let index = HashIndex::new(&[u32::MAX,7,u32::MAX,15,u32::MAX],&memory).unwrap();
        assert_eq!(index.candidates(u32::MAX).collect::<Vec<_>>(),[0,2,4]);
        assert_eq!(index.candidates(7).collect::<Vec<_>>(),[1]);assert_eq!(index.candidates(15).collect::<Vec<_>>(),[3]);
        assert_eq!(index.candidates(23).count(),0);drop(index);assert_eq!(memory.used_bytes(),0);
        let memory = MemoryBudget::new(1);
        assert!(HashIndex::new(&[1],&memory).is_err());assert_eq!(memory.used_bytes(),0);
    }

}

