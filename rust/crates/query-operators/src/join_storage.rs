use std::{mem::size_of, sync::Arc};

use crate::flat_keys::{HashedPlace, Place};
use crate::row_chains::{Chains, Row};
use crate::slot_table::{SlotTable, size_for, slot_hash, word_hash};
use {rtdb_budget::memory::{MemoryBudget, MemoryReservation}, rtdb_value::error::Result};

pub(crate) fn partition_count(blocks: usize,minimum: usize) -> Result<usize> {
    if minimum == 0 || minimum > i32::MAX as usize || !minimum.is_power_of_two() { return Err(invalid(crate::errors::JOIN_PARTITIONS,"Minimum join partitions must be a positive signed power of two")); }
    let blocks = i32::try_from(blocks).map_err(|_|size_error())?;
    let count = if blocks == 0 { 0 } else { (1u32 << (31 - blocks.leading_zeros())).wrapping_shl(1) as i32 };
    Ok(count.max(minimum as i32) as usize)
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
    #[allow(clippy::indexing_slicing, reason = "`ends` has a place for each row, and every place names a row.")]
    pub(crate) fn new(hashes: &[u32], memory: &Arc<MemoryBudget>) -> Result<Self> {
        if hashes.len() > i32::MAX as usize { return Err(size_error()); }
        let size = size_for(hashes.len() as u32).ok_or_else(size_error)?;
        let bytes = size.checked_mul(size_of::<Option<HashedPlace>>())
            .and_then(|slots| hashes.len().checked_mul(size_of::<Row<()>>())?.checked_add(slots))
            .and_then(|bytes| bytes.checked_add(256))
            .ok_or_else(size_error)?;
        let reservation = memory.reserve(bytes)?;
        let _temporary = memory.reserve(hashes.len().checked_mul(size_of::<u32>()).ok_or_else(size_error)?)?;
        let mut firsts = SlotTable::sized(size);
        let mut rows = Chains::new();
        rows.reserve(hashes.len());
        // The last row so far of each hash, at the hash's first row.
        let mut ends = vec![0u32; hashes.len()];
        for (row, &hash) in hashes.iter().enumerate() {
            let (first, behind) = match firsts.find(slot_of(hash), |held: HashedPlace| held.hash == hash) {
                Ok(held) => (held.place.number(), Some(ends[held.place.number()] as usize)),
                Err(vacancy) => {
                    firsts.store(vacancy, HashedPlace { hash, place: Place::new(row).ok_or_else(size_error)? });
                    (row, None)
                }
            };
            rows.append(behind, ()).ok_or_else(size_error)?;
            ends[first] = row as u32;
        }
        Ok(Self { firsts, rows, _reservation: reservation })
    }

    /// The rows with this hash, in input order.
    pub(crate) fn candidates(&self, hash: u32) -> impl Iterator<Item = usize> + '_ {
        let first = self.firsts.find(slot_of(hash), |held: HashedPlace| held.hash == hash).ok();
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

fn invalid(code: rtdb_value::error::Code, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(code, message.to_string())
}
