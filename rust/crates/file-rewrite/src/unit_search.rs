//! Whether a published file may hold one of the units that an erase closes, by its own evidence.

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_catalog::{CatalogTrie, UnitSet, proto::publication, read_unit_set, unit_fingerprint};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::key_id::KeyId;
use rtdb_value::error::Result;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod held_step;
pub use held_step::{Due, earliest_due};

/// The earliest deadline of the `due` units that `file` holds, by its Bloom filter and its exact `set`. A file with no set may
/// hold every unit that the filter does not rule out.
fn held_by(file: &publication::File, set: Option<&UnitSet>, due: &[Due]) -> Option<i64> {
    earliest_due(due, |unit: &[u8; 32]| {
        held_step::candidate(file.may_contain_units([KeyId(*unit)]), || set.map(|set| set.contains(unit_fingerprint(unit))))
    })
}

/// Whether `file` holds one of the `due` units, and by when the earliest of them must be gone: the Bloom filter first, the exact
/// set only on a hit.
async fn file_hit(file: &publication::File, due: &[Due], store: &UnitStore, memory: &Arc<MemoryBudget>) -> Result<Option<i64>> {
    if !held_step::has_hit(held_by(file, None, due)) { return Ok(None); }
    let set = match CatalogTrie::published(file)?.unit_set() {
        Some(set) => read_unit_set(store, set, memory).await?,
        None => None,
    };
    Ok(held_by(file, set.as_ref(), due))
}

/// Whether `file`, a data file with the derived files built over its trie, may hold one of `units` (SHARD-v2 §5.1 K11, R53), by
/// the removal pass's own verdict ([`file_hit`]): its Bloom filter first, its exact set only on a hit, and a file whose filter
/// hits and whose set is missing, damaged or never written may hold them (fail-safe). An erase's purge receipt reads its family
/// window by it.
pub async fn may_hold_units(
    file: &rtdb_catalog::proto::publication::File, units: &[[u8; 32]], store: &UnitStore, memory: &Arc<MemoryBudget>,
) -> Result<bool> {
    let due: Vec<Due> = units.iter().copied().map(held_step::receipt_probe).collect();
    Ok(held_step::has_hit(file_hit(file, &due, store, memory).await?))
}

#[cfg(test)]
mod tests {
    use rtdb_catalog::SegmentUnits;

    use super::*;

    const DAY: i64 = 86_400_000_000;

    fn unit(seed: u8) -> KeyId { KeyId::of(&[seed]) }

    fn due(seed: u8, days: i64) -> Due { Due { unit: unit(seed).0, erase_by: days * DAY } }

    /// A file whose Bloom filter holds `units`, with no exact set.
    fn bloomed(units: &[u8]) -> publication::File {
        let memory = MemoryBudget::new(1 << 22);
        let mut builder = SegmentUnits::default();
        for &seed in units { builder.observe_unit(unit(seed), &memory).unwrap(); }
        publication::File { unit_filter: Some(builder.finish().unwrap().filter), ..Default::default() }
    }

    #[test]
    fn a_filter_that_cannot_be_read_rules_out_no_unit() {
        let file = publication::File { unit_filter: Some(vec![0xff; 3]), ..Default::default() };
        assert!(file.segment_evidence().is_err(), "the filter does not decode");
        assert_eq!(held_by(&file, None, &[due(1, 10)]), Some(10 * DAY));
    }

    #[test]
    fn a_file_with_no_bloom_filter_is_a_candidate_for_every_due_unit() {
        for due in [due(1, 10), due(2, 7)] {
            assert_eq!(held_by(&publication::File::default(), None, &[due]), Some(due.erase_by), "it holds no negative evidence");
        }
        assert_eq!(held_by(&publication::File::default(), None, &[due(1, 10), due(2, 7)]), Some(7 * DAY));
    }

    #[test]
    fn a_bloom_miss_is_no_hit_and_asks_for_no_set() {
        assert_eq!(held_by(&bloomed(&[1, 2, 3]), None, &[due(9, 10)]), None);
    }

    #[test]
    fn a_bloom_hit_on_a_file_with_no_set_is_a_fail_safe_candidate_at_the_earliest_deadline() {
        assert_eq!(held_by(&bloomed(&[1, 2, 3]), None, &[due(2, 8), due(3, 6)]), Some(6 * DAY));
    }

    #[test]
    fn the_exact_set_drops_a_bloom_false_positive_and_keeps_the_units_it_holds() {
        let set = UnitSet::of([unit(1), unit(2)].map(|u| u64::from_le_bytes(u.0[..8].try_into().unwrap())));
        let file = bloomed(&[2, 3]);
        assert_eq!(held_by(&file, Some(&set), &[due(3, 4), due(2, 9)]), Some(9 * DAY), "only the unit the set holds counts");
        assert_eq!(held_by(&file, Some(&set), &[due(3, 4)]), None, "a Bloom hit the set does not confirm triggers no rewrite");
    }
}
