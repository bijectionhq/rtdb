use rtdb_value::error::{Anomaly, Result};

use crate::history::DbHead;
use super::Suffix;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod share;
pub use share::PartitionShare;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod extension_step;

/// Only the aligned log has a producer for historical ownership. Logical PartitionBy
/// columns do not change that authority. Retired admissions include inherited ones.
pub fn require_single_log_meta(meta: &DbHead) -> Result<()> {
    if meta.placed() {
        return Err(Anomaly::from_code(crate::errors::CROSS_SHARD, "Historical partition ownership is unavailable"));
    }
    Ok(())
}

/// A speculative suffix extends the row root on the same uninterrupted line.
/// A restore changes the masks even if its cap preserves the selected position.
/// The writer supplies the ordered staged writes, never an arbitrary owner list.
pub(super) fn require_extension(root: &DbHead, suffix: Suffix<'_>) -> Result<()> {
    require_single_log_meta(suffix.meta)?;
    suffix.meta.require_applied(root.head().basis)?;
    let restored = |head: &DbHead| head.last_restore_marker().map(|marker| marker.0);
    if !extension_step::same_restore(restored(suffix.meta), restored(root)) {
        return Err(Anomaly::from_code(crate::errors::SUFFIX_CUT, "A staged read crosses a restore marker"));
    }
    let tip = suffix.meta.head();
    let last = suffix.writes.last().map(|last| {
        let key = last.tx_key();
        (key.tx_id.0, key.system_time.0)
    });
    if !extension_step::is_extension(last, (tip.basis.position(), tip.system_time.0), root.head().basis.position()) {
        return Err(Anomaly::from_code(crate::errors::SUFFIX_CUT, "The staged writes must end at the advancing fold tip"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::id::{Iid, PlacementClass};

    fn iid(prefix: [u8; 4], fill: u8) -> Iid {
        let mut bytes = [fill; 16];
        bytes[..4].copy_from_slice(&prefix);
        Iid(bytes)
    }

    #[test]
    fn a_partition_reads_a_home_table_only_at_home_and_a_placed_table_only_in_its_range() {
        let placed = PlacementClass::PartitionBy { column: "customer".into() };
        let range = (iid([0x40, 0, 0, 0], 0), iid([0x7f, 0xff, 0xff, 0xff], 0xff));
        let shard = PartitionShare::Shard { placed: Some(range), home: false };
        assert_eq!(shard.of_table(&PlacementClass::Home), None, "a shard's stale copy of a home table is never read");
        assert_eq!(shard.of_table(&placed), Some(Some(range)));
        let home = PartitionShare::Shard { placed: None, home: true };
        assert_eq!(home.of_table(&PlacementClass::Home), Some(None));
        assert_eq!(home.of_table(&placed), None);
        assert_eq!(PartitionShare::Whole.of_table(&placed), Some(None), "at N = 1 a partition reads every row");
    }
}
