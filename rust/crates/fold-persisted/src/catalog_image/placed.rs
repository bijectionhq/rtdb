#[path = "placed_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placed_step;

pub use placed_step::selects_placed;
pub(crate) use placed_step::RETIRED_RESTORE_CAUSE;
use rtdb_storage_encoding::schema::SchemaId;
use rtdb_value::error::{Anomaly, Result};

use crate::history::DbHead;

/// Whether the authenticated admissions select the placed runtime.
pub fn placed<'a>(admissions: impl IntoIterator<Item = (&'a str, SchemaId)>) -> bool {
    admissions.into_iter().any(|(family, _)| selects_placed(family))
}

impl DbHead {
    /// Whether this head admits a placed lazy family, locally or through its birth.
    pub fn placed(&self) -> bool {
        placed(self.admitted_schemas().schemas())
    }
}

/// Only the aligned log has a producer for historical ownership. Logical PartitionBy
/// columns do not change that authority. Retired admissions include inherited ones.
pub(crate) fn require_single_log_meta(meta: &DbHead) -> Result<()> {
    if meta.placed() {
        return Err(Anomaly::from_code(crate::errors::CROSS_SHARD, "Historical partition ownership is unavailable"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::ReservationSnapshot;
    use rtdb_storage_encoding::schema::Schema;

    #[test]
    fn retired_placement_and_purge_admissions_each_select_the_unsupported_catalog() {
        let schema = SchemaId([1; 32]);
        let reservation = (ReservationSnapshot::NAME, ReservationSnapshot::ID);
        for retired in [
            "rtdb.fold.PlacedHeadSnapshot", "rtdb.fold.PlacementTrailSnapshot",
            "rtdb.fold.PurgeLogged", "rtdb.fold.PurgeFrontiers",
        ] {
            assert!(placed([reservation, (retired, schema)]));
        }
        for family in [
            "rtdb.fold.CarriesFolded", "rtdb.fold.VersionedCarries", RETIRED_RESTORE_CAUSE, "rtdb.fold.AnchorAttempts",
        ] {
            assert!(placed([(family, schema)]));
            assert!(!selects_placed(&format!("{family}x")));
        }
        assert!(!placed([reservation]));
    }
}
