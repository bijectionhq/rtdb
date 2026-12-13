use rtdb_history::lineage::restore_cause::RESTORE_CAUSE_NAME;
use rtdb_value::schema::SchemaId;

use crate::{
    history::DbHead,
    schemas::{
        ANCHOR_ATTEMPTS_NAME, CARRIES_FOLDED_NAME, PLACED_HEAD_SNAPSHOT_NAME, PLACEMENT_TRAIL_NAME,
        PURGE_FRONTIERS_NAME, PURGE_LOGGED_NAME, VERSIONED_CARRIES_NAME,
    },
};

/// Whether the authenticated admissions select the placed runtime.
pub fn placed<'a>(admissions: impl IntoIterator<Item = (&'a str, SchemaId)>) -> bool {
    admissions.into_iter().any(|(family, _)| matches!(family,
        PLACED_HEAD_SNAPSHOT_NAME | PLACEMENT_TRAIL_NAME | PURGE_LOGGED_NAME | PURGE_FRONTIERS_NAME
        | CARRIES_FOLDED_NAME | VERSIONED_CARRIES_NAME | RESTORE_CAUSE_NAME | ANCHOR_ATTEMPTS_NAME
    ))
}

impl DbHead {
    /// Whether this head admits a placed lazy family, locally or through its birth.
    pub fn placed(&self) -> bool {
        placed(self.admitted_schemas().schemas())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::roots::host_inventory;
    use rtdb_history::admission::SchemaAdmitted;

    #[test]
    fn each_placed_lazy_family_selects_the_runtime_before_place() {
        let inventory = host_inventory();
        for (family, id) in inventory.lazy_write_schemas() {
            let head = DbHead::genesis([1; 16])
                .admit_schemas(SchemaAdmitted::from_single(family, id), &inventory).unwrap();
            let expected = [
                "rtdb.fold.PlacedHeadSnapshot", "rtdb.fold.PlacementTrailSnapshot", "rtdb.fold.PurgeLogged",
                "rtdb.fold.PurgeFrontiers", "rtdb.fold.CarriesFolded", "rtdb.fold.VersionedCarries",
                "rtdb.history.RestoreCause", "rtdb.fold.AnchorAttempts",
            ].contains(&family);
            assert_eq!(head.placed(), expected, "{family}");
            assert!(head.shard_placement().is_absent());
        }
    }
}
