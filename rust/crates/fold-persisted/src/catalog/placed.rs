use rtdb_history::lineage::restore_cause::RESTORE_CAUSE_NAME;
use rtdb_value::schema::SchemaId;

use crate::{
    history::DbHead,
    schemas::{
        ANCHOR_ATTEMPTS_NAME, CARRIES_FOLDED_NAME,
        PURGE_FRONTIERS_NAME, PURGE_LOGGED_NAME, VERSIONED_CARRIES_NAME,
    },
};

/// Whether the authenticated admissions select the placed runtime.
pub fn placed<'a>(admissions: impl IntoIterator<Item = (&'a str, SchemaId)>) -> bool {
    admissions.into_iter().any(|(family, _)| selects_placed(family))
}

/// The persisted admission vocabulary used to select the runtime before any checkpoint is decoded.
pub fn selects_placed(family: &str) -> bool {
    matches!(family,
        "rtdb.fold.PlacedHeadSnapshot" | "rtdb.fold.PlacementTrailSnapshot" | PURGE_LOGGED_NAME | PURGE_FRONTIERS_NAME
        | CARRIES_FOLDED_NAME | VERSIONED_CARRIES_NAME | RESTORE_CAUSE_NAME | ANCHOR_ATTEMPTS_NAME
    )
}

impl DbHead {
    /// Whether this head admits a placed lazy family, locally or through its birth.
    pub fn placed(&self) -> bool {
        placed(self.admitted_schemas().schemas())
    }
}
