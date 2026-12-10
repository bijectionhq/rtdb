//! The section view both phases of a ranked read use at one selected place.

use rtdb_fold_core::index::section::IndexRead;

/// The caller keeps the owning cut pinned across statistics, scoring and row hydration.
/// The view includes the erase mask and any reader-specific admission of row versions.
pub trait RankedSectionSource {
    fn place(&self) -> &[u8];
    fn sections(&self) -> &IndexRead<'_>;
}

/// Binds a logical place to the repaired view its owning partition holds at the pinned cut.
pub struct RankedSectionsAtPlace<'a> {
    pub place: &'a [u8],
    pub sections: IndexRead<'a>,
}

impl RankedSectionSource for RankedSectionsAtPlace<'_> {
    fn place(&self) -> &[u8] { self.place }
    fn sections(&self) -> &IndexRead<'_> { &self.sections }
}
