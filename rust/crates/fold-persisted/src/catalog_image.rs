//! Catalog pages and schema admission shared by installed heads and root publication.

mod decision;
pub(crate) mod head_extension;
pub(crate) mod inventory;
mod pages;
pub(crate) mod placed;

pub use decision::{BoundedCatalogDecision, CatalogRefusal};
use placed::placed;
pub(crate) use placed::{RETIRED_RESTORE_CAUSE, require_single_log_meta};
pub use pages::{
    AbsorbedSketches, BoundedCatalog, CatalogChanges, CatalogDelta, FoldImage, OutputSketches,
    CatalogFile, HeadMemory, PublicationPages, RootPage, RootSection, SectionSizes, TableTries, write_census_snapshot,
};
pub use pages::read::{DEFAULT_SKETCH_FETCHES, PAGE_AGE, PageCache, reachable_index_pages, reachable_pages, recorded_pages};
pub use pages::publication_view::{PublicationView, drops_only_dead, reclaims_below};
pub use pages::ROOT_PAGE_BYTES;

use rtdb_storage_encoding::page_layout::FIXED;
use rtdb_unit_contract::unit_name::UnitName;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;

/// Stores a page of a root under its number. Late bytes of an attempt whose keyring is retired hold a name and open for
/// nobody, so such a name refuses like any other that holds another page, and a new root passes it.
pub(crate) async fn put_page(store: &UnitStore, key: rtdb_unit_contract::key::ObjectKey, bytes: bytes::Bytes) -> Result<rtdb_unit_store::StoredUnit> {
    match store.put_unit(&UnitName::new(key.clone())?, &FIXED, bytes).await {
        Ok(stored) => Ok(stored),
        Err(error) if store.holds_another_unit(&key, &error).await? => Err(rtdb_unit_contract::error::Error::ConflictingObject(key.to_string()).into()),
        Err(error) => Err(error.into()),
    }
}
