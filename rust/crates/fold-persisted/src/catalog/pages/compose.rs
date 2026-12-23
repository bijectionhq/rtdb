//! Composes the catalog image of a fork's birth.

use super::*;

impl BoundedCatalog {
    /// This catalog with every live file read at `cells` alone, as an image whose leaves name mask pages opens.
    #[cfg(any(test, feature = "test-support"))]
    pub fn reading_only(&self, cells: &CellMask) -> std::result::Result<Self, CatalogRefusal> {
        let mut next = self.clone();
        for table in self.tables() {
            if self.retirement(table).is_some() { continue; }
            let cat = self.tables.table_cat(table, &self.store, &self.cache)?;
            let masked = TableCat::compose_birth(&[(&cat, cells)], self.at());
            next.tables.put_table(table, masked, &mut next.root, &next.store, &next.cache)?;
        }
        Ok(next)
    }

    /// A birth has one admitted image. A missing sibling cannot enlarge Home's share.
    pub async fn compose_birth(&self, child: SpaceId, basis: Version) -> Result<ComposedBirth> {
        let catalog = self.reincarnate(child, basis)?;
        let mut cap_floor = Version(0);
        for table in self.tables() {
            if self.retirement(table).is_some() { continue; }
            let listing = self.loaded_cat(table).await?;
            cap_floor = cap_floor.max(contributed_through(&listing, &CellMask::all()));
        }
        Ok(ComposedBirth { catalog, cap_floor })
    }
}

/// The highest data-through of the live files of `listing` that its `share` reads any cell of: the cut each file's trie key
/// names, as a cap judges an inherited file ([`TableTries`]).
fn contributed_through(listing: &TableCat, share: &CellMask) -> Version {
    listing.live_files()
        .filter(|file| !rtdb_catalog::publish::owned_cells(listing.owned_of(&file.meta().object.name), &rtdb_catalog::publish::file_span(&file.meta().part))
            .intersect(share).is_empty())
        .map(LiveFile::through)
        .max()
        .unwrap_or(Version(0))
}
