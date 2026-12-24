//! Composes the catalog image of a fork's birth.

use super::*;

impl BoundedCatalog {
    /// A birth has one admitted image. A missing sibling cannot enlarge Home's share.
    pub async fn compose_birth(&self, child: SpaceId, basis: Version) -> Result<ComposedBirth> {
        let catalog = self.reincarnate(child, basis)?;
        let mut cap_floor = Version(0);
        for table in self.tables() {
            if self.retirement(table).is_some() { continue; }
            let listing = self.loaded_cat(table).await?;
            cap_floor = cap_floor.max(contributed_through(&listing));
        }
        Ok(ComposedBirth { catalog, cap_floor })
    }
}

/// The highest data-through of the live files of `listing`: the cut each file's trie key names, as a cap judges an
/// inherited file ([`TableTries`]).
fn contributed_through(listing: &TableCat) -> Version {
    listing.live_files()
        .map(LiveFile::through)
        .max()
        .unwrap_or(Version(0))
}
