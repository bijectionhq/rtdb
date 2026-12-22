//! Composes catalog images at a merge or a fork birth.

use super::*;
use super::retained::SplitSide;

impl BoundedCatalog {
    /// The fence the merges pending in this catalog put on `table`'s publications (SHARD-v2 R60 P1 §3, R1): none for a
    /// table placed at `Home`, which has no cells to move.
    pub(super) fn merge_fence(&self, table: &TableRef) -> MergeFence<'_> {
        if self.schema.placement(table).is_home() { MergeFence::NONE } else { MergeFence::of(&self.root.merges.pending) }
    }

    /// Freeze the returning range at the immediate successor of the aligned candidate cut.
    pub fn with_pending_merge(&self, place: Version) -> Result<Self> {
        let refused = || Anomaly::from_code(crate::errors::MERGE_COMPOSE, "A merge requires the original Home side at the preceding cut");
        let Some(SplitSide::Home(range)) = &self.root.split else { return Err(refused()); };
        if self.at() != self.frontier() || self.at().0.checked_add(1) != Some(place.0) {
            return Err(refused());
        }
        if self.root.merges.pending.contains_key(&place) { return Ok(self.clone()); }
        if !self.root.merges.is_empty() { return Err(refused()); }
        let mut next = self.clone();
        next.root.merges.pending.insert(place, CellMask::of([**range]));
        Ok(next)
    }

    /// The merges pending in this catalog: each `Place`'s version and the cells it moves into it.
    pub fn pending_merges(&self) -> &BTreeMap<Version, CellMask> { &self.root.merges.pending }

    /// Whether the merge whose `Place` is at `place` was composed into this catalog, at its `Adopted`.
    pub fn merge_composed(&self, place: Version, at: Version) -> bool { self.root.merges.composed.get(&place) == Some(&at) }

    /// The merges composed into this catalog: each `Place`'s version and the version of the `Adopted` that composed it.
    pub fn composed_merges(&self) -> &BTreeMap<Version, Version> { &self.root.merges.composed }

    /// A merge's composition at its `Adopted` (SHARD-v2 R60 P1 §3), folded at `at`, the `Adopted`'s version, for the merge
    /// pending at `place`, out of `giver`: the giver's root that the `Adopted` names. Every table of either catalog is
    /// composed ([`TableCat::compose_merge`]) under the cells the merge moves, none for a table placed at `Home`; the merge
    /// leaves the pending set and joins the composed one, in the same fold. A merge composed already changes nothing, so a
    /// replay folding an `Adopted` a root's image composed is the identity; a `place` pending nowhere is refused
    /// `MergeNotPending`. Every table must be resident in both catalogs, as [`BoundedCatalog::tries`] leaves it, and this
    /// catalog's registry holds each, since definitions are global records every shard applies.
    pub fn compose_merge(&self, at: Version, place: Version, giver: &BoundedCatalog) -> std::result::Result<Self, CatalogRefusal> {
        if self.merge_composed(place, at) { return Ok(self.clone()); }
        let moved = self.root.merges.pending.get(&place).cloned().ok_or(CatalogRefusal(BoundedCatalogDecision::MergeNotPending(place)))?;
        let conflict = || CatalogRefusal(BoundedCatalogDecision::MergeConflict(place));
        let (Some(SplitSide::Home(home)), Some(SplitSide::Receiver(copy))) = (&self.root.split, &giver.root.split)
            else { return Err(conflict()); };
        if !Arc::ptr_eq(home, copy) || self.root.version_line != giver.root.version_line
            || self.at() != giver.at() || self.frontier() != self.at() || giver.frontier() != giver.at()
            || self.at().0.checked_add(1) != Some(place.0) || place.0.checked_add(1) != Some(at.0)
        {
            return Err(conflict());
        }
        let mut next = self.clone();
        next.root.at = at;
        // The giver pruned its files under its own floor.
        next.root.fold.fold_raise(giver.root.fold.read_floor());
        let tables: BTreeSet<TableRef> = self.tables.keys().chain(giver.tables.keys()).cloned().collect();
        next.require_registered(tables.iter())?;
        let blocks = rtdb_typed::bound::bound_blocks_table().table.table_ref();
        for table in &tables {
            if self.retirement(table) != giver.retirement(table) || self.schema.placement(table) != giver.schema.placement(table) {
                return Err(conflict());
            }
            if self.retirement(table).is_some() { continue; }
            let table_moved = if next.schema.placement(table).is_home() { CellMask::default() } else { moved.clone() };
            let given = match giver.tables.get(table) {
                Some(slot) if slot.scalars.retired.is_none() => Some(giver.tables.table_cat(table, &giver.store, &giver.cache)?),
                _ => None,
            };
            let own = self.tables.table_cat(table, &self.store, &self.cache)?;
            for (image, owner) in std::iter::once((&own, self.database_id()))
                .chain(given.as_ref().map(|cat| (cat, giver.database_id())))
            {
                if image.live_files().any(|file| {
                    let name = &file.meta().object.name;
                    image.life_of(name).is_none_or(|life| life.admitted_in(owner) >= place)
                        || image.owned_of(name).is_some_and(|mask| mask.mask_at >= place)
                        || (owner != self.database_id() && own.live_entry(name).is_some_and(|prior| {
                            prior != file || own.life_of(name).map(|life| life.source_catalog) != image.life_of(name).map(|life| life.source_catalog)
                        }))
                }) {
                    return Err(conflict());
                }
            }
            let given = given.as_ref().map(|given| (given, giver.root.database_id));
            let cat = if *table == blocks {
                own.compose_merge_blocks(at, place, self.root.database_id, given)
            } else if *table == rtdb_fold_core::temporal::time_map::receipts_table() {
                own.compose_merge_receipts(at, place, self.root.database_id, &moved, given)
            } else {
                own.compose_merge(at, place, self.root.database_id, &table_moved, given)
            };
            if cat == own { continue; }
            next.tables.put_table(table, cat, &mut next.root, &next.store, &next.cache)?;
            next.tables.edit_scalars(table, |scalars| Scalars { pruned_through: None, ..scalars });
        }
        next.root.split = None;
        next.root.merges.pending.remove(&place);
        next.root.merges.composed.insert(place, at);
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
