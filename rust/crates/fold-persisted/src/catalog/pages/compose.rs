//! Composes catalog images at a merge or a fork birth.

use super::*;

impl BoundedCatalog {
    /// The fence the merges pending in this catalog put on `table`'s publications (SHARD-v2 R60 P1 §3, R1): none for a
    /// table placed at `Home`, which has no cells to move.
    pub(super) fn merge_fence(&self, table: &TableRef) -> MergeFence<'_> {
        if self.schema.placement(table).is_home() { MergeFence::NONE } else { MergeFence::of(&self.root.merges.pending) }
    }

    /// This catalog with the merge whose `Place` at `place` moves `moved` into it pending (SHARD-v2 R60 P1 §3): folded at
    /// the `Place`, so every publication fenced by it is refused `MergePending` until the merge's `Adopted` composes it.
    /// Nothing where `moved` is empty, so a `Place` that moves no cell another shard owned leaves the bytes as they were.
    pub fn with_pending_merge(&self, place: Version, moved: CellMask) -> Self {
        if moved.is_empty() || self.root.merges.composed.contains_key(&place) { return self.clone(); }
        let mut next = self.clone();
        next.root.merges.pending.insert(place, moved);
        next
    }

    /// The merges pending in this catalog: each `Place`'s version and the cells it moves into it.
    pub fn pending_merges(&self) -> &BTreeMap<Version, CellMask> { &self.root.merges.pending }

    /// Whether the merge whose `Place` is at `place` was composed into this catalog, at its `Adopted`.
    pub fn merge_composed(&self, place: Version) -> bool { self.root.merges.composed.contains_key(&place) }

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
        if self.merge_composed(place) { return Ok(self.clone()); }
        let moved = self.root.merges.pending.get(&place).cloned().ok_or(CatalogRefusal(Decision::MergeNotPending(place)))?;
        let mut next = self.clone();
        next.root.at = at;
        let tables: BTreeSet<TableRef> = self.tables.keys().chain(giver.tables.keys()).cloned().collect();
        next.require_registered(tables.iter())?;
        let blocks = rtdb_typed::bound::bound_blocks_table().table.table_ref();
        for table in &tables {
            if self.retirement(table).is_some() { continue; }
            let moved = if next.schema.placement(table).is_home() { CellMask::default() } else { moved.clone() };
            let given = match giver.tables.get(table) {
                Some(slot) if slot.scalars.retired.is_none() => Some(giver.tables.table_cat(table, &giver.store, &giver.cache)?),
                _ => None,
            };
            let own = self.tables.table_cat(table, &self.store, &self.cache)?;
            let given = given.as_ref().map(|given| (given, giver.root.database_id));
            let cat = if *table == blocks {
                own.compose_merge_blocks(at, place, self.root.database_id, given)
            } else {
                own.compose_merge(at, place, self.root.database_id, &moved, given)
            };
            if cat == own { continue; }
            next.tables.put_table(table, cat, &mut next.root, &next.store, &next.cache);
            next.tables.edit_scalars(table, |scalars| Scalars { pruned_through: None, ..scalars });
        }
        next.root.merges.pending.remove(&place);
        next.root.merges.composed.insert(place, at);
        Ok(next)
    }

    /// Atomically replaces a live owner's pending cells with the corresponding shares of flushed giver catalogs.
    /// The caller validates that the shares tile the pending Place before opening their roots.
    pub(crate) fn compose_flushed_handoff(
        &self, at: Version, place: Version, givers: &[(&BoundedCatalog, CellMask)],
    ) -> std::result::Result<Self, CatalogRefusal> {
        if self.merge_composed(place) { return Ok(self.clone()); }
        if !self.root.merges.pending.contains_key(&place) {
            return Err(CatalogRefusal(Decision::MergeNotPending(place)));
        }
        let mut next = self.clone();
        next.root.at = at;
        let tables: BTreeSet<_> = self.tables.keys()
            .chain(givers.iter().flat_map(|(giver, _)| giver.tables.keys())).cloned().collect();
        next.require_registered(tables.iter())?;
        let blocks = rtdb_typed::bound::bound_blocks_table().table.table_ref();
        for table in &tables {
            if self.retirement(table).is_some() || next.schema.placement(table).is_home() || *table == blocks {
                continue;
            }
            let own = self.tables.table_cat(table, &self.store, &self.cache)?;
            let mut composed = own.clone();
            for (giver, cells) in givers {
                let given = match giver.tables.get(table) {
                    Some(slot) if slot.scalars.retired.is_none() =>
                        Some(giver.tables.table_cat(table, &giver.store, &giver.cache)?),
                    _ => None,
                };
                composed = composed.compose_merge(at, place, self.root.database_id, cells,
                    given.as_ref().map(|cat| (cat, giver.root.database_id)));
            }
            if composed != own {
                next.tables.put_table(table, composed, &mut next.root, &next.store, &next.cache);
                next.tables.edit_scalars(table, |scalars| Scalars { pruned_through: None, ..scalars });
            }
        }
        next.root.merges.pending.remove(&place);
        next.root.merges.composed.insert(place, at);
        Ok(next)
    }

    /// A birth's catalog (SHARD-v2 R60 P1 §4, `compose(Birth)`): a fork child or D′, born at one shard at `basis` under the
    /// database id `child`, from this catalog, home's image at the birth's one `u`, and `owners`, the root of every `P*`
    /// owner at `u` with its share, the cells it owns at `u`. Home's share is every cell no owner's share holds, and every
    /// table placed at `Home`. Each table is composed out of every listing that holds it ([`TableCat::compose_birth`]), so
    /// each file is read at the union of its listings' masks within their shares; no row is copied.
    ///
    /// The result is the child's image of home's ([`BoundedCatalog::reincarnate`]): it lists no shard root, owns every
    /// place, keeps Home-prefix anchors and folds no merge.
    /// Its masked files make it write the masked top page.
    /// Its fold image is home's at `u`, which the caller re-stamps for the child as it does a fork's. The answer's `cap_floor` is the highest
    /// data-through of every file composed, home's image's included: the child's `ForkCap.at` lies at or above it, so the
    /// cap judges every inherited file. Refused `BIRTH_COMPOSE` where an owner's share is empty or meets another's, or a
    /// table one of them holds is not in home's registry.
    pub async fn compose_birth(&self, child: SpaceId, basis: Version, owners: &[(&BoundedCatalog, CellMask)]) -> Result<ComposedBirth> {
        let refused = |message: String| Anomaly::from_code(crate::errors::BIRTH_COMPOSE, message);
        let mut placed = CellMask::default();
        for (_, share) in owners {
            if share.is_empty() || !placed.intersect(share).is_empty() {
                return Err(refused("A birth's owners each hold cells no other holds".to_owned()));
            }
            placed = placed.union(share);
        }
        let home_share = CellMask::all().minus(&placed);
        let mut next = self.reincarnate(child, basis).with_places(None)?.with_shard_roots(Vec::new())?;
        let tables: BTreeSet<TableRef> = self.tables.keys().chain(owners.iter().flat_map(|(owner, _)| owner.tables.keys())).cloned().collect();
        next.require_registered(tables.iter())
            .map_err(|CatalogRefusal(decision)| refused(format!("A birth composes a table home does not register: {decision:?}")))?;
        let mut cap_floor = Version(0);
        for table in &tables {
            if self.retirement(table).is_some() { continue; }
            let at_home = next.schema.placement(table).is_home();
            let mut listed = vec![(self.loaded_cat(table).await?, if at_home { CellMask::all() } else { home_share.clone() })];
            if !at_home {
                for (owner, share) in owners.iter().filter(|(owner, _)| owner.tables.get(table).is_some()) {
                    listed.push((owner.loaded_cat(table).await?, share.clone()));
                }
            }
            let listings: Vec<(&TableCat, &CellMask)> = listed.iter().map(|(cat, share)| (cat, share)).collect();
            for (listing, share) in &listings {
                cap_floor = cap_floor.max(contributed_through(listing, share));
            }
            let cat = TableCat::compose_birth(&listings, basis);
            if cat == listed[0].0 { continue; }
            next.tables.put_table(table, cat, &mut next.root, &next.store, &next.cache);
            next.tables.edit_scalars(table, |scalars| Scalars { pruned_through: None, ..scalars });
        }
        Ok(ComposedBirth { catalog: next, cap_floor })
    }
}

/// The highest data-through of the live files of `listing` that its `share` reads any cell of: the cut each file's trie key
/// names, as a cap judges an inherited file ([`TableTries`]).
fn contributed_through(listing: &TableCat, share: &CellMask) -> Version {
    listing.live_files()
        .filter(|file| !crate::catalog::publish::owned_cells(listing.owned_of(&file.meta().object.name), &crate::catalog::publish::file_span(&file.meta().part))
            .intersect(share).is_empty())
        .map(LiveFile::through)
        .max()
        .unwrap_or(Version(0))
}
