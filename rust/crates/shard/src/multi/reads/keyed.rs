//! Certified receipt routing for a placed keyed Changes window (R62, R74, R79).

use rtdb_fold_persisted::{head::HeadState, history::ShardPlacement, sections::KeyedRowAddress};
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::{
    certificate::{Certificate, ReadKind, Selection},
    mark_fold::{FoldLeaf, PlacementLeaf, tree_of},
};
use rtdb_index::witness::PlaceCensusHold;
use rtdb_typed::changes::{KeySelector, WriterChangeCursor, lanes::Lane};
use rtdb_value::{cell::{Cell, CellRange}, coord::{Cut, Version}, error::{Anomaly, Result}, id::{Iid, Place, TableRef}};
use uuid::Uuid;

use crate::{Access, PinnedCut, ShardReads};
use super::certificate::{build, passive::trail_at};

/// One verified window and the owner leases protecting its lower cut and projection.
pub struct PinnedKeyedHistory {
    basis: Certificate,
    lower: PinnedCut,
    page: PinnedCut,
    table: TableRef,
    place: Iid,
    key: KeySelector,
    lane: Lane<WriterChangeCursor>,
    trail: Vec<(Version, Vec<PlacementLeaf>)>,
    placed: bool,
}

impl ShardReads {
    /// Certifies the cut held by a live R62 enrollment before opening the matching receipt window.
    /// The caller checks the enrollment's identity and liveness at both ends of the page.
    pub async fn pin_keyed_history(
        &self, hold: &PlaceCensusHold, table: &TableRef, name: &[u8], key: &KeySelector,
        lane: &Lane<WriterChangeCursor>, through: Version,
    ) -> Result<PinnedKeyedHistory> {
        let at = cursor_cut(hold, lane).ok_or_else(incomplete)?;
        if through < lane.retained_after().version() || through.0 < self.placement.version() {
            return Err(incomplete());
        }
        let logs = self.certificate_logs.as_deref().ok_or_else(incomplete)?;
        let home = self.readers.get(&ShardId::HOME).and_then(|reader| reader.head()).ok_or_else(incomplete)?;
        let (place, cells) = physical_scope(&home, table, name, key, lane)?;
        let placement = &self.placement;
        let state = placement.mark_fold_state();
        let database = Uuid::from_bytes(home.cut().basis.database_id());
        let definition = |at: Version| home.meta.index().definition(table, Cut::new(database.into_bytes(), at.0))
            .filter(|definition| !definition.dropped).map(|definition| definition.generation);
        let generation = definition(at).ok_or_else(incomplete)?;
        if definition(through) != Some(generation)
            || home.meta.shard_placement().mark_fold_state().incarnation() != state.incarnation()
        {
            return Err(incomplete());
        }
        let judge = state.judge().filter(|judge| through.0 <= judge.fold.w).ok_or_else(incomplete)?;
        if at.0 < state.placed_from() || at.0 < placement.trail_floor()
            || judge.undone.iter().any(|interval| interval.cap_version < through.0 && interval.marker_version > at.0)
        {
            return Err(incomplete());
        }
        self.require_history_through(at)?;
        let mut owners = self.every_shard();
        owners.extend(placement.owners_between(place, at.0, through.0)?);
        let lower = self.pin_cut(&owners, at).await?;
        let incarnation = state.incarnation().marker_position();
        let coverage = Selection { tables: Vec::new(), windows: vec![CellRange::ALL] };
        let basis = build(logs, database, placement, Some(&home), at, &coverage, &ReadKind::Coverage, incarnation).await?;
        let page = self.pin_cut(&owners, through).await?;
        build(logs, database, placement, Some(&home), through, &coverage, &ReadKind::Coverage, incarnation).await?;
        let trail = proven_trail(placement, &basis, &cells, through).ok_or_else(incomplete)?;
        let retained_home = page.part(ShardId::HOME).ok_or_else(incomplete)?.head();
        require_carried_window(placement, retained_home, &cells, at, through)?;
        if trail.iter().flat_map(|(_, runs)| runs).any(|run| {
            let owner = ShardId(run.shard);
            page.part(owner).is_none() && !self.history_carried(owner)
        }) {
            return Err(incomplete());
        }
        let place_digest = home.snapshot().lineage_keys().change_place(table, name);
        let window = PinnedKeyedHistory {
            basis, lower, page, table: table.clone(), place: place_digest, key: key.clone(),
            lane: lane.clone(), trail, placed: !cells.is_empty(),
        };
        window.require_held()?;
        Ok(window)
    }
}

impl PinnedKeyedHistory {
    pub fn basis(&self) -> &Certificate { &self.basis }
    pub fn page(&self) -> &PinnedCut { &self.page }
    pub fn place_digest(&self) -> Iid { self.place }

    pub fn require_held(&self) -> Result<()> {
        self.lower.require_held()?;
        self.page.require_held()
    }

    /// Matches a route with its signed cell and marker admission on the original decision.
    /// A duplicate adopted by another holder resolves to the same custodian.
    pub fn admit_receipt(&self, shard: ShardId, at: Version, row: &KeyedRowAddress) -> Result<Option<Access>> {
        self.require_held()?;
        let position = WriterChangeCursor::event(at, row.writer_receipt);
        if at < self.lower.version() || at > self.page.version() || row.place_digest != self.place
            || !row.coordinate(&self.key).is_some_and(|hash| self.lane.windows().any(|(range, after)| {
                range.contains(hash) && position > after
            }))
        {
            return Ok(None);
        }
        let part = self.page.part(shard).ok_or_else(incomplete)?;
        let commit = part.head().meta.index().row_addresses(at..=at).next().ok_or_else(incomplete)?;
        if commit.keyed_row(row.writer_receipt) != Some(row) {
            return Err(incomplete());
        }
        let signed = commit.positioned_rows_from(Some(row.writer_receipt))
            .and_then(|mut rows| rows.next())
            .filter(|(signed, key)| *key == row.writer_receipt && signed.table == self.table)
            .ok_or_else(incomplete)?;
        let cell = if self.placed { Cell::At(row.iid.cell()) } else { Cell::Home };
        if signed.0.cell != cell {
            return Err(incomplete());
        }
        let original = owner_at(&self.trail, cell, at).ok_or_else(incomplete)?;
        if original.0 != signed.0.owner {
            return Err(incomplete());
        }
        let custodian = if self.page.part(original).is_some() {
            original
        } else {
            owner_at(&self.trail, cell, self.page.version()).ok_or_else(incomplete)?
        };
        Ok((custodian == shard).then_some(Access { governed: signed.0.governed }))
    }
}

fn incomplete() -> Anomaly {
    Anomaly::from_code(crate::CERTIFICATE_REQUIRED, "A keyed window requires certified retained custody at its cursor pin")
}

fn cursor_cut(hold: &PlaceCensusHold, lane: &Lane<WriterChangeCursor>) -> Option<Version> {
    (hold.from <= lane.retained_after().version()).then_some(hold.from)
}

pub(super) fn require_carried_window(
    placement: &ShardPlacement, home: &HeadState, cells: &[CellRange], after: Version, through: Version,
) -> Result<()> {
    for change in placement.changes(after.0, through.0) {
        if !change.places.iter().filter_map(|range| range.cells()).any(|moved| cells.iter().any(|cell| moved.overlaps(cell))) {
            continue;
        }
        let receiver = change.to.shard;
        let givers = change.from.iter().copied().filter(|giver| *giver != receiver);
        for giver in givers {
            let carried = if receiver == ShardId::HOME {
                home.catalog().composed_merges().get(&Version(change.version)).is_some_and(|at| *at <= through)
                    || placement.merged_streams().any(|(_, merge)| {
                        merge.shard() == giver && merge.place() == change.version
                            && merge.ended().is_some_and(|end| end <= through.0)
                    })
            } else {
                placement.adopted(receiver, change.version)
                    || home.catalog().shard_roots().iter().any(|root| {
                        root.shard == receiver && change.version < root.frontier.0 && root.frontier <= through
                    })
            };
            if !carried { return Err(incomplete()); }
        }
    }
    Ok(())
}

pub(super) fn member_cells(home: &HeadState, table: &TableRef, name: &[u8]) -> Result<Vec<CellRange>> {
    let storage_key = rtdb_value::place::row_key(name, b"");
    if let Some(Cell::At(cell)) = rtdb_tx::typed::placer::sliced_cell(home, table, &storage_key)? {
        let window = CellRange::wide(u128::from(cell), u128::from(cell) + 1).ok_or_else(incomplete)?;
        return Ok(vec![window]);
    }
    Ok(rtdb_tx::typed::placer::declared_place(home, table, name).cells().into_iter().collect())
}

fn physical_scope(
    home: &HeadState, table: &TableRef, name: &[u8], key: &KeySelector, lane: &Lane<WriterChangeCursor>,
) -> Result<(Place, Vec<CellRange>)> {
    let storage_key = rtdb_value::place::row_key(name, b"");
    if let Some(Cell::At(cell)) = rtdb_tx::typed::placer::sliced_cell(home, table, &storage_key)? {
        let window = CellRange::wide(u128::from(cell), u128::from(cell) + 1).ok_or_else(incomplete)?;
        return Ok((Cell::At(cell).place(), vec![window]));
    }
    let place = rtdb_tx::typed::placer::declared_place(home, table, name);
    let Some(cells) = place.cells() else { return Ok((place, Vec::new())); };
    match key {
        KeySelector::RowId => {
            let start = u128::from(cells.start);
            let windows = lane.windows().map(|(range, _)| {
                CellRange::wide(start + u128::from(range.start()), start + u128::from(range.end())).ok_or_else(incomplete)
            }).collect::<Result<Vec<_>>>()?;
            Ok((place, windows))
        }
        KeySelector::DeclaredColumn(_) => Ok((place, vec![cells])),
    }
}

pub(super) fn proven_trail(
    placement: &ShardPlacement, basis: &Certificate, cells: &[CellRange], through: Version,
) -> Option<Vec<(Version, Vec<PlacementLeaf>)>> {
    proven_trail_from(placement, basis, cells, Version(basis.version), through)
}

pub(super) fn proven_trail_from(
    placement: &ShardPlacement, basis: &Certificate, cells: &[CellRange], after: Version, through: Version,
) -> Option<Vec<(Version, Vec<PlacementLeaf>)>> {
    let state = placement.mark_fold_state();
    let judge = state.judge()?;
    let root = basis.judge.fold.trail.tree_root();
    let (_, trail) = trail_at(state, judge, through, Some(after))?;
    let hashes: Vec<_> = trail.leaves.iter().map(FoldLeaf::leaf).collect();
    if trail.leaves.first()?.version > after.0 || !trail.proof.verifies(&hashes, &root) {
        return None;
    }
    trail.leaves.iter().take_while(|leaf| leaf.version <= through.0).enumerate().map(|(index, leaf)| {
        let opening = state.trail_opening(trail.proof.first.checked_add(index as u64)?)?;
        if tree_of(&opening.placement) != leaf.placement { return None; }
        let mut clipped = Vec::new();
        for wanted in cells {
            let mut covered = Vec::new();
            for entry in &opening.placement {
                if let Some(found) = (CellRange { start: entry.start, end: entry.end }).intersect(wanted) {
                    covered.push(found);
                    clipped.push(PlacementLeaf { start: found.start, end: found.end, shard: entry.shard });
                }
            }
            CellRange::tiles(&covered, wanted).ok()?;
        }
        Some((Version(leaf.version), clipped))
    }).collect()
}

pub(super) fn owner_at(trail: &[(Version, Vec<PlacementLeaf>)], cell: Cell, at: Version) -> Option<ShardId> {
    let (_, runs) = trail.get(trail.partition_point(|(version, _)| *version <= at).checked_sub(1)?)?;
    if cell == Cell::Home { return Some(ShardId::HOME); }
    runs.iter().find(|run| (CellRange { start: run.start, end: run.end }).contains(cell)).map(|run| ShardId(run.shard))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed::changes::lanes::{LaneEdit, LanePartition};
    use rtdb_value::cell::KeyHashRange;

    #[test]
    fn keyed_history_rejects_a_pin_at_the_newer_merge_frontier() {
        let at = |version| WriterChangeCursor::commit(Version(version));
        let initial = LanePartition::new(KeyHashRange::new(0, 100).unwrap(), at(10), Version(11));
        let root = initial.lane(0).unwrap().guard();
        let split = initial.decide(LaneEdit::Split { lane: root, at_hash: 50 }, Version(12)).unwrap();
        let left = split.lane(0).unwrap().guard();
        let edited = split.decide(LaneEdit::Advance { lane: left, through: at(14) }, Version(15)).unwrap();
        let left = edited.lane(0).unwrap().guard();
        let right = edited.lane(50).unwrap().guard();
        let merge = edited.decide(LaneEdit::Merge { left, right }, Version(16)).unwrap();
        let lane = merge.lane(0).unwrap();
        let hold = |from| PlaceCensusHold { name: "reaction".into(), opened: Version(17), from: Version(from) };
        assert_eq!(cursor_cut(&hold(10), lane), Some(Version(10)));
        assert_eq!(cursor_cut(&hold(14), lane), None);
    }
}
