//! The retained place census of a placed database (R77 at N > 1; SHARD-v2 R57 §3, §4, R43, R52).
//!
//! The unsharded census reads one head's retained occupancy postings at one cut. A placed database holds a table's postings at the
//! owners of its rows' cells, so the census reads one part per owner under one pinned cut and merges them:
//!
//! - **The complete cell inventory.** The cut pins every owner of the database ([`ShardReads::census_cut`]), and the cells the
//!   owners name at the cut, each by its own pinned placement map, must tile all `2^64` cells ([`certify_inventory`]): an owner
//!   left out, or one whose head has not folded a `Place` at or below the cut, refuses the census
//!   [`INCOMPLETE`](rtdb_writer::errors::INCOMPLETE), retryably, never an answer short of it.
//! - **Postings by cell custody.** A part keeps only the postings of the cells it owns at the cut ([`keep_custody`]): a giver's
//!   historical copy of a moved cell and its receiver's adopted one are one posting, counted once, at the owner at the cut.
//! - **Per-place evidence merged across owners.** The kept postings of every owner are read together, so a split place is one
//!   extent whose first surviving version is the earliest of any owner's ([`rtdb_index::occupancy::extents`]).
//! - **The admitted erasure state.** One fingerprint binds the committed family mask's closed units and every owner's own erases
//!   at or below the cut ([`census_erasure`]); the census's continuation and its terminal witness carry it, and a guard judged
//!   under another erasure state is an invalid read witness.
//!
//! The ordered guard of a census witness ([`judge_placed_census`]) holds every owner of the database at the decision's predecessor,
//! including owners that could create a place absent from the census, certifies the same inventory there, merges the same
//! custody-filtered evidence, and judges the premise once: a place whose first surviving put lies above the census cut conflicts.
//!
//! At N = 1 none of this runs: the census reads home's head alone, as the unsharded census does.

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::{EraseBasis, LineageErasures};
use rtdb_fold_persisted::{head::HeadState, history::ShardPlacement, index::{IndexSections, occupancy_sections_at}};
use rtdb_format::log_record::shard::ShardId;
use rtdb_index::{
    occupancy,
    section::{EraseMask, IndexRead, ScanDirection, Section, SignedEntry},
    witness::{PlaceCensusPremise, WitnessEvidence},
};
use rtdb_tx::transact::OwnerJudgment;
use rtdb_typed::{filter::WitnessSelection, summary_witness::SummaryWitness};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    cell::{Cell, CellRange},
    coord::Version,
    error::{Anomaly, Result},
    id::{Iid, TableRef},
    index_key::KeyRange,
    labels::{ReaderScope, RowAccess},
};
use sha2::{Digest, Sha256};

use super::{
    pinned::PinnedCut,
    read::{ShardReads, retired_below},
    tiling::{Answer, require_tiling},
};

impl ShardReads {
    /// The pinned cut a placed census reads at `at`: every owner of the database, pinned and complete through `at`, whose
    /// named cells tile the whole cell space at the cut ([`certify_inventory`]). Refused
    /// [`INCOMPLETE`](rtdb_writer::errors::INCOMPLETE) otherwise.
    pub async fn census_cut(&self, at: Version) -> Result<PinnedCut> {
        let cut = self.pin_cut(&self.every_shard(), at).await?;
        certify_inventory(&self.placement, cut.parts().map(|part| (part.shard(), part.head())), at)?;
        Ok(cut)
    }
}

/// Refuses, retryably, owners whose named cells at `at`, each by the placement map of its own head, do not tile every cell of the
/// database exactly, judged against `placement` (the reader's map): the census's complete cell inventory.
pub(crate) fn certify_inventory<'a>(
    placement: &ShardPlacement, owners: impl Iterator<Item = (ShardId, &'a HeadState)>, at: Version,
) -> Result<()> {
    let answers = owners.map(|(shard, head)| Answer::at_cut(placement, head.meta.shard_placement(), shard, at.0))
        .collect::<Result<Vec<_>>>()?;
    require_tiling(placement, at.0, &CellRange::ALL, &answers)
}

/// Whether `table`'s rows lie at the cells of their places: a table placed by its keys' places. A table this head cannot key is
/// home's, whose rows lie at `Cell::Home`.
fn placed_by_cell(head: &HeadState, table: &TableRef) -> bool {
    head.snapshot().row_iids(table).is_ok_and(|iids| !iids.class().is_home())
}

/// The owner at `at` of the cell of the row an occupancy posting asserts: its iid's cell for a table placed by cell, home's
/// otherwise.
fn custodian(placement: &ShardPlacement, by_cell: bool, entry: &SignedEntry, at: Version) -> Result<ShardId> {
    let cell = if by_cell { Cell::At(Iid(entry.version.iid).cell()) } else { Cell::Home };
    Ok(placement.owner_at(cell, at.0)?.shard)
}

/// The postings among `entries`, read at `shard`, of the cells `shard` holds in custody by `custody`: a posting of a cell another
/// owner holds at the cut is that owner's to report.
pub(crate) fn keep_custody<'a>(
    shard: ShardId, entries: impl Iterator<Item = &'a SignedEntry>, mut custody: impl FnMut(&SignedEntry) -> Result<ShardId>,
) -> Result<Section> {
    let mut kept = Vec::new();
    for entry in entries {
        if custody(entry)? == shard {
            kept.push(entry.clone());
        }
    }
    Ok(Section::new(kept))
}

/// Every owner's retained occupancy postings of one table at one cut, each kept to the cells the owner holds there, read together.
pub struct OwnerOccupancy {
    sections: Vec<Section>,
    at: u64,
    mask: EraseMask,
    /// The owners' admitted reads, holding their memory charge while the merged postings live.
    _held: Vec<IndexSections>,
}

impl OwnerOccupancy {
    /// The merged postings at the cut: [`occupancy::extents`] over it yields one extent per place, across owners.
    pub fn read(&self) -> IndexRead<'_> { IndexRead::new(&self.sections, self.at, &self.mask) }
}

/// The retained occupancy of `table` within `range` at `at`, merged across `owners` (each `(shard, head)`, the head admitted under
/// the read's family mask): each owner's postings read through the one retained read ([`occupancy_sections_at`]) and kept to the
/// cells it owns at `at` by `placement` ([`keep_custody`]).
pub async fn merged_occupancy(
    owners: &[(ShardId, HeadState)], placement: &ShardPlacement, storage: &BufferPool, budget: &Arc<MemoryBudget>, table: &TableRef,
    range: &KeyRange, at: Version,
) -> Result<OwnerOccupancy> {
    let by_cell = owners.first().is_some_and(|(_, head)| placed_by_cell(head, table));
    let mut sections = Vec::with_capacity(owners.len());
    let mut held = Vec::with_capacity(owners.len());
    for (shard, head) in owners {
        let read = occupancy_sections_at(head.snapshot(), storage, table, range, at.0, budget).await?;
        let kept = {
            let entries = read.read();
            keep_custody(*shard, entries.entries(range, ScanDirection::Forward), |entry| custodian(placement, by_cell, entry, at))?
        };
        sections.push(kept);
        held.push(read);
    }
    Ok(OwnerOccupancy { sections, at: at.0, mask: EraseMask::default(), _held: held })
}

/// The erasure state a placed census is admitted under at `at`: the closed units of the committed family mask `family`, and each
/// owner's own erases at or below `at`, in shard order. A census page's continuation and its witness carry it; a guard judged
/// where it differs is an invalid read witness, so a changed erasure state invalidates the evidence before judgment.
pub fn census_erasure(family: &LineageErasures, owners: &[(ShardId, HeadState)], at: Version) -> [u8; 32] {
    let mut stamp = Sha256::new_with_prefix(b"rtdb.shard/place-census-erasure/v1\0");
    let closed: Vec<[u8; 32]> = family.closed_units().collect();
    stamp.update((closed.len() as u64).to_be_bytes());
    for unit in &closed {
        stamp.update(unit);
    }
    let mut ordered: Vec<&(ShardId, HeadState)> = owners.iter().collect();
    ordered.sort_by_key(|(shard, _)| *shard);
    stamp.update((ordered.len() as u64).to_be_bytes());
    for (shard, head) in ordered {
        stamp.update(shard.0.to_be_bytes());
        let erases: Vec<_> = EraseBasis::erases_above(head, 0).into_iter().filter(|(position, _)| *position <= at.0).collect();
        stamp.update((erases.len() as u64).to_be_bytes());
        for (position, time) in erases {
            stamp.update(position.to_be_bytes());
            stamp.update(time.0.to_be_bytes());
        }
    }
    stamp.finalize().into()
}

/// The ordered guard of a census witness at a placed database (R77; SHARD-v2 R43): `heads` holds every owner of the database at
/// the decision's predecessor `before` (home among them), read under `family`, the deciding writer's committed family mask. The
/// witness is invalid where its context, retention, table generation, reader authority or erasure state no longer hold; otherwise
/// the owners must tile every cell at `before` (an owner with incomplete coverage refuses the whole operation), and the premise
/// conflicts at `before` where a place's first surviving put, merged across owners by cell custody, lies above the census cut.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn judge_placed_census(
    heads: &[(ShardId, HeadState)], placement: &ShardPlacement, buffers: &Arc<BufferPool>,
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, premise: &PlaceCensusPremise, scope: &ReaderScope,
    family: &Arc<LineageErasures>, before: Version,
) -> Result<OwnerJudgment> {
    let mut owners: Vec<(ShardId, HeadState)> = heads.iter().map(|(shard, head)| (*shard, super::admit_owner(head, family))).collect();
    owners.sort_by_key(|(shard, _)| *shard);
    owners.dedup_by_key(|(shard, _)| *shard);
    let home = owners.iter().find(|(shard, _)| *shard == ShardId::HOME).map(|(_, head)| head).ok_or_else(|| {
        Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A placed census guard needs home's part at the ordered predecessor")
    })?;
    let meta = &home.meta;
    let minted = witness.cut().basis;
    let since = minted.position();
    let table = witness.selection().table.table_ref();
    let generation_holds = |definition: Option<&rtdb_fold_persisted::meta::BranchTable>| {
        definition.is_some_and(|definition| !definition.dropped && definition.generation == premise.generation)
    };
    let invalid = since > before.0
        || witness.check_context(home.cut().basis.database_id(), meta.incarnation_at(home.cut().basis.position()), scope).is_err()
        || retired_below(meta.raised_floor(), minted.version()).is_err()
        || premise.section.table != table
        || census_erasure(family, &owners, before) != premise.erasure
        || !generation_holds(meta.definition_at_version(&table, minted.version()))
        || !generation_holds(meta.table(&table))
        || scope.for_table(meta.visibility(&table).is_some()) != RowAccess::All;
    if invalid {
        return Ok(OwnerJudgment::Invalid);
    }
    certify_inventory(placement, owners.iter().map(|(shard, head)| (*shard, head)), before)?;
    let range = occupancy::after(None);
    let merged = merged_occupancy(&owners, placement, buffers, buffers.read_memory(), &table, &range, before).await?;
    let new = occupancy::count_new(&merged.read(), &range, premise.generation, since)?;
    Ok(OwnerJudgment::Checked { first: (new != 0).then_some(before), expiry: None })
}

#[cfg(test)]
mod tests {
    use rtdb_index::projection::VersionId;

    use super::*;

    fn version(cell: u64, ordinal: u64) -> VersionId {
        let mut iid = [0; 16];
        iid[..8].copy_from_slice(&cell.to_be_bytes());
        VersionId { iid, system_from: 7, version: ordinal + 1, ordinal }
    }

    /// The owner of a posting by the cell its iid starts with: shard 1 owns the cells of place `0x50` from coordinate `0x8000_0000`.
    fn owner(entry: &SignedEntry) -> Result<ShardId> {
        let cell = Iid(entry.version.iid).cell();
        Ok(if cell >= (0x50u64 << 32 | 0x8000_0000) && cell < (0x51u64 << 32) { ShardId(1) } else { ShardId::HOME })
    }

    #[test]
    fn a_split_place_is_one_extent_at_the_earliest_first_put_of_any_owner_and_a_copy_outside_custody_counts_once() {
        let low = 0x50u64 << 32 | 0x10;
        let high = 0x50u64 << 32 | 0x9000_0000;
        // Home holds its own cell's put at 4 and a historical copy of the cell it gave shard 1 (put at 2); shard 1 holds that cell.
        let home = [
            occupancy::posting(b"split", version(low, 0), 4, []),
            occupancy::posting(b"split", version(high, 1), 2, []),
            occupancy::posting(b"home-only", version(0x10, 2), 3, []),
        ];
        let one = [occupancy::posting(b"split", version(high, 1), 2, []), occupancy::posting(b"fresh", version(0x50u64 << 32 | 0xa000_0000, 3), 6, [])];
        let sections = vec![
            keep_custody(ShardId::HOME, home.iter(), owner).unwrap(),
            keep_custody(ShardId(1), one.iter(), owner).unwrap(),
        ];
        assert_eq!(sections[0].entries().len(), 2, "home keeps only the cells it holds at the cut");
        let mask = EraseMask::default();
        let read = IndexRead::new(&sections, 6, &mask);
        let extents = occupancy::extents(&read, &occupancy::after(None), 0).collect::<Result<Vec<_>>>().unwrap();
        assert_eq!(extents, [
            occupancy::Extent { place: b"fresh".to_vec(), first: 6, last: 6 },
            occupancy::Extent { place: b"home-only".to_vec(), first: 3, last: 3 },
            occupancy::Extent { place: b"split".to_vec(), first: 2, last: 4 },
        ]);
        assert_eq!(occupancy::count_new(&read, &occupancy::after(None), 0, 4).unwrap(), 1, "only the place first put above the census cut is new");
    }

    #[test]
    fn a_posting_outside_every_owner_s_custody_is_never_kept_twice() {
        let cell = 0x50u64 << 32 | 0x9000_0000;
        let copies = [occupancy::posting(b"split", version(cell, 1), 2, [])];
        let kept = [ShardId::HOME, ShardId(1)].map(|shard| keep_custody(shard, copies.iter(), owner).unwrap().entries().len());
        assert_eq!(kept, [0, 1]);
    }
}
