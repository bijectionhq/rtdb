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
//! A census under a named hold (R81 at N > 1) pages the same merge, one bounded page at a time:
//!
//! - **Every owner keeps the hold.** The page's pinned cut is fresh, and each owner's own durable head must keep the named hold
//!   exactly as home recorded it ([`ShardReads::held_census_cut`], [`certify_holds`]): its enrollment, window and cursor, which R76's
//!   floor mail gives every owner, so no owner's trim, flush or compaction passes the hold while the traversal lasts. An owner
//!   that keeps none, or another enrollment of the name, refuses the page [`INCOMPLETE`](rtdb_writer::errors::INCOMPLETE).
//! - **Runs merged into one frontier.** Each owner's admitted runs are visited one at a time, each filtered to the cells the owner
//!   holds at the page's cut, and offered to the one shared [`occupancy::Frontier`] ([`offer_owner_occupancy`]); no owner's postings
//!   are held beside it.
//! - **Judged over the passed range alone.** The ordered guard of a page's range witness ([`judge_placed_census_range`]) certifies
//!   that every owner at the predecessor still keeps the same hold, that the owners tile every cell there, and hands the merged range
//!   to the shared verdict ([`rtdb_typed::place_census::Predecessor::judge_range`]): a place first put above the page's cut inside
//!   the range conflicts, and one outside it never does.
//!
//! At N = 1 none of this runs: the census reads home's head alone, as the unsharded census does.

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::{EraseHead, LineageErasures};
use rtdb_fold_persisted::{
    head::HeadState,
    history::ShardPlacement,
    index::{IndexSections, occupancy_sections_at, visit_occupancy_runs},
};
use rtdb_format::log_record::shard::ShardId;
use rtdb_index::{
    occupancy::{self, Frontier},
    section::{EraseMask, IndexRead, ScanDirection, Section, SignedEntry},
    witness::{PlaceCensusHold, PlaceCensusPremise, PlaceCensusRangePremise, WitnessEvidence},
};
use rtdb_tx::transact::OwnerJudgment;
use rtdb_typed::{
    filter::WitnessSelection,
    place_census::{Judgment, Predecessor, named_hold},
    summary_witness::SummaryWitness,
};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    cell::{Cell, CellRange},
    coord::Version,
    error::{Anomaly, Result},
    id::{Iid, TableRef},
    index_key::KeyRange,
    labels::ReaderScope,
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

    /// The pinned cut one page of a census under the named `hold` reads at `at` (R81): a certified census cut ([`Self::census_cut`])
    /// whose every owner keeps `hold`, as home recorded it, in its own durable head ([`certify_holds`]).
    pub async fn held_census_cut(&self, at: Version, hold: &PlaceCensusHold) -> Result<PinnedCut> {
        let cut = self.census_cut(at).await?;
        certify_holds(cut.parts().map(|part| (part.shard(), part.head())), hold)?;
        Ok(cut)
    }
}

/// The named hold `name` as the owner's own head keeps it (R76: every owner folds home's holds in its own stream), `None` where it
/// keeps none, refused [`CUT_RETIRED`](rtdb_writer::errors::CUT_RETIRED) where the history the hold names lies below its floor.
fn kept_hold(head: &HeadState, name: &str) -> Result<Option<PlaceCensusHold>> {
    let Some(pin) = head.meta.pin(name).filter(|pin| pin.time >= head.catalog().fold().read_floor()) else { return Ok(None) };
    let retained = head.meta.raised_floor().map_or(Version(0), |raised| Version(raised.position));
    named_hold(name.to_owned(), Some(pin), retained).map(Some)
}

/// Refuses, retryably, an owner among `owners` whose own head does not keep `hold` exactly as home recorded it: no hold, or another
/// enrollment of its name. Home's floor mail has not reached that owner, so its trim or compaction may pass what the hold names.
pub(crate) fn certify_holds<'a>(owners: impl Iterator<Item = (ShardId, &'a HeadState)>, hold: &PlaceCensusHold) -> Result<()> {
    for (shard, head) in owners {
        if kept_hold(head, &hold.name)?.as_ref() != Some(hold) {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "An owner of a placed census does not keep the named hold as home recorded it")
                .with_context("shard", shard.0.into()));
        }
    }
    Ok(())
}

/// The hold every one of `owners` keeps under `name`, `None` where any owner keeps none, keeps one its history has outrun, or keeps
/// another enrollment: the live hold an ordered range witness is judged under.
fn common_hold<'a>(owners: impl Iterator<Item = &'a HeadState>, name: &str) -> Option<PlaceCensusHold> {
    let mut common: Option<PlaceCensusHold> = None;
    for head in owners {
        let kept = kept_hold(head, name).ok().flatten()?;
        if common.get_or_insert_with(|| kept.clone()) != &kept {
            return None;
        }
    }
    common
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

/// The postings of one admitted sorted run that `shard` holds in custody by `custody`, in the run's order: a posting of a cell another
/// owner holds is that owner's to offer, and a failed read or custody lookup passes on as the run's error.
fn custody_run<'a, 'run>(
    shard: ShardId, entries: &'run mut dyn Iterator<Item = Result<&'a SignedEntry>>,
    custody: &'run mut impl FnMut(&SignedEntry) -> Result<ShardId>,
) -> impl Iterator<Item = Result<&'a SignedEntry>> {
    entries.filter_map(move |entry| match entry {
        Err(error) => Some(Err(error)),
        Ok(entry) => match custody(entry) {
            Ok(owner) => (owner == shard).then_some(Ok(entry)),
            Err(error) => Some(Err(error)),
        },
    })
}

/// Offers the retained occupancy of `table` within `range` at `at`, every owner's admitted runs visited one at a time
/// ([`visit_occupancy_runs`]) and each filtered to the cells that owner holds at `at` by `placement`, to the one `frontier` of a
/// page or a guard (R81): the merge holds the frontier's bounded keys and the run being visited, never the owners' postings together.
/// An owner whose run is not covered refuses the whole read, as the unplaced census does.
pub async fn offer_owner_occupancy(
    frontier: &mut Frontier, generation: u64, owners: &[(ShardId, HeadState)], placement: &ShardPlacement, storage: &BufferPool,
    budget: &Arc<MemoryBudget>, table: &TableRef, range: &KeyRange, at: Version,
) -> Result<()> {
    let by_cell = owners.first().is_some_and(|(_, head)| placed_by_cell(head, table));
    let mut custody = |entry: &SignedEntry| custodian(placement, by_cell, entry, at);
    for (shard, head) in owners {
        visit_occupancy_runs(
            head.snapshot(), storage, table, range, at.0, budget,
            |entries| frontier.offer_run(custody_run(*shard, entries, &mut custody), generation),
        ).await?;
    }
    Ok(())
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
        let erases: Vec<_> = head.erases_above(0).into_iter().filter(|(position, _)| *position <= at.0).collect();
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
    let Some(Ordered { owners, table, since, predecessor }) = ordered_owners(heads, witness, scope, family, before)? else {
        return Ok(OwnerJudgment::Invalid);
    };
    if !predecessor.admits(&table, premise) {
        return Ok(OwnerJudgment::Invalid);
    }
    certify_inventory(placement, owners.iter().map(|(shard, head)| (*shard, head)), before)?;
    let range = occupancy::after(None);
    let merged = merged_occupancy(&owners, placement, buffers, buffers.read_memory(), &table, &range, before).await?;
    let new = occupancy::count_new(&merged.read(), &range, premise.generation, since)?;
    Ok(OwnerJudgment::Checked { first: (new != 0).then_some(before), expiry: None })
}

/// The ordered guard of one page's range witness at a placed database (R81; SHARD-v2 R43): `heads` holds every owner of the database
/// at the decision's predecessor `before`, as for [`judge_placed_census`]. Beyond the whole-table checks, every owner at the
/// predecessor must still keep the named hold the page was issued under, exactly as it recorded it ([`common_hold`]); the owners must
/// tile every cell there; and the verdict is the shared one ([`Predecessor::judge_range`]) over the merged postings of the page's
/// passed range alone: a place whose first surviving put lies above the page's cut inside the range conflicts at `before`, one
/// outside it never does.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn judge_placed_census_range(
    heads: &[(ShardId, HeadState)], placement: &ShardPlacement, buffers: &Arc<BufferPool>,
    witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, page: &PlaceCensusRangePremise, scope: &ReaderScope,
    family: &Arc<LineageErasures>, before: Version,
) -> Result<OwnerJudgment> {
    let Some(Ordered { owners, table, since, predecessor }) = ordered_owners(heads, witness, scope, family, before)? else {
        return Ok(OwnerJudgment::Invalid);
    };
    let held = common_hold(owners.iter().map(|(_, head)| head), &page.hold.name);
    if !predecessor.admits_range(&table, page, since, held.as_ref()) {
        return Ok(OwnerJudgment::Invalid);
    }
    certify_inventory(placement, owners.iter().map(|(shard, head)| (*shard, head)), before)?;
    let mut frontier = Frontier::for_guard();
    offer_owner_occupancy(
        &mut frontier, page.census.generation, &owners, placement, buffers, buffers.read_memory(), &table, &page.range, before,
    ).await?;
    let judgment = predecessor.judge_range(&table, page, since, held.as_ref(), |_, _, since| frontier.has_new(since))?;
    Ok(match judgment {
        Judgment::Invalid => OwnerJudgment::Invalid,
        Judgment::Checked { conflict } => OwnerJudgment::Checked { first: conflict, expiry: None },
    })
}

/// What a census guard at a placed database reads at the ordered predecessor before it looks at a premise.
struct Ordered<'a> {
    /// Every owner's head, admitted under the deciding writer's family mask, in shard order.
    owners: Vec<(ShardId, HeadState)>,
    table: TableRef,
    /// The position of the witness's cut.
    since: u64,
    /// The table, erasure and authority evidence at the predecessor.
    predecessor: Predecessor<'a>,
}

/// The owners of `heads` admitted under `family`, and the predecessor evidence at `before` read from home's part: `None` where the
/// witness's context, cut or retention no longer holds, which makes it an invalid read witness. Home's part is required: its absence
/// refuses [`INCOMPLETE`](rtdb_writer::errors::INCOMPLETE).
fn ordered_owners<'a>(
    heads: &[(ShardId, HeadState)], witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, scope: &'a ReaderScope,
    family: &Arc<LineageErasures>, before: Version,
) -> Result<Option<Ordered<'a>>> {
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
    if since > before.0
        || witness.check_context(home.cut().basis.database_id(), meta.incarnation_at(home.cut().basis.position()), scope).is_err()
        || retired_below(meta.raised_floor(), minted.version()).is_err()
    {
        return Ok(None);
    }
    let generation = |definition: Option<&rtdb_fold_persisted::meta::BranchTable>| {
        definition.filter(|definition| !definition.dropped).map(|definition| definition.generation)
    };
    let predecessor = Predecessor {
        version: before,
        retained_generation: generation(meta.definition_at_version(&table, minted.version())),
        generation: generation(meta.table(&table)),
        erasure: census_erasure(family, &owners, before),
        access: scope.for_table(meta.visibility(&table).is_some()),
    };
    Ok(Some(Ordered { owners, table, since, predecessor }))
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

    /// One page of a held census as the hosted reader reads it (R81): each owner's sorted run, in the range after `after`, filtered to
    /// the cells that owner holds by `custody`, offered to the one frontier of `limit` places and one lookahead. Answers the page's
    /// places and whether more lie beyond it. (GUESSED fixtures, unrun: the runs stand for what `visit_occupancy_runs` supplies.)
    fn page(
        runs: &[(ShardId, &[SignedEntry])], mut custody: impl FnMut(&SignedEntry) -> Result<ShardId>, after: Option<&[u8]>, limit: usize,
    ) -> (Vec<Vec<u8>>, bool) {
        let range = occupancy::after(after);
        let mut frontier = Frontier::for_page(std::num::NonZeroUsize::new(limit).unwrap());
        for (shard, run) in runs {
            let mut entries = run.iter().filter(|entry| entry.key >= range.0).map(|entry| -> Result<&SignedEntry> { Ok(entry) });
            frontier.offer_run(custody_run(*shard, &mut entries, &mut custody), 0).unwrap();
        }
        let mut extents = frontier.extents().map(|extent| extent.unwrap().place);
        let places: Vec<Vec<u8>> = extents.by_ref().take(limit).collect();
        (places, extents.next().is_some())
    }

    /// R81 at N > 1: pages of a census under a named hold merge every owner's cell-filtered runs into one frontier, and a split of a
    /// cell between two pages (the second page's cut holds it at another owner) loses no place and lists none twice: each page is
    /// judged by the custody at its own cut, and the places are keyed by place, never by owner.
    #[test]
    fn held_pages_merge_the_owners_filtered_runs_into_one_frontier_and_a_split_between_pages_loses_no_place() {
        let (low, high) = (0x50u64 << 32 | 0x10, 0x50u64 << 32 | 0x9000_0000);
        let at = |place: &[u8], cell: u64, ordinal: u64, at: u64| occupancy::posting(place, version(cell, ordinal), at, []);
        // Before the split home holds every cell. After it shard 1 holds the high cell and home keeps a historical copy of it.
        let home = [at(b"a", low, 0, 1), at(b"b", high, 1, 2), at(b"c", high, 2, 3), at(b"d", low, 3, 4)];
        let one = [at(b"b", high, 1, 2), at(b"c", high, 2, 3)];
        let (home, one): (&[SignedEntry], &[SignedEntry]) = (&home, &one);

        let (first, more) = page(&[(ShardId::HOME, home)], |_| Ok(ShardId::HOME), None, 2);
        assert_eq!((first, more), (vec![b"a".to_vec(), b"b".to_vec()], true), "the first page, at a cut before the split");
        let (second, more) = page(&[(ShardId::HOME, home), (ShardId(1), one)], owner, Some(b"b"), 2);
        assert_eq!((second, more), (vec![b"c".to_vec(), b"d".to_vec()], false), "the second page, at a fresh cut after it: exactly the rest");

        let (whole, _) = page(&[(ShardId::HOME, home), (ShardId(1), one)], owner, None, 8);
        assert_eq!(whole, [b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()], "a place held at two owners is one place");
        let (copy_only, _) = page(&[(ShardId::HOME, home)], owner, None, 8);
        assert_eq!(copy_only, [b"a".to_vec(), b"d".to_vec()], "a giver's copy of a cell it no longer holds is not its posting to offer");
    }

    /// R81: a run filtered to custody passes on a failed custody lookup as the run's error, never as a missing place.
    #[test]
    fn a_custody_run_passes_on_a_failed_lookup_as_an_error() {
        let cell = 0x50u64 << 32 | 0x10;
        let run = [occupancy::posting(b"a", version(cell, 0), 1, [])];
        let mut entries = run.iter().map(|entry| -> Result<&SignedEntry> { Ok(entry) });
        let mut failing = |_: &SignedEntry| -> Result<ShardId> { Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "no owner")) };
        let mut kept = custody_run(ShardId::HOME, &mut entries, &mut failing);
        assert!(kept.next().is_some_and(|entry| entry.is_err()));
    }
}
