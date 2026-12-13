//! The deadline state of a birth at N > 1 (SHARD-v2 R60 P1 §4 "Deadline state", seam D): which database's deadline index gives
//! the child the slots of which rows, and which catalog listing gives it each row's folded deadlines, at the birth's one `u`.
//!
//! - **Catalog listings** ([`BirthDeadlineSources::folds`]): home's image and every `P*` owner's root, each at its share at `u`, as the
//!   child's catalog composes them. Each answers its cells exactly at the cut (Lemma A), so a row's folded deadlines at the cut are
//!   read from the listing whose share holds the row's cell.
//! - **Holder listings** ([`BirthDeadlines`]): the database whose deadline index held a cell's slots at `u`. That is the cell's
//!   owner at `u` once it adopted the `Place` that gave it the cell; before, the giver's slot is the exact one. A fork at `u = w`
//!   refuses such a cell retryably ([`Unadopted::Refuse`]); D′ at `u = C` takes the giver's ([`Unadopted::Giver`], the owner's
//!   ruling), and refuses retryably only where the holder cannot be determined.
//! - A reaction custody address names no row: it is held by each holder of a cell of its member place at `u`, whose slots of the
//!   cursor the birth joins by the handoff's rule.
//!
//! These are pure functions of the placement map, the listed roots and `u`.
//! The shard lifecycle reads the indices and folds them through `fold_persisted::row_deadlines`. At N = 1, and wherever no shard other than home held a cell at `u`, there is nothing to
//! compose: [`BirthDeadlines::at`] answers `None` and the child's deadline state is the parent's alone, as today.

use crate::HeadPlacement as _;
use crate::write::placement::PlacementFold;
use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::log_record::shard::ShardId;
use crate::shard_placement::ShardPlacement;
use rtdb_fold_persisted::{catalog::{BoundedCatalog, ShardRoot}, head::HeadState};
use rtdb_history::row_deadline::RowAddress;
use rtdb_value::{
    cell::{Cell, CellMask, CellRange}, coord::{TimedCut, Version}, error::{Anomaly, Result}, id::Place,
};
use uuid::Uuid;

use crate::{OwnerListing, Unadopted, owner::reads::fresh::{birth_custody, undeterminable, undeterminable_at}};

/// One database whose deadline index gives a birth's child slots (SHARD-v2 R60 P1 §4): the holder `shard`, the database that held its
/// stream at `u` (home's for home and for a shard whose stream lies in home's log), and the cells whose slots it held at `u`. Home's
/// listing also gives every row at `Cell::Home`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeadlineListing {
    pub shard: ShardId,
    pub database: Uuid,
    pub share: CellMask,
    pub home: bool,
}

/// The deadline holders of a birth at `u` (SHARD-v2 R60 P1 §4, D-a): every holder listing, home's first, then each other holder in
/// shard order; their shares tile the cell space, each cell in exactly one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BirthDeadlines {
    pub u: Version,
    pub listings: Vec<DeadlineListing>,
}

impl BirthDeadlines {
    /// The holders of a birth from a parent whose home database is `home`, whose map is `placement` and whose catalog lists `roots`,
    /// at `u`. Each cell's holder is its owner at `u` where the owner adopted the `Place` that gave it the cell at or below `u` (home
    /// recorded the `Adopted` by `u`, or a root of the owner's own at or below `u` lies above the `Place`); else `unadopted` decides,
    /// the giver judged by the same rule at `u` in turn ([`crate::deadline_owner_in_at`] for one cell). `None` where no shard other
    /// than home held a cell at `u`: the child's deadline state is then home's alone, as at N = 1.
    pub fn at(placement: &ShardPlacement, roots: &[ShardRoot], home: Uuid, u: Version, unadopted: Unadopted) -> Result<Option<Self>> {
        let undetermined = |error: Anomaly| undeterminable(error, unadopted, u);
        let mut placed = false;
        for shard in placement.shards().filter(|shard| *shard != ShardId::HOME) {
            placed |= !placement.cells_of_at(shard, u.0).map_err(undetermined)?.is_empty();
        }
        if !placed {
            return Ok(None);
        }
        let at_u: Vec<ShardRoot> = roots.iter().filter(|root| root.frontier <= u).cloned().collect();
        let mut held: BTreeMap<ShardId, Vec<CellRange>> = BTreeMap::new();
        let mut work = vec![(0u128, 1u128 << 64, u)];
        while let Some((start, end, at)) = work.pop() {
            for (from, to, shard) in owner_runs(placement, start, end, at).map_err(undetermined)? {
                if shard == ShardId::HOME {
                    held.entry(shard).or_default().extend(CellRange::wide(from, to));
                    continue;
                }
                for (a, b) in split_by_places(placement, from, to, at) {
                    let cell = Cell::At(u64::try_from(a).expect("a cell below 2^64"));
                    let custody = birth_custody(placement, cell, at, u, &at_u, unadopted)?;
                    match custody.place.filter(|_| !custody.adopted) {
                        None => held.entry(custody.owner.shard).or_default().extend(CellRange::wide(a, b)),
                        Some(place) => match unadopted {
                            Unadopted::Refuse => return Err(Anomaly::from_code(crate::errors::DEADLINE_HOLDER_UNADOPTED,
                                "At the birth's version a shard owned cells it had not adopted the Place of; fork again once it adopts")
                                .with_context("shard", custody.owner.shard.0.into()).with_context("place", place.into())
                                .with_context("at", u.0.into())),
                            // The giver held these cells just below the `Place`: judged there, at `u`, by the same rule.
                            Unadopted::Giver => work.push((a, b, Version(place.checked_sub(1).ok_or_else(|| undeterminable_at(u))?))),
                        },
                    }
                }
            }
        }
        let database = |shard: ShardId| if shard == ShardId::HOME { home } else { placement.database_at(shard, u.0).unwrap_or(home) };
        let home_share = CellMask::of(held.remove(&ShardId::HOME).unwrap_or_default());
        let mut listings = vec![DeadlineListing { shard: ShardId::HOME, database: home, share: home_share, home: true }];
        for (shard, ranges) in held {
            let share = CellMask::of(ranges);
            if !share.is_empty() {
                listings.push(DeadlineListing { shard, database: database(shard), share, home: false });
            }
        }
        Ok(Some(Self { u, listings }))
    }

    /// The holders of the reaction custody of `place` at `u`: home for `Home`, else every holder whose share meets one of the
    /// place's cells, the one holder of a place held whole and each custodian of a place several held, givers included where D′
    /// took one.
    pub fn reaction_holders(&self, place: Place) -> BTreeSet<ShardId> {
        let Some(window) = place.cells() else { return BTreeSet::from([ShardId::HOME]) };
        self.listings.iter().filter(|listing| listing.share.meets(&window)).map(|listing| listing.shard).collect()
    }

    /// Whether the listing of `shard` gives the child the reaction custody slot at `row`, a reaction custody address whose member
    /// place `locator` locates. An address that is no reaction custody address is no listing's here.
    pub fn holds_reaction(&self, shard: ShardId, locator: &rtdb_tx::typed::placer::Locator, row: &RowAddress) -> bool {
        let Some((member, _)) = rtdb_typed::submit::reaction::ReactionAddress::parts(&row.row_key) else { return false };
        self.reaction_holders(locator.place(&row.table, member)).contains(&shard)
    }
}

/// The owners of the cells `[start, end)` at `at`, as maximal runs of one owner, home's included: the map's cells at `at` per shard.
fn owner_runs(placement: &ShardPlacement, start: u128, end: u128, at: Version) -> Result<Vec<(u128, u128, ShardId)>> {
    let mut runs = Vec::new();
    for shard in placement.shards().chain([ShardId::HOME]).collect::<BTreeSet<_>>() {
        for range in placement.cells_of_at(shard, at.0)? {
            let (from, to) = (u128::from(range.start).max(start), range.end_wide().min(end));
            if from < to {
                runs.push((from, to, shard));
            }
        }
    }
    Ok(runs)
}

/// `[from, to)` cut at every bound of a `Place` at or below `at`: within each piece every cell was moved by the same `Place`
/// records, so the custody of its first cell is the custody of each.
fn split_by_places(placement: &ShardPlacement, from: u128, to: u128, at: Version) -> Vec<(u128, u128)> {
    let mut bounds: BTreeSet<u128> = BTreeSet::from([from, to]);
    for change in placement.changes(0, at.0) {
        for (start, end) in change.places.iter().filter_map(|range| range.bounds()) {
            bounds.extend([u128::from(start), end].into_iter().filter(|bound| from < *bound && *bound < to));
        }
    }
    let bounds: Vec<u128> = bounds.into_iter().collect();
    bounds.windows(2).map(|pair| (pair[0], pair[1])).collect()
}

/// Where a fold listing's head lies in a birth's sources: home's image, or the owner listing at this index.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FoldFrom {
    Home,
    Owner(usize),
}

/// [`BirthDeadlineSources::folds`] over its two facts: `listings`, the deadline holders at `u`, and `owners`, the shard and share of
/// each catalog listing, in listing order. Each holder with a catalog listing reads its own share from it, home's at `Cell::Home`
/// too; the cells of a holder with none are left to the catalog listing that owns them, so every cell is read from exactly one.
fn fold_plan(listings: &[DeadlineListing], owners: &[(ShardId, CellMask)]) -> Vec<(FoldFrom, CellMask, bool)> {
    let mut folds = Vec::new();
    let mut covered = CellMask::default();
    for listing in listings {
        let from = if listing.home {
            Some(FoldFrom::Home)
        } else {
            owners.iter().position(|(shard, _)| *shard == listing.shard).map(FoldFrom::Owner)
        };
        if let Some(from) = from {
            covered = covered.union(&listing.share);
            folds.push((from, listing.share.clone(), listing.home));
        }
    }
    for (index, (_, share)) in owners.iter().enumerate() {
        let rest = share.minus(&covered);
        if !rest.is_empty() {
            folds.push((FoldFrom::Owner(index), rest, false));
        }
    }
    folds
}

/// [`BirthDeadlineSources::recarries`] over `placement`, home's map, `home`, the database of home's listing, and `u`.
fn recarries_of(placement: &ShardPlacement, home: Option<Uuid>, u: Version, shard: ShardId, checkpoint: Option<Version>) -> Result<Vec<Recarry>> {
    let after = match checkpoint {
        Some(checkpoint) => {
            placement.owner_at(Cell::Home, checkpoint.0)?;
            checkpoint
        }
        None => Version(placement.trail_floor().min(u.0)),
    };
    let mut carries = Vec::new();
    for change in placement.changes(after.0, u.0).into_iter().filter(|change| change.to.shard == shard) {
        for giver in change.from.iter().copied().filter(|giver| *giver != shard) {
            let database = if giver == ShardId::HOME { home } else { placement.database_at(giver, change.version).or(home) };
            if let Some(giver) = database {
                carries.push(Recarry { at: Version(change.version), giver });
            }
        }
    }
    Ok(carries)
}

/// One custody a `Place` carried that no checkpoint of its receiver holds ([`BirthDeadlineSources::recarries`]): the `Place`'s version
/// and the database that held its giver's stream just below it, whose custody root at its newest checkpoint at or below `at` still
/// holds the moved places' slots.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Recarry {
    pub at: Version,
    pub giver: Uuid,
}

/// Everything a birth at N > 1 reads its child's deadline state from (SHARD-v2 R60 P1 §4): the birth's `u` and `cut`, home's head
/// (its image the home listing, its lineage keys and placements the child's), every other catalog listing at `u`, the deadline
/// holders at `u`, and the locator of the child's rows, whose cells are the parent's.
#[derive(Clone)]
pub struct BirthDeadlineSources {
    pub u: Version,
    pub cut: TimedCut,
    pub home: HeadState,
    pub owners: Vec<OwnerListing>,
    pub deadlines: BirthDeadlines,
    pub locator: rtdb_tx::typed::placer::Locator,
}

/// The placement version recorded in the parent root of roots a fork pins.
#[derive(Clone, Copy)]
pub struct BirthPlacementVersion(Version, rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot);

impl BirthPlacementVersion {
    /// Opens the digest-pinned root by its physical address and reads its folded placement.
    pub async fn from_root(
        catalog: &BoundedCatalog, registered: rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot,
    ) -> Result<Self> {
        let root = crate::multi::registered_roots::RegisteredHomeRoot::open(catalog, registered).await?;
        let head = crate::PlacedHead::open_catalog(root.catalog())?.ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::ROOT_MISMATCH,
            "The pinned fork root records no head"))?;
        Ok(Self(Version(head.shard_placement().version()), registered))
    }
}

impl BirthDeadlineSources {
    /// Every predecessor owner that may still hold an inherited file, including retired owners.
    pub fn owner_databases(&self) -> std::collections::BTreeSet<Uuid> {
        crate::birth_owner_databases(self.home.meta.shard_placement())
    }

    /// The sources of a fork child of the parent `parent` born at `u = w` and cut `cut`, from `home`, the parent home's head as it
    /// stands now (at or above the birth's root): its map's trail reaches `u`, and the roots it lists reach the cut and each owner's
    /// last `Place` adopted by `u` ([`crate::birth_listings_at`]). A cell an owner had not adopted at `u` is refused retryably.
    /// `None` where no shard other than home held a cell at `u`.
    pub async fn of_fork(
        home: HeadState, parent: Uuid, BirthPlacementVersion(u, registered): BirthPlacementVersion, cut: TimedCut,
    ) -> Result<Option<Self>> {
        let root = crate::multi::registered_roots::RegisteredHomeRoot::open(home.catalog(), registered).await?;
        let home = root.head(&home)?;
        let placement = home.meta.shard_placement().clone();
        let Some(deadlines) = BirthDeadlines::at(&placement, root.catalog().shard_roots(), parent, u, Unadopted::Refuse)? else {
            return Ok(None);
        };
        let owners = crate::multi::fork::birth_listings_at(&home, &root, &placement, cut.basis.version(), u).await?;
        Ok(Some(Self::with_owners(home, cut, u, owners, deadlines)))
    }

    /// The already-opened sources of D′, at its one selected cut.
    pub async fn of_successor(
        home: HeadState, lost: Uuid, cut: TimedCut, sources: &[rtdb_writer::runtime::SuccessorOwner],
    ) -> Result<Option<Self>> {
        let u = cut.basis.version();
        let placement = home.meta.shard_placement().clone();
        let evidence: Vec<_> = home.catalog().shard_roots().iter().cloned()
            .chain(sources.iter().map(|source| source.root.clone())).collect();
        let Some(deadlines) = BirthDeadlines::at(&placement, &evidence, lost, u, Unadopted::Giver)? else { return Ok(None) };
        let owners = crate::successor_listings(sources, &placement, u)?;
        Ok(Some(Self::with_owners(home, cut, u, owners, deadlines)))
    }

    fn with_owners(home: HeadState, cut: TimedCut, u: Version, owners: Vec<OwnerListing>, deadlines: BirthDeadlines) -> Self {
        let locator = rtdb_tx::typed::placer::Locator::new(&home, rtdb_tx::typed::placer::declared_place);
        Self { u, cut, home, owners, deadlines, locator }
    }

    /// Every listing a row's folded deadlines at the cut are read from, with its share at `u` and whether it is home's: the listing of
    /// each deadline holder at `u` ([`BirthDeadlines`]), home's image at `Cell::Home` too. A row's folded deadlines are read from the
    /// one listing whose share holds its cell, the same listing its slots are read from, so the two never come from different
    /// listings: at D′ a cell whose owner had not adopted its `Place` by `C` takes both from its giver, whose catalog answers it, never
    /// the owner's root, which holds the giver's base without the giver's tail. A holder with no catalog listing of its own here (a
    /// giver that gave every cell away) leaves its cells to the catalog listing that owns them.
    pub fn folds(&self) -> Vec<(&HeadState, CellMask, bool)> {
        let owners: Vec<(ShardId, CellMask)> = self.owners.iter().map(|owner| (owner.shard, owner.share.clone())).collect();
        fold_plan(&self.deadlines.listings, &owners).into_iter()
            .map(|(from, share, home)| (match from { FoldFrom::Home => &self.home, FoldFrom::Owner(index) => &self.owners[index].head }, share, home))
            .collect()
    }

    /// The custody a `Place` carried into the holder `shard` after its newest reaction checkpoint at or below `u`, `checkpoint`, which
    /// that checkpoint therefore does not hold (SHARD-v2 R60 P1 §4, R73): each `Place` above it that gave `shard` cells and at or below
    /// `u`, with the database that held each giver's stream just below it. A receiver carries custody by its head CAS and records no
    /// checkpoint, so the custody lies only in its givers', where the birth reads it again as a restore does
    /// ([`crate::multi::fork::recarry_reaction_custody`]). `PLACEMENT_TRIMMED` where the map's trail no longer reaches `checkpoint`: such a
    /// carry would be judged without it, never guessed. A holder with no checkpoint at all is carried through every `Place` the trail
    /// holds, since a `Place` below the trail was folded into a root of home before any record the trail could name.
    pub fn recarries(&self, shard: ShardId, checkpoint: Option<Version>) -> Result<Vec<Recarry>> {
        let home = self.deadlines.listings.iter().find(|listing| listing.home).map(|listing| listing.database);
        recarries_of(self.home.meta.shard_placement(), home, self.u, shard, checkpoint)
    }

    /// The cell a row's deadline slots and folded entries are read at ([`crate::birth_cell_of`] over the child's locator).
    pub fn cell_of(&self) -> crate::BirthCellOf { crate::birth_cell_of(&self.locator, &self.home) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::log_record::shard::PlaceRange;
    use rtdb_shard_proof::record::ShardRecord;

    const HOME: Uuid = Uuid::from_u128(1);
    const A: Uuid = Uuid::from_u128(0xa);
    const B: Uuid = Uuid::from_u128(0xb);

    fn cells(start: u64, end: u64) -> PlaceRange { PlaceRange::Cells { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) } }

    fn mask(start: u64, end: u64) -> CellMask { CellMask::of(CellRange::wide(u128::from(start), u128::from(end))) }

    /// SHARD-v2 R60 P1 §4, seam D (unrun; GUESSED fixture: shard 1 holds `[100, 200)` and shard 2 `[200, 300)`, shard 2 not adopted at
    /// D′'s `C`, so its cells' holder is its giver, home): a row's folded deadlines are read from the listing that holds its slots, so
    /// an unadopted owner's cells come from its giver's catalog, never from the owner's root; the shares tile every cell.
    #[test]
    fn a_rows_folded_deadlines_are_read_from_the_listing_that_holds_its_slots() {
        let listings = vec![
            DeadlineListing { shard: ShardId::HOME, database: HOME, share: CellMask::all().minus(&mask(100, 200)), home: true },
            DeadlineListing { shard: ShardId(1), database: A, share: mask(100, 200), home: false },
        ];
        let owners = vec![(ShardId(1), mask(100, 200)), (ShardId(2), mask(200, 300))];
        let plan = fold_plan(&listings, &owners);
        assert_eq!(plan.iter().map(|(from, _, home)| (*from, *home)).collect::<Vec<_>>(), vec![(FoldFrom::Home, true), (FoldFrom::Owner(0), false)],
            "shard 2's cells are home's, its giver's: no listing reads them from shard 2's root");
        assert!(plan[0].1.holds(rtdb_value::cell::Cell::At(250)), "home's catalog answers the unadopted cells");
        assert!(!plan.iter().any(|(from, _, _)| *from == FoldFrom::Owner(1)));
    }

    /// SHARD-v2 R60 P1 §4 (unrun): a holder with no catalog listing of its own leaves its cells to the catalog listing that owns
    /// them, so no cell goes unread, and an adopted birth reads each cell from its owner exactly as before.
    #[test]
    fn a_holder_with_no_catalog_listing_leaves_its_cells_to_the_listing_that_owns_them() {
        let listings = vec![
            DeadlineListing { shard: ShardId::HOME, database: HOME, share: CellMask::all().minus(&mask(100, 300)), home: true },
            DeadlineListing { shard: ShardId(3), database: B, share: mask(100, 200), home: false },
            DeadlineListing { shard: ShardId(1), database: A, share: mask(200, 300), home: false },
        ];
        let owners = vec![(ShardId(1), mask(200, 300)), (ShardId(2), mask(100, 200))];
        let plan = fold_plan(&listings, &owners);
        let from: Vec<FoldFrom> = plan.iter().map(|(from, _, _)| *from).collect();
        assert_eq!(from, vec![FoldFrom::Home, FoldFrom::Owner(0), FoldFrom::Owner(1)], "shard 3 has no listing: shard 2's root reads its cells");
        assert!(plan[2].1.holds(rtdb_value::cell::Cell::At(150)));
        let adopted = vec![
            DeadlineListing { shard: ShardId::HOME, database: HOME, share: CellMask::all().minus(&mask(100, 300)), home: true },
            DeadlineListing { shard: ShardId(1), database: A, share: mask(200, 300), home: false },
            DeadlineListing { shard: ShardId(2), database: B, share: mask(100, 200), home: false },
        ];
        assert_eq!(fold_plan(&adopted, &owners).len(), 3, "every holder reads its own share, nothing is left over");
    }

    /// SHARD-v2 R60 P1 §4, R73 (unrun; GUESSED fixture: shard 1, database A, took `[100, 200)` from home at 10 and `[200, 300)` from
    /// shard 2 at 30, whose database is B): the custody a `Place` carried after the holder's newest reaction checkpoint is carried
    /// again from each giver's database at the `Place`; none at or below the checkpoint, nor above `u`, nor of another receiver.
    #[test]
    fn the_custody_a_place_carried_after_a_holders_last_checkpoint_is_carried_again_from_its_givers() {
        let placement = ShardPlacement::default()
            .fold_record(&ShardRecord::Prepare { shard: ShardId(2), database: B, capacity: 16 }, 1).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(2), database: B }, 2).unwrap()
            .fold_record(&ShardRecord::Prepare { shard: ShardId(1), database: A, capacity: 16 }, 3).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(1), database: A }, 4).unwrap()
            .fold_record(&ShardRecord::Place { places: vec![cells(200, 300)], shard: ShardId(2), epoch: 1, seat: None }, 8).unwrap()
            .fold_record(&ShardRecord::Place { places: vec![cells(100, 200)], shard: ShardId(1), epoch: 1, seat: None }, 10).unwrap()
            .fold_record(&ShardRecord::Place { places: vec![cells(200, 300)], shard: ShardId(1), epoch: 1, seat: None }, 30).unwrap();
        let carries = |u: u64, checkpoint: Option<u64>| recarries_of(&placement, Some(HOME), Version(u), ShardId(1), checkpoint.map(Version)).unwrap();
        assert_eq!(carries(40, Some(12)), vec![Recarry { at: Version(30), giver: B }], "only the Place above the checkpoint, from shard 2's database");
        assert_eq!(carries(40, Some(5)), vec![
            Recarry { at: Version(10), giver: HOME },
            Recarry { at: Version(30), giver: B },
        ], "a checkpoint below both: each giver, home's database for home");
        assert!(carries(40, Some(30)).is_empty(), "a checkpoint at the Place holds its custody");
        assert_eq!(carries(20, Some(5)), vec![Recarry { at: Version(10), giver: HOME }], "a Place above u carries nothing into a birth at u");
        assert!(recarries_of(&placement, Some(HOME), Version(40), ShardId(2), Some(Version(12))).unwrap().is_empty(), "shard 2 received nothing after 12");
    }
}
