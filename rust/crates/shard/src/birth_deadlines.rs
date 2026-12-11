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
//! These are pure functions of the placement map, the listed roots and `u`; the cell reads the indices and folds them
//! (`fold_persisted::row_deadlines`). At N = 1, and wherever no shard other than home held a cell at `u`, there is nothing to
//! compose: [`BirthDeadlines::at`] answers `None` and the child's deadline state is the parent's alone, as today.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_format::log_record::shard::ShardId;
use rtdb_fold_persisted::{catalog::ShardRoot, head::HeadState, history::ShardPlacement};
use rtdb_history::row_deadline::RowAddress;
use rtdb_value::{
    cell::{Cell, CellMask, CellRange}, coord::{TimedCut, Version}, error::{Anomaly, Result}, id::Place,
};
use uuid::Uuid;

use crate::{OwnerListing, Unadopted, read::{birth_custody, undeterminable, undeterminable_at}};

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
        let mut work = vec![(0u128, 1u128 << 64, u.0)];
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
                            Unadopted::Giver => work.push((a, b, place.checked_sub(1).ok_or_else(|| undeterminable_at(u))?)),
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
fn owner_runs(placement: &ShardPlacement, start: u128, end: u128, at: u64) -> Result<Vec<(u128, u128, ShardId)>> {
    let mut runs = Vec::new();
    for shard in placement.shards().chain([ShardId::HOME]).collect::<BTreeSet<_>>() {
        for range in placement.cells_of_at(shard, at)? {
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
fn split_by_places(placement: &ShardPlacement, from: u128, to: u128, at: u64) -> Vec<(u128, u128)> {
    let mut bounds: BTreeSet<u128> = BTreeSet::from([from, to]);
    for change in placement.changes(0, at) {
        for (start, end) in change.places.iter().filter_map(|range| range.bounds()) {
            bounds.extend([u128::from(start), end].into_iter().filter(|bound| from < *bound && *bound < to));
        }
    }
    let bounds: Vec<u128> = bounds.into_iter().collect();
    bounds.windows(2).map(|pair| (pair[0], pair[1])).collect()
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

impl BirthDeadlineSources {
    /// The sources of a fork child of the parent `parent` born at `u = w` and cut `cut`, from `home`, the parent home's head as it
    /// stands now (at or above the birth's root): its map's trail reaches `u`, and the roots it lists reach the cut and each owner's
    /// last `Place` adopted by `u` ([`crate::birth_listings_at`]). A cell an owner had not adopted at `u` is refused retryably.
    /// `None` where no shard other than home held a cell at `u`.
    pub async fn of_fork(home: HeadState, parent: Uuid, u: Version, cut: TimedCut) -> Result<Option<Self>> {
        Self::of(home, parent, u, cut, Unadopted::Refuse, None).await
    }

    /// The sources of D′, the successor of the lost home `lost`, at `u = C` and cut `cut`, from `home`, the lost home's durable head,
    /// and `roots`, each owner's root at or above `C` with the database it lies in ([`crate::successor_listings`]). A cell whose owner
    /// had not adopted its `Place` by `C` takes the giver's slots (the owner's ruling). `None` where no shard other than home held a
    /// cell at `C`.
    pub async fn of_successor(home: HeadState, lost: Uuid, cut: TimedCut, roots: &[(Uuid, ShardRoot)]) -> Result<Option<Self>> {
        Self::of(home, lost, cut.basis.version(), cut, Unadopted::Giver, Some(roots)).await
    }

    async fn of(
        home: HeadState, parent: Uuid, u: Version, cut: TimedCut, unadopted: Unadopted, successor: Option<&[(Uuid, ShardRoot)]>,
    ) -> Result<Option<Self>> {
        let placement = home.meta.shard_placement().clone();
        let roots = home.catalog().shard_roots().to_vec();
        // Every root a listing reads is evidence of adoption too, where its frontier lies at or below `u`.
        let evidence: Vec<ShardRoot> = roots.iter().cloned()
            .chain(successor.into_iter().flatten().map(|(_, root)| root.clone()))
            .collect();
        let Some(deadlines) = BirthDeadlines::at(&placement, &evidence, parent, u, unadopted)? else { return Ok(None) };
        let owners = match successor {
            Some(listed) => crate::successor_listings(&home, listed, &placement, u).await?,
            None => crate::birth_listings_at(&home, &roots, &placement, cut.basis.version(), u).await?,
        };
        let locator = rtdb_tx::typed::placer::Locator::new(&home, rtdb_tx::typed::placer::declared_place);
        Ok(Some(Self { u, cut, home, owners, deadlines, locator }))
    }

    /// Every catalog listing with its share at `u` and whether it is home's: home's image at every cell no owner holds, and at
    /// `Cell::Home`; each owner's root at its cells. A row's folded deadlines at the cut are read from the one listing whose share
    /// holds its cell.
    pub fn folds(&self) -> Vec<(&HeadState, CellMask, bool)> {
        let placed = self.owners.iter().fold(CellMask::default(), |placed, owner| placed.union(&owner.share));
        std::iter::once((&self.home, CellMask::all().minus(&placed), true))
            .chain(self.owners.iter().map(|owner| (&owner.head, owner.share.clone(), false)))
            .collect()
    }

    /// The cell a row's deadline slots and folded entries are read at ([`crate::birth_cell_of`] over the child's locator).
    pub fn cell_of(&self) -> crate::BirthCellOf { crate::birth_cell_of(&self.locator, &self.home) }
}
