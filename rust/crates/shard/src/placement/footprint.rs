//! Placement queries over evidence from opened claims (SHARD-v2 R57 §5).

use crate::HeadPlacement as _;
use crate::shard_placement::ShardPlacement;
use std::collections::BTreeSet;

use rtdb_fold_persisted::{head::HeadState, history::{PlacedRange}};
use rtdb_format::log_record::shard::ShardId;
use rtdb_keys::claims::{Claim, ClaimEvidence, ClaimVerifier};
use rtdb_value::{cell::{Cell as RowCell, CellRange}, claim::ClaimRegion, id::TableRef};

/// Whether every region of `evidence`'s footprint lies in cells `shard` owns. A row of a placed table lies at its iid's
/// cell, and a row of a table not placed at `Home`; a whole table or an index range of a placed table spans every cell; a
/// footprint that names no regions spans the whole database.
pub(crate) fn within(evidence: &ClaimEvidence, head: &HeadState, shard: ShardId) -> bool {
    let placement = head.meta.shard_placement();
    let placed = |table: &TableRef| !head.snapshot().placement(table).is_home();
    let Some(regions) = evidence.footprint.regions() else {
        return shard == ShardId::HOME && owns_every_cell(placement, shard);
    };
    regions.iter().all(|region| match region {
        // A claim of one row is the row's owner's alone, at its cell (SHARD-v2 R57 §5).
        ClaimRegion::Row { table, iid } => {
            let cell = if placed(table) { RowCell::At(iid.cell()) } else { RowCell::Home };
            placement.owner(cell).shard == shard
        }
        ClaimRegion::Table(table) | ClaimRegion::IndexRange { table, .. } => {
            if placed(table) { owns_every_cell(placement, shard) } else { shard == ShardId::HOME }
        }
    })
}

/// The owners of split places a write carrying `claims` must run an Xact over (SHARD-v2 R57 §5): a claim over a whole table, an
/// index range of a placed table, or the whole database reads every owner of a place that several shards own at the version
/// below the decision, so the write commits over those owners, and two concurrent writes guarded in different slices of one
/// place are ordered by their holds. A claim of one row, a claim over a table placed at `Home`, and every claim while no place is
/// split (N = 1 included) name none: the set is empty and the write is as it was.
pub(crate) fn split_owners<'a>(
    opened: &dyn ClaimVerifier, claims: impl IntoIterator<Item = &'a Claim>, head: &HeadState,
) -> BTreeSet<ShardId> {
    let placement = head.meta.shard_placement();
    if !placement.has_placed_owners() {
        return BTreeSet::new();
    }
    let reaches_places = claims.into_iter().filter_map(|claim| opened.verify(claim).ok()).any(|evidence| {
        evidence.footprint.regions().is_none_or(|regions| regions.iter().any(|region| match region {
            ClaimRegion::Row { .. } => false,
            ClaimRegion::Table(table) | ClaimRegion::IndexRange { table, .. } => !head.snapshot().placement(table).is_home(),
        }))
    });
    if reaches_places { placement.split_owners() } else { BTreeSet::new() }
}

/// The owners of every cell `claims` reach, as `opened` verified them (SHARD-v2 §5.1 K5, R71): a claim of one row is the owner's
/// of its cell, a claim over a whole table or an index range of a placed table, and one that names no regions, every owner's
/// that holds a range and home's, and anything of a table placed at `Home` home's. A scoped erase holds them all, the R57 §5
/// split owners ([`split_owners`]) among them. A claim that does not verify reaches nobody: its decision refuses it.
pub(crate) fn footprint_owners<'a>(
    opened: &dyn ClaimVerifier, claims: impl IntoIterator<Item = &'a Claim>, head: &HeadState,
) -> BTreeSet<ShardId> {
    let placement = head.meta.shard_placement();
    let placed = |table: &TableRef| !head.snapshot().placement(table).is_home();
    let every = placement.placed_table_owners(ShardId::HOME);
    let mut owners = BTreeSet::new();
    for evidence in claims.into_iter().filter_map(|claim| opened.verify(claim).ok()) {
        let Some(regions) = evidence.footprint.regions() else {
            owners.extend(every.iter().copied());
            continue;
        };
        for region in regions {
            match region {
                ClaimRegion::Row { table, iid } => {
                    let cell = if placed(table) { RowCell::At(iid.cell()) } else { RowCell::Home };
                    owners.insert(placement.owner(cell).shard);
                }
                ClaimRegion::Table(table) | ClaimRegion::IndexRange { table, .. } => {
                    if placed(table) {
                        owners.extend(every.iter().copied());
                    } else {
                        owners.insert(ShardId::HOME);
                    }
                }
            }
        }
    }
    owners
}

/// Whether `shard` owns every cell: home while no other shard holds a range, another shard while its ranges, joined, are the
/// whole cell space.
fn owns_every_cell(placement: &ShardPlacement, shard: ShardId) -> bool {
    if shard == ShardId::HOME {
        return placement.shards().all(|other| placement.ranges_of(other).is_empty());
    }
    PlacedRange::coalesced(&placement.ranges_of(shard)).iter().filter_map(PlacedRange::cells).eq([CellRange::ALL])
}
