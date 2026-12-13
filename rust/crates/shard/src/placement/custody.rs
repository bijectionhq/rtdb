//! Cell custody at a cut, for a change feed or a census (SHARD-v2 R43, R57 §2, §4, R61).

use crate::HeadPlacement as _;
use crate::shard_placement::ShardPlacement;
use std::collections::BTreeSet;

use rtdb_fold_persisted::{head::HeadState, history::{IndexHead}};
use rtdb_format::log_record::shard::ShardId;
use rtdb_index::section::{Section, SignedEntry};
use rtdb_value::{cell::{Cell, CellRange}, coord::Version, error::{Anomaly, Result}, id::{Iid, TableRef}};

use super::tiling::{Answer, require_tiling};

/// Where an event lies in the change order: its commit's version, then its opaque 32-byte event key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EventPosition {
    pub at: Version,
    pub key: [u8; 32],
}

/// What survives the purge of an event's images: where it lies and which cell routes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EventAddress {
    pub position: EventPosition,
    pub cell: Cell,
}

/// Whether `shard` reports the event at `address` at the pinned cut: it owns the event's cell there (SHARD-v2 R57 §2). Refused
/// `rtdb.shard/placement-trimmed` below the placement trail's floor.
pub(crate) fn admits(placement: &ShardPlacement, shard: ShardId, cut: Version, address: &EventAddress) -> Result<bool> {
    Ok(placement.owner_at(address.cell, cut.0)?.shard == shard)
}

/// Whether `shard` holds a copy of the event at `address` a feed to the pinned cut may have to read (SHARD-v2 R61): it owned the
/// event's cell at the event's commit, at the cut, or at any placement step between, found from the trail by
/// [`ShardPlacement::cell_owners_between`](crate::shard_placement::ShardPlacement::cell_owners_between). A retired giver that
/// still holds the history is one; the copies an adoption made carry the one position, which the feed merge keeps once.
pub fn admits_historical(placement: &ShardPlacement, shard: ShardId, cut: Version, address: &EventAddress) -> Result<bool> {
    Ok(placement.cell_owners_between(address.cell, address.position.at.0, cut.0)?.contains(&shard))
}

/// Authenticate carried row history at a placed delete's original receipt (R113).
/// The caller reads the durable owner fold: adoption restricts the giver's files and tail to received cells and carries
/// their original R61 addresses. An older live image can outlast its address register.
pub fn authenticate_carried_predecessor(
    home: &HeadState, holder: &IndexHead, table: &TableRef, cell: Cell, delete: EventPosition, previous: EventPosition,
) -> Result<()> {
    let placement = home.meta.shard_placement();
    let delete_owner = placement.owner_at(cell, delete.at.0)?.shard;
    let previous_owner = (previous.at.0 >= placement.trail_floor())
        .then(|| placement.owner_at(cell, previous.at.0)).transpose()?.map(|owner| owner.shard);
    if previous_owner != Some(delete_owner) {
        let custody = placement.custody_judged(cell, delete.at.0, u64::MAX, home.catalog().shard_roots())?;
        if !custody.adopted {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "The delete owner has not adopted the row history"));
        }
    }
    for (event, owner) in [(delete, Some(delete_owner)), (previous, previous_owner)] {
        for addresses in holder.row_addresses(event.at..=event.at) {
            let Some(mut rows) = addresses.positioned_rows_from(Some(event.key)) else { continue; };
            if let Some((row, receipt)) = rows.next()
                && receipt == event.key
                && (&row.table != table || row.cell != cell || owner.is_some_and(|owner| row.owner != owner.0))
            {
                return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "The retained row address disagrees with the delete history"));
            }
        }
    }
    Ok(())
}

/// The shards a page of `events` must be read from at the pinned `cut`: every historical owner of each event's cell, from its commit
/// to the cut (SHARD-v2 R61). The work is bounded by the events given, which a page bounds (its examination cap), times one
/// lookup per placement step in the event's window ([`ShardPlacement::steps_between`](crate::shard_placement::ShardPlacement::steps_between)):
/// repeated (cell, commit) pairs are asked once, and no log is walked. Refused `rtdb.shard/placement-trimmed` only below the trail's floor.
pub fn historical_owners<'a>(
    placement: &ShardPlacement, cut: Version, events: impl IntoIterator<Item = &'a EventAddress>,
) -> Result<BTreeSet<ShardId>> {
    let mut asked = BTreeSet::new();
    let mut owners = BTreeSet::new();
    for address in events {
        if asked.insert((address.cell, address.position.at)) {
            owners.extend(placement.cell_owners_between(address.cell, address.position.at.0, cut.0)?);
        }
    }
    Ok(owners)
}

/// Refuses, retryably, owners whose named cells at `at`, each by the placement map of its own head, do not tile every cell of the
/// database exactly, judged against `placement` (the reader's map): the census's complete cell inventory.
pub(crate) fn certify_inventory<'a>(
    placement: &ShardPlacement, owners: impl Iterator<Item = (ShardId, &'a HeadState)>, at: Version,
) -> Result<()> {
    let answers = owners.map(|(shard, head)| Answer::at_cut(placement, head.meta.shard_placement(), shard, at))
        .collect::<Result<Vec<_>>>()?;
    require_tiling(placement, at, &CellRange::ALL, &answers)
}

/// The owner at `at` of the cell of the row an occupancy posting asserts: its iid's cell for a table placed by cell, home's
/// otherwise.
pub(crate) fn custodian(placement: &ShardPlacement, by_cell: bool, entry: &SignedEntry, at: Version) -> Result<ShardId> {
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
