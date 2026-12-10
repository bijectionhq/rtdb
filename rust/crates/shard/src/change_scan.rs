//! The owner scan of a change feed that can stop part-way through a commit, and the address evidence it routes by (SHARD-v2 R61).
//!
//! A wide commit's events are paged by count and bytes, so an owner's scan ends **inside** a commit and the next page resumes
//! strictly after the last event it returned. Events are totally ordered by [`EventPosition`] (commit version, then the opaque
//! event key), the one order every owner and every consumer cursor uses.
//!
//! - **Address-only evidence.** An event whose images were erased keeps its position and its cell ([`EventAddress`]) and nothing
//!   else: no key, no payload. Its position is what a consumer's cursor and writer receipt name, so erasing the images never moves
//!   a later event's position.
//! - **Routing by cell, at the pinned cut.** An owner admits an event only where it owns the event's cell at the cut
//!   ([`admits`]): the cell is a function of the row's iid, which an address keeps, so the admission survives the purge of the
//!   images, an adoption and a handoff. A cell another shard owns at the cut is that shard's event to report: never dropped, never twice.
//! - **A merge never outruns an owner.** Owners page independently, so a merged page ends at the least position an unfinished owner
//!   reached ([`merge`]): no event of a trailing owner can sort before what the page already returned.
//!
//! - **Label admission survives too.** An address keeps the row's label and whether its table governed visibility
//!   ([`Access`]), so a reader scoped by labels is admitted to an event, or withheld from it, by the address alone ([`admits_reader`]):
//!   a withheld event is scanned past and never reported.
//!
//! The durable record of an address that outlives the purge of its images is [`RowAddresses`](rtdb_fold_persisted::sections::RowAddresses),
//! which a database of shards appends with each commit ([`address_events`] reads it); this module is the scan and the merge over
//! whatever the owner keeps ([`ScanEvent`]).

use std::collections::BTreeMap;

use rtdb_fold_persisted::{history::ShardPlacement, sections::RowAddresses};
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{cell::Cell, coord::Version, error::Result, labels::ReaderScope};
use sha2::{Digest, Sha256};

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

/// What admits a reader to an event, kept with its address: whether the row's table governed visibility by label when it was
/// written, and the row's label (empty where the write named none).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Access {
    pub governed: bool,
    pub label: Vec<u8>,
}

/// One event an owner holds, as the scan sees it: its address, what admits a reader to it, and what paging it charges (an
/// address-only event charges its address).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanEvent {
    pub address: EventAddress,
    pub access: Access,
    pub bytes: u64,
}

/// The bounds of one page: a page ends at the first of these it reaches, and always holds an event if the owner has one, so no
/// event larger than `bytes` starves a consumer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageLimits {
    pub events: usize,
    pub bytes: u64,
}

/// One owner's page: the events it admitted in order, how far it scanned, and whether it ended there because it had nothing more.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerPage {
    pub shard: ShardId,
    pub events: Vec<ScanEvent>,
    /// The last position this page scanned, admitted or not: where the next page of this owner resumes.
    pub through: Option<EventPosition>,
    /// Whether the owner has no event after `through` at the cut.
    pub exhausted: bool,
}

/// Whether `shard` reports the event at `address` at the pinned cut: it owns the event's cell there (SHARD-v2 R57 §2). Refused
/// `rtdb.shard/placement-trimmed` below the placement trail's floor.
pub fn admits(placement: &ShardPlacement, shard: ShardId, cut: Version, address: &EventAddress) -> Result<bool> {
    Ok(placement.owner_at(address.cell, cut.0)?.shard == shard)
}

/// Whether `reader` is admitted to the event `access` describes: a table that governed visibility admits it only through the
/// row's label ([`RowAccess::admits`](rtdb_value::labels::RowAccess::admits)), and an address that kept no label, a delete's, is never
/// admitted to a reader scoped by labels. A table that did not govern admits every reader.
pub fn admits_reader(reader: &ReaderScope, access: &Access) -> bool {
    reader.for_table(access.governed).admits((!access.label.is_empty()).then_some(access.label.as_slice()))
}

/// Scans `events`, an owner's events in position order, strictly after `after`, admitting the ones `shard` owns at `cut` and `reader`
/// is admitted to, until the page is full. The scan stops inside a commit where the limits fall there, and the next call resumes
/// after `through`; an event another shard reports or `reader` is withheld from is scanned past.
pub fn scan_owner(
    placement: &ShardPlacement, shard: ShardId, cut: Version, events: impl IntoIterator<Item = ScanEvent>,
    after: Option<EventPosition>, limits: PageLimits, reader: &ReaderScope,
) -> Result<OwnerPage> {
    let mut page = OwnerPage { shard, events: Vec::new(), through: after, exhausted: true };
    let mut bytes = 0u64;
    for event in events {
        let position = event.address.position;
        if after.is_some_and(|after| position <= after) {
            continue;
        }
        if !page.events.is_empty() && (page.events.len() >= limits.events || bytes.saturating_add(event.bytes) > limits.bytes) {
            page.exhausted = false;
            break;
        }
        page.through = Some(position);
        if admits(placement, shard, cut, &event.address)? && admits_reader(reader, &event.access) {
            bytes = bytes.saturating_add(event.bytes);
            page.events.push(event);
        }
    }
    Ok(page)
}

/// The events the durable `addresses` hold, one commit's each, as the scan sees them, in the order the commits and their events lie:
/// an event's position is its commit's version and a key derived from its commit, its place in it and its row, so erasing the images of
/// a row moves no position. Each charges its row key and position, since an address holds nothing else.
pub fn address_events<'a>(addresses: impl IntoIterator<Item = &'a RowAddresses>) -> Vec<ScanEvent> {
    let mut events = Vec::new();
    for commit in addresses {
        for (ordinal, row) in commit.rows().iter().enumerate() {
            let mut key = Sha256::new();
            key.update(b"rtdb.shard/row-address-event\0");
            key.update(commit.version().0.to_be_bytes());
            key.update((ordinal as u64).to_be_bytes());
            for part in [row.table.schema.as_bytes(), row.table.table.as_bytes(), row.row_key.as_slice()] {
                key.update((part.len() as u64).to_be_bytes());
                key.update(part);
            }
            events.push(ScanEvent {
                address: EventAddress { position: EventPosition { at: commit.version(), key: key.finalize().into() }, cell: row.cell },
                access: Access { governed: row.governed, label: row.label.clone() },
                bytes: (row.row_key.len() + 32) as u64,
            });
        }
    }
    events.sort_by_key(|event| event.address.position);
    events
}

/// The merged page of several owners' pages: the events every owner's scan has already passed, in position order, the position of
/// the last one (the cursor the consumer resumes after), and whether every owner is exhausted at it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergedPage {
    pub events: Vec<ScanEvent>,
    pub through: Option<EventPosition>,
    pub exhausted: bool,
}

/// Merges `pages`, one per owner, into one page in position order. A page that stopped early (not exhausted) bounds the merge at the
/// position it scanned through, and events of the other owners above that bound wait for the next page, where every owner resumes
/// after the merged `through`. `limits` bounds the merged page as one owner's is, and the page ends there too.
pub fn merge(pages: Vec<OwnerPage>, limits: PageLimits) -> MergedPage {
    let bound = pages.iter().filter(|page| !page.exhausted).filter_map(|page| page.through).min();
    // An owner that stopped early without scanning anything has no bound to give, and the merge has nothing it can vouch for.
    let blind = pages.iter().any(|page| !page.exhausted && page.through.is_none());
    let mut events: BTreeMap<EventPosition, ScanEvent> = BTreeMap::new();
    if !blind {
        for event in pages.into_iter().flat_map(|page| page.events) {
            if bound.is_none_or(|bound| event.address.position <= bound) {
                events.insert(event.address.position, event);
            }
        }
    }
    let mut merged = MergedPage { events: Vec::new(), through: None, exhausted: bound.is_none() && !blind };
    let mut bytes = 0u64;
    for (_, event) in events {
        if !merged.events.is_empty() && (merged.events.len() >= limits.events || bytes.saturating_add(event.bytes) > limits.bytes) {
            merged.exhausted = false;
            break;
        }
        bytes = bytes.saturating_add(event.bytes);
        merged.through = Some(event.address.position);
        merged.events.push(event);
    }
    // No event lies at or below the bound: every owner scanned through it, so the consumer resumes at the bound itself.
    if merged.through.is_none() && !blind {
        merged.through = bound;
    }
    merged
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};

    use super::*;

    const WIDE: PageLimits = PageLimits { events: usize::MAX, bytes: u64::MAX };

    fn at(version: u64, key: u8) -> EventPosition { EventPosition { at: Version(version), key: [key; 32] } }

    fn event(version: u64, key: u8, cell: Cell, bytes: u64) -> ScanEvent {
        ScanEvent { address: EventAddress { position: at(version, key), cell }, access: Access::default(), bytes }
    }

    const ALL: ReaderScope = ReaderScope::Unrestricted;

    /// Shard 1 owns place 3 from version 10: its cells are `[3 << 32, 4 << 32)`; home owns everything else. (Fixture is a guess, unrun.)
    fn placement() -> ShardPlacement {
        ShardPlacement::default().fold_record(&ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: (3u64 << 32).to_be_bytes(), end: Some((4u64 << 32).to_be_bytes()) }],
            shard: ShardId(1), epoch: 1, seat: None,
        }, 10).unwrap()
    }

    fn placed(coordinate: u32) -> Cell { Cell::in_place(rtdb_value::id::Place::At([0, 0, 0, 3]), coordinate) }

    fn other() -> Cell { Cell::in_place(rtdb_value::id::Place::At([0, 0, 0, 9]), 0) }

    #[test]
    fn a_scan_stops_inside_a_commit_and_the_next_page_resumes_strictly_after_it() {
        let placement = placement();
        let wide_commit: Vec<ScanEvent> = (1..=5).map(|key| event(20, key, placed(key.into()), 10)).collect();
        let first = scan_owner(&placement, ShardId(1), Version(20), wide_commit.clone(), None, PageLimits { events: 2, bytes: u64::MAX }, &ALL).unwrap();
        assert_eq!(first.events.len(), 2);
        assert_eq!(first.through, Some(at(20, 2)), "the page ended inside commit 20");
        assert!(!first.exhausted);
        let second = scan_owner(&placement, ShardId(1), Version(20), wide_commit.clone(), first.through, PageLimits { events: 2, bytes: u64::MAX }, &ALL).unwrap();
        assert_eq!(second.events.iter().map(|event| event.address.position).collect::<Vec<_>>(), vec![at(20, 3), at(20, 4)]);
        let last = scan_owner(&placement, ShardId(1), Version(20), wide_commit, second.through, WIDE, &ALL).unwrap();
        assert_eq!(last.events.len(), 1);
        assert!(last.exhausted, "the owner has nothing after the fifth event");
    }

    #[test]
    fn a_page_holds_one_event_even_over_the_byte_limit_so_no_event_starves_a_consumer() {
        let placement = placement();
        let events = vec![event(20, 1, placed(1), 500), event(20, 2, placed(2), 10)];
        let page = scan_owner(&placement, ShardId(1), Version(20), events, None, PageLimits { events: 10, bytes: 100 }, &ALL).unwrap();
        assert_eq!(page.events.len(), 1);
        assert!(!page.exhausted);
    }

    #[test]
    fn an_owner_reports_only_the_events_of_cells_it_owns_at_the_cut_and_scans_past_the_others() {
        let placement = placement();
        let events = vec![event(20, 1, other(), 10), event(20, 2, placed(1), 10), event(20, 3, other(), 10)];
        let owner = scan_owner(&placement, ShardId(1), Version(20), events.clone(), None, WIDE, &ALL).unwrap();
        assert_eq!(owner.events.iter().map(|event| event.address.position).collect::<Vec<_>>(), vec![at(20, 2)]);
        assert_eq!(owner.through, Some(at(20, 3)), "it scanned past the events another shard reports");
        let home = scan_owner(&placement, ShardId::HOME, Version(20), events, None, WIDE, &ALL).unwrap();
        assert_eq!(home.events.len(), 2, "home reports the rest: none dropped, none twice");
    }

    #[test]
    fn the_cut_not_the_head_says_who_reports_an_address_after_a_handoff() {
        let placement = placement();
        let address = EventAddress { position: at(8, 1), cell: placed(1) };
        assert!(admits(&placement, ShardId::HOME, Version(9), &address).unwrap(), "before the Place at 10 the cell was home's");
        assert!(admits(&placement, ShardId(1), Version(10), &address).unwrap(), "from the Place on it is the receiver's");
        assert!(!admits(&placement, ShardId::HOME, Version(10), &address).unwrap());
    }

    #[test]
    fn a_merge_ends_at_the_least_position_an_unfinished_owner_reached() {
        let home = OwnerPage { shard: ShardId::HOME, events: vec![event(20, 1, other(), 1), event(20, 9, other(), 1)], through: Some(at(20, 9)), exhausted: true };
        let owner = OwnerPage { shard: ShardId(1), events: vec![event(20, 4, placed(1), 1)], through: Some(at(20, 4)), exhausted: false };
        let merged = merge(vec![home, owner], WIDE);
        assert_eq!(merged.events.iter().map(|event| event.address.position).collect::<Vec<_>>(), vec![at(20, 1), at(20, 4)],
            "home's event above the trailing owner's position waits for the next page");
        assert_eq!(merged.through, Some(at(20, 4)));
        assert!(!merged.exhausted);
    }

    #[test]
    fn a_merge_of_finished_owners_orders_every_event_and_is_exhausted() {
        let home = OwnerPage { shard: ShardId::HOME, events: vec![event(21, 1, other(), 1)], through: Some(at(21, 1)), exhausted: true };
        let owner = OwnerPage { shard: ShardId(1), events: vec![event(20, 7, placed(1), 1), event(21, 0, placed(2), 1)], through: Some(at(21, 0)), exhausted: true };
        let merged = merge(vec![home, owner], WIDE);
        assert_eq!(merged.events.iter().map(|event| event.address.position).collect::<Vec<_>>(), vec![at(20, 7), at(21, 0), at(21, 1)]);
        assert!(merged.exhausted);
    }

    #[test]
    fn a_merged_page_obeys_its_own_limits_and_resumes_after_its_last_event() {
        let home = OwnerPage { shard: ShardId::HOME, events: (1..=4).map(|key| event(20, key, other(), 1)).collect(), through: Some(at(20, 4)), exhausted: true };
        let merged = merge(vec![home], PageLimits { events: 3, bytes: u64::MAX });
        assert_eq!(merged.events.len(), 3);
        assert_eq!(merged.through, Some(at(20, 3)));
        assert!(!merged.exhausted, "the fourth event is the next page's");
    }

    fn labelled(version: u64, key: u8, label: &[u8]) -> ScanEvent {
        ScanEvent { access: Access { governed: true, label: label.to_vec() }, ..event(version, key, placed(1), 10) }
    }

    fn reading(labels: &[&[u8]]) -> ReaderScope {
        ReaderScope::scoped(rtdb_value::labels::LabelScope { read: labels.iter().map(|label| label.to_vec()).collect(), write: BTreeSet::new() })
    }

    #[test]
    fn a_reader_scoped_by_labels_is_withheld_the_events_it_is_not_admitted_to_and_scans_past_them() {
        let placement = placement();
        let events = vec![labelled(20, 1, b"red"), labelled(20, 2, b"blue"), labelled(20, 3, b""), event(20, 4, placed(2), 10)];
        let page = scan_owner(&placement, ShardId(1), Version(20), events.clone(), None, WIDE, &reading(&[b"red"])).unwrap();
        assert_eq!(page.events.iter().map(|event| event.address.position).collect::<Vec<_>>(), vec![at(20, 1), at(20, 4)],
            "the blue row and the label-less one of a governed table are withheld; an ungoverned table admits every reader");
        assert_eq!(page.through, Some(at(20, 4)), "the page scanned past what it withheld");
        let public = scan_owner(&placement, ShardId(1), Version(20), events.clone(), None, WIDE, &ReaderScope::PublicOnly).unwrap();
        assert_eq!(public.events.len(), 1, "a public reader sees only the ungoverned table's event");
        let all = scan_owner(&placement, ShardId(1), Version(20), events, None, WIDE, &ReaderScope::Unrestricted).unwrap();
        assert_eq!(all.events.len(), 4);
    }

    #[test]
    fn the_durable_addresses_of_a_commit_give_the_same_positions_whatever_happened_to_its_images() {
        use rtdb_fold_persisted::sections::RowAddress;
        let row = |key: &[u8], cell| RowAddress {
            table: rtdb_value::id::TableRef::new("public", "notes"), row_key: key.to_vec(), cell, owner: 1, governed: true, label: b"red".to_vec(),
        };
        let commit = RowAddresses::new([4; 16], Version(20), vec![row(b"a", placed(1)), row(b"b", placed(2))]).unwrap();
        let events = address_events([&commit]);
        assert_eq!(events.len(), 2);
        assert_ne!(events[0].address.position, events[1].address.position, "two events of one commit are two positions");
        assert_eq!(events, address_events([&commit]), "the positions are a function of the address alone");
        assert!(events.iter().all(|event| event.address.position.at == Version(20) && event.access.label == b"red"));
        let placement = placement();
        let page = scan_owner(&placement, ShardId(1), Version(20), events, None, WIDE, &reading(&[b"red"])).unwrap();
        assert_eq!(page.events.len(), 2, "an address routes by its cell and admits by its label with no image behind it");
    }
}
