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
//! - **An address-only event is a marker, not content.** It is delivered as "event at position p in this table, erased" and nothing
//!   else ([`Marker`]): no key, no label, and never the cell, which derives from the row's iid and would link the erased events of
//!   one row. The cell serves routing and tiling inside the scan only.
//! - **Marker admission.** An address keeps whether its table governed visibility ([`Access`]). On a table without a visibility
//!   declaration the caller's table read right (checked before the scan) is enough, since a marker reveals nothing beyond the
//!   position counter. On a governed table only a reader whose visibility covers the whole table is shown the marker
//!   ([`admits_reader`]); every other reader scans past it exactly as it scans past an invisible event, so a marker never reveals
//!   that a protected event existed.
//!
//! - **Historical owners, bounded.** A feed over a window that placement moved cells through reads each cell from every shard
//!   that owned it from the event's commit to the pinned cut, a retired giver included ([`historical_owners`],
//!   [`scan_historical_owner`]): found from the placement trail alone, one lookup per placement step, never a walk of the log, and
//!   the copies of one event an adoption made are one position ([`merge`] keeps one). A page also bounds the events it *examines*
//!   ([`PageLimits::examined`]), so an owner whose cells are mostly another shard's still returns after bounded work.
//!
//! The durable record of an address that outlives the purge of its images is [`RowAddresses`](rtdb_fold_persisted::sections::RowAddresses),
//! which a database of shards appends with each commit ([`address_events`] reads it); this module is the scan and the merge over
//! whatever the owner keeps ([`ScanEvent`]).

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_persisted::{history::ShardPlacement, sections::RowAddresses};
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{cell::Cell, coord::Version, error::Result, id::TableRef, labels::ReaderScope};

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
/// written. It holds no label: a label can carry erasable data.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Access {
    pub governed: bool,
}

/// One event an owner holds, as the scan sees it: its address, its table, what admits a reader to it, and what paging it charges
/// (an address-only event charges its address). The cell in `address` is internal: [`ScanEvent::marker`] is what a consumer gets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanEvent {
    pub address: EventAddress,
    pub table: TableRef,
    pub access: Access,
    pub bytes: u64,
}

/// What a consumer is delivered for an address-only event: its position, its table and that it is erased. Never a cell, a key or a
/// label: the cell derives from the row's iid and would let a consumer link the erased events of one row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Marker {
    pub position: EventPosition,
    pub table: TableRef,
}

impl ScanEvent {
    /// The content-free marker of this event, to deliver in its place.
    pub fn marker(&self) -> Marker { Marker { position: self.address.position, table: self.table.clone() } }
}

/// The bounds of one page: a page ends at the first of these it reaches, and always holds an event if the owner has one, so no
/// event larger than `bytes` starves a consumer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageLimits {
    pub events: usize,
    pub bytes: u64,
    /// The most events a scan examines, admitted or scanned past, before it ends the page: the bound on an owner's work, which
    /// `events` alone does not give where the cells it owns are few among the events it holds. At least one is always examined.
    pub examined: usize,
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

/// Whether `shard` holds a copy of the event at `address` a feed to the pinned cut may have to read (SHARD-v2 R61): it owned the
/// event's cell at the event's commit, at the cut, or at any placement step between, found from the trail by
/// [`ShardPlacement::cell_owners_between`](rtdb_fold_persisted::history::ShardPlacement::cell_owners_between). A retired giver that
/// still holds the history is one; the copies an adoption made carry the one position, which [`merge`] keeps once.
pub fn admits_historical(placement: &ShardPlacement, shard: ShardId, cut: Version, address: &EventAddress) -> Result<bool> {
    Ok(placement.cell_owners_between(address.cell, address.position.at.0, cut.0)?.contains(&shard))
}

/// The shards a page of `events` must be read from at the pinned `cut`: every historical owner of each event's cell, from its commit
/// to the cut (SHARD-v2 R61). The work is bounded by the events given, which a page bounds ([`PageLimits::examined`]), times one
/// lookup per placement step in the event's window ([`ShardPlacement::steps_between`](rtdb_fold_persisted::history::ShardPlacement::steps_between)):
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

/// Whether `reader` is shown the marker `access` describes. A table without a visibility declaration admits every reader (the
/// caller's table read right is checked before the scan). A governed table admits only a reader whose visibility covers the whole
/// table, `Unrestricted`: a marker would otherwise reveal that a protected event existed where the filtered feed hides it, so a
/// public or label-scoped reader skips it as it skips an invisible event.
pub fn admits_reader(reader: &ReaderScope, access: &Access) -> bool {
    !access.governed || matches!(reader, ReaderScope::Unrestricted)
}

/// Scans `events`, an owner's events in position order, strictly after `after`, admitting the ones `shard` owns at `cut` and `reader`
/// is admitted to, until the page is full. The scan stops inside a commit where the limits fall there, and the next call resumes
/// after `through`; an event another shard reports or `reader` is withheld from is scanned past.
pub fn scan_owner(
    placement: &ShardPlacement, shard: ShardId, cut: Version, events: impl IntoIterator<Item = ScanEvent>,
    after: Option<EventPosition>, limits: PageLimits, reader: &ReaderScope,
) -> Result<OwnerPage> {
    scan(shard, events, after, limits, reader, |address| admits(placement, shard, cut, address))
}

/// [`scan_owner`] for a retired or moved-from owner (SHARD-v2 R61): it reports every event whose cell it held a copy of from the event's
/// commit to the cut ([`admits_historical`]), so a cell a `Place` moved is still read where its history lies. The same event is then
/// reported by its giver and its receiver under the one position, and [`merge`] keeps it once.
pub fn scan_historical_owner(
    placement: &ShardPlacement, shard: ShardId, cut: Version, events: impl IntoIterator<Item = ScanEvent>,
    after: Option<EventPosition>, limits: PageLimits, reader: &ReaderScope,
) -> Result<OwnerPage> {
    scan(shard, events, after, limits, reader, |address| admits_historical(placement, shard, cut, address))
}

fn scan(
    shard: ShardId, events: impl IntoIterator<Item = ScanEvent>, after: Option<EventPosition>, limits: PageLimits, reader: &ReaderScope,
    admit: impl Fn(&EventAddress) -> Result<bool>,
) -> Result<OwnerPage> {
    let mut page = OwnerPage { shard, events: Vec::new(), through: after, exhausted: true };
    let mut bytes = 0u64;
    let mut examined = 0usize;
    for event in events {
        let position = event.address.position;
        if after.is_some_and(|after| position <= after) {
            continue;
        }
        if examined >= limits.examined.max(1) {
            page.exhausted = false;
            break;
        }
        if !page.events.is_empty() && (page.events.len() >= limits.events || bytes.saturating_add(event.bytes) > limits.bytes) {
            page.exhausted = false;
            break;
        }
        examined += 1;
        page.through = Some(position);
        if admit(&event.address)? && admits_reader(reader, &event.access) {
            bytes = bytes.saturating_add(event.bytes);
            page.events.push(event);
        }
    }
    Ok(page)
}

/// What the durable addresses of a run of commits give a scan: the events whose original writer receipt they prove, and the commits
/// whose addresses prove none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AddressEvents {
    pub events: Vec<ScanEvent>,
    /// The commits whose section is the earlier routing-only schema: it proves no original receipt, so no position of its events can be
    /// named. The caller serves these versions from the images it still holds, or refuses them; it never invents a position.
    pub unpositioned: Vec<Version>,
}

/// The events the durable `addresses` hold, as the scan sees them, in position order (SHARD-v2 R61). An event's position is its
/// commit's version and the **original writer receipt** the address was signed with ([`RowAddresses::positioned_rows`]): the same for
/// every owner's copy, for the rows an adoption or a filter kept, and for a commit with gaps in its addressed ordinals, so erasing the
/// images of a row or moving its cell moves no position, and the receipt holds no row material. Each charges its table name and
/// position, since an address holds nothing else.
pub fn address_events<'a>(addresses: impl IntoIterator<Item = &'a RowAddresses>) -> AddressEvents {
    let mut found = AddressEvents::default();
    for commit in addresses {
        let Some(rows) = commit.positioned_rows() else {
            found.unpositioned.push(commit.version());
            continue;
        };
        for (row, receipt) in rows {
            found.events.push(ScanEvent {
                address: EventAddress { position: EventPosition { at: commit.version(), key: receipt }, cell: row.cell },
                table: row.table.clone(),
                access: Access { governed: row.governed },
                bytes: (row.table.schema.len() + row.table.table.len() + 32) as u64,
            });
        }
    }
    found.events.sort_by_key(|event| event.address.position);
    found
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

    const WIDE: PageLimits = PageLimits { events: usize::MAX, bytes: u64::MAX, examined: usize::MAX };

    fn at(version: u64, key: u8) -> EventPosition { EventPosition { at: Version(version), key: [key; 32] } }

    fn event(version: u64, key: u8, cell: Cell, bytes: u64) -> ScanEvent {
        ScanEvent { address: EventAddress { position: at(version, key), cell }, table: TableRef::new("public", "notes"), access: Access::default(), bytes }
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
        let first = scan_owner(&placement, ShardId(1), Version(20), wide_commit.clone(), None, PageLimits { events: 2, bytes: u64::MAX, examined: usize::MAX }, &ALL).unwrap();
        assert_eq!(first.events.len(), 2);
        assert_eq!(first.through, Some(at(20, 2)), "the page ended inside commit 20");
        assert!(!first.exhausted);
        let second = scan_owner(&placement, ShardId(1), Version(20), wide_commit.clone(), first.through, PageLimits { events: 2, bytes: u64::MAX, examined: usize::MAX }, &ALL).unwrap();
        assert_eq!(second.events.iter().map(|event| event.address.position).collect::<Vec<_>>(), vec![at(20, 3), at(20, 4)]);
        let last = scan_owner(&placement, ShardId(1), Version(20), wide_commit, second.through, WIDE, &ALL).unwrap();
        assert_eq!(last.events.len(), 1);
        assert!(last.exhausted, "the owner has nothing after the fifth event");
    }

    #[test]
    fn a_page_holds_one_event_even_over_the_byte_limit_so_no_event_starves_a_consumer() {
        let placement = placement();
        let events = vec![event(20, 1, placed(1), 500), event(20, 2, placed(2), 10)];
        let page = scan_owner(&placement, ShardId(1), Version(20), events, None, PageLimits { events: 10, bytes: 100, examined: usize::MAX }, &ALL).unwrap();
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
        let merged = merge(vec![home], PageLimits { events: 3, bytes: u64::MAX, examined: usize::MAX });
        assert_eq!(merged.events.len(), 3);
        assert_eq!(merged.through, Some(at(20, 3)));
        assert!(!merged.exhausted, "the fourth event is the next page's");
    }


    fn governed(version: u64, key: u8) -> ScanEvent {
        ScanEvent { access: Access { governed: true }, ..event(version, key, placed(1), 10) }
    }

    fn reading(labels: &[&[u8]]) -> ReaderScope {
        ReaderScope::scoped(rtdb_value::labels::LabelScope { read: labels.iter().map(|label| label.to_vec()).collect(), write: BTreeSet::new() })
    }

    #[test]
    fn a_partially_covered_reader_skips_the_markers_of_a_governed_table_and_scans_past_them() {
        let placement = placement();
        let events = vec![governed(20, 1), governed(20, 2), event(20, 3, placed(2), 10)];
        let scoped = scan_owner(&placement, ShardId(1), Version(20), events.clone(), None, WIDE, &reading(&[b"red"])).unwrap();
        assert_eq!(scoped.events.iter().map(|event| event.address.position).collect::<Vec<_>>(), vec![at(20, 3)],
            "a label-scoped reader skips the governed table's markers; an ungoverned table's marker is admitted");
        assert_eq!(scoped.through, Some(at(20, 3)), "the page scanned past what it withheld");
        let public = scan_owner(&placement, ShardId(1), Version(20), events.clone(), None, WIDE, &ReaderScope::PublicOnly).unwrap();
        assert_eq!(public.events.len(), 1, "a public reader sees only the ungoverned table's marker");
        let all = scan_owner(&placement, ShardId(1), Version(20), events, None, WIDE, &ReaderScope::Unrestricted).unwrap();
        assert_eq!(all.events.len(), 3, "a reader covering the whole table sees every marker");
    }

    #[test]
    fn the_durable_addresses_of_a_commit_give_the_same_positions_whatever_happened_to_its_images() {
        use rtdb_fold_persisted::sections::RowAddress;
        let row = |cell| RowAddress { table: TableRef::new("public", "notes"), cell, owner: 1, governed: false };
        let commit = RowAddresses::from_writer([4; 16], Version(20), vec![(row(placed(1)), [1; 32]), (row(placed(2)), [2; 32])]).unwrap();
        let found = address_events([&commit]);
        assert!(found.unpositioned.is_empty());
        let events = found.events.clone();
        assert_eq!(events.len(), 2);
        assert_ne!(events[0].address.position, events[1].address.position, "two events of one commit are two positions");
        assert_eq!(found, address_events([&commit]), "the positions are a function of the address alone");
        assert_eq!(events[0].address.position.key, [1; 32], "an event's position is its original writer receipt, not an index into the section");
        assert!(events.iter().all(|event| event.address.position.at == Version(20)));
        let placement = placement();
        let page = scan_owner(&placement, ShardId(1), Version(20), events, None, WIDE, &reading(&[b"red"])).unwrap();
        assert_eq!(page.events.len(), 2, "an address routes by its cell and admits by its table with no image behind it");
    }

    #[test]
    fn a_consumer_resumes_by_position_over_erased_events_and_is_delivered_markers_with_no_cell() {
        use rtdb_fold_persisted::sections::RowAddress;
        let row = |cell| RowAddress { table: TableRef::new("public", "notes"), cell, owner: 1, governed: false };
        let commit = RowAddresses::from_writer([4; 16], Version(20), vec![(row(placed(1)), [1; 32]), (row(placed(1)), [2; 32]), (row(placed(2)), [3; 32])]).unwrap();
        let events = address_events([&commit]).events;
        let placement = placement();
        let limits = PageLimits { events: 2, bytes: u64::MAX, examined: usize::MAX };
        let first = scan_owner(&placement, ShardId(1), Version(20), events.clone(), None, limits, &ALL).unwrap();
        assert_eq!(first.events.len(), 2);
        let second = scan_owner(&placement, ShardId(1), Version(20), events.clone(), first.through, limits, &ALL).unwrap();
        assert_eq!(second.events.len(), 1, "the next page resumes strictly after the last position delivered");
        assert_eq!(second.events[0], events[2]);
        // What is delivered is the position and the table: a Marker has no field that could carry a cell, a key or a label.
        let Marker { position, table } = second.events[0].marker();
        assert_eq!((position, table), (events[2].address.position, TableRef::new("public", "notes")));
        assert_eq!(first.events[0].marker(), Marker { position: events[0].address.position, table: TableRef::new("public", "notes") });
    }

    // SHARD-v2 R61 (unrun; fixtures are guesses): the placement above gives place 3 to shard 1 at version 10.
    fn row(cell: Cell) -> rtdb_fold_persisted::sections::RowAddress {
        rtdb_fold_persisted::sections::RowAddress { table: TableRef::new("public", "notes"), cell, owner: 0, governed: false }
    }

    #[test]
    fn a_legacy_routing_only_section_proves_no_position_and_names_its_commit_instead_of_inventing_one() {
        let legacy = RowAddresses::new([4; 16], Version(20), vec![row(placed(1))]).unwrap();
        let signed = RowAddresses::from_writer([4; 16], Version(21), vec![(row(placed(1)), [9; 32])]).unwrap();
        let found = address_events([&legacy, &signed]);
        assert_eq!(found.unpositioned, vec![Version(20)], "the legacy commit is named for the caller to serve from images or refuse");
        assert_eq!(found.events.iter().map(|event| event.address.position).collect::<Vec<_>>(), vec![at(21, 9)]);
    }

    #[test]
    fn an_event_keeps_one_position_in_every_owners_copy_whatever_rows_the_copy_kept() {
        // The commit's rows 0 and 2 are shard 1's; row 1 is home's. Each owner's copy keeps its own rows with their original receipts.
        let whole = RowAddresses::from_writer([4; 16], Version(20),
            vec![(row(placed(1)), [1; 32]), (row(other()), [2; 32]), (row(placed(2)), [3; 32])]).unwrap();
        let giver = whole.retaining(|row| row.cell == other()).unwrap();
        let receiver = whole.retaining(|row| row.cell != other()).unwrap();
        let position_of = |commit: &RowAddresses, cell: Cell| address_events([commit]).events.iter()
            .find(|event| event.address.cell == cell).map(|event| event.address.position);
        assert_eq!(position_of(&whole, placed(2)), position_of(&receiver, placed(2)), "dropping a row before it renumbers nothing");
        assert_eq!(position_of(&whole, other()), position_of(&giver, other()));
        assert_eq!(position_of(&whole, placed(2)), Some(at(20, 3)));
    }

    #[test]
    fn the_historical_owners_of_a_cell_are_found_from_the_placement_trail_and_a_giver_and_receiver_report_one_position() {
        let placement = placement();
        // The event was committed at 8, when place 3 was home's; the Place at 10 gave it to shard 1; the cut is 20.
        let moved = EventAddress { position: at(8, 1), cell: placed(1) };
        assert_eq!(historical_owners(&placement, Version(20), [&moved]).unwrap(), BTreeSet::from([ShardId::HOME, ShardId(1)]),
            "the retired giver still holds the history the receiver adopted");
        let after_place = EventAddress { position: at(12, 1), cell: placed(1) };
        assert_eq!(historical_owners(&placement, Version(20), [&after_place]).unwrap(), BTreeSet::from([ShardId(1)]),
            "an event committed after the Place was never home's");
        assert!(admits_historical(&placement, ShardId::HOME, Version(20), &moved).unwrap());
        assert!(!admits(&placement, ShardId::HOME, Version(20), &moved).unwrap(), "the scan at the cut alone would drop the giver's copy");
        let events = vec![event(8, 1, placed(1), 10)];
        let giver = scan_historical_owner(&placement, ShardId::HOME, Version(20), events.clone(), None, WIDE, &ALL).unwrap();
        let receiver = scan_historical_owner(&placement, ShardId(1), Version(20), events, None, WIDE, &ALL).unwrap();
        assert_eq!((giver.events.len(), receiver.events.len()), (1, 1));
        let merged = merge(vec![giver, receiver], WIDE);
        assert_eq!(merged.events.len(), 1, "the two copies carry one position and are delivered once");
    }

    #[test]
    fn a_page_bounds_the_events_it_examines_so_an_owner_of_few_cells_returns_after_bounded_work() {
        let placement = placement();
        let events: Vec<ScanEvent> = (1..=9).map(|key| event(20, key, other(), 1)).collect();
        let limits = PageLimits { events: 100, bytes: u64::MAX, examined: 3 };
        let page = scan_owner(&placement, ShardId(1), Version(20), events.clone(), None, limits, &ALL).unwrap();
        assert!(page.events.is_empty(), "none of the examined events is shard 1's");
        assert_eq!(page.through, Some(at(20, 3)), "three were examined, and the next page resumes after them");
        assert!(!page.exhausted);
        let next = scan_owner(&placement, ShardId(1), Version(20), events, page.through, limits, &ALL).unwrap();
        assert_eq!(next.through, Some(at(20, 6)));
        let one = scan_owner(&placement, ShardId(1), Version(20), vec![event(20, 1, other(), 1)], None, PageLimits { examined: 0, ..WIDE }, &ALL).unwrap();
        assert_eq!(one.through, Some(at(20, 1)), "a page always examines one event, so no owner starves the merge");
    }
}
