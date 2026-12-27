//! What a part of an erase by unit reads of a row: the versions that carry an erased unit ([`ReadKey::Carriers`]), and before
//! them the keys that the postings of the unit name ([`ReadKey::Keys`]).
//!
//! A row that every commit writes again has a history without a bound, and so has each of its postings. Neither read holds
//! more than its answer. The first keeps the oldest versions that the part can name and of the others only their units, and
//! the second only the keys. The masks of the parts before leave out what those named, so each part starts where the last one
//! ended, also after a restart.

use rtdb_typed::{erase::row_ends::Ending, filter::ValidSelect, model::{EXPIRES, SPAN}, submit::{RowEnds, RowSpans, VersionAt}};
use rtdb_value::key_id::{UNITS, KeyId};

use super::{*, carried_step::{Listed, takes}, given_up::{GivenUp, is_over}, later::{Precedence, is_later}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod carriers_step;

/// Which units of a version a [`CarrierRead`] tells.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Told {
    /// Only the ones it seeks.
    Sought,
    Every,
}

/// The read of the versions of the row `iid` of `table` that carry a unit whose digest is one of `units`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CarrierRead {
    pub table: TableRef,
    pub iid: Iid,
    pub units: Arc<BTreeSet<[u8; 32]>>,
    pub told: Told,
    /// Whether it also gives the versions that list no unit and that no entry names ([`takes`]). A resolution asks for them:
    /// a pass can have emptied a version that no entry had named. They are given with no unit.
    pub emptied: bool,
    /// How many of the versions it gives, the oldest ones, and at least one.
    pub most: usize,
}

/// The answer to a [`CarrierRead`]. A version that an erase hides carries nothing, nor does one below an erase of the row.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Carriers {
    /// The oldest versions, each with the units that the read tells of it.
    pub versions: BTreeMap<VersionAt, BTreeSet<Vec<u8>>>,
    /// The units of every newer version.
    pub later: BTreeSet<Vec<u8>>,
    /// How many versions those are. It is zero only where `versions` holds them all.
    pub beyond: usize,
    /// One of the newer versions lists no unit.
    pub later_emptied: bool,
    /// The ends and the spans of `versions`, and which of them another version of the row has.
    pub ends: RowEnds,
    /// The bytes that the read went through, held or not.
    pub read: u64,
}

struct Held {
    precedence: Precedence,
    units: BTreeSet<Vec<u8>>,
    end: Option<i64>,
    span: Option<[u8; 32]>,
}

/// The versions of one row as its sources give them, in any order.
struct Gathered<'r> {
    read: &'r CarrierRead,
    /// The newest erase of the row. Nothing at or below it counts.
    floor: Option<Precedence>,
    held: BTreeMap<VersionAt, Held>,
    later: BTreeSet<Vec<u8>>,
    given_up: GivenUp,
    /// The bytes that `held` and `later` take.
    bytes: usize,
    visited: u64,
}

impl<'r> Gathered<'r> {
    fn above(read: &'r CarrierRead, floor: Option<Precedence>) -> Self {
        Self { read, floor, held: BTreeMap::new(), later: BTreeSet::new(), given_up: GivenUp::default(), bytes: 0, visited: 0 }
    }

    /// The units that a version lists. None for an erase of the row, which is no version.
    fn units_of(&self, event: &StoredEvent) -> Result<Option<BTreeSet<Vec<u8>>>> {
        Ok(match &event.operation {
            StoredOperation::Erase => None,
            StoredOperation::Put(cells) => Some(listed_units(&self.read.table, UNITS, cells)?.into_iter().collect()),
            StoredOperation::Delete(units) => Some(units.iter().map(<[u8]>::to_vec).collect()),
            StoredOperation::Redacted => Some(BTreeSet::new()),
        })
    }

    fn seeks(&self, unit: &[u8]) -> bool { self.read.units.contains(&KeyId::of(unit).0) }

    fn listed(&self, event: &StoredEvent, units: &BTreeSet<Vec<u8>>) -> Listed {
        let sought = |unit: &Vec<u8>| self.seeks(unit);
        if carriers_step::lists_nothing(units.len(), matches!(event.operation, StoredOperation::Put(_))) { Listed::Nothing } else {
            Listed::Units { sought: units.iter().any(sought) }
        }
    }

    /// `named` says whether an entry names a version.
    fn take(&mut self, event: &StoredEvent, named: impl FnOnce(&EventHeader) -> bool) -> Result<()> {
        self.visited = carriers_step::visited_bytes(self.visited, event_bytes(event)? as u64);
        let header = event.header();
        let precedence = header.precedence();
        if !is_later(self.floor, precedence) { return Ok(()); }
        let Some(units) = self.units_of(event)? else {
            self.erase(precedence);
            return Ok(());
        };
        let listed = self.listed(event, &units);
        // Only a version that lists nothing can be one that an entry names: the read hides the content of those.
        if !takes(listed, self.read.emptied, matches!(listed, Listed::Nothing) && named(&header)) { return Ok(()); }
        let held = Held { precedence, units: self.told(units), end: end_of(event), span: span_of(event) };
        self.hold(version_at(&header), held);
        Ok(())
    }

    /// Nothing at or below an erase of the row counts, whether it came before or comes later.
    fn erase(&mut self, precedence: Precedence) {
        self.floor = Some(precedence);
        self.given_up.erased();
        self.held.retain(|_, held| is_later(Some(precedence), held.precedence));
    }

    /// The units that the read tells of a version.
    fn told(&self, units: BTreeSet<Vec<u8>>) -> BTreeSet<Vec<u8>> {
        let sought = |unit: &Vec<u8>| self.seeks(unit);
        match self.read.told {
            Told::Sought => units.into_iter().filter(sought).collect(),
            Told::Every => units,
        }
    }

    /// Holds one more version, and lets the newest go where that is one too many.
    fn hold(&mut self, at: VersionAt, held: Held) {
        self.bytes = carriers_step::grown(self.bytes, held_bytes(&held.units));
        self.held.insert(at, held);
        if is_over(self.held.len(), self.read.most) && let Some((_, Held { units, .. })) = self.held.pop_last() {
            self.given_up.one(units.is_empty());
            self.bytes = carriers_step::shrunk(self.bytes, held_bytes(&units));
            for unit in units {
                let bytes = unit_bytes(&unit);
                if self.later.insert(unit) { self.bytes = carriers_step::grown(self.bytes, bytes); }
            }
        }
    }

    /// The ends of the versions it holds.
    fn ends(&self) -> Vec<Ending> {
        self.held.iter().filter_map(|(at, held)| Some(Ending { name: (*at).into(), at: held.end? })).collect()
    }

    fn spans(&self) -> Vec<(VersionAt, [u8; 32])> {
        self.held.iter().filter_map(|(at, held)| Some((*at, held.span?))).collect()
    }

    fn into_carriers(self, (kept, kept_spans): (BTreeSet<i64>, BTreeSet<[u8; 32]>)) -> Carriers {
        let ends = RowEnds { held: self.ends(), kept, spans: RowSpans { held: self.spans(), kept: kept_spans } };
        let versions = self.held.into_iter().map(|(at, held)| (at, held.units)).collect();
        Carriers {
            versions, later: self.later, beyond: self.given_up.count, later_emptied: self.given_up.emptied, ends, read: self.visited,
        }
    }
}

/// The ends and the spans of `held` that another version of the row has. It holds no other one, however long the history is.
struct KeptEnds<'g> {
    sought: BTreeSet<i64>,
    sought_spans: BTreeSet<[u8; 32]>,
    held: &'g BTreeMap<VersionAt, Held>,
    floor: Option<Precedence>,
    kept: BTreeSet<i64>,
    kept_spans: BTreeSet<[u8; 32]>,
}

impl<'g> KeptEnds<'g> {
    fn of(gathered: &'g Gathered<'_>) -> Self {
        let sought = gathered.held.values().filter_map(|held| held.end).collect();
        let sought_spans = gathered.held.values().filter_map(|held| held.span).collect();
        Self {
            sought, sought_spans, held: &gathered.held, floor: gathered.floor, kept: BTreeSet::new(), kept_spans: BTreeSet::new(),
        }
    }

    /// How many ends and spans another version could have.
    fn wanted(&self) -> usize { self.sought.len().saturating_add(self.sought_spans.len()) }

    fn kept(self) -> (BTreeSet<i64>, BTreeSet<[u8; 32]>) { (self.kept, self.kept_spans) }

    fn take(&mut self, event: &StoredEvent) {
        let header = event.header();
        if !is_later(self.floor, header.precedence()) { return; }
        let held = self.held.contains_key(&version_at(&header));
        if let Some(end) = end_of(event) && carriers_step::shares_end(self.sought.contains(&end), held) {
            self.kept.insert(end);
        }
        if let Some(span) = span_of(event) && carriers_step::shares_end(self.sought_spans.contains(&span), held) {
            self.kept_spans.insert(span);
        }
    }
}

fn version_at(header: &EventHeader) -> VersionAt {
    VersionAt { system_from: header.system_from, version: header.version().transaction_version().0, ordinal: header.ordinal() }
}

/// The end of a put. An end that is no instant is in no entry that could be named, so it counts as none.
fn end_of(event: &StoredEvent) -> Option<i64> {
    match &event.operation {
        StoredOperation::Put(cells) => crate::typed_cell::end_of(cells).ok().flatten(),
        _ => None,
    }
}

/// The digest of the span of a put.
fn span_of(event: &StoredEvent) -> Option<[u8; 32]> {
    match &event.operation {
        StoredOperation::Put(cells) => crate::typed_cell::span_of(cells),
        _ => None,
    }
}

fn unit_bytes(unit: &[u8]) -> usize { carriers_step::entry_bytes(unit.len(), size_of::<Vec<u8>>()) }

fn held_bytes(units: &BTreeSet<Vec<u8>>) -> usize {
    units.iter().fold(EVENT_OVERHEAD, |bytes, unit| carriers_step::grown(bytes, unit_bytes(unit)))
}

impl Reader<'_> {
    /// Answers `read` from the units, the ends and the spans of the row's whole history, and holds only the answer.
    pub(super) async fn carriers(&self, read: &CarrierRead, charge: &mut Charge<'_>) -> Result<Carriers> {
        let columns = [UNITS.to_owned(), EXPIRES.to_owned(), SPAN.to_owned()];
        let mut charged = 0;
        let mut floor = None;
        let masks = self.snapshot.lineage_erasures();
        let named = |header: &EventHeader| masks
            .slot(&read.table, read.iid, header.system_from, header.version().transaction_version().0, header.ordinal()).is_some();
        loop {
            let mut gathered = Gathered::above(read, floor);
            // Every read of rows applies the masks there, so a version that an earlier part named carries nothing here.
            self.visit_selected(&read.table, EventSelection::Span(read.iid, read.iid), Some(&columns), &mut |event| {
                gathered.take(&event, named)?;
                let owed = carriers_step::owed(gathered.bytes, charged);
                if owed != 0 {
                    charge.hold(owed)?;
                    charged = gathered.bytes;
                }
                Ok(())
            }).await?;
            // The second time the floor is the newest erase of the row, which no later one passes.
            if gathered.given_up.short {
                floor = gathered.floor;
                continue;
            }
            // Which versions it holds is known only now, so the versions that share an end or a span with one of them take a second visit.
            let mut ends = KeptEnds::of(&gathered);
            if carriers_step::seeks_ends(ends.wanted()) {
                self.visit_selected(&read.table, EventSelection::Span(read.iid, read.iid), Some(&columns), &mut |event| {
                    ends.take(&event);
                    Ok(())
                }).await?;
            }
            let kept = ends.kept();
            return Ok(gathered.into_carriers(kept));
        }
    }

    /// The keys that a [`ReadKey::Seek`] of each of `bounds` finds. It holds the newest version of each key while it seeks and
    /// none that the newest one follows.
    pub(super) async fn keys(&self, table: &TableRef, bounds: &[(&[u8], &[u8])], charge: &mut Charge<'_>) -> Result<Vec<Vec<Vec<u8>>>> {
        let ranges = bounds.iter().map(|(lo, hi)| byte_range(lo, hi)).collect::<Result<Vec<_>>>()?;
        let seeks: Vec<_> = ranges.iter().map(|range| KeySeek { range, reverse: false, wanted: None }).collect();
        let nothing = |_: &EventRef<'_>| Ok::<_, Anomaly>(Some(()));
        let open = self.projection(table, &nothing);
        let newest = SeekVersions::VisibleWithin(ValidSelect::At(self.cut.system_time.0));
        let sought = self.seek_projecting_with_zone_map(
            table, &seeks, &|_: &[ProjectedEvent<()>]| true, newest, None, &open, None, None, &mut |_| charge.hold(EVENT_OVERHEAD),
        ).await?;
        let keys: Vec<Vec<Vec<u8>>> = sought.entries.into_iter()
            .map(|entries| entries.into_iter().map(|(id, _)| id_bytes(id)).collect()).collect();
        for key in keys.iter().flatten() { charge.hold(unit_bytes(key))?; }
        Ok(keys)
    }
}

#[cfg(test)]
mod tests {
    use rtdb_format::trie::TrieConfig;
    use rtdb_value::{position::{TransactionKey, TxId}, time::{EventPosition, Interval}};

    use super::*;
    use crate::live::{IndexBatch, LiveIndex, StagedWrite, TableWrite};

    const ROW: Iid = Iid([0x42; 16]);
    /// An entry names the version of this time.
    const NAMED: Timestamp = Timestamp(1_000_000);

    fn version(at: u64, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            admission: None, origin: None, entity_key: None, iid: ROW, commit_position: 0, recency: None,
            position: Some(EventPosition { transaction: TxId(at as i64), ordinal: 0 }), system_from: Timestamp(at as i64),
            valid_time: Interval::ALL, operation,
        }
    }

    fn put(at: u64, units: &[&[u8]]) -> StoredEvent {
        let units = units.iter().map(|unit| Value::Binary(unit.to_vec())).collect::<Vec<_>>();
        version(at, StoredOperation::Put(StructFields::from([(UNITS.into(), Value::List(units.into()))])))
    }

    fn read(units: &[&[u8]], told: Told, most: usize) -> CarrierRead {
        let units = Arc::new(units.iter().map(|unit| KeyId::of(unit).0).collect());
        CarrierRead { table: TableRef::new("app", "rows"), iid: ROW, units, told, emptied: false, most }
    }

    /// Gathers as [`Reader::carriers`] does, over sources that give the events in the order of `events`.
    fn gather(read: &CarrierRead, events: &[StoredEvent]) -> Carriers {
        let mut floor = None;
        for _ in 0..2 {
            let mut gathered = Gathered::above(read, floor);
            for event in events { gathered.take(event, |header| header.system_from == NAMED).unwrap(); }
            if !gathered.given_up.short {
                let mut ends = KeptEnds::of(&gathered);
                for event in events { ends.take(event); }
                let kept = ends.kept();
                return gathered.into_carriers(kept);
            }
            floor = gathered.floor;
        }
        panic!("the newest erase of the row is known after the first pass")
    }

    fn times(carriers: &Carriers) -> Vec<u64> { carriers.versions.keys().map(|at| at.version).collect() }

    #[test]
    fn a_read_holds_the_oldest_carriers_and_the_units_of_the_rest() {
        let events: Vec<_> = (1..=100_000_u64).rev().map(|at| put(at, if at % 2 == 0 { &[b"gone"] } else { &[b"gone", b"other"] })).collect();
        let found = gather(&read(&[b"gone"], Told::Sought, 3), &events);
        assert_eq!(times(&found), [1, 2, 3]);
        assert_eq!((found.later, found.beyond), ([b"gone".to_vec()].into(), 99_997));
        let sought = read(&[b"gone"], Told::Every, 3);
        assert_eq!(gather(&sought, &events).later, [b"gone".to_vec(), b"other".to_vec()].into());
        let mut gathered = Gathered::above(&sought, None);
        let mut most = 0;
        for event in &events {
            gathered.take(event, |_| false).unwrap();
            most = most.max(gathered.bytes);
        }
        assert!(most < 2_000, "{most} bytes held of a hundred thousand versions");
        assert!(gather(&read(&[b"gone"], Told::Sought, 100_000), &events).later.is_empty(), "nothing follows the last one");
        assert!(gather(&read(&[b"none"], Told::Every, 3), &events).versions.is_empty());
    }

    /// The read tells the ends of the versions that it lists, and which of them a version has that it does not list.
    #[test]
    fn a_read_tells_which_ends_another_version_has() {
        let ending = |at, units: &[&[u8]], end: i64| {
            let mut event = put(at, units);
            let StoredOperation::Put(cells) = &mut event.operation else { unreachable!() };
            cells.insert(EXPIRES.into(), crate::typed_cell::timestamp(end));
            event
        };
        let events = [ending(1, &[b"gone"], 50), ending(2, &[], 50), ending(3, &[b"gone"], 60), ending(4, &[b"gone"], 70), ending(5, &[], 80)];
        let at = |version: u64| VersionAt { system_from: Timestamp(version as i64), version, ordinal: 0 };
        let whole = gather(&read(&[b"gone"], Told::Sought, 9), &events).ends;
        assert_eq!((whole.held.len(), &whole.kept), (3, &BTreeSet::from([50])), "no erase names the version that has 80");
        assert_eq!(whole.taken([1, 3, 4].map(at), []), BTreeSet::from([60, 70]), "a version that stays has 50");
        assert_eq!(whole.taken([1, 3].map(at), []), BTreeSet::from([60]), "a later part takes 70");
        assert_eq!(whole.taken([1, 3, 4].map(at), [60]), BTreeSet::from([70]), "the batch puts a version that ends at 60");
        let part = gather(&read(&[b"gone"], Told::Sought, 2), &events).ends;
        assert_eq!((part.held.len(), &part.kept), (2, &BTreeSet::from([50])));
        let above = [ending(1, &[b"gone"], 50), version(2, StoredOperation::Erase), ending(3, &[b"gone"], 50)];
        assert_eq!(gather(&read(&[b"gone"], Told::Sought, 9), &above).ends.kept, BTreeSet::new(), "an erased version keeps nothing");
    }

    /// The entry of a span goes with the last version that has the span, and not before.
    #[test]
    fn a_read_tells_which_spans_another_version_has() {
        let spanning = |at, units: &[&[u8]], span: &[u8]| {
            let mut event = put(at, units);
            let StoredOperation::Put(cells) = &mut event.operation else { unreachable!() };
            cells.insert(SPAN.into(), Value::Binary(span.to_vec()));
            event
        };
        let events = [spanning(1, &[b"gone"], b"kept"), spanning(2, &[], b"kept"), spanning(3, &[b"gone"], b"taken"), spanning(4, &[b"gone"], b"taken")];
        let at = |version: u64| VersionAt { system_from: Timestamp(version as i64), version, ordinal: 0 };
        let digest = rtdb_typed::seek::span_digest;
        let spans = gather(&read(&[b"gone"], Told::Sought, 9), &events).ends.spans;
        assert_eq!((spans.held.len(), &spans.kept), (3, &BTreeSet::from([digest(b"kept")])));
        assert_eq!(spans.taken([1, 3, 4].map(at), []), BTreeSet::from([digest(b"taken")]));
        assert_eq!(spans.taken([1, 3].map(at), []), BTreeSet::new(), "a later part takes the last version with it");
        assert_eq!(spans.taken([1, 3, 4].map(at), [digest(b"taken")]), BTreeSet::new(), "the batch puts a version with it");
    }

    #[test]
    fn nothing_below_an_erase_of_the_row_counts_wherever_the_erase_is_read() {
        let mut events: Vec<_> = (1..=9).map(|at| put(at, &[b"gone"])).collect();
        for place in 0..=9 {
            events.insert(place, version(5, StoredOperation::Erase));
            // The erase follows the put of its own time.
            events[place].position = Some(EventPosition { transaction: TxId(5), ordinal: 1 });
            let found = gather(&read(&[b"gone"], Told::Sought, 2), &events);
            assert_eq!((times(&found), found.later.len(), found.beyond), (vec![6, 7], 1, 2), "the erase is read after {place} versions");
            let all = gather(&read(&[b"gone"], Told::Sought, 4), &events);
            assert_eq!((times(&all), all.later.len()), (vec![6, 7, 8, 9], 0));
            events.remove(place);
        }
    }

    /// A pass empties a file before every database that reads it has named its versions. A resolution names what is left of
    /// them, and none that an entry names, so its parts end.
    #[test]
    fn a_resolution_names_the_versions_that_a_pass_emptied_and_an_erase_does_not() {
        let events = [
            put(1, &[b"gone"]), version(2, StoredOperation::DELETE), version(3, StoredOperation::Redacted), put(4, &[]),
            put(5, &[b"other"]), version(6, StoredOperation::DELETE), version(NAMED.0 as u64, StoredOperation::DELETE),
        ];
        assert_eq!(times(&gather(&read(&[b"gone"], Told::Sought, 9), &events)), [1]);
        let resolution = CarrierRead { emptied: true, ..read(&[b"gone"], Told::Sought, 9) };
        let found = gather(&resolution, &events);
        assert_eq!(times(&found), [1, 2, 3, 6]);
        assert_eq!((found.beyond, found.later_emptied), (0, false));
        let found = gather(&CarrierRead { most: 1, ..resolution }, &events);
        assert_eq!((times(&found), found.later.len(), found.beyond, found.later_emptied), (vec![1], 0, 3, true),
            "versions that list no unit are left, so the part is not the last one");
    }

    #[test]
    fn a_units_cell_that_is_no_list_of_binaries_is_refused() {
        for cell in [Value::I64(1), Value::List(vec![Value::I64(1)].into())] {
            let event = version(1, StoredOperation::Put(StructFields::from([(UNITS.into(), cell)])));
            assert_eq!(Gathered::above(&read(&[b"gone"], Told::Sought, 1), None).take(&event, |_| false).unwrap_err().code, crate::errors::CORRUPT_PAGE);
        }
    }

    /// A database that ordered each of `events` of `table` in a record of its own.
    fn ordered(table: &TableRef, events: &[StoredEvent], memory: &Arc<MemoryBudget>) -> Snapshot {
        let live = events.iter().fold(LiveIndex::new(None, TrieConfig::default()), |live, event| {
            let batch = IndexBatch::copy_events(std::slice::from_ref(event), &StructFields::new(), memory).unwrap();
            let tx = TransactionKey { tx_id: TxId(event.system_from.0), system_time: event.system_from };
            let write = TableWrite::new(StructFields::new(), Some(batch));
            live.apply(&StagedWrite::new(tx, live.latest_completed_tx(), BTreeMap::from([(table.clone(), write)])).unwrap()).unwrap()
        });
        Snapshot::new(Arc::default(), Arc::default(), Arc::new(live), rtdb_keys::memory::lineage_keys())
    }

    fn storage() -> Arc<BufferPool> { Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())) }

    /// Each part names what the read holds, and the masks of the parts before leave out what those named.
    #[tokio::test]
    async fn parts_go_forward_through_a_history_of_any_length_and_end() {
        use rtdb_fold_core::erasure::{EraseMark, LineageErasures};

        let table = TableRef::new("app", "rows");
        let (memory, storage) = (MemoryBudget::new(64 << 20), storage());
        let snapshot = ordered(&table, &(1..=10).map(|at| put(at, &[b"gone"])).collect::<Vec<_>>(), &memory);
        let read = read(&[b"gone"], Told::Sought, 3);
        let mut masks = LineageErasures::default();
        let mut named = Vec::new();
        for part in 1.. {
            let reader = Reader::whole(snapshot.clone().with_lineage_erasures(Arc::new(masks.clone())), &storage, Arc::clone(&memory));
            let mut admission = Admission::read(&memory).unwrap();
            let found = reader.carriers(&read, &mut Charge { admission: &mut admission, bytes: 0 }).await.unwrap();
            assert_eq!(found.later.is_empty(), part >= 4, "part {part}");
            for at in found.versions.keys() {
                named.push(at.version);
                masks.erase_version(&table, ROW, EraseMark { time: at.system_from, version: at.version, ordinal: at.ordinal }, (Timestamp(20), 20));
            }
            if found.later.is_empty() { break; }
        }
        assert_eq!(named, (1..=10).collect::<Vec<_>>(), "no version is named twice and none is left");
    }

    /// Every put of a row writes its postings again, each valid from its own commit, so none of them settles the posting over
    /// all of valid time.
    #[tokio::test]
    async fn the_keys_of_postings_are_those_that_a_seek_finds_and_cost_one_version_each() {
        let table = TableRef::new("app", "rows$units");
        let (memory, storage) = (MemoryBudget::new(64 << 20), storage());
        let events: Vec<_> = (1..=300_u64).map(|at| StoredEvent {
            iid: Iid([(at % 3) as u8; 16]), valid_time: Interval::from_micros(at as i64, i64::MAX).unwrap(),
            ..version(at, StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(vec![b'k', (at % 3) as u8]))])))
        }).collect();
        let mut reader = Reader::whole(ordered(&table, &events, &memory), &storage, Arc::clone(&memory));
        reader.cut.system_time = Timestamp(300);
        for (lo, hi) in [(vec![b'k'], vec![b'l']), (vec![b'k', 1], vec![b'k', 2]), (vec![b'l'], vec![b'm'])] {
            let mut admission = Admission::read(&memory).unwrap();
            let mut charge = Charge { admission: &mut admission, bytes: 0 };
            let keys = reader.keys(&table, &[(lo.as_slice(), hi.as_slice())], &mut charge).await.unwrap().remove(0);
            assert!(charge.bytes <= keys.len() * 2 * EVENT_OVERHEAD, "{} bytes for {} keys", charge.bytes, keys.len());
            let range = byte_range(&lo, &hi).unwrap();
            let seek = KeySeek { range: &range, reverse: false, wanted: None };
            let sought = reader.seek(&table, &[seek], &|_: &[StoredEvent]| true, SeekVersions::Visible, None, &mut |_| Ok(())).await.unwrap();
            let sought: Vec<_> = sought.entries.into_iter().flatten().map(|(id, _)| id_bytes(id)).collect();
            assert_eq!(keys, sought);
        }
    }
}
