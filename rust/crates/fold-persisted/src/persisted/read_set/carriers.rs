//! What a part of an erase by unit reads of a row: the versions that carry an erased unit ([`ReadKey::Carriers`]), and before
//! them the keys that the postings of the unit name ([`ReadKey::Keys`]).
//!
//! A row that every commit writes again has a history without a bound, and so has each of its postings. Neither read holds
//! more than its answer. The first keeps the oldest versions that the part can name and of the others only their units, and
//! the second only the keys. The masks of the parts before leave out what those named, so each part starts where the last one
//! ended, also after a restart.

use rtdb_typed::{filter::ValidSelect, submit::VersionAt};
use rtdb_value::unit_digest::{UNITS, UnitDigest};

use super::{*, carried_step::{Listed, takes}};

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
    /// The bytes that the read went through, held or not.
    pub read: u64,
}

type Precedence = (Timestamp, (u128, u64));

/// The versions of one row as its sources give them, in any order.
struct Gathered<'r> {
    read: &'r CarrierRead,
    /// The newest erase of the row. Nothing at or below it counts.
    floor: Option<Precedence>,
    held: BTreeMap<VersionAt, (Precedence, BTreeSet<Vec<u8>>)>,
    later: BTreeSet<Vec<u8>>,
    beyond: usize,
    later_emptied: bool,
    /// The floor rose after a version was given up, so one that counts may be missing.
    short: bool,
    /// The bytes that `held` and `later` take.
    bytes: usize,
    visited: u64,
}

impl<'r> Gathered<'r> {
    fn above(read: &'r CarrierRead, floor: Option<Precedence>) -> Self {
        Self { read, floor, held: BTreeMap::new(), later: BTreeSet::new(), beyond: 0, later_emptied: false, short: false, bytes: 0, visited: 0 }
    }

    /// `named` says whether an entry names a version.
    fn take(&mut self, event: &StoredEvent, named: impl FnOnce(&EventHeader) -> bool) -> Result<()> {
        self.visited = self.visited.saturating_add(event_bytes(event)? as u64);
        let header = event.header();
        let precedence = header.precedence();
        if self.floor.is_some_and(|floor| precedence <= floor) { return Ok(()); }
        let units = match &event.operation {
            StoredOperation::Erase => {
                self.floor = Some(precedence);
                self.short |= self.beyond != 0;
                self.held.retain(|_, (held, _)| *held > precedence);
                return Ok(());
            }
            StoredOperation::Put(cells) => listed_units(&self.read.table, cells)?,
            StoredOperation::Delete(units) => units.iter().map(<[u8]>::to_vec).collect(),
            StoredOperation::Redacted => BTreeSet::new(),
        };
        let sought = |unit: &Vec<u8>| self.read.units.contains(&UnitDigest::of(unit).0);
        let listed = if units.is_empty() && !matches!(event.operation, StoredOperation::Put(_)) { Listed::Nothing } else {
            Listed::Units { sought: units.iter().any(sought) }
        };
        // Only a version that lists nothing can be one that an entry names: the read hides the content of those.
        if !takes(listed, self.read.emptied, matches!(listed, Listed::Nothing) && named(&header)) { return Ok(()); }
        let told: BTreeSet<Vec<u8>> = match self.read.told {
            Told::Sought => units.into_iter().filter(sought).collect(),
            Told::Every => units,
        };
        self.bytes = self.bytes.saturating_add(held_bytes(&told));
        let at = VersionAt { system_from: header.system_from, version: header.version().transaction_version().0, ordinal: header.ordinal() };
        self.held.insert(at, (precedence, told));
        if self.held.len() > self.read.most.max(1) && let Some((_, (_, units))) = self.held.pop_last() {
            self.beyond += 1;
            self.later_emptied |= units.is_empty();
            self.bytes = self.bytes.saturating_sub(held_bytes(&units));
            for unit in units {
                let bytes = unit_bytes(&unit);
                if self.later.insert(unit) { self.bytes = self.bytes.saturating_add(bytes); }
            }
        }
        Ok(())
    }

    fn into_carriers(self) -> Carriers {
        let versions = self.held.into_iter().map(|(at, (_, units))| (at, units)).collect();
        Carriers { versions, later: self.later, beyond: self.beyond, later_emptied: self.later_emptied, read: self.visited }
    }
}

fn unit_bytes(unit: &[u8]) -> usize { unit.len().saturating_add(size_of::<Vec<u8>>() * 2) }

fn held_bytes(units: &BTreeSet<Vec<u8>>) -> usize {
    units.iter().fold(EVENT_OVERHEAD, |bytes, unit| bytes.saturating_add(unit_bytes(unit)))
}

/// The units that a stored row lists. A cell that lists none is refused, since an erase that skipped it would leave its row.
fn listed_units(table: &TableRef, cells: &StructFields<Value>) -> Result<BTreeSet<Vec<u8>>> {
    let invalid = || Anomaly::from_code(crate::errors::CORRUPT_PAGE, format!("A row of {table} holds units that are not a list of binaries"));
    match cells.get(UNITS) {
        None => Ok(BTreeSet::new()),
        Some(Value::List(units)) => units.iter().map(|unit| match unit.into_owned() {
            Value::Binary(unit) => Ok(unit),
            _ => Err(invalid()),
        }).collect(),
        Some(_) => Err(invalid()),
    }
}

impl Reader<'_> {
    /// Answers `read` from the unit column of the row's whole history, and holds only the answer.
    pub(super) async fn carriers(&self, read: &CarrierRead, charge: &mut Charge<'_>) -> Result<Carriers> {
        let columns = [UNITS.to_owned()];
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
                if gathered.bytes > charged {
                    charge.hold(gathered.bytes - charged)?;
                    charged = gathered.bytes;
                }
                Ok(())
            }).await?;
            // The second time the floor is the newest erase of the row, which no later one passes.
            if !gathered.short { return Ok(gathered.into_carriers()); }
            floor = gathered.floor;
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
        let units = Arc::new(units.iter().map(|unit| UnitDigest::of(unit).0).collect());
        CarrierRead { table: TableRef::new("app", "rows"), iid: ROW, units, told, emptied: false, most }
    }

    /// Gathers as [`Reader::carriers`] does, over sources that give the events in the order of `events`.
    fn gather(read: &CarrierRead, events: &[StoredEvent]) -> Carriers {
        let mut floor = None;
        for _ in 0..2 {
            let mut gathered = Gathered::above(read, floor);
            for event in events { gathered.take(event, |header| header.system_from == NAMED).unwrap(); }
            if !gathered.short { return gathered.into_carriers(); }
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
