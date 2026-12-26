#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unit_filter_step;

use std::{collections::BTreeSet, sync::Arc};

use arrow_array::RecordBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::ColumnReader;
use rtdb_format::{batch::EventBatch, bloom::{BLOOM_K, BloomFilter}, event::{EncodedEvent, PageEvent, PutColumn, encoded_units}};
use rtdb_typed::{erase::{HELD_POSTING_UNITS, HOLD_ID, hold_unit, unit_columns}, seek::{is_held_units, is_units}, model::{ID, TableName, UNITS}};
use rtdb_value::{error::{Anomaly, Result}, id::TableRef, time::EventOp, unit_digest::{UnitDigest, attached}, unit_evidence::{Evidence, Met, evidence, settles}, value::Value};
use rtdb_unit_store::unit_store::UnitStore;

use super::{CatalogTrie, proto::publication, unit_set::{UnitSet, fingerprint, read_unit_set}};

/// What a segment's writer records of the units its rows are attached to (SHARD-v2 §5.1 K11): the Bloom filter the descriptor
/// carries, which answers a removal pass for most files without a read, and the exact set a Bloom hit is checked against.
pub struct UnitEvidence {
    pub filter: Vec<u8>,
    pub set: UnitSet,
}

/// A passive builder over the pages actually written to one immutable segment.
pub struct SegmentUnits {
    columns: &'static [&'static str],
    held: bool,
    filter: BloomFilter,
    charge: Option<Arc<MemoryReservation>>,
    /// The fingerprint of every unit inserted, which becomes the segment's exact set.
    fingerprints: BTreeSet<u64>,
    set_charge: Option<Arc<MemoryReservation>>,
    /// Set aside as soon as a row has units that nobody can read.
    evidence: Evidence,
}

/// The bytes one held fingerprint is charged at: its tree node, rounded up.
const FINGERPRINT_CHARGE: usize = 48;

// Only evidence over stored attachments can exclude a held file from a scan.
const HELD_EVIDENCE: &[u8] = b"rtdb.held-erasure-filter.v4\0";

impl Default for SegmentUnits {
    fn default() -> Self {
        Self { columns: &[UNITS], held: false, filter: BloomFilter::default(), charge: None, fingerprints: BTreeSet::new(), set_charge: None, evidence: Evidence::Judged }
    }
}

impl SegmentUnits {
    pub fn for_table(table: &TableRef) -> Self {
        Self { columns: unit_columns(table), held: unit_filter_step::needs_tag(table.is_legal_hold(), is_held_units(table)), ..Self::default() }
    }

    /// Records the units of each row of a page, and answers the rows whose units cannot be read. The evidence of a segment with
    /// such a row rules out no unit, so each search for one reads the segment and tells of the row.
    pub fn observe_page(&mut self, batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Vec<usize>> {
        let events = EventBatch::new(batch.clone())?;
        let mut unread = Vec::new();
        for row in 0..events.len() {
            let Some(digests) = readable(crate::encoded_unit_digests(&events.borrow_event(row)?, self.columns, memory))? else {
                self.evidence = Evidence::Aside;
                unread.push(row);
                continue;
            };
            for digest in digests {
                self.observe_unit(digest, memory)?;
            }
        }
        Ok(unread)
    }

    /// Records the unit whose digest is `digest` in the filter and the exact set, as if a row attached to it were observed.
    pub fn observe_unit(&mut self, digest: UnitDigest, memory: &Arc<MemoryBudget>) -> Result<()> {
        if self.fingerprints.insert(fingerprint(&digest.0)) {
            let bytes = (self.fingerprints.len() * FINGERPRINT_CHARGE).next_power_of_two();
            cover(&mut self.set_charge, bytes, memory)?;
        }
        self.insert_filter(digest, memory)
    }

    fn insert_filter(&mut self, digest: UnitDigest, memory: &Arc<MemoryBudget>) -> Result<()> {
        let (first, step) = digest_hashes(digest);
        // Charge the sparse words and their containers before insertion, rounding upward to amortize growth.
        // A dense bitmap of 2^22 bits and its serialization fit below the ceiling.
        let positions = self.filter.cardinality() as usize + BLOOM_K as usize;
        let bytes = unit_filter_step::filter_charge((4096 + 8 * positions).next_power_of_two());
        cover(&mut self.charge, bytes, memory)?;
        self.filter.insert_hashes(first, step);
        Ok(())
    }

    /// The Bloom filter the descriptor carries and the exact set of fingerprints beside it. A segment with a row whose units
    /// cannot be read has the filter that rules out nothing, and no set.
    pub fn finish(mut self) -> Result<UnitEvidence> {
        if !settles(self.evidence) { (self.filter, self.fingerprints) = (BloomFilter::of_every_value(), BTreeSet::new()); }
        let bytes = self.filter.to_bytes()?;
        let filter = if self.held { [HELD_EVIDENCE, &bytes].concat() } else { bytes };
        Ok(UnitEvidence { filter, set: UnitSet::of(self.fingerprints) })
    }
}

/// Makes `charge` hold at least `bytes`: it grows a charge that has no other holder, and takes a new one otherwise.
fn cover(charge: &mut Option<Arc<MemoryReservation>>, bytes: usize, memory: &Arc<MemoryBudget>) -> Result<()> {
    if let Some(held) = charge {
        if unit_filter_step::reservation_covers(held.bytes(), bytes) { return Ok(()); }
        if let Some(own) = Arc::get_mut(held) { return own.cover(bytes); }
    }
    *charge = Some(memory.reserve(bytes)?);
    Ok(())
}

/// The units in a put's own attachment cell, for registration before a file's table is available.
pub fn event_units(event: &PageEvent, memory: &Arc<MemoryBudget>) -> Result<Vec<UnitDigest>> {
    encoded_unit_digests(event, &[UNITS], memory)
}

/// `read`, which asked for the units of a row or something that follows from them. `None` is a damaged cell: the caller sets the
/// file aside by name and goes on. Any other failure ends the caller's work, which is done again.
pub fn readable<T>(read: Result<T>) -> Result<Option<T>> {
    let met = match &read {
        Ok(_) => Met::Units,
        Err(error) if error.code == crate::errors::INVALID_ROW => Met::Damaged,
        Err(_) => Met::NoAnswer,
    };
    match evidence(met) {
        Evidence::Judged | Evidence::Again => read.map(Some),
        Evidence::Aside => Ok(None),
    }
}

/// The digests of the units an event depends on: a put's admitted attachments, including held selection, or a delete's units.
pub fn erasure_units_of(table: &TableRef, event: &impl EncodedEvent, memory: &Arc<MemoryBudget>) -> Result<Vec<UnitDigest>> {
    encoded_unit_digests(event, unit_columns(table), memory)
}

/// The unit that a put of a typed table's `units` index names: the digest its storage key starts with. `None` for a put of any
/// other table and for a held posting, whose attachments [`erasure_units_of`] reads. A posting whose key starts with no digest is
/// refused, since an erase of its unit would pass it over.
pub fn posting_unit_of(table: &TableRef, event: &impl EncodedEvent, memory: &Arc<MemoryBudget>) -> Result<Option<UnitDigest>> {
    if !unit_filter_step::ordinary_posting(is_units(table), is_held_units(table), event.header().op == EventOp::Put) {
        return Ok(None);
    }
    match read_put_column(event, ID, memory)? {
        Some((Value::Binary(key), _charge)) => key.first_chunk().map(|digest| Some(UnitDigest(*digest))),
        _ => None,
    }.ok_or_else(|| Anomaly::from_code(crate::errors::INVALID_ROW, "A posting of a unit has a key that starts with no unit digest"))
}

/// Opaque R97 keys for registration from a retained put or delete.
/// A held copy registers its stored attachments, while its postings register nothing of their own.
pub fn unit_anchor_keys_of(
    table: &TableRef, event: &impl EncodedEvent, memory: &Arc<MemoryBudget>,
) -> Result<Vec<rtdb_value::unit_digest::UnitAnchorKey>> {
    use rtdb_value::unit_digest::UnitAnchorKey;

    if let Some(units) = event.delete_units() {
        return encoded_units(units).map(UnitAnchorKey::of).collect();
    }
    require_hold_selected(table, event, memory)?;
    if event.header().op != EventOp::Put || is_held_units(table) {
        return Ok(Vec::new());
    }
    let cell = read_put_column(event, UNITS, memory)?;
    attached(cell.as_ref().map(|(value, _)| value), UnitAnchorKey::of).ok_or_else(unlisted_units)?.into_iter().collect()
}

pub(crate) fn encoded_unit_digests(
    event: &impl EncodedEvent, columns: &[&str], memory: &Arc<MemoryBudget>,
) -> Result<Vec<UnitDigest>> {
    if let Some(units) = event.delete_units() { return Ok(encoded_units(units).map(UnitDigest::of).collect()); }
    if !unit_filter_step::read_attachment(event.header().op == EventOp::Put, columns.len()) { return Ok(Vec::new()); }
    let Some(column) = columns.first() else { return Ok(Vec::new()) };
    let cell = read_put_column(event, column, memory)?;
    attachment_digests(columns, cell.as_ref().map(|(value, _)| value))
}

/// A put's stored `column`, charged to `memory` while the value is held: `None` where the put has no such column or holds a null.
/// The page is in memory, so a cell that does not decode never will: it is damaged ([`readable`]). Only the charge can fail otherwise.
fn read_put_column(
    event: &impl EncodedEvent, column: &str, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Value, Arc<MemoryReservation>)>> {
    let Some(PutColumn::Stored(field, values, offset)) = event.put_column(column) else { return Ok(None) };
    if values.is_null(offset) { return Ok(None); }
    let undecoded = |error: Anomaly| Anomaly::from_code(crate::errors::INVALID_ROW,
        format!("The cell of column {column} does not decode ({})", error.code.name));
    let charge = memory.reserve(rtdb_columnar::estimate_read_cell_bytes(field, values, offset).map_err(undecoded)?)?;
    let value = ColumnReader::new(field).and_then(|reader| reader.read(values, offset)).map_err(undecoded)?;
    Ok(Some((value, charge)))
}

/// A held copy's source row (SHARD-v2 R33, R57 §6): the source table and the storage key `row_key(source_place, source_id)` its
/// `source_*` columns name, which locate the copy at its source row's cell. `None` for a put of any other table, an event that is
/// no put, and a put whose source columns are absent or malformed.
pub fn held_copy_source(table: &TableRef, event: &impl EncodedEvent, memory: &Arc<MemoryBudget>) -> Result<Option<(TableRef, Vec<u8>)>> {
    if !unit_filter_step::read_source(table.is_legal_hold(), event.header().op == EventOp::Put) { return Ok(None); }
    let bytes = |read: Option<(Value, Arc<MemoryReservation>)>| match read {
        Some((Value::Binary(bytes) | Value::FixedSizeBinary(bytes), _)) => Some(bytes),
        _ => None,
    };
    let Some((Value::Utf8(source), _)) = read_put_column(event, "source_table", memory)? else { return Ok(None) };
    let Ok(source) = TableName::try_from(source) else { return Ok(None) };
    let place = bytes(read_put_column(event, "source_place", memory)?);
    let id = bytes(read_put_column(event, "source_id", memory)?);
    Ok(place.zip(id).map(|(place, id)| (source.table_ref(), rtdb_value::place::row_key(&place, &id))))
}

/// Refuses [`PRE_CUTOVER_HELD`](crate::errors::PRE_CUTOVER_HELD) a put of a held copy or a held posting that predates its hold's
/// unit (legal-hold contract, SHARD-v2 R75): no state is read through a shim, and there is no backfill (hard cutover). A held
/// copy is current when its stored attachments (`_units`) name its hold's unit; a posting is current when its
/// `erasure_unit_digests` cell names any unit, since every current posting names at least its hold's. Every other put, and every
/// event that is no put, passes.
pub fn require_hold_selected(table: &TableRef, event: &impl EncodedEvent, memory: &Arc<MemoryBudget>) -> Result<()> {
    if event.header().op != EventOp::Put { return Ok(()); }
    let current = if table.is_legal_hold() {
        let hold = match read_put_column(event, HOLD_ID, memory)? {
            Some((Value::Binary(hold) | Value::FixedSizeBinary(hold), _)) => hold,
            _ => return Err(pre_cutover("A held copy names no hold")),
        };
        encoded_unit_digests(event, &[UNITS], memory)?.contains(&UnitDigest::of(&hold_unit(&hold)))
    } else if is_held_units(table) {
        !encoded_unit_digests(event, &[HELD_POSTING_UNITS], memory)?.is_empty()
    } else {
        true
    };
    if current { Ok(()) } else { Err(pre_cutover("A held copy or posting is registered by no hold unit")) }
}

fn pre_cutover(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::PRE_CUTOVER_HELD, message.to_owned()) }

fn unlisted_units() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_ROW, "A row holds units that are not a list of binaries")
}

/// The digests of the units that a put's attachment cell lists. A cell that is there and lists none is refused: a reader that
/// took it for a row without units would show the row after an erase of its unit.
pub fn attachment_digests(columns: &[&str], first: Option<&Value>) -> Result<Vec<UnitDigest>> {
    if columns == [HELD_POSTING_UNITS] {
        let invalid = || Anomaly::from_code(crate::errors::INVALID_ROW, "A held posting has an invalid erasure-unit digest");
        return attached(first, |digest| <[u8; 32]>::try_from(digest).map(UnitDigest).map_err(|_| invalid()))
            .ok_or_else(invalid)?.into_iter().collect();
    }
    attached(first, UnitDigest::of).ok_or_else(unlisted_units)
}

// The input is already a domain-separated SHA-256 digest. An odd step gives distinct positions for the five probes.
fn digest_hashes(digest: UnitDigest) -> (i32, i32) {
    let [a, b, c, d, e, f, g, h, ..] = digest.0;
    (i32::from_le_bytes([a, b, c, d]), unit_filter_step::probe_stride(i32::from_le_bytes([e, f, g, h])))
}

/// What a file records of the units its rows are attached to, as a search for a unit reads it: the filter, and the exact set
/// where it can be read. A file without current evidence records nothing, because every search opens or refuses it.
#[derive(Default)]
pub struct RecordedUnits {
    filter: Option<BloomFilter>,
    set: Option<UnitSet>,
    _charge: Option<Arc<MemoryReservation>>,
}

impl RecordedUnits {
    /// The evidence of `trie`, a file of `table`, held in `memory`.
    pub async fn read(table: &TableRef, trie: &CatalogTrie, store: &UnitStore, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let stored = trie.unit_filter();
        if require_held_unit_evidence(table, stored).is_err() { return Ok(Self::default()); }
        let filter = stored.and_then(decoded_filter);
        let set = match trie.unit_set() {
            Some(set) => read_unit_set(store, set, memory).await?,
            None => None,
        };
        let bytes = unit_filter_step::recorded_bytes(stored.map_or(0, <[u8]>::len), set.as_ref().map_or(0, UnitSet::len));
        Ok(Self { filter, set, _charge: Some(memory.reserve(bytes)?) })
    }

    /// The filter of `trie` alone. The catalog entry holds it, so this reads no object.
    pub fn filter_of(table: &TableRef, trie: &CatalogTrie, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let stored = trie.unit_filter();
        if require_held_unit_evidence(table, stored).is_err() { return Ok(Self::default()); }
        let charge = memory.reserve(stored.map_or(0, <[u8]>::len))?;
        Ok(Self { filter: stored.and_then(decoded_filter), set: None, _charge: Some(charge) })
    }

    pub fn is_empty(&self) -> bool { unit_filter_step::no_evidence(self.filter.is_some(), self.set.is_some()) }

    /// Whether a search for `unit` passes the file over. For a unit of one of the file's rows this is a false negative.
    pub fn misses(&self, unit: UnitDigest) -> bool {
        let (first, step) = digest_hashes(unit);
        let bloom = self.filter.as_ref().map(|filter| filter.contains_hashes(first, step));
        unit_filter_step::definitely_absent(bloom)
            || unit_filter_step::definitely_absent(self.set.as_ref().map(|set| set.contains(fingerprint(&unit.0))))
    }
}

/// A stored filter, `None` if it does not decode.
fn decoded_filter(stored: &[u8]) -> Option<BloomFilter> {
    BloomFilter::from_bytes(stored.strip_prefix(HELD_EVIDENCE).unwrap_or(stored)).ok()
}

impl publication::File {
    /// Requires a current attachment filter for a legal-hold file.
    pub fn require_held_unit_evidence(&self, table: &TableRef) -> Result<()> {
        require_held_unit_evidence(table, self.unit_filter.as_deref())
    }

    /// False only when this segment's authenticated descriptor supplies negative evidence for every requested unit.
    pub fn may_contain_units(&self, units: impl IntoIterator<Item = UnitDigest>) -> Result<bool> {
        may_contain_units(self.unit_filter.as_deref(), units)
    }
}

pub(super) fn require_held_unit_evidence(table: &TableRef, filter: Option<&[u8]>) -> Result<()> {
    if unit_filter_step::needs_tag(table.is_legal_hold(), is_held_units(table)) {
        let bits = filter.and_then(|filter| filter.strip_prefix(HELD_EVIDENCE))
            .ok_or_else(|| pre_cutover("A legal-hold file lacks its current attachment evidence"))?;
        BloomFilter::from_bytes(bits)?;
    }
    Ok(())
}

/// Whether the descriptor filter `filter` records no unit at all: the negative evidence of a file that holds none.
pub(super) fn holds_no_unit(filter: &[u8]) -> Result<bool> {
    let filter = BloomFilter::from_bytes(filter.strip_prefix(HELD_EVIDENCE).unwrap_or(filter))?;
    Ok(unit_filter_step::empty_filter(filter.cardinality()))
}

pub(super) fn may_contain_units(filter: Option<&[u8]>, units: impl IntoIterator<Item = UnitDigest>) -> Result<bool> {
    let mut units = units.into_iter();
    let Some(first) = units.next() else { return Ok(false) };
    let Some(filter) = filter else { return Ok(true) };
    let filter = BloomFilter::from_bytes(filter.strip_prefix(HELD_EVIDENCE).unwrap_or(filter))?;
    Ok(std::iter::once(first).chain(units).any(|unit| {
        let (first, step) = digest_hashes(unit);
        filter.contains_hashes(first, step)
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_of_units_that_gave_no_answer_sets_nothing_aside() {
        let failed = |code| readable::<()>(Err(Anomaly::from_code(code, "failed")));
        assert_eq!(readable(Ok(1)).unwrap(), Some(1));
        assert_eq!(failed(crate::errors::INVALID_ROW).unwrap(), None);
        assert_eq!(failed(rtdb_blob::error::UNIT_UNREADABLE).unwrap_err().code, rtdb_blob::error::UNIT_UNREADABLE);
    }

    #[test]
    fn a_segment_unit_filter_collects_units_from_every_written_version() {
        use rtdb_format::{batch::build_event_batch, event::{DeleteUnits, StoredEvent, StoredOperation}};
        use rtdb_value::{id::Iid, ordered::StructFields, time::Interval, timestamp::Timestamp};

        let event = |time, operation| StoredEvent {
            admission: None,
            iid: Iid([1; 16]), system_from: Timestamp(time), operation, valid_time: Interval::ALL,
            position: None, commit_position: 0, origin: None, recency: None, entity_key: None,
        };
        let put = |units: &[&[u8]]| StoredOperation::Put(StructFields::from([
            (UNITS.into(), Value::List(units.iter().map(|unit| Value::Binary(unit.to_vec())).collect::<Vec<_>>().into())),
        ]));
        let rows = [event(3, put(&[b"recent", b"shared"])), event(2, StoredOperation::Delete(DeleteUnits::of([b"removal".as_slice()]).unwrap())), event(1, put(&[b"old", b"shared"]))];
        let fields = StructFields::from([(UNITS.into(), Value::List(vec![Value::Binary(vec![1])].into()).logical_type())]);
        let batch = build_event_batch(&rows, Some(fields), None).unwrap();
        let mut builder = SegmentUnits::default();
        builder.observe_page(&batch, &MemoryBudget::new(1 << 20)).unwrap();
        let file = publication::File { unit_filter: Some(builder.finish().unwrap().filter), ..Default::default() };
        for unit in [b"recent".as_slice(), b"old".as_slice(), b"shared".as_slice(), b"removal".as_slice()] {
            assert!(file.may_contain_units([UnitDigest::of(unit)]).unwrap());
        }
        assert!(!file.may_contain_units([UnitDigest::of(b"unrelated")]).unwrap());
    }

    #[test]
    fn held_files_collect_stored_attachments_and_reject_older_negative_evidence() {
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}};
        use rtdb_value::{id::Iid, ordered::StructFields, time::Interval, timestamp::Timestamp};

        use rtdb_typed::erase::{HELD_IMAGE, HOLD_ID, hold_unit};
        use rtdb_value::unit_digest::GenerationUnit;

        let table = TableRef::new("sys", "held");
        let old = GenerationUnit { protection: [8; 32], generation: 1 };
        let next = GenerationUnit { protection: [7; 32], generation: 2 };
        let image = Value::Binary(serde_json::to_vec(&serde_json::json!({"units":[b"u".to_vec(), old.to_unit(), next.to_unit()]})).unwrap());
        let hold = Value::Binary(b"standing".to_vec());
        let attachments = Value::list(vec![Value::Binary(hold_unit(b"standing")), Value::Binary(next.to_unit())]);
        let rows = [StoredEvent {
            admission: None,
            iid: Iid([1; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
            position: None, commit_position: 0, origin: None, recency: None, entity_key: None,
            operation: StoredOperation::Put(StructFields::from([
                (HELD_IMAGE.into(), image.clone()),
                (HOLD_ID.into(), hold.clone()),
                (UNITS.into(), attachments.clone()),
            ])),
        }];
        let fields = StructFields::from([(HELD_IMAGE.into(), image.logical_type()), (HOLD_ID.into(), hold.logical_type()), (UNITS.into(), attachments.logical_type())]);
        let batch = build_event_batch(&rows, Some(fields), None).unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let mut legacy = SegmentUnits::default();
        legacy.observe_page(&batch, &memory).unwrap();
        let mut images = SegmentUnits::for_table(&table);
        images.observe_page(&batch, &memory).unwrap();
        let legacy = publication::File { unit_filter: Some(legacy.finish().unwrap().filter), ..Default::default() };
        let images = images.finish().unwrap();
        let file = publication::File { unit_filter: Some(images.filter), ..Default::default() };
        assert!(legacy.require_held_unit_evidence(&table).is_err());
        assert!(file.require_held_unit_evidence(&table).is_ok());
        for unit in [hold_unit(b"standing"), next.to_unit()].iter().map(|unit| UnitDigest::of(unit)) {
            assert!(file.may_contain_units([unit]).unwrap());
            assert!(images.set.contains(fingerprint(&unit.0)));
        }
        for unit in [b"u".to_vec(), old.to_unit()].iter().map(|unit| UnitDigest::of(unit)) {
            assert!(!images.set.contains(fingerprint(&unit.0)));
        }
        let events = rtdb_format::batch::EventBatch::new(batch).unwrap();
        let held = events.borrow_event(0).unwrap();
        let keys = unit_anchor_keys_of(&table, &held, &memory).unwrap();
        assert_eq!(keys, [
            rtdb_value::unit_digest::UnitAnchorKey::of(&hold_unit(b"standing")).unwrap(),
            rtdb_value::unit_digest::UnitAnchorKey::of(&next.to_unit()).unwrap(),
        ]);
    }

    #[test]
    fn a_cell_that_lists_no_binaries_is_refused_and_an_absent_one_names_no_unit() {
        let damaged = [Value::Binary(b"unit".to_vec()), Value::Set(vec![Value::Binary(b"unit".to_vec())]), Value::list(vec![Value::Binary(b"unit".to_vec()), Value::I64(1)])];
        for column in [UNITS, HELD_POSTING_UNITS] {
            for cell in [None, Some(&Value::Null), Some(&Value::Undefined), Some(&Value::list(Vec::new()))] {
                assert!(attachment_digests(&[column], cell).unwrap().is_empty());
            }
            for cell in &damaged { assert_eq!(attachment_digests(&[column], Some(cell)).unwrap_err().code, crate::errors::INVALID_ROW); }
        }
    }

    #[test]
    fn a_put_with_damaged_units_is_refused_by_each_reader_of_its_file() {
        use rtdb_format::{batch::build_event_batch, event::{StoredEvent, StoredOperation}};
        use rtdb_value::{id::Iid, ordered::StructFields, time::Interval, timestamp::Timestamp};

        let memory = MemoryBudget::new(1 << 20);
        let page = |column: &str, cell: Value| {
            let fields = StructFields::from([(column.to_owned(), cell.logical_type())]);
            build_event_batch(&[StoredEvent {
                admission: None, iid: Iid([1; 16]), system_from: Timestamp(1), valid_time: Interval::ALL,
                position: None, commit_position: 0, origin: None, recency: None, entity_key: None,
                operation: StoredOperation::Put(StructFields::from([(column.to_owned(), cell)])),
            }], Some(fields), None).unwrap()
        };
        let docs = TableRef::new("app", "docs");
        let damaged = page(UNITS, Value::Binary(b"unit-of-a-subject".to_vec()));
        let events = EventBatch::new(damaged.clone()).unwrap();
        let event = events.borrow_event(0).unwrap();
        assert_eq!(erasure_units_of(&docs, &event, &memory).unwrap_err().code, crate::errors::INVALID_ROW);
        assert_eq!(unit_anchor_keys_of(&docs, &event, &memory).unwrap_err().code, crate::errors::INVALID_ROW);
        for table in [docs, TableRef::new("sys", "held")] {
            let mut units = SegmentUnits::for_table(&table);
            units.observe_unit(UnitDigest::of(b"other"), &memory).unwrap();
            assert_eq!(units.observe_page(&damaged, &memory).unwrap(), [0]);
            let evidence = units.finish().unwrap();
            assert!(evidence.set.is_empty() && evidence.filter.len() < 1024);
            let file = publication::File { unit_filter: Some(evidence.filter), ..Default::default() };
            for unit in [b"unit-of-a-subject".as_slice(), b"any"] { assert!(file.may_contain_units([UnitDigest::of(unit)]).unwrap()); }
            // The state is of this segment alone. Its rewrite without the damaged row has evidence of its own again.
            let mut rewritten = SegmentUnits::for_table(&table);
            rewritten.observe_unit(UnitDigest::of(b"other"), &memory).unwrap();
            let evidence = rewritten.finish().unwrap();
            assert!(!evidence.set.is_empty());
            let file = publication::File { unit_filter: Some(evidence.filter), ..Default::default() };
            assert!(file.may_contain_units([UnitDigest::of(b"other")]).unwrap() && !file.may_contain_units([UnitDigest::of(b"any")]).unwrap());
        }
        let postings = EventBatch::new(page(ID, Value::Binary(b"short".to_vec()))).unwrap();
        assert_eq!(posting_unit_of(&TableRef::new("app", "docs$units"), &postings.borrow_event(0).unwrap(), &memory).unwrap_err().code,
            crate::errors::INVALID_ROW);
    }

    #[test]
    fn the_segment_unit_filter_preserves_membership_through_the_descriptor() {
        let memory = MemoryBudget::new(1 << 20);
        let unit = |index: u32| UnitDigest::of(&index.to_le_bytes());
        let mut builder = SegmentUnits::default();
        for i in 0..500 { builder.observe_unit(unit(i), &memory).unwrap(); }
        let file = publication::File { unit_filter: Some(builder.finish().unwrap().filter), ..Default::default() };
        let decoded = publication::File::decode_descriptor_body(&file.descriptor_body()).unwrap();
        assert!((0..500).all(|i| decoded.may_contain_units([unit(i)]).unwrap()));
        assert!(!decoded.may_contain_units([unit(500), unit(501)]).unwrap());
        assert!(publication::File::default().may_contain_units([unit(0)]).unwrap());
        let empty = publication::File { unit_filter: Some(SegmentUnits::default().finish().unwrap().filter), ..Default::default() };
        assert!(!empty.may_contain_units([unit(0)]).unwrap());
        assert!(publication::File { unit_filter: Some(vec![1]), ..Default::default() }.may_contain_units([unit(0)]).is_err());
    }
}
