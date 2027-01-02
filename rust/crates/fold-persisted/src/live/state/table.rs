
use super::{*, masked_row::{MaskedRow, mask_changes_row, masked_row}, table_step, time_step::{may_follow, reached}};
use crate::erasure::{arrow_unit_column_is_empty, compact_event_mask_indexed, page_event_mask_with_table, unit_mask_columns};
use rtdb_format::event::StoredOperation;
use rtdb_unit_store::decoded_page::PutBounds;

/// What a rewrite leaves of a put that an erase named.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::live) enum ErasedPut {
    /// Nothing that names its row.
    Taken,
    /// Its `_id`, and the masks go on hiding it.
    Keyed,
}

#[derive(Clone, Copy)]
enum BatchLookup { Query, ReadSet }

#[derive(Clone, Debug)]
pub struct LiveTable {
    pub(super) table: Arc<TableRef>,
    pub(super) relation: LiveRelation,
    pub(super) row_count: u32,
    pub(super) column_types: Arc<StructFields<LogicalType>>,
    pub(super) declared_columns: Arc<StructFields<LogicalType>>,
    pub(super) trie: MemoryHashTrie,
    pub(super) binary_keys: Option<BinaryKeys>,
    pub(super) last_system_time: Option<Timestamp>,
    pub(super) located: LocatedLeaves,
}

pub(super) trait BinaryKeyLike {
    fn key_parts(&self) -> (&[u8], Iid);
}

impl PartialEq for dyn BinaryKeyLike + '_ {
    fn eq(&self, other: &Self) -> bool { self.cmp(other).is_eq() }
}

impl Eq for dyn BinaryKeyLike + '_ {}

impl PartialOrd for dyn BinaryKeyLike + '_ {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}

impl Ord for dyn BinaryKeyLike + '_ {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let ((key, iid), (other_key, other_iid)) = (self.key_parts(), other.key_parts());
        table_step::entry_order(key.cmp(other_key), iid.cmp(&other_iid))
    }
}

/// Packed `(key, iid)` entry in a single 16-byte `Arc<[u8]>` fat pointer:
/// first 16 bytes store `iid.0`, trailing bytes store `key`.
#[derive(Clone, Debug)]
pub(super) struct BinaryKey(Arc<[u8]>);

impl BinaryKey {
    pub(super) fn new(key: &[u8], iid: Iid) -> Self {
        let total = 16 + key.len();
        if total <= 64 {
            let mut stack = [0u8; 64];
            stack[..16].copy_from_slice(&iid.0);
            stack[16..total].copy_from_slice(key);
            return Self(Arc::from(&stack[..total]));
        }
        if total <= 256 {
            let mut stack = [0u8; 256];
            stack[..16].copy_from_slice(&iid.0);
            stack[16..total].copy_from_slice(key);
            return Self(Arc::from(&stack[..total]));
        }
        let mut buf = Vec::with_capacity(total);
        buf.extend_from_slice(&iid.0);
        buf.extend_from_slice(key);
        Self(Arc::from(buf))
    }

    fn key(&self) -> &[u8] { &self.0[16..] }

    fn iid(&self) -> Iid {
        let mut bytes = [0u8; 16];
        bytes.copy_from_slice(&self.0[..16]);
        Iid(bytes)
    }
}

impl PartialEq for BinaryKey {
    fn eq(&self, other: &Self) -> bool { self.cmp(other).is_eq() }
}

impl Eq for BinaryKey {}

impl PartialOrd for BinaryKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}

impl Ord for BinaryKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        let ((key, iid), (other_key, other_iid)) = (self.key_parts(), other.key_parts());
        table_step::entry_order(key.cmp(other_key), iid.cmp(&other_iid))
    }
}

impl BinaryKeyLike for BinaryKey {
    fn key_parts(&self) -> (&[u8], Iid) { (self.key(), self.iid()) }
}

impl<'a> std::borrow::Borrow<dyn BinaryKeyLike + 'a> for BinaryKey {
    fn borrow(&self) -> &(dyn BinaryKeyLike + 'a) { self }
}

struct BinaryKeyRef<'a>(&'a [u8], Iid);

impl BinaryKeyLike for BinaryKeyRef<'_> {
    fn key_parts(&self) -> (&[u8], Iid) { (self.0, self.1) }
}
/// Persistent singly-linked chain of inline `MemoryReservation`s.
/// Cloning is O(1) (one Arc refcount bump), pushing allocates a single small node
/// instead of cloning a 512-byte `imbl::Vector` chunk plus an extra `Arc<MemoryReservation>`,
/// and dropping unwinds iteratively so long chains never overflow the stack.
#[derive(Debug)]
struct ReservationNode {
    _reservation: MemoryReservation,
    prev: Option<Arc<ReservationNode>>,
}

#[derive(Clone, Debug, Default)]
pub(super) struct ReservationChain(Option<Arc<ReservationNode>>);

impl ReservationChain {
    fn push(&mut self, reservation: MemoryReservation) {
        let prev = self.0.take();
        self.0 = Some(Arc::new(ReservationNode { _reservation: reservation, prev }));
    }
}

impl Drop for ReservationChain {
    fn drop(&mut self) {
        let mut current = self.0.take();
        while let Some(node) = current {
            match Arc::try_unwrap(node) {
                Ok(mut owned) => current = owned.prev.take(),
                Err(_) => break,
            }
        }
    }
}

/// Ordered nominations of binary entity identities held by a live table.
/// The immutable directory shares its prefix between versions of the live relation.
#[derive(Clone, Debug, Default)]
pub(super) struct BinaryKeys {
    pub(super) entries: imbl::OrdMap<BinaryKey, ()>,
    pub(super) reservations: ReservationChain,
    pub(super) bytes: u64,
}

impl BinaryKeys {
    pub(super) fn for_table(table: &TableRef) -> Option<Self> {
        let name = table.table.split_once('$').map_or(table.table.as_str(), |(base, _)| base);
        let is_typed = rtdb_schema::model::typed_table(&table.schema, name);
        let is_receipts = *table == rtdb_fold_core::temporal::time_map::receipts_table()
            || *table == crate::typed_definition::definitions();
        table_step::binary_keys_eligible(is_typed, is_receipts).then(Self::default)
    }

    pub(super) fn append_batches(&mut self, batches: &[&IndexBatch]) -> Result<bool> {
        for run in batches.chunk_by(|a, b| {
            Arc::ptr_eq(a.arrow_reservation().budget(), b.arrow_reservation().budget())
        }) {
            if !self.append_in_budget(run)? { return Ok(false); }
        }
        Ok(true)
    }

    fn fast_put_id_column(batch: &IndexBatch) -> Option<(&UnionArray, i8, &arrow_array::BinaryArray)> {
        let union = batch.arrow().column_by_name("op")?.as_any().downcast_ref::<UnionArray>()?;
        let DataType::Union(fields, UnionMode::Dense) = union.data_type() else { return None };
        let (tag, _) = fields.iter().find(|(_, field)| field.name() == "put")?;
        let put = union.child(tag).as_any().downcast_ref::<StructArray>()?;
        let slot = put.fields().iter().position(|field| field.name() == "_id")?;
        let ids = put.column(slot).as_any().downcast_ref::<arrow_array::BinaryArray>()?;
        Some((union, tag, ids))
    }

    fn contains_slice(&self, bytes: &[u8], iid: Iid) -> bool {
        let needle = BinaryKeyRef(bytes, iid);
        self.entries.contains_key(&needle as &dyn BinaryKeyLike)
    }

    fn insert_slice(&mut self, bytes: &[u8], iid: Iid) -> Option<usize> {
        if self.contains_slice(bytes, iid) {
            return None;
        }
        self.entries.insert(BinaryKey::new(bytes, iid), ());
        Some(bytes.len())
    }

    fn collect_fast_keys(
        &self,
        headers: &[EventHeader],
        union: &UnionArray,
        put_tag: i8,
        ids: &arrow_array::BinaryArray,
        pending_keys: &mut Vec<BinaryKey>,
    ) -> bool {
        for (row, header) in headers.iter().enumerate() {
            if header.op != EventOp::Put || union.type_id(row) != put_tag { continue; }
            let offset = union.value_offset(row);
            if ids.is_null(offset) { return false; }
            let bytes = ids.value(offset);
            if !self.contains_slice(bytes, header.iid) {
                pending_keys.push(BinaryKey::new(bytes, header.iid));
            }
        }
        true
    }

    fn collect_compact_keys(
        &self,
        batch: &IndexBatch,
        pending_keys: &mut Vec<BinaryKey>,
    ) -> bool {
        for (row, header) in batch.headers().iter().enumerate() {
            if header.op != EventOp::Put { continue; }
            let Some(bytes) = batch.compact_binary_id(row) else { return false; };
            if !self.contains_slice(bytes, header.iid) {
                pending_keys.push(BinaryKey::new(bytes, header.iid));
            }
        }
        true
    }

    fn collect_slow_keys(
        &self,
        batch: &IndexBatch,
        pending_keys: &mut Vec<BinaryKey>,
    ) -> Result<bool> {
        for (row, header) in batch.headers().iter().enumerate() {
            if header.op != EventOp::Put { continue; }
            let event = batch.view().borrow_event(row)?;
            let Some((field, array, offset)) = event.put_column("_id") else { continue; };
            let id = rtdb_columnar::ColumnReader::new(field)?.read_owned_entity_id(array, offset)?;
            let Some(rtdb_columnar::EntityIdRef::Binary(bytes)) = id else { return Ok(false); };
            if !self.contains_slice(&bytes, header.iid) {
                pending_keys.push(BinaryKey::new(&bytes, header.iid));
            }
        }
        Ok(true)
    }

    fn insert_pending_keys(
        &mut self,
        mut pending_keys: Vec<BinaryKey>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        if table_step::binary_keys_should_sort(self.entries.is_empty(), pending_keys.len()) {
            pending_keys.sort_unstable();
        }
        let mut deduped_bytes = 0usize;
        let mut inserted = false;
        for entry in pending_keys {
            let key_len = entry.key().len();
            if self.entries.insert(entry, ()).is_none() {
                deduped_bytes = table_step::binary_key_bytes_step(deduped_bytes, key_len);
                inserted = true;
            }
        }
        if inserted {
            let reserved = memory.reserve_owned(deduped_bytes)?;
            self.bytes = self.bytes.saturating_add(reserved.bytes() as u64);
            self.reservations.push(reserved);
        }
        Ok(())
    }

    fn append_in_budget(&mut self, batches: &[&IndexBatch]) -> Result<bool> {
        let Some(&first) = batches.first() else { return Ok(true); };
        let memory = first.arrow_reservation().budget();
        let total_rows: usize = batches.iter().map(|b| b.len()).sum();
        if batches.len() == 1 && total_rows == 1 {
            let header = &first.headers()[0];
            if header.op != EventOp::Put {
                return Ok(true);
            }
            if first.is_compact() {
                let Some(bytes) = first.compact_binary_id(0) else { return Ok(false); };
                if let Some(key_len) = self.insert_slice(bytes, header.iid) {
                    let deduped_bytes = table_step::binary_key_bytes_step(0, key_len);
                    let reserved = memory.reserve_owned(deduped_bytes)?;
                    self.bytes = self.bytes.saturating_add(reserved.bytes() as u64);
                    self.reservations.push(reserved);
                }
                return Ok(true);
            }
            if let Some((union, put_tag, ids)) = Self::fast_put_id_column(first) {
                if union.type_id(0) != put_tag {
                    return Ok(true);
                }
                let offset = union.value_offset(0);
                if ids.is_null(offset) {
                    return Ok(false);
                }
                let bytes = ids.value(offset);
                if let Some(key_len) = self.insert_slice(bytes, header.iid) {
                    let deduped_bytes = table_step::binary_key_bytes_step(0, key_len);
                    let reserved = memory.reserve_owned(deduped_bytes)?;
                    self.bytes = self.bytes.saturating_add(reserved.bytes() as u64);
                    self.reservations.push(reserved);
                }
                return Ok(true);
            }
        }
        let mut pending_keys: Vec<BinaryKey> = Vec::with_capacity(total_rows);
        for &batch in batches {
            let ok = if batch.is_compact() {
                self.collect_compact_keys(batch, &mut pending_keys)
            } else {
                match Self::fast_put_id_column(batch) {
                    Some((union, put_tag, ids)) => self.collect_fast_keys(batch.headers(), union, put_tag, ids, &mut pending_keys),
                    None => self.collect_slow_keys(batch, &mut pending_keys)?,
                }
            };
            if !ok { return Ok(false); }
        }
        if !pending_keys.is_empty() {
            self.insert_pending_keys(pending_keys, memory)?;
        }
        Ok(true)
    }

    pub(super) fn range<'a>(&'a self, lo: &[u8], hi: &[u8]) -> impl DoubleEndedIterator<Item = (&'a [u8], Iid)> + use<'a> {
        let lo_key = BinaryKeyRef(lo, Iid::MIN);
        let hi_key = BinaryKeyRef(hi, Iid::MIN);
        let lower: std::ops::Bound<&dyn BinaryKeyLike> = Included(&lo_key);
        let upper: std::ops::Bound<&dyn BinaryKeyLike> = if hi.is_empty() { Unbounded } else { Excluded(&hi_key) };
        self.entries.range::<_, dyn BinaryKeyLike>((lower, upper)).map(|(entry, _)| (entry.key(), entry.iid()))
    }
}

/// A trie leaf's rows in iid order, each located in its table's relation with its header copied out.
#[derive(Debug)]
pub struct LocatedRows {
    pub(crate) located: Vec<(u32, u32)>,
    pub(crate) headers: Vec<EventHeader>,
    puts: OnceLock<Option<PutBounds>>,
    order: OnceLock<LivePutOrder>,
    firsts: OnceLock<LivePutOrder>,
    pub(super) _reservation: Option<Arc<MemoryReservation>>,
}

/// Physical offsets for a complete leaf, either every entry or the head of
/// every IID. Neither order establishes that the entries are visible to a read.
#[derive(Debug)]
pub struct LivePutOrder {
    inputs: Vec<PutInput>,
    positions: Arc<Vec<(usize, usize)>>,
    _reservation: Arc<MemoryReservation>,
}

#[derive(Debug)]
struct PutInput {
    slot: usize,
    batch: std::sync::Weak<IndexBatch>,
    leg: Option<i8>,
}

#[derive(Clone, Copy)]
struct PutOffsets<'a> {
    index: usize,
    rows: usize,
    union: Option<(&'a UnionArray, i8, usize)>,
}

impl PutOffsets<'_> {
    fn get(&self, row: usize) -> Option<(usize, usize)> {
        if row >= self.rows { return None; }
        let Some((op, leg, len)) = self.union else { return Some((self.index, row)); };
        if op.type_id(row) != leg { return None; }
        let offset = op.value_offset(row);
        (offset < len).then_some((self.index, offset))
    }
}

impl LivePutOrder {
    /// Batch ordinals and their Arrow put legs in first-use order. A compact input has no leg.
    pub fn inputs(&self) -> impl ExactSizeIterator<Item = (usize, Option<i8>)> + '_ {
        self.inputs.iter().map(|input| (input.slot, input.leg))
    }

    pub fn positions(&self) -> &Arc<Vec<(usize, usize)>> { &self.positions }

    fn belongs_to(&self, relation: &LiveRelation) -> bool {
        self.inputs.iter().all(|input| {
            relation.get(input.slot).is_some_and(|(_, batch)| input.batch.as_ptr() == Arc::as_ptr(batch))
        })
    }
}

/// A leaf of puts in IID order with intersecting valid intervals.
pub struct PagePuts<'a> {
    pub oldest: &'a EventHeader,
    pub newest: &'a EventHeader,
    pub through: u64,
    pub iid_count: usize,
    /// The common part when intervals differ. Equal intervals are carried by the headers.
    pub overlap: Option<Interval>,
    pub strict_times: bool,
}

pub(in crate::live) struct PutBoundsAccum {
    first_valid: Interval,
    previous: EventHeader,
    oldest: EventHeader,
    newest: EventHeader,
    span: Option<table_step::PutSpan>,
    overlap: Option<Interval>,
    strict_times: bool,
}

impl PutBoundsAccum {
    pub(in crate::live) fn finish(self) -> Option<rtdb_unit_store::decoded_page::CachedPutBounds> {
        let span = self.span?;
        Some(rtdb_unit_store::decoded_page::CachedPutBounds {
            oldest: self.oldest, newest: self.newest, through: span.through,
            iid_count: span.iid_count, overlap: self.overlap, strict_times: self.strict_times,
        })
    }
}

impl<'a> PagePuts<'a> {
    pub(in crate::live) fn from_cached(bounds: &'a rtdb_unit_store::decoded_page::CachedPutBounds) -> Self {
        Self {
            oldest: &bounds.oldest, newest: &bounds.newest,
            through: bounds.through, iid_count: bounds.iid_count,
            overlap: bounds.overlap, strict_times: bounds.strict_times,
        }
    }

    pub(in crate::live) fn of(headers: &'a [EventHeader], cache: &OnceLock<Option<PutBounds>>) -> Option<Self> {
        let bounds = cache.get_or_init(|| Self::bounds(headers)).as_ref()?;
        Some(Self {
            oldest: headers.get(bounds.oldest)?, newest: headers.get(bounds.newest)?,
            through: bounds.through, iid_count: bounds.iid_count, overlap: bounds.overlap, strict_times: bounds.strict_times,
        })
    }

    pub(in crate::live) fn summarize_put(
        state: &mut Option<PutBoundsAccum>, index: usize, header: EventHeader,
    ) {
        let Some(accum) = state.as_mut() else {
            if index != 0 || header.op != EventOp::Put { return; }
            let position = header.position.and_then(|p| u64::try_from(p.transaction.0).ok()).unwrap_or(0);
            let span = table_step::initial_put_span(header.system_from.0);
            let Some(span) = table_step::extend_put_span(span, (index, header.system_from.0), position, true, std::cmp::Ordering::Equal) else { return; };
            *state = Some(PutBoundsAccum {
                first_valid: header.valid_time, previous: header, oldest: header, newest: header,
                span: Some(span), overlap: None, strict_times: true,
            });
            return;
        };
        let Some(prev_span) = accum.span.take() else { return; };
        let position = header.position.and_then(|p| u64::try_from(p.transaction.0).ok()).unwrap_or(0);
        let Some(span) = table_step::extend_put_span(
            prev_span, (index, header.system_from.0), position, header.op == EventOp::Put,
            header.iid.cmp(&accum.previous.iid),
        ) else {
            return;
        };
        if span.oldest.0 == index { accum.oldest = header; }
        if span.newest.0 == index { accum.newest = header; }
        if header.valid_time != accum.first_valid {
            let Some(inter) = accum.overlap.unwrap_or(accum.first_valid).intersection(header.valid_time) else {
                return;
            };
            accum.overlap = Some(inter);
        }
        if header.iid == accum.previous.iid && header.system_from >= accum.previous.system_from {
            accum.strict_times = false;
        }
        accum.span = Some(span);
        accum.previous = header;
    }

    fn bounds(headers: &[EventHeader]) -> Option<PutBounds> {
        let first = headers.first()?;
        let mut previous = first;
        let mut strict_times = true;
        let mut span = table_step::initial_put_span(first.system_from.0);
        let mut overlap = None;
        for (index, header) in headers.iter().enumerate() {
            let position = header.position.and_then(|p| u64::try_from(p.transaction.0).ok());
            span = table_step::extend_put_span(
                span, (index, header.system_from.0), position.unwrap_or(0), header.op == EventOp::Put,
                header.iid.cmp(&previous.iid),
            )?;
            if header.valid_time != first.valid_time {
                overlap = Some(overlap.unwrap_or(first.valid_time).intersection(header.valid_time)?);
            }
            if index != 0 && header.iid == previous.iid && header.system_from >= previous.system_from {
                strict_times = false;
            }
            previous = header;
        }
        Some(PutBounds { oldest: span.oldest.0, newest: span.newest.0, through: span.through, iid_count: span.iid_count, overlap, strict_times })
    }
}

#[test]
fn cached_put_bounds_require_the_entire_page_to_be_puts() {
    let rows = [1u8, 2, 3].map(|id| EventHeader {
        position: None, iid: Iid([id; 16]), system_from: Timestamp(i64::from(id)),
        commit_position: 0, valid_time: Interval::ALL, op: EventOp::Put,
    });
    let cached = |page: &[EventHeader]| {
        let mut state = None;
        for (index, &header) in page.iter().enumerate() {
            PagePuts::summarize_put(&mut state, index, header);
        }
        state.and_then(PutBoundsAccum::finish)
    };
    assert!(cached(&[]).is_none());
    let bounds = cached(&rows).unwrap();
    assert_eq!((bounds.oldest, bounds.newest, bounds.iid_count), (rows[0], rows[2], 3));
    for op in [EventOp::Delete, EventOp::Erase, EventOp::Redacted] {
        for index in 0..rows.len() {
            let mut mixed = rows;
            mixed[index].op = op;
            assert!(PagePuts::bounds(&mixed).is_none());
            assert!(cached(&mixed).is_none());
        }
    }
}

impl LocatedRows {
    pub fn headers(&self) -> &[EventHeader] { &self.headers }
    pub fn locations(&self) -> &[(u32, u32)] { &self.located }

    /// A sparse lookup need never summarize the leaf.
    pub fn puts(&self) -> Option<PagePuts<'_>> {
        PagePuts::of(&self.headers, &self.puts)
    }

    /// Only a whole, ordered leaf of puts can lend either physical order. The originating
    /// batches own its memory and a rebound relation must prove the same batch identities.
    pub fn put_order(
        &self, relation: &LiveRelation, count: usize, check: impl Fn(usize) -> Result<()>,
    ) -> Result<Option<&LivePutOrder>> {
        let all = count == self.located.len();
        let cache = if all { &self.order } else { &self.firsts };
        if let Some(order) = cache.get() {
            check(0)?;
            return Ok((count == order.positions.len() && order.belongs_to(relation)).then_some(order));
        }
        let Some(puts) = self.puts() else { return Ok(None); };
        if (!all && count != puts.iid_count) || relation.len() > count { return Ok(None); }
        let Some((_, first)) = relation.first() else { return Ok(None); };
        let budget = first.arrow_reservation().budget();
        if !self._reservation.as_ref().is_some_and(|held| Arc::ptr_eq(held.budget(), budget)) { return Ok(None); }
        let retained = ByteSum::of(count).times(size_of::<(usize, usize)>())
            .with(ByteSum::of(relation.len()).times(size_of::<PutInput>())).plus(256);
        let scratch = ByteSum::of(relation.len()).times(size_of::<Option<PutOffsets<'_>>>());
        let Some(reservation) = retained.get().and_then(|bytes| budget.try_reserve(bytes)) else { return Ok(None); };
        let Some(_scratch) = scratch.get().and_then(|bytes| budget.try_reserve(bytes)) else { return Ok(None); };
        let mut positions = Vec::with_capacity(count);
        let mut inputs = Vec::with_capacity(relation.len());
        let mut slots = vec![None; relation.len()];
        let mut previous = None;
        for (at, &(handle, row)) in self.located.iter().enumerate() {
            check(at)?;
            if !all {
                let Some(header) = self.headers.get(at) else { return Ok(None); };
                if previous.replace(header.iid) == Some(header.iid) { continue; }
            }
            let (handle, row) = (handle as usize, row as usize);
            let Some(slot) = slots.get_mut(handle) else { return Ok(None); };
            let offsets = match *slot {
                Some(input) => input,
                None => {
                    let Some((_, batch)) = relation.get(handle) else { return Ok(None); };
                    let union = match batch.resident_view() {
                        None => None,
                        Some(view) => {
                            let op = view.operations()?;
                            if row >= op.len() || op.len() != batch.len() { return Ok(None); }
                            let leg = op.type_id(row);
                            Some((op, leg, op.child(leg).len()))
                        }
                    };
                    let input = PutOffsets { index: inputs.len(), rows: batch.len(), union };
                    inputs.push(PutInput { slot: handle, batch: Arc::downgrade(batch), leg: union.map(|(_, leg, _)| leg) });
                    *slot = Some(input);
                    input
                }
            };
            let Some(position) = offsets.get(row) else { return Ok(None); };
            positions.push(position);
        }
        if positions.len() != count { return Ok(None); }
        let order = cache.get_or_init(|| LivePutOrder { inputs, positions: Arc::new(positions), _reservation: reservation });
        Ok(order.belongs_to(relation).then_some(order))
    }
}

/// The leaves a snapshot's scans have located, keyed by the leaf's address in the snapshot's own trie.
/// A clone starts empty so each snapshot releases its own located-row reservations when dropped.
/// Single-leaf tables hit `first` lock-free without touching the mutex or map.
#[derive(Debug, Default)]
pub(super) struct LocatedLeaves {
    first: OnceLock<(usize, Arc<LocatedRows>)>,
    rest: std::sync::Mutex<std::collections::BTreeMap<usize, Arc<LocatedRows>>>,
    counts: OnceLock<Option<Arc<LivePutCounts>>>,
}
impl Clone for LocatedLeaves { fn clone(&self) -> Self { Self::default() } }

/// Physical counts in trie order. They say nothing about the time or access of a read.
/// A point scan must admit the common interval, greatest start and position afresh.
#[derive(Debug)]
pub struct LivePutCounts {
    pub newest: EventHeader,
    pub through: u64,
    pub overlap: Interval,
    leaves: Vec<(usize, usize)>,
    physical: usize,
    distinct: usize,
    _reservation: Arc<MemoryReservation>,
}

impl LivePutCounts {
    /// Physical rows and distinct IIDs of one nonempty leaf.
    pub fn leaf(&self, at: usize) -> Option<(usize, usize)> { self.leaves.get(at).copied() }

    /// Nonempty leaves, physical rows and distinct IIDs. No IID straddles two leaves.
    pub fn total(&self) -> (usize, usize, usize) { (self.leaves.len(), self.physical, self.distinct) }
}

impl LiveTable {
    pub fn new(table: TableRef, config: TrieConfig) -> Self {
        Self::new_shared(Arc::new(table), config)
    }

    pub(crate) fn new_shared(table: Arc<TableRef>, config: TrieConfig) -> Self {
        let binary_keys = BinaryKeys::for_table(&table);
        Self { table, relation: LiveRelation::default(), row_count: 0, column_types: Arc::default(), declared_columns: Arc::default(), trie: MemoryHashTrie::new(config), binary_keys, last_system_time: None, located: LocatedLeaves::default() }
    }
    pub fn relation(&self) -> &LiveRelation { &self.relation }

    pub fn table(&self) -> &TableRef { &self.table }
    pub fn row_count(&self) -> u32 { self.row_count }
    pub fn column_types(&self) -> &StructFields<LogicalType> { &self.column_types }
    pub fn declared_columns(&self) -> &StructFields<LogicalType> { &self.declared_columns }
    pub fn trie(&self) -> &MemoryHashTrie { &self.trie }

    pub(crate) fn has_binary_keys(&self) -> bool { self.binary_keys.is_some() }

    pub(crate) fn binary_ids<'a>(&'a self, lo: &[u8], hi: &[u8]) -> impl DoubleEndedIterator<Item = (&'a [u8], Iid)> + use<'a> {
        let keys = self.binary_keys.as_ref().map(|keys| keys.range(lo, hi));
        keys.into_iter().flatten()
    }
    pub fn has_canonical_entity_iids(&self, iids: &TableIids) -> bool {
        self.batches().all(|batch| batch.has_canonical_iids(iids).unwrap_or(false))
    }
    pub fn batches(&self) -> impl Iterator<Item = &Arc<IndexBatch>> { self.relation.iter().map(|(_, batch)| batch) }
    pub fn latest_batch(&self) -> Option<&Arc<IndexBatch>> { self.relation.last().map(|(_, batch)| batch) }

    /// The unconsumed batches and the prefix to skip in the first one.
    /// A live table's growing relation preserves row addresses across appends.
    pub fn batches_from(&self, row: u32) -> impl Iterator<Item = (&Arc<IndexBatch>, usize)> {
        self.relation.from_row(row).map(move |(start, batch)| (batch, row.saturating_sub(*start) as usize))
    }
    pub(super) fn locate_row(&self, row: u32) -> Result<(usize, u32)> {
        if !table_step::row_in_table_bounds(row, self.row_count) {
            return Err(invalid("Live table row exceeds its retained batches"));
        }
        self.relation.last_started(row)
            .ok_or_else(|| invalid("Live table row has no owning batch"))
    }
    pub fn locate(&self, row: u32) -> Result<(u32, u32)> {
        let (index, offset) = self.locate_row(row)?;
        let index = u32::try_from(index).map_err(|_| invalid("Live table chunk exceeds u32 address space"))?;
        Ok((index, offset))
    }
    /// `leaf`'s rows located and their headers copied, once per snapshot; `leaf` is one of this table's trie leaves.
    pub fn located_rows(&self, leaf: &rtdb_format::trie::Leaf) -> Result<Arc<LocatedRows>> {
        let key = leaf as *const rtdb_format::trie::Leaf as usize;
        if let Some(rows) = self.cached_located_rows(leaf)? { return Ok(rows); }
        let rows = leaf.sorted_rows(self)?;
        let bytes = Self::located_row_bytes(rows.len())?;
        let reservation = self.shared_located_budget().map(|budget| budget.reserve(bytes)).transpose()?;
        let rows = self.copy_located_rows(&rows, reservation)?;
        if self.located.first.set((key, Arc::clone(&rows))).is_ok() {
            return Ok(rows);
        }
        if let Some((first_key, first_rows)) = self.located.first.get() && *first_key == key {
            return Ok(Arc::clone(first_rows));
        }
        Ok(Arc::clone(self.located.rest.lock().map_err(|_| invalid("Located leaf cache is poisoned"))?.entry(key).or_insert(rows)))
    }

    pub(super) fn cached_located_rows(&self, leaf: &rtdb_format::trie::Leaf) -> Result<Option<Arc<LocatedRows>>> {
        let key = leaf as *const rtdb_format::trie::Leaf as usize;
        let Some((first_key, first_rows)) = self.located.first.get() else {
            return Ok(None);
        };
        if *first_key == key {
            return Ok(Some(Arc::clone(first_rows)));
        }
        Ok(self.located.rest.lock().map_err(|_| invalid("Located leaf cache is poisoned"))?.get(&key).cloned())
    }

    /// The budget that funds rows this table locates for its snapshot's readers: its data's own.
    pub(super) fn shared_located_budget(&self) -> Option<&Arc<MemoryBudget>> { self.relation.first().map(|(_, batch)| batch.arrow_reservation().budget()) }

    /// Only disjoint leaves of puts covering a common instant can share one admission.
    /// Locate the rows first, so an optional index never competes with the required headers.
    pub fn put_counts(&self, check: impl Fn(usize) -> Result<()>) -> Result<Option<Arc<LivePutCounts>>> {
        let cache = &self.located.counts;
        if let Some(counts) = cache.get() { return Ok(counts.clone()); }
        let mut newest: Option<EventHeader> = None;
        let mut overlap = Interval::ALL;
        let (mut through, mut physical, mut pages) = (0, 0usize, 0usize);
        for (at, leaf) in self.trie.iter_leaves().enumerate() {
            check(at)?;
            if leaf.is_empty() { continue; }
            let rows = self.located_rows(leaf)?;
            let Some(puts) = rows.puts() else { return Ok(cache.get_or_init(|| None).clone()); };
            let Some(common) = overlap.intersection(puts.overlap.unwrap_or(puts.newest.valid_time)) else {
                return Ok(cache.get_or_init(|| None).clone());
            };
            overlap = common;
            if newest.is_none_or(|header| header.system_from < puts.newest.system_from) {
                newest = Some(*puts.newest);
            }
            through = through.max(puts.through);
            physical += rows.headers().len();
            pages += 1;
        }
        let Some(newest) = newest else { return Ok(None); };
        if physical != self.row_count() as usize { return Ok(None); }
        let Some(budget) = self.shared_located_budget() else { return Ok(None); };
        let bytes = ByteSum::of(pages).times(size_of::<(usize, usize)>()).plus(size_of::<LivePutCounts>() + 256);
        let Some(reservation) = bytes.get().and_then(|bytes| budget.try_reserve(bytes)) else { return Ok(None); };
        let mut leaves = Vec::with_capacity(pages);
        let mut distinct = 0;
        for (at, leaf) in self.trie.iter_leaves().enumerate() {
            check(at)?;
            if leaf.is_empty() { continue; }
            let Some(rows) = self.cached_located_rows(leaf)? else { return Ok(None); };
            let Some(puts) = rows.puts() else { return Ok(None); };
            leaves.push((rows.headers().len(), puts.iid_count));
            distinct += puts.iid_count;
        }
        Ok(cache.get_or_init(|| Some(Arc::new(LivePutCounts {
            newest, through, overlap, leaves, physical, distinct, _reservation: reservation,
        }))).clone())
    }

    /// Locates the leaf under the caller's prepaid memory with no shared cache dependency.
    pub fn located_rows_in(&self, leaf: &rtdb_format::trie::Leaf, memory: &Arc<MemoryBudget>) -> Result<Arc<LocatedRows>> {
        let reservation = memory.reserve(Self::located_row_bytes(leaf.len())?)?;
        let (rows, _sorted) = leaf.sorted_rows_in(self, memory)?;
        self.copy_located_rows(&rows, Some(reservation))
    }

    /// The rows of `leaf` whose IID is one of `iids`, in the leaf's order, located with their headers copied.
    /// `leaf` is one of this table's trie leaves, and `memory` funds the copy; the leaf's other rows are neither sorted, located nor copied.
    pub fn located_rows_of(&self, leaf: &rtdb_format::trie::Leaf, iids: &std::collections::BTreeSet<Iid>, memory: &Arc<MemoryBudget>) -> Result<Arc<LocatedRows>> {
        self.locate_iid_rows(leaf, iids.iter().copied(), Some(memory))
    }

    /// `located_rows_of` for ascending, distinct `iids`, funded by `memory` where there is one.
    pub(super) fn locate_iid_rows(&self, leaf: &rtdb_format::trie::Leaf, iids: impl IntoIterator<Item = Iid>, memory: Option<&Arc<MemoryBudget>>) -> Result<Arc<LocatedRows>> {
        let rows = leaf.rows_of(iids, &PointIids::new(self))?;
        let reservation = memory.map(|memory| memory.reserve(Self::located_row_bytes(rows.len())?)).transpose()?;
        self.copy_located_rows(&rows, reservation)
    }

    pub(super) fn located_row_bytes(count: usize) -> Result<usize> {
        let entry = std::mem::size_of::<(u32, u32)>() + std::mem::size_of::<EventHeader>();
        table_step::located_row_bytes_total(count, entry)
            .ok_or_else(|| invalid("Located leaf rows exceed addressable memory"))
    }

    pub(super) fn copy_located_rows(&self, rows: &[u32], _reservation: Option<Arc<MemoryReservation>>) -> Result<Arc<LocatedRows>> {
        let mut located = Vec::with_capacity(rows.len());
        let mut headers = Vec::with_capacity(rows.len());
        let mut cached_chunk: Option<(u32, u32, u32, &Arc<IndexBatch>)> = None;
        for &row in rows {
            let (chunk, offset, batch) = match cached_chunk {
                Some((c, start, end, b)) if row >= start && row < end => (c, row - start, b),
                _ => {
                    let (c, off) = self.locate(row)?;
                    let (start, b) = self.relation.get(c as usize)
                        .ok_or_else(|| invalid("Live table chunk is absent"))?;
                    let len = u32::try_from(b.headers().len()).unwrap_or(u32::MAX);
                    let end = start.saturating_add(len);
                    cached_chunk = Some((c, *start, end, b));
                    (c, off, b)
                }
            };
            headers.push(batch.header(offset as usize)?);
            located.push((chunk, offset));
        }
        Ok(Arc::new(LocatedRows {
            located, headers, puts: OnceLock::new(), order: OnceLock::new(), firsts: OnceLock::new(), _reservation,
        }))
    }
    /// The header of a row `locate` found.
    pub fn header_at(&self, (chunk, offset): (u32, u32)) -> Result<EventHeader> {
        self.relation.get(chunk as usize).ok_or_else(|| invalid("Live table chunk is absent"))?.1.header(offset as usize)
    }
    /// The batch and position of the row `locate` found, without taking a handle on the batch.
    pub fn batch_at(&self, (chunk, offset): (u32, u32)) -> Result<(&Arc<IndexBatch>, u32)> {
        Ok((&self.relation.get(chunk as usize).ok_or_else(|| invalid("Live table chunk is absent"))?.1, offset))
    }
    /// The row `locate` found.
    pub fn row_at(&self, (chunk, offset): (u32, u32)) -> Result<RowSource> {
        let (_, batch) = self.relation.get(chunk as usize).ok_or_else(|| invalid("Live table chunk is absent"))?;
        Ok(RowSource { batch: Arc::clone(batch), row: offset as usize })
    }
    /// The header of `row`, without taking a handle on its batch.
    pub fn header(&self, row: u32) -> Result<EventHeader> {
        let (index, offset) = self.locate_row(row)?;
        self.chunk(index)?.header(offset as usize)
    }
    pub(super) fn chunk(&self, index: usize) -> Result<&Arc<IndexBatch>> {
        Ok(&self.relation.get(index).ok_or_else(|| invalid("Live table chunk is absent"))?.1)
    }
    pub fn row(&self, row: u32) -> Result<RowSource> {
        let (index, offset) = self.locate_row(row)?;
        Ok(RowSource { batch: Arc::clone(self.chunk(index)?), row: offset as usize })
    }

    fn probe_iids(&self, leaf: &rtdb_format::trie::Leaf, iids: impl IntoIterator<Item = Iid>) -> Result<Option<Arc<LocatedRows>>> {
        let rows = leaf.rows_of(iids, &PointIids::new(self))?;
        if rows.is_empty() {
            return Ok(None);
        }
        let reservation = self.shared_located_budget().map(|memory| memory.reserve(Self::located_row_bytes(rows.len())?)).transpose()?;
        self.copy_located_rows(&rows, reservation).map(Some)
    }

    fn leaf_for_iid(&self, iid: Iid) -> Result<Option<&rtdb_format::trie::Leaf>> {
        let mut node = self.trie.root().as_ref();
        loop {
            match node {
                TrieNode::Leaf(leaf) => return Ok(Some(leaf)),
                TrieNode::Branch { path, children } => {
                    let bucket = base4_bucket(&iid.0, path.len()).ok_or_else(|| invalid("A trie branch lies below the last bit of an IID"))?;
                    let child = children.get(usize::from(bucket)).ok_or_else(|| invalid("A trie branch has no such bucket"))?;
                    let Some(child) = child else { return Ok(None); };
                    node = child;
                }
            }
        }
    }

    fn iid_span(rows: Option<&Arc<LocatedRows>>, iid: Iid) -> Result<std::ops::Range<usize>> {
        let counts = rows.map(|rows| {
            let first = rows.headers.partition_point(|header| header.iid < iid);
            let tail = rows.headers.split_at(first).1;
            let equal = match tail {
                [] => 0,
                [head, ..] if head.iid != iid => 0,
                [_, next, ..] if next.iid == iid => tail.partition_point(|header| header.iid == iid),
                _ => 1,
            };
            (rows.headers.len(), first, equal)
        });
        let (first, end) = table_step::iid_span_step(counts).ok_or_else(|| invalid("IID range exceeds the located rows"))?;
        Ok(first..end)
    }

    pub fn iid_rows(&self, iid: Iid, prepaid: Option<&Arc<MemoryBudget>>) -> Result<(Option<Arc<LocatedRows>>, std::ops::Range<usize>)> {
        use table_step::IidLookup;
        let leaf = self.leaf_for_iid(iid)?;
        let rows = match table_step::iid_lookup_step(leaf, prepaid) {
            IidLookup::Absent => None,
            IidLookup::Prepaid(leaf, memory) => Some(self.locate_iid_rows(leaf, [iid], Some(memory))?),
            IidLookup::Shared(leaf) => match self.cached_located_rows(leaf)? {
                Some(rows) => Some(rows),
                None => self.probe_iids(leaf, [iid])?,
            },
        };
        let span = Self::iid_span(rows.as_ref(), iid)?;
        Ok((rows, span))
    }

    /// Locate every IID in `iids` in one pass per touched trie leaf, avoiding
    /// O(K^2) repeated leaf sorts/scans when reading multiple IIDs from one segment.
    pub fn batch_iid_rows(
        &self, iids: &[Iid], memory: &Arc<MemoryBudget>,
    ) -> Result<Vec<(Option<Arc<LocatedRows>>, std::ops::Range<usize>)>> {
        self.batch_rows(iids, memory, BatchLookup::Query)
    }

    /// The writer probes a predecessor once and can move to a new snapshot immediately.
    /// Use an existing leaf cache, but avoid filling it for a sparse read set.
    pub(crate) fn read_set_rows(
        &self, iids: &[Iid], memory: &Arc<MemoryBudget>,
    ) -> Result<Vec<(Option<Arc<LocatedRows>>, std::ops::Range<usize>)>> {
        self.batch_rows(iids, memory, BatchLookup::ReadSet)
    }

    fn batch_rows(
        &self, iids: &[Iid], memory: &Arc<MemoryBudget>, lookup: BatchLookup,
    ) -> Result<Vec<(Option<Arc<LocatedRows>>, std::ops::Range<usize>)>> {
        let prepaid = memory.is_prepaid().then_some(memory);
        match iids {
            [] => return Ok(Vec::new()),
            [iid] => return Ok(vec![self.iid_rows(*iid, prepaid)?]),
            _ => {}
        }
        if iids.is_sorted_by(|left, right| left < right) {
            return self.sorted_iid_rows(iids, prepaid, lookup);
        }
        let mut sorted = iids.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        let located = self.sorted_iid_rows(&sorted, prepaid, lookup)?;
        iids.iter().map(|iid| {
            sorted.binary_search(iid).ok().and_then(|index| located.get(index)).cloned()
                .ok_or_else(|| invalid("An IID is missing from its sorted batch"))
        }).collect()
    }

    /// A trie leaf covers a contiguous prefix range in IID order. Walk one run
    /// at a time so an ordered request needs only its result vector.
    fn sorted_iid_rows(
        &self, mut iids: &[Iid], prepaid: Option<&Arc<MemoryBudget>>, lookup: BatchLookup,
    ) -> Result<Vec<(Option<Arc<LocatedRows>>, std::ops::Range<usize>)>> {
        use table_step::GroupRead;
        let mut out = Vec::with_capacity(iids.len());
        while let Some((&first, rest)) = iids.split_first() {
            let Some(leaf) = self.leaf_for_iid(first)? else {
                out.push((None, 0..0));
                iids = rest;
                continue;
            };
            let path = leaf.path();
            let following = (!path.is_empty()).then(|| {
                rest.iter().take_while(|iid| rtdb_format::metadata::iid_path::path_contains(path, **iid)).count()
            });
            let (group, remaining) = iids.split_at(table_step::leaf_group_len(iids.len(), following));
            let cached = match prepaid {
                Some(_) => None,
                None => self.cached_located_rows(leaf)?,
            };
            // A probe searches the sorted rows and scans the pending log. Limit both
            // the number of searches and the total log comparisons against a full pass.
            let sparse = matches!(lookup, BatchLookup::ReadSet)
                && group.len() <= leaf.data().len() / leaf.pending().len().max(32);
            let rows = match table_step::group_read_step(prepaid, cached, group.len(), first, sparse) {
                GroupRead::Prepaid(memory) => Some(self.locate_iid_rows(leaf, group.iter().copied(), Some(memory))?),
                GroupRead::Cached(rows) => Some(rows),
                GroupRead::Single(only) => self.probe_iids(leaf, [only])?,
                GroupRead::Sparse => self.probe_iids(leaf, group.iter().copied())?,
                GroupRead::Whole => Some(self.located_rows(leaf)?),
            };
            for &iid in group {
                let span = Self::iid_span(rows.as_ref(), iid)?;
                out.push((rows.clone(), span));
            }
            iids = remaining;
        }
        Ok(out)
    }

    /// Returns the stored headers for an IID in the live snapshot's history order.
    #[cfg(test)]
    #[allow(clippy::expect_used, clippy::indexing_slicing, reason = "`iid_rows` returns a range other than `0..0` only inside the leaf it returns.")]
    pub fn iid_headers(&self, iid: Iid) -> Result<impl Iterator<Item = EventHeader>> {
        let (rows, range) = self.iid_rows(iid, None)?;
        Ok(range.map(move |row| rows.as_ref().expect("nonempty history has a leaf").headers[row]))
    }

    #[allow(clippy::expect_used, clippy::indexing_slicing, reason = "`iid_rows` returns a range other than `0..0` only inside the leaf it returns.")]
    pub fn iid_sources(&self, iid: Iid, memory: &Arc<MemoryBudget>) -> Result<impl Iterator<Item = Result<(EventHeader, RowSource)>>> {
        let (rows, range) = self.iid_rows(iid, memory.is_prepaid().then_some(memory))?;
        Ok(range.map(move |row| {
            let rows = rows.as_ref().expect("nonempty history has a leaf");
            Ok((rows.headers[row], self.row_at(rows.located[row])?))
        }))
    }

    /// A flush groups the stream's batch times in storage across transaction boundaries.
    /// Each row keeps the time and position of the batch that produced it.
    pub fn append_batch_times(&self, times: &[(u64, &LiveBatch)], memory: &Arc<MemoryBudget>) -> Result<Self> {
        use rtdb_fold_core::temporal::time_map::{batches_columns, batches_table_ref};

        if self.table() != batches_table_ref() {
            return Err(invalid("Batch times belong to the stream's batch-time table"));
        }
        let Some((_, last)) = times.last() else { return Ok(self.clone()); };
        let mut previous = self.last_system_time;
        let mut events = Vec::with_capacity(times.len());
        for &(at, batch) in times {
            if !may_follow(previous.map(|time| time.0), batch.t.0) {
                return Err(invalid("Live table system time moved backwards"));
            }
            events.push(crate::persisted::batch_time_event(at, batch)?);
            previous = Some(batch.t);
        }
        let schema = batches_columns();
        let rows = IndexBatch::copy_events(&events, &schema, memory)?;
        self.with_appended_schema(&schema, last.t)?
            .append_batches(&[rows], |batch| Some((batch.len(), Arc::clone(batch))), false)
    }

    pub fn append(&self, write: &TableWrite, system_time: Timestamp) -> Result<Self> {
        self.append_group(&[(write, system_time)], false)
    }

    /// This table with every non-erase version `erased` hides replaced by a payload-free erase of the same iid at the
    /// same system time, rebuilt in append order; `None` when it holds none.
    /// An erase hides only versions at or below its own system time, all of which the ledger erase hides already, so
    /// the replacement changes no read; it keeps the table's rows non-empty, so its flush still covers the cut.
    /// Each erase event this table holds, as its iid and its mark: its system time and event ordinal.
    pub fn erases(&self) -> Result<Vec<(Iid, rtdb_fold_core::erasure::EraseMark)>> {
        let mut erases = Vec::new();
        for (_, batch) in self.relation.iter() {
            for row in 0..batch.len() {
                let header = batch.header(row)?;
                if header.op == EventOp::Erase {
                    erases.push((header.iid, rtdb_fold_core::erasure::EraseMark { time: header.system_from, version: header.version().transaction_version().0, ordinal: header.ordinal() }));
                }
            }
        }
        Ok(erases)
    }

    fn prepare_event_horizon(event: &mut PageEvent, is_receipts: bool) -> Result<()> {
        event.retry_horizon = if is_receipts { crate::live::receipt_horizon(event)? } else { None };
        Ok(())
    }

    fn clear_masked_horizon(event: &mut PageEvent) {
        if table_step::mask_clears_retry_horizon(event.op == EventOp::Delete, event.op == EventOp::Erase) {
            event.retry_horizon = None;
        }
    }

    fn mask_one_event(
        &self,
        mut event: PageEvent,
        erased: &LineageErasures,
        table_erased: Option<&rtdb_fold_core::erasure::ErasedIids>,
        put: ErasedPut,
        is_receipts: bool,
        memory: &Arc<MemoryBudget>,
        tombstones: &mut BTreeSet<VersionId>,
    ) -> Result<(PageEvent, bool)> {
        Self::prepare_event_horizon(&mut event, is_receipts)?;
        // A put that only a closed unit masks shows it by its units, so without them no reader could tell that it is masked.
        if table_step::probe_erased_key(put == ErasedPut::Keyed, is_receipts, event.op == EventOp::Put)
            && table_erased.is_some_and(|te| {
                let header = event.header();
                let version = header.version();
                te.slot(header.iid, header.system_from, version.transaction_version().0, version.ordinal()).is_some()
            })
            && let Some(changed) = event.keep_key()
        {
            return Ok((event, changed));
        }
        let deletes = event.op == EventOp::Delete;
        let carries = table_step::mask_carries_payload(deletes, false, event.delete_units().is_some());
        let mask = masked_row(page_event_mask_with_table(erased, table_erased, &self.table, &event, memory)?, deletes, carries);
        let changed = Self::apply_row_mask(&mut event, mask, tombstones);
        Self::clear_masked_horizon(&mut event);
        Ok((event, changed))
    }

    fn apply_row_mask(event: &mut PageEvent, mask: MaskedRow, tombstones: &mut BTreeSet<VersionId>) -> bool {
        match mask {
            MaskedRow::Kept => false,
            MaskedRow::Erased => {
                event.mask_as(EventOp::Erase);
                event.valid_time = Interval::ALL;
                event.recency = None;
                true
            }
            MaskedRow::Tombstone { redacted } => {
                tombstones.insert(VersionId {
                    iid: event.iid.0, system_from: event.system_from.0, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal(),
                });
                event.mask_as(if redacted { EventOp::Redacted } else { EventOp::Delete });
                true
            }
            MaskedRow::Stripped { changed } => { event.mask_as(EventOp::Delete); changed }
        }
    }

    fn batch_needs_masking(
        &self,
        batch: &IndexBatch,
        erased: &LineageErasures,
        table_erased: Option<&rtdb_fold_core::erasure::ErasedIids>,
        put: ErasedPut,
        is_receipts: bool,
        memory: &Arc<MemoryBudget>,
    ) -> Result<bool> {
        let unit_cols = unit_mask_columns(erased, &self.table);
        let has_closed = erased.has_closed_units();
        if batch.is_compact() {
            let unit_col = if has_closed && !batch.compact_list_spans_empty() {
                unit_cols.first().and_then(|c| batch.compact_col_index(c))
            } else {
                None
            };
            if table_erased.is_none() && !is_receipts && unit_col.is_none() {
                return Ok(false);
            }
            let receipt_key_col = is_receipts
                .then(|| batch.compact_col_index(rtdb_fold_core::temporal::time_map::RECEIPT_KEY))
                .flatten();
            let already_only_id = batch.put_types().len() == 1 && batch.put_types().contains_key("_id");
            let id_col = (put == ErasedPut::Keyed && !is_receipts && table_erased.is_some())
                .then(|| batch.compact_col_index("_id"))
                .flatten();
            for (row, &header) in batch.headers().iter().enumerate() {
                if header.op == EventOp::Erase {
                    if is_receipts && batch.compact_retry_horizon(row).is_some() {
                        return Ok(true);
                    }
                    continue;
                }
                let version = header.version();
                let slot = table_erased.and_then(|te| {
                    te.slot(header.iid, header.system_from, version.transaction_version().0, version.ordinal())
                });
                if table_step::probe_erased_key(put == ErasedPut::Keyed, is_receipts, header.op == EventOp::Put)
                    && slot.is_some()
                    && let Some(col) = id_col
                    && matches!(
                        batch.compact_cell_at(row, col),
                        Some(
                            crate::live::CompactCellRef::Binary(_)
                                | crate::live::CompactCellRef::Utf8(_)
                                | crate::live::CompactCellRef::I64(_)
                                | crate::live::CompactCellRef::FixedSizeBinary(_)
                        )
                    )
                {
                    if !already_only_id {
                        return Ok(true);
                    }
                    continue;
                }
                if is_receipts {
                    let expected = crate::live::rows::compact_receipt_horizon_at(batch, row, receipt_key_col)?;
                    if batch.compact_retry_horizon(row) != expected {
                        return Ok(true);
                    }
                }
                if slot.is_none() && unit_col.is_none() {
                    continue;
                }
                let mask = masked_row(
                    crate::erasure::compact_event_mask_with_slot(erased, slot, is_receipts, has_closed, unit_col, batch, row, header),
                    false,
                    false,
                );
                if mask_changes_row(mask) {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        if table_erased.is_none() && !is_receipts {
            if !has_closed {
                return Ok(false);
            }
            if !batch.has_delete_units()
                && unit_cols.first().is_none_or(|c| arrow_unit_column_is_empty(batch.view(), c))
            {
                return Ok(false);
            }
        }
        let view = batch.view();
        for (row, header) in batch.headers().iter().enumerate() {
            if header.op == EventOp::Erase {
                if is_receipts && view.retry_horizon(row).is_some() {
                    return Ok(true);
                }
                continue;
            }
            let event = view.borrow_event(row)?;
            if table_step::probe_erased_key(put == ErasedPut::Keyed, is_receipts, header.op == EventOp::Put)
                && table_erased.is_some_and(|te| {
                    let version = header.version();
                    te.slot(header.iid, header.system_from, version.transaction_version().0, version.ordinal()).is_some()
                })
                && let Some(would_change) = event.keep_key_would_change()
            {
                if would_change {
                    return Ok(true);
                }
                continue;
            }
            if is_receipts {
                let expected = crate::live::rows::receipt_horizon(&event)?;
                if event.retry_horizon() != expected {
                    return Ok(true);
                }
            }
            let deletes = header.op == EventOp::Delete;
            let carries = table_step::mask_carries_payload(deletes, false, event.delete_units().is_some());
            let mask = masked_row(page_event_mask_with_table(erased, table_erased, &self.table, &event, memory)?, deletes, carries);
            if mask_changes_row(mask) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Rebuilds this table omitting any event for which `keep` returns `false`,
    /// preserving untouched batches by `Arc` clone. Returns `Ok(None)` when every
    /// event is kept.
    pub fn filter_events(
        &self,
        mut keep: impl FnMut(&PageEvent) -> Result<bool>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        self.filter_rows(None::<fn(&IndexBatch, usize) -> Result<bool>>, &mut keep, memory)
    }

    /// As [`Self::filter_events`], evaluating `keep_compact` directly on `CompactPuts` batches
    /// without materializing Arrow or decoding `PageEvent`s.
    pub fn filter_rows(
        &self,
        mut keep_compact: Option<impl FnMut(&IndexBatch, usize) -> Result<bool>>,
        mut keep_page: impl FnMut(&PageEvent) -> Result<bool>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Option<Self>> {
        enum FilterSlot {
            Keep(Arc<IndexBatch>),
            CompactSubset(Arc<IndexBatch>, Vec<usize>),
            Rebuilt(Vec<PageEvent>),
        }
        let mut slots = Vec::with_capacity(self.relation.len());
        let mut omitted = false;
        for (_, batch) in self.relation.iter() {
            if batch.is_compact() && let Some(ref mut check) = keep_compact {
                let mut kept_rows = Vec::with_capacity(batch.len());
                let mut batch_omitted = false;
                for row in 0..batch.len() {
                    if check(batch, row)? {
                        kept_rows.push(row);
                    } else {
                        batch_omitted = true;
                    }
                }
                omitted |= batch_omitted;
                match table_step::filter_action(batch_omitted, kept_rows.len()) {
                    table_step::FilterAction::Share => slots.push(FilterSlot::Keep(Arc::clone(batch))),
                    table_step::FilterAction::Rebuild => slots.push(FilterSlot::CompactSubset(Arc::clone(batch), kept_rows)),
                    table_step::FilterAction::Drop => {}
                }
                continue;
            }
            let mut kept = Vec::with_capacity(batch.len());
            let mut batch_omitted = false;
            for event in batch.view().page_events()? {
                if keep_page(&event)? {
                    kept.push(event);
                } else {
                    batch_omitted = true;
                }
            }
            omitted |= batch_omitted;
            match table_step::filter_action(batch_omitted, kept.len()) {
                table_step::FilterAction::Share => slots.push(FilterSlot::Keep(Arc::clone(batch))),
                table_step::FilterAction::Rebuild => slots.push(FilterSlot::Rebuilt(kept)),
                table_step::FilterAction::Drop => {}
            }
        }
        if !omitted {
            return Ok(None);
        }
        let mut new_batches = Vec::with_capacity(slots.len());
        for slot in slots {
            match slot {
                FilterSlot::Keep(batch) => new_batches.push(batch),
                FilterSlot::CompactSubset(batch, kept_rows) => {
                    if kept_rows.is_empty() { continue; }
                    if let Some(compact) = batch.filter_compact_rows(&kept_rows, memory)? {
                        new_batches.push(compact);
                    } else {
                        let all_events = batch.view().page_events()?;
                        let subset = kept_rows.iter().map(|&row| {
                            all_events.get(row).cloned().ok_or_else(|| invalid("Selected live event is absent"))
                        }).collect::<Result<Vec<_>>>()?;
                        new_batches.push(IndexBatch::copy_page_events(&subset, &self.column_types, memory)?);
                    }
                }
                FilterSlot::Rebuilt(events) => {
                    if !events.is_empty() {
                        new_batches.push(IndexBatch::copy_page_events(&events, &self.column_types, memory)?);
                    }
                }
            }
        }
        let mut rebuilt = Self::new_shared(Arc::clone(&self.table), self.trie.config());
        rebuilt.column_types = Arc::clone(&self.column_types);
        rebuilt.declared_columns = Arc::clone(&self.declared_columns);
        rebuilt.last_system_time = self.last_system_time;
        let rebuilt = rebuilt.append_batches(&new_batches, |batch| Some((batch.len(), Arc::clone(batch))), false)?;
        Ok(Some(rebuilt))
    }

    /// The mask is asked by the header and the units of a row, and the rows that stay are copied as they lie. So a row with a
    /// cell that no reader decodes stops no erase of another row, and it is itself erased by its id. A row whose units cannot be
    /// read stays, and the flush tells it by name.
    pub(in crate::live) fn masking_erased(&self, erased: &LineageErasures, put: ErasedPut, memory: &Arc<MemoryBudget>) -> Result<Option<(Self, BTreeSet<VersionId>)>> {
        let is_receipts = rtdb_fold_core::temporal::time_map::is_receipts_table(&self.table);
        let table_erased = erased.table(&self.table);
        if table_erased.is_none() && !is_receipts && !erased.has_closed_units() {
            return Ok(None);
        }
        enum MaskSlot {
            Keep(Arc<IndexBatch>),
            Rebuilt(Vec<PageEvent>),
            RebuiltCompact {
                events: Vec<StoredEvent>,
                horizons: Option<Vec<Option<Timestamp>>>,
                keyed_only: bool,
            },
        }
        let unit_cols = unit_mask_columns(erased, &self.table);
        let has_closed = erased.has_closed_units();
        let mut slots = Vec::with_capacity(self.relation.len());
        let mut masked = false;
        let mut any_put_lost_key = false;
        let mut tombstones = BTreeSet::new();
        for (_, batch) in self.relation.iter() {
            if !self.batch_needs_masking(batch, erased, table_erased, put, is_receipts, memory)? {
                slots.push(MaskSlot::Keep(Arc::clone(batch)));
                continue;
            }
            if batch.is_compact() {
                let unit_col = unit_cols.first().and_then(|c| batch.compact_col_index(c));
                let receipt_key_col = is_receipts
                    .then(|| batch.compact_col_index(rtdb_fold_core::temporal::time_map::RECEIPT_KEY))
                    .flatten();
                let mut batch_masked = false;
                let mut horizon_changed = false;
                let mut keyed_only = false;
                let mut any_horizon = false;
                let mut events = Vec::with_capacity(batch.len());
                let mut horizons = Vec::with_capacity(batch.len());
                for (row, &header) in batch.headers().iter().enumerate() {
                    let before_horizon = batch.compact_retry_horizon(row);
                    let mut horizon = if is_receipts {
                        crate::live::rows::compact_receipt_horizon_at(batch, row, receipt_key_col)?
                    } else {
                        None
                    };
                    if table_step::probe_erased_key(put == ErasedPut::Keyed, is_receipts, header.op == EventOp::Put)
                        && table_erased.is_some_and(|te| {
                            let version = header.version();
                            te.slot(header.iid, header.system_from, version.transaction_version().0, version.ordinal()).is_some()
                        })
                        && let Some(id_cell) = batch.compact_cell(row, "_id")
                    {
                        let id_val = match id_cell {
                            crate::live::CompactCellRef::Binary(b) => Some(Value::Binary(b.to_vec())),
                            crate::live::CompactCellRef::Utf8(s) => Some(Value::Utf8(s.to_owned())),
                            crate::live::CompactCellRef::I64(n) => Some(Value::I64(n)),
                            crate::live::CompactCellRef::FixedSizeBinary(b) => Some(Value::FixedSizeBinary(b.to_vec())),
                            _ => None,
                        };
                        if let Some(id_val) = id_val {
                            let already_only_id = batch.put_types().len() == 1 && batch.put_types().contains_key("_id");
                            batch_masked |= !already_only_id;
                            keyed_only = true;
                            horizon_changed |= is_receipts && horizon != before_horizon;
                            any_horizon |= horizon.is_some();
                            horizons.push(horizon);
                            events.push(StoredEvent {
                                position: header.position,
                                origin: None,
                                entity_key: None,
                                iid: header.iid,
                                system_from: header.system_from,
                                commit_position: header.commit_position,
                                valid_time: header.valid_time,
                                operation: StoredOperation::Put(StructFields::from([("_id".into(), id_val)])),
                                recency: None,
                            });
                            continue;
                        }
                    }
                    let mask = masked_row(
                        compact_event_mask_indexed(erased, table_erased, is_receipts, has_closed, unit_col, batch, row, header),
                        false,
                        false,
                    );
                    let (event, changed) = match mask {
                        MaskedRow::Kept => (batch.read_event(row)?, false),
                        MaskedRow::Erased => {
                            horizon = None;
                            any_put_lost_key = true;
                            (
                                StoredEvent {
                                    position: header.position,
                                    origin: None,
                                    entity_key: None,
                                    iid: header.iid,
                                    system_from: header.system_from,
                                    commit_position: header.commit_position,
                                    valid_time: Interval::ALL,
                                    operation: StoredOperation::Erase,
                                    recency: None,
                                },
                                true,
                            )
                        }
                        MaskedRow::Tombstone { redacted } => {
                            tombstones.insert(VersionId {
                                iid: header.iid.0,
                                system_from: header.system_from.0,
                                version: header.version().transaction_version().0,
                                ordinal: header.ordinal(),
                            });
                            let op = if redacted { EventOp::Redacted } else { EventOp::Delete };
                            if table_step::mask_clears_retry_horizon(op == EventOp::Delete, op == EventOp::Erase) {
                                horizon = None;
                            }
                            any_put_lost_key = true;
                            (
                                StoredEvent {
                                    position: header.position,
                                    origin: None,
                                    entity_key: None,
                                    iid: header.iid,
                                    system_from: header.system_from,
                                    commit_position: header.commit_position,
                                    valid_time: header.valid_time,
                                    operation: if redacted { StoredOperation::Redacted } else { StoredOperation::DELETE },
                                    recency: None,
                                },
                                true,
                            )
                        }
                        MaskedRow::Stripped { changed } => {
                            horizon = None;
                            any_put_lost_key = true;
                            (
                                StoredEvent {
                                    position: header.position,
                                    origin: None,
                                    entity_key: None,
                                    iid: header.iid,
                                    system_from: header.system_from,
                                    commit_position: header.commit_position,
                                    valid_time: header.valid_time,
                                    operation: StoredOperation::DELETE,
                                    recency: None,
                                },
                                changed,
                            )
                        }
                    };
                    batch_masked |= changed;
                    horizon_changed |= is_receipts && horizon != before_horizon;
                    any_horizon |= horizon.is_some();
                    horizons.push(horizon);
                    events.push(event);
                }
                if batch_masked {
                    masked = true;
                    slots.push(MaskSlot::RebuiltCompact {
                        events,
                        horizons: any_horizon.then_some(horizons),
                        keyed_only,
                    });
                } else if horizon_changed {
                    slots.push(MaskSlot::RebuiltCompact {
                        events,
                        horizons: any_horizon.then_some(horizons),
                        keyed_only,
                    });
                } else {
                    slots.push(MaskSlot::Keep(Arc::clone(batch)));
                }
                continue;
            }
            let mut batch_masked = false;
            let mut horizon_changed = false;
            let mut batch_events = Vec::with_capacity(batch.len());
            for event in batch.view().page_events()? {
                let before_op = event.op;
                let before_horizon = event.retry_horizon;
                let (event, changed) = self.mask_one_event(event, erased, table_erased, put, is_receipts, memory, &mut tombstones)?;
                if before_op == EventOp::Put && event.op != EventOp::Put {
                    any_put_lost_key = true;
                }
                batch_masked |= changed;
                horizon_changed |= is_receipts && event.retry_horizon != before_horizon;
                batch_events.push(event);
            }
            if batch_masked {
                masked = true;
                slots.push(MaskSlot::Rebuilt(batch_events));
            } else if horizon_changed {
                slots.push(MaskSlot::Rebuilt(batch_events));
            } else {
                slots.push(MaskSlot::Keep(Arc::clone(batch)));
            }
        }
        if !masked { return Ok(None); }
        let any_keyed_only = slots.iter().any(|slot| match slot {
            MaskSlot::Keep(_) => false,
            MaskSlot::Rebuilt(events) => events.iter().any(PageEvent::is_keyed_only),
            MaskSlot::RebuiltCompact { keyed_only, .. } => *keyed_only,
        });
        let types = Arc::new(match self.column_types.get("_id") {
            Some(id) if any_keyed_only =>
                merge_column_types(&self.column_types, &StructFields::from([("_id".into(), id.clone())])),
            _ => (*self.column_types).clone(),
        });
        let mut new_batches = Vec::with_capacity(slots.len());
        let mut rebuilt_schema: Option<arrow_schema::SchemaRef> = None;
        for slot in slots {
            match slot {
                MaskSlot::Keep(batch) => new_batches.push(batch),
                MaskSlot::Rebuilt(events) => {
                    if !events.is_empty() {
                        let batch = IndexBatch::copy_page_events_with_template(
                            &events, &types, rebuilt_schema.as_ref(), memory,
                        )?;
                        if rebuilt_schema.is_none() {
                            rebuilt_schema = Some(Arc::clone(batch.schema_ref()));
                        }
                        new_batches.push(batch);
                    }
                }
                MaskSlot::RebuiltCompact { events, horizons, .. } => {
                    if !events.is_empty() {
                        let batch = IndexBatch::copy_stored_events_with_template(
                            &events, &types, horizons.as_deref(), rebuilt_schema.as_ref(), memory,
                        )?;
                        if rebuilt_schema.is_none() {
                            rebuilt_schema = Some(Arc::clone(batch.schema_ref()));
                        }
                        new_batches.push(batch);
                    }
                }
            }
        }
        let binary_keys = if !any_put_lost_key {
            self.binary_keys.clone()
        } else if self.binary_keys.is_some() {
            let mut keys = BinaryKeys::default();
            let refs: Vec<&IndexBatch> = new_batches.iter().map(Arc::as_ref).collect();
            if keys.append_batches(&refs)? { Some(keys) } else { None }
        } else {
            None
        };
        let relation = self.relation.replacing_batches(new_batches);
        let rebuilt = Self {
            table: Arc::clone(&self.table),
            relation,
            row_count: self.row_count,
            column_types: types,
            declared_columns: Arc::clone(&self.declared_columns),
            trie: self.trie.clone(),
            binary_keys,
            last_system_time: self.last_system_time,
            located: LocatedLeaves::default(),
        };
        Ok(Some((rebuilt, tombstones)))
    }

    fn apply_group_write(
        &self,
        prev_time: &mut Option<Timestamp>,
        column_types: &mut Arc<StructFields<LogicalType>>,
        declared_columns: &mut Arc<StructFields<LogicalType>>,
        write: &TableWrite,
        system_time: Timestamp,
    ) -> Result<()> {
        if !table_step::system_time_nondecreasing(prev_time.map(|t| t.0), system_time.0) {
            return Err(invalid("Live table system time moved backwards"));
        }
        *prev_time = Some(system_time);
        if !Arc::ptr_eq(column_types, &write.column_types) && !absorbs_column_types(column_types, &write.column_types) {
            *column_types = Arc::new(merge_column_types(column_types, &write.column_types));
        }
        if !write.declared_columns.is_empty() {
            rtdb_schema_vocab::relation_types::add_declarations(Arc::make_mut(declared_columns), &write.declared_columns);
        }
        if let Some(batch) = &write.batch {
            self.validate_append(std::iter::once(batch.as_ref()), system_time)?;
        }
        Ok(())
    }

    /// Appends a contiguous group of writes to this table in one clone, one bulk trie insertion,
    /// one binary-key reservation, and one coalesced relation push.
    pub(crate) fn append_group(&self, writes: &[(&TableWrite, Timestamp)], pack: bool) -> Result<Self> {
        let mut prev_time = self.last_system_time;
        let mut column_types = Arc::clone(&self.column_types);
        let mut declared_columns = Arc::clone(&self.declared_columns);
        for &(write, system_time) in writes {
            self.apply_group_write(&mut prev_time, &mut column_types, &mut declared_columns, write, system_time)?;
        }
        let next = Self {
            table: Arc::clone(&self.table),
            relation: self.relation.clone(),
            row_count: self.row_count,
            column_types,
            declared_columns,
            trie: self.trie.clone(),
            binary_keys: self.binary_keys.clone(),
            last_system_time: prev_time,
            located: LocatedLeaves::default(),
        };
        next.append_batches(writes, |(write, _)| write.batch.as_ref().map(|batch| (batch.len(), Arc::clone(batch))), pack)
    }

    /// This table followed by every batch of `newer`, a later segment's rows of the same table, in apply order.
    pub(super) fn merged_with(&self, newer: &LiveTable) -> Result<Self> {
        let system_time = table_step::merge_time_step(self.last_system_time, newer.last_system_time, Timestamp::MIN);
        let mut next = self.with_appended_schema(&newer.column_types, system_time)?;
        if !newer.declared_columns.is_empty() {
            rtdb_schema_vocab::relation_types::add_declarations(Arc::make_mut(&mut next.declared_columns), &newer.declared_columns);
        }
        let batches: Vec<_> = newer.relation.iter().map(|(_, batch)| batch).collect();
        next.append_batches(&batches, |batch| Some((batch.len(), Arc::clone(batch))), false)
    }

    pub(super) fn with_appended_schema(&self, column_types: &StructFields<LogicalType>, system_time: Timestamp) -> Result<Self> {
        if !may_follow(self.last_system_time.map(|last| last.0), system_time.0) {
            return Err(invalid("Live table system time moved backwards"));
        }
        let column_types = if absorbs_column_types(&self.column_types, column_types) {
            Arc::clone(&self.column_types)
        } else {
            Arc::new(merge_column_types(&self.column_types, column_types))
        };
        Ok(Self {
            table: Arc::clone(&self.table), relation: self.relation.clone(), row_count: self.row_count,
            column_types, declared_columns: Arc::clone(&self.declared_columns), trie: self.trie.clone(),
            binary_keys: self.binary_keys.clone(), last_system_time: Some(system_time), located: LocatedLeaves::default(),
        })
    }

    pub(super) fn validate_append<'a>(
        &self, batches: impl Iterator<Item = &'a IndexBatch>, system_time: Timestamp,
    ) -> Result<()> {
        for batch in batches {
            if batch.has_entity_keys() || batch.has_commit_positions() {
                return Err(invalid("The table write has a retired event layout"));
            }
            if !batch.has_system_time(system_time) {
                return Err(invalid("Imported event system time differs from its transaction"));
            }
        }
        Ok(())
    }

    /// Puts the batches of `writes` after every row of this table, as [`crate::live::relation::append`] says, and names
    /// exactly the new addresses to the trie and the binary keys. It is the one edit of a table's rows. It
    /// takes the table, so an error drops a table that is half changed and no caller can keep it.
    fn append_batches<W>(
        mut self, writes: &[W], batch: impl Fn(&W) -> Option<(usize, Arc<IndexBatch>)>, pack: bool,
    ) -> Result<Self> {
        let first = self.row_count;
        if let [only] = writes {
            let Some((_, only_batch)) = batch(only) else { return Ok(self); };
            let end = self.relation.append_one(first, Arc::clone(&only_batch), pack)
                .ok_or_else(|| invalid("Live table exceeds u32 row address space"))?;
            return self.index_appended(end, &[(first, only_batch)]);
        }
        let (incoming, end) = self.relation.append(first, writes, batch, pack)
            .ok_or_else(|| invalid("Live table exceeds u32 row address space"))?;
        self.index_appended(end, &incoming)
    }

    fn index_appended(mut self, end: u32, incoming: &[(u32, Arc<IndexBatch>)]) -> Result<Self> {
        let first = self.row_count;
        if !table_step::append_has_new_rows(first, end) { return Ok(self); }
        self.row_count = end;
        self.trie = self.trie.add_range(&AppendIids::new(&self, first, incoming), first, end - first)?;
        if let Some(keys) = &mut self.binary_keys {
            let ok = if let [(_, batch)] = incoming {
                keys.append_batches(&[batch.as_ref()])?
            } else {
                let batches: Vec<&IndexBatch> = incoming.iter().map(|(_, batch)| batch.as_ref()).collect();
                keys.append_batches(&batches)?
            };
            if !ok {
                self.binary_keys = None;
            }
        }
        Ok(self)
    }
    pub fn ordered_events(&self) -> Result<Vec<EventRow<RowSource>>> {
        self.trie.sorted_rows(self)?.into_iter().map(|row| {
            let source = self.row(row)?;
            Ok(EventRow { header: source.header()?, source })
        }).collect()
    }
    pub fn ordered_events_in(&self, credit: &Credit) -> Result<FundedVec<EventRow<RowSource>>> {
        credit.charge((self.row_count as usize).saturating_mul(std::mem::size_of::<u32>()))?;
        let rows = self.trie.sorted_rows(self)?;
        let mut events = try_funded_vec_with_capacity(rows.len(), credit.allocator())?;
        for row in rows {
            let source = self.row(row)?;
            try_push(&mut events, EventRow { header: source.header()?, source })?;
        }
        Ok(events)
    }
    /// Whether a delete of this table carries erasure units.
    pub fn carries_delete_units(&self) -> bool {
        self.batches().any(|batch| batch.has_delete_units())
    }

    fn block_page_evidence_fields(&self) -> Vec<Field> {
        [
            rtdb_format::event::delete_units_field(),
            rtdb_format::event::retry_horizon_field(),
        ].into_iter()
            .filter(|field| self.relation.iter().any(|(_, batch)| batch.schema_ref().field_with_name(field.name()).is_ok()))
            .collect()
    }

    fn extend_block_schema(
        schema: arrow_schema::Schema,
        include_origins: bool,
        include_positions: bool,
        evidence: Vec<Field>,
    ) -> arrow_schema::Schema {
        if !table_step::block_pages_needs_extra_fields(include_origins, include_positions, evidence.is_empty()) {
            return schema;
        }
        let mut fields = schema.fields().to_vec();
        if include_origins { fields.push(Arc::new(rtdb_format::event::event_origin_field())); }
        if include_positions { fields.push(Arc::new(rtdb_format::event::event_position_field())); }
        fields.extend(evidence.into_iter().map(Arc::new));
        arrow_schema::Schema::new(fields)
    }

    fn block_page_sources(&self, recency: bool, schema: &arrow_schema::Schema) -> Option<Vec<&FundedBatch>> {
        let all_match = self.relation.iter().all(|(_, batch)| batch.schema_ref().as_ref() == schema);
        table_step::block_pages_reuse_sources(recency, all_match)
            .then(|| self.relation.iter().map(|(_, batch)| batch.funded()).collect())
    }

    pub fn block_pages(&self, memory: &Arc<MemoryBudget>) -> Result<BlockPages<'_>> {
        let _reservation = memory.reserve(ByteSum::of(self.relation.len()).times(64).plus(4096).get().ok_or_else(|| invalid("Invalid block page inventory size"))?)?;
        let include_origins = self.relation.iter().any(|(_, batch)| batch.view().has_origin_column());
        let redacted_leg = self.relation.iter().any(|(_, batch)| batch.view().has_redacted_leg());
        let all_recency = self.relation.iter().all(|(_, batch)| batch.schema_ref().field_with_name("_recency").is_ok());
        let recency = table_step::block_pages_use_recency(self.relation.is_empty(), all_recency);
        let (schema, schema_reservation) = rtdb_format::batch::owned_live_event_schema(&self.column_types, recency, redacted_leg, memory)?;
        // Run ends inside a PUT still go through the live index's plain union admission.
        if let Ok(op) = schema.field_with_name("op") && has_run_end(op.data_type()) {
            from_field(op)?;
        }
        let include_positions = self.relation.iter().any(|(_, batch)| batch.view().has_position_column());
        let schema = Self::extend_block_schema(schema, include_origins, include_positions, self.block_page_evidence_fields());
        let sources = self.block_page_sources(recency, &schema);
        let (schema, _schema_reservation) = match sources.as_ref().and_then(|batches| batches.first()) {
            Some(batch) => (Arc::clone(batch.schema()), None),
            None => (Arc::new(schema), Some(schema_reservation)),
        };
        Ok(BlockPages { table: self, sources, schema, include_origins, recency, redacted_leg, memory: Arc::clone(memory), _reservation, _schema_reservation })
    }
    /// The table's statistics, its column sketches hashed under `seed`.
    /// Whether this table holds an erase, whose subject's earlier rows a sketch over the table may have taken in.
    pub fn holds_erase(&self) -> Result<bool> {
        for batch in self.batches() {
            for row in 0..batch.len() {
                if batch.header(row)?.op == EventOp::Erase { return Ok(true); }
            }
        }
        Ok(false)
    }

    /// Whether an erase at `erase` can reach a version here. An erase of exact versions writes no event, so every version
    /// from before the erase counts.
    pub fn may_hold_erased_by(&self, erase: Version) -> Result<bool> {
        for batch in self.batches() {
            for row in 0..batch.len() {
                if reached(batch.header(row)?.version().transaction_version().0, erase.0) { return Ok(true); }
            }
        }
        Ok(false)
    }

    pub fn block_metadata(&self, seed: rtdb_storage_encoding::id::StatsSeed) -> Result<(TableMeta, Option<Arc<MemoryReservation>>)> {
        self.block_metadata_with_sketches(None, seed)
    }

    /// `seed` begins a fold; an extended `previous` keeps the seed it was begun with.
    pub fn block_metadata_with_sketches(&self, previous: Option<(&rtdb_format::hll::EventSketches, u32)>, seed: rtdb_storage_encoding::id::StatsSeed) -> Result<(TableMeta, Option<Arc<MemoryReservation>>)> {
        let (hlls, reservation) = if let Some((_, first)) = self.relation.first() {
            let budget = first.arrow_reservation().budget();
            let budget = budget.snapshot_budget().unwrap_or(budget);
            let sketches = match previous {
                Some((previous, rows)) => previous.extend(self.batches_from(rows).map(|(batch, start)| (batch.arrow(), start..batch.len())), budget)?,
                None => rtdb_format::hll::EventSketches::new(self.batches().map(|batch| (batch.arrow(), 0..batch.len())), budget, seed)?,
            };
            let (hlls, reservation) = sketches.into_columns();
            (hlls, Some(reservation))
        } else {
            (BTreeMap::new(), None)
        };
        let metadata = TableMeta { column_types: self.column_types.as_ref().clone(), declared_columns: self.declared_columns.as_ref().clone(), row_count: i64::from(self.row_count), hlls, sketches_dropped: None, sketched: rtdb_catalog::SketchGeneration::default() };
        Ok((metadata, reservation))
    }
}

impl IidReader for LiveTable {
    fn iid(&self, row: u32) -> Result<Iid> { self.header(row).map(|header| header.iid) }
}

/// A lookup reads the pending rows in arrival order, then searches the stored rows.
/// Each lookup keeps the last batch's headers and the index of its successor on the caller's stack.
struct PointIids<'a> {
    table: &'a LiveTable,
    batch: std::cell::Cell<(usize, u32, &'a [EventHeader])>,
}

impl<'a> PointIids<'a> {
    fn new(table: &'a LiveTable) -> Self {
        Self { table, batch: std::cell::Cell::new((0, 0, &[])) }
    }
}

impl IidReader for PointIids<'_> {
    #[inline]
    fn iid(&self, row: u32) -> Result<Iid> {
        let (next, first, headers) = self.batch.get();
        if let Some(offset) = row.checked_sub(first) {
            if let Some(header) = headers.get(offset as usize) {
                return Ok(header.iid);
            }
            if offset as usize == headers.len()
                && let Some((start, batch)) = self.table.relation.get(next)
                && *start == row
                && let Some(header) = batch.headers().first()
            {
                self.batch.set((next + 1, *start, batch.headers()));
                return Ok(header.iid);
            }
        }
        let (index, offset) = self.table.locate_row(row)?;
        let (start, batch) = self.table.relation.get(index).ok_or_else(|| invalid("Live table chunk is absent"))?;
        let headers = batch.headers();
        self.batch.set((index + 1, *start, headers));
        if let Some(header) = headers.get(offset as usize) {
            return Ok(header.iid);
        }
        batch.header(offset as usize).map(|header| header.iid)
    }
}

/// Starts include the packed tail, whose length may differ even when all preceding batches agree.
struct AppendDirectory<'a> {
    batches: Vec<&'a IndexBatch>,
    width: Option<std::num::NonZeroU32>,
}

impl<'a> AppendDirectory<'a> {
    fn new(table: &'a LiveTable) -> Self {
        let starts = table.relation.starts();
        let width = match starts {
            [0, width, ..] if starts.windows(2).all(|pair| matches!(pair, [a, b] if b.checked_sub(*a) == Some(*width))) => {
                std::num::NonZeroU32::new(*width)
            }
            _ => None,
        };
        Self { batches: table.batches().map(Arc::as_ref).collect(), width }
    }

    fn iid(&self, table: &LiveTable, row: u32) -> Result<Iid> {
        if let Some(width) = self.width
            && let Some(batch) = self.batches.get((row / width) as usize)
        {
            return batch.iid_at((row % width) as usize);
        }
        let (index, offset) = table.locate_row(row)?;
        self.batches.get(index).ok_or_else(|| invalid("Live table chunk is absent"))?.iid_at(offset as usize)
    }
}

/// Incoming batches name the new rows in write order, even after packing them into the old tail.
/// Merging a leaf can also visit many old rows. Only flatten the batch handles after
/// as many old probes as there are batches, so a short append pays no table-wide cost.
struct AppendIids<'a> {
    table: &'a LiveTable,
    first: u32,
    incoming: &'a [(u32, Arc<IndexBatch>)],
    remaining: std::cell::Cell<usize>,
    directory: std::cell::OnceCell<AppendDirectory<'a>>,
}

impl<'a> AppendIids<'a> {
    fn new(table: &'a LiveTable, first: u32, incoming: &'a [(u32, Arc<IndexBatch>)]) -> Self {
        Self {
            table, first, incoming,
            remaining: std::cell::Cell::new(table.relation.len()),
            directory: std::cell::OnceCell::new(),
        }
    }
}

impl IidReader for AppendIids<'_> {
    #[inline]
    fn iid(&self, row: u32) -> Result<Iid> {
        if let Some(offset) = row.checked_sub(self.first) {
            if let [(_, batch)] = self.incoming {
                return batch.iid_at(offset as usize);
            }
            let (index, offset) = crate::row_address::last_started_chunk(self.incoming, row)
                .ok_or_else(|| invalid("Live table row has no owning batch"))?;
            let (_, batch) = self.incoming.get(index).ok_or_else(|| invalid("Live table chunk is absent"))?;
            return batch.iid_at(offset as usize);
        }
        let remaining = self.remaining.get();
        if remaining > 0 {
            self.remaining.set(remaining - 1);
            let (index, offset) = self.table.locate_row(row)?;
            return self.table.chunk(index)?.iid_at(offset as usize);
        }
        self.directory.get_or_init(|| AppendDirectory::new(self.table)).iid(self.table, row)
    }
}

#[test]
fn trie_append_borrows_a_batch_directory_only_after_repeated_prefix_reads() -> Result<()> {
    let memory = MemoryBudget::new(1 << 20);
    let at = Timestamp(1);
    let batch = |first: u8, count: u8| {
        let events = (first..first + count).map(|id| StoredEvent {
            position: None, origin: None, entity_key: None, commit_position: 0,
            iid: Iid([id; 16]), system_from: at, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::DELETE,
        }).collect::<Vec<_>>();
        IndexBatch::copy_events(&events, &StructFields::new(), &memory)
    };
    let mut table = LiveTable::new(TableRef::new("public", "t"), TrieConfig::default());
    for (first, count) in [(0, 3), (3, 3), (6, 8)] {
        table = table.append(&TableWrite::new(StructFields::new(), Some(batch(first, count)?)), at)?;
    }
    let incoming = [(13, batch(13, 1)?)];
    let reader = AppendIids::new(&table, 13, &incoming);
    for _ in 0..10 { assert_eq!(reader.iid(13)?, Iid([13; 16])); }
    for row in [2, 5, 6] { assert_eq!(reader.iid(row)?, table.iid(row)?); }
    assert!(reader.directory.get().is_none());
    for row in 0..13 { assert_eq!(reader.iid(row)?, table.iid(row)?); }
    assert_eq!(reader.directory.get().and_then(|d| d.width).map(|w| w.get()), Some(3));
    assert!(reader.iid(14).is_err());

    let group = [(6, batch(6, 2)?), (8, batch(8, 1)?), (9, batch(9, 5)?)];
    let reader = AppendIids::new(&table, 6, &group);
    for row in [13, 6, 7, 8, 12, 9, 8, 6] { assert_eq!(reader.iid(row)?, table.iid(row)?); }
    assert!(reader.directory.get().is_none());
    assert_eq!(reader.remaining.get(), table.relation.len());
    assert!(reader.iid(14).is_err());
    for row in 0..6 { assert_eq!(reader.iid(row)?, table.iid(row)?); }
    assert!(reader.directory.get().is_some());
    Ok(())
}

#[test]
fn sparse_block_pages_interleave_only_the_batches_that_contribute_rows() -> Result<()> {
    use rtdb_storage_encoding::value::Value;

    let memory = MemoryBudget::new(8 << 20);
    let at = Timestamp(1);
    let mut table = LiveTable::new(TableRef::new("public", "t"), TrieConfig::default());
    let events = (0_u8..24).map(|id| StoredEvent {
        position: None, origin: None, entity_key: None, commit_position: 0,
        iid: Iid([id; 16]), system_from: at, valid_time: Interval::ALL, recency: None,
        operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(i64::from(id)))])),
    }).collect::<Vec<_>>();
    for pair in events.chunks(2) {
        let batch = IndexBatch::copy_events(pair, &StructFields::new(), &memory)?;
        table = table.append(&TableWrite::new(StructFields::new(), Some(batch)), at)?;
    }
    let pages = table.block_pages(&memory)?;
    let sources = pages.sources.as_deref().unwrap();
    assert_eq!(sources.len(), 12);
    let mut positions = [(11, 1), (1, 0), (11, 0), (5, 0)];
    let selected = BlockPages::page_sources(sources, &mut positions)?;
    assert_eq!(selected.len(), 3);
    assert_eq!(positions, [(2, 1), (0, 0), (2, 0), (1, 0)]);
    let actual = pages.copy(&[23, 2, 22, 10])?;
    let expected = [23, 2, 22, 10].map(|row| events[row].clone());
    let expected = IndexBatch::copy_events(&expected, &StructFields::new(), &memory)?;
    assert_eq!(actual.as_record_batch(), expected.arrow());
    assert!(pages.copy(&[23, 23]).is_err());
    assert!(pages.copy(&[24]).is_err());
    Ok(())
}

pub struct BlockPages<'a> {
    pub(super) table: &'a LiveTable,
    pub(super) sources: Option<Vec<&'a FundedBatch>>,
    pub(super) schema: SchemaRef,
    pub(super) include_origins: bool,
    pub(super) recency: bool,
    pub(super) redacted_leg: bool,
    pub(super) memory: Arc<MemoryBudget>,
    pub(super) _reservation: Arc<MemoryReservation>,
    pub(super) _schema_reservation: Option<Arc<MemoryReservation>>,
}

impl BlockPages<'_> {
    pub fn live_table(&self) -> &LiveTable { self.table }
    /// The captured layout every copied page has, which is also the layout of a table with no rows.
    pub fn schema(&self) -> &SchemaRef { &self.schema }

    /// The id of each of `rows`, and the bytes that it takes on a page.
    pub fn weighed(&self, rows: &[u32]) -> Result<(Vec<[u8; 16]>, Vec<usize>)> {
        rows.iter().map(|&row| {
            let (chunk, offset) = self.table.locate_row(row)?;
            let bytes = rtdb_format::page_limit::row_bytes(self.table.chunk(chunk)?.arrow(), offset as usize)?;
            Ok((self.table.iid(row)?.0, bytes))
        }).collect()
    }

    // Arrow inspects each input column even for a batch contributing no rows. Sort references to the
    // positions so a sparse leaf names only its contributing batches, in their original batch order.
    fn page_sources<'a>(sources: &[&'a FundedBatch], positions: &mut [(usize, usize)]) -> Result<Vec<&'a FundedBatch>> {
        let missing = || invalid("A selected live row has no owning batch");
        let mut by_source = positions.iter_mut().collect::<Vec<_>>();
        by_source.sort_unstable_by_key(|position| position.0);
        let mut selected = Vec::with_capacity(by_source.len());
        for (slot, group) in by_source.chunk_by_mut(|a, b| a.0 == b.0).enumerate() {
            let index = group.first().ok_or_else(missing)?.0;
            selected.push(*sources.get(index).ok_or_else(missing)?);
            for position in group { position.0 = slot; }
        }
        Ok(selected)
    }

    fn copy_from_sources(&self, sources: &[&FundedBatch], rows: &[u32]) -> Result<Option<FundedBatch>> {
        let sparse = !rows.is_empty() && rows.len() < sources.len();
        let per_row = if sparse { 32 + std::mem::size_of::<&FundedBatch>() } else { 32 };
        let bytes = ByteSum::of(rows.len()).times(per_row).plus(1024).get().ok_or_else(|| invalid("Invalid block row selection size"))?;
        let result = self.memory.reserve_owned(bytes).and_then(|_scratch| {
            let mut positions = rows.iter().map(|&row| {
                let (index, offset) = self.table.relation.last_started(row)
                    .ok_or_else(|| invalid("Live table row has no owning batch"))?;
                Ok((index, offset as usize))
            }).collect::<Result<Vec<_>>>()?;
            let selected = sparse.then(|| Self::page_sources(sources, &mut positions)).transpose()?;
            FundedBatch::interleave_distinct_rows(selected.as_deref().unwrap_or(sources), &positions, &self.memory)
        });
        match result {
            Ok(batch) => Ok(Some(batch)),
            Err(error) => match table_step::copy_error_fallback(error.is_memory_exhausted()) {
                table_step::CopyFallback::ExhaustedFallback => Ok(None),
                table_step::CopyFallback::PropagateError => Err(error),
            },
        }
    }

    fn copy_via_event_refs(&self, rows: &[u32]) -> Result<FundedBatch> {
        let mut bound = ByteSum::of(rows.len()).times(std::mem::size_of::<EventRef<'_>>()).plus(4096);
        for (name, ty) in self.table.column_types.iter() {
            bound = bound.plus(document_type_bytes(name, ty, None)?);
        }
        let _scratch = self.memory.reserve_owned(bound.get().ok_or_else(|| invalid("Page row allocation overflow"))?)?;
        let events = rows.iter().map(|&row| {
            let (chunk, offset) = self.table.locate_row(row)?;
            let batch = self.table.chunk(chunk)?;
            batch.view().event_ref(offset as usize, batch.put_field_types())
        }).collect::<Result<Vec<_>>>()?;
        let fields = Some(self.table.column_types.as_ref().clone());
        let batch = if self.redacted_leg {
            rtdb_format::batch::copy_compaction_batch(&events, fields, None, self.recency, true, None, &self.memory)?
        } else {
            owned_event_batch(&events, fields, true, &self.memory)?
        };
        let batch = if self.include_origins && batch.as_record_batch().column_by_name(rtdb_format::event::EVENT_ORIGIN_FIELD).is_none() {
            rtdb_format::batch::append_origins(&batch, std::iter::repeat_n(None, events.len()), &self.memory)?
        } else {
            batch
        };
        rtdb_format::batch::with_evidence_columns(batch, &self.schema, &self.memory)
    }

    /// Writes a leaf's distinct, ordered rows using the captured table layout.
    pub fn copy(&self, rows: &[u32]) -> Result<FundedBatch> {
        if let Some(sources) = &self.sources {
            if let Some(batch) = self.copy_from_sources(sources, rows)? { return Ok(batch); }
        } else {
            match self.copy_relayout(rows) {
                Ok(Some(batch)) => return Ok(batch),
                Ok(None) => (),
                Err(error) => match table_step::copy_error_fallback(error.is_memory_exhausted()) {
                    table_step::CopyFallback::ExhaustedFallback => (),
                    table_step::CopyFallback::PropagateError => return Err(error),
                },
            }
        }
        self.copy_via_event_refs(rows)
    }

    fn align_selected_chunks(
        &self,
        selected: BTreeMap<usize, Vec<usize>>,
        reservation: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<Option<(Vec<Vec<ArrayRef>>, BTreeMap<usize, usize>)>> {
        let mut aligned = Vec::with_capacity(selected.len());
        let mut slots = BTreeMap::new();
        for (chunk, rows) in selected {
            let input = self.table.chunk(chunk)?.arrow();
            let Some(columns) = self.align_chunk(input, &rows, reservation)? else { return Ok(None); };
            slots.insert(chunk, aligned.len());
            aligned.push(columns);
        }
        Ok(Some((aligned, slots)))
    }

    pub(super) fn copy_relayout(&self, rows: &[u32]) -> Result<Option<FundedBatch>> {
        if rows.is_empty() { return Ok(None); }
        let bound = ByteSum::of(rows.len()).times(96).plus(4096).get()
            .ok_or_else(|| invalid("Invalid block row selection size"))?;
        let _selection = self.memory.reserve_owned(bound)?;
        let mut selected = BTreeMap::<usize, Vec<usize>>::new();
        let mut positions = Vec::with_capacity(rows.len());
        for &row in rows {
            let (chunk, offset) = self.table.locate_row(row)?;
            selected.entry(chunk).or_default().push(offset as usize);
            positions.push((chunk, offset as usize));
        }
        let mut reservation = Vec::new();
        let Some((aligned, slots)) = self.align_selected_chunks(selected, &mut reservation)? else { return Ok(None); };
        let unaligned = || invalid("A selected live row has no aligned column");
        let positions = positions.into_iter()
            .map(|(chunk, row)| slots.get(&chunk).map(|slot| Some((*slot, row))).ok_or_else(unaligned)).collect::<Result<Vec<_>>>()?;
        let mut columns = Vec::with_capacity(self.schema.fields().len());
        for (index, field) in self.schema.fields().iter().enumerate() {
            let arrays = aligned.iter().map(|columns| columns.get(index).map(|column| column.as_ref()).ok_or_else(unaligned)).collect::<Result<Vec<_>>>()?;
            let column = if field.name() == "op" {
                self.copy_operations(field, &arrays, &positions)?
            } else {
                copy_block_column(field, &arrays, &positions, &self.memory)?
            };
            columns.push(column);
        }
        FundedBatch::from_columns(Arc::clone(&self.schema), columns, rows.len()).map(Some)
    }

    pub(super) fn copy_operations(
        &self, field: &Field, arrays: &[&dyn Array], positions: &[Option<(usize, usize)>],
    ) -> Result<FundedColumn> {
        let DataType::Union(legs, UnionMode::Dense) = field.data_type() else { return Err(invalid("Live operations must be a union")); };
        let ops = arrays.iter().map(|array| array.as_any().downcast_ref::<UnionArray>()
            .ok_or_else(|| invalid("Live operations must be a union"))).collect::<Result<Vec<_>>>()?;
        let credit = Credit::with_chunk(&self.memory, 0);
        let mut picks = vec![Vec::new(); legs.len()];
        let mut tags = FundedBufferBuilder::<i8>::with_capacity(&credit, positions.len())?;
        let mut offsets = FundedBufferBuilder::<i32>::with_capacity(&credit, positions.len())?;
        for &(source, row) in positions.iter().flatten() {
            let op = ops.get(source).ok_or_else(|| invalid("A selected live row has no source batch"))?;
            let tag = op.type_id(row);
            let (_, picked) = legs.iter().zip(&mut picks).find(|((candidate, _), _)| *candidate == tag)
                .ok_or_else(|| invalid("Live operations have an unknown leg"))?;
            tags.append(tag)?;
            offsets.append(i32::try_from(picked.len()).map_err(invalid)?)?;
            picked.push(Some((source, op.value_offset(row))));
        }
        let children = legs.iter().zip(picks).map(|((tag, field), picks)| {
            if field.data_type() == &DataType::Null {
                return FundedColumn::bufferless(Arc::new(NullArray::new(picks.len())));
            }
            let DataType::Struct(fields) = field.data_type() else { return Err(invalid("Live put must be a struct")); };
            let puts = ops.iter().map(|op| op.child(tag).as_any().downcast_ref::<StructArray>()
                .ok_or_else(|| invalid("Live put must be a struct"))).collect::<Result<Vec<_>>>()?;
            let columns = fields.iter().enumerate().map(|(index, field)| {
                let arrays = puts.iter().map(|put| put.column(index).as_ref()).collect::<Vec<_>>();
                copy_block_column(field, &arrays, &picks, &self.memory)
            }).collect::<Result<Vec<_>>>()?;
            FundedColumn::from_struct(fields.clone(), columns, None, picks.len())
        }).collect::<Result<Vec<_>>>()?;
        FundedColumn::from_union(legs.clone(), tags.finish_scalar(), Some(offsets.finish_scalar()), children)
    }

    fn is_optional_evidence_field(name: &str) -> bool {
        [
            rtdb_format::event::EVENT_ORIGIN_FIELD,
            rtdb_format::event::DELETE_UNITS_FIELD, rtdb_format::event::RETRY_HORIZON_FIELD,
        ].contains(&name)
    }

    fn align_chunk_field(
        &self,
        input: &RecordBatch,
        field: &Field,
        selected: &[usize],
        scratch: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<Option<ArrayRef>> {
        let source = input.schema_ref().column_with_name(field.name());
        let same_field = source.is_some_and(|(_, src)| src == field);
        let action = table_step::align_field_action(
            source.is_some(),
            same_field,
            field.name() == "op",
            Self::is_optional_evidence_field(field.name()),
        );
        match action {
            table_step::AlignFieldAction::ReuseColumn => Ok(source.map(|(index, _)| Arc::clone(input.column(index)))),
            table_step::AlignFieldAction::AlignOp => {
                let Some((index, src)) = source else { return Ok(None); };
                self.align_operations(src, input.column(index), field, selected, scratch)
            }
            table_step::AlignFieldAction::SynthesizeNull => {
                let bytes = ByteSum::of(input.num_rows()).times(64).plus(1024).get()
                    .ok_or_else(|| invalid("Page row allocation overflow"))?;
                scratch.push(self.memory.reserve(bytes)?);
                Ok(Some(arrow_array::new_null_array(field.data_type(), input.num_rows())))
            }
            table_step::AlignFieldAction::Unsupported => Ok(None),
        }
    }

    pub(super) fn align_chunk(
        &self, input: &RecordBatch, selected: &[usize], scratch: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<Option<Vec<ArrayRef>>> {
        if input.schema_ref().fields().iter().any(|field| self.schema.index_of(field.name()).is_err()) {
            return Ok(None);
        }
        let mut columns = Vec::with_capacity(self.schema.fields().len());
        for field in self.schema.fields() {
            let Some(array) = self.align_chunk_field(input, field, selected, scratch)? else { return Ok(None); };
            columns.push(array);
        }
        Ok(Some(columns))
    }

    fn build_tag_remap(
        source_legs: &arrow_schema::UnionFields,
        target_legs: &arrow_schema::UnionFields,
    ) -> Result<Option<([i8; 128], bool)>> {
        let unknown_tag = || invalid("Live operations have an unknown leg");
        let mut target_tags = [0; 128];
        let mut remap = false;
        for (source_tag, field) in source_legs.iter() {
            let Some((target_tag, _)) = target_legs.iter().find(|(_, target)| target.name() == field.name()) else { return Ok(None); };
            *target_tags.get_mut(source_tag as usize).ok_or_else(unknown_tag)? = target_tag;
            remap |= source_tag != target_tag;
        }
        Ok(Some((target_tags, remap)))
    }

    fn put_leg_blocked(
        ops: &UnionArray,
        source_tag: i8,
        source: &Field,
        source_array: &ArrayRef,
        target: &Field,
        selected: &[usize],
        remap: bool,
    ) -> bool {
        let uncopyable = selected.iter().any(|&row| ops.type_id(row) == source_tag
            && !rtdb_format::batch::can_copy_put_cell(source, source_array.as_ref(), ops.value_offset(row)));
        table_step::put_leg_copy_blocked(remap, source == target, has_run_end(target.data_type()), source_array.null_count(), uncopyable)
    }

    fn relayout_child_array(
        &self,
        source_array: &ArrayRef,
        source: &Field,
        target: &Field,
        scratch: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<Option<ArrayRef>> {
        let Ok(bound) = event_relayout_bound(source_array.as_ref(), source, target) else { return Ok(None); };
        scratch.push(self.memory.reserve(bound)?);
        let Ok((field, aligned)) = relayout_event_column(Arc::clone(source_array), source, target) else { return Ok(None); };
        Ok((field == *target).then_some(aligned))
    }

    fn align_operation_child(
        &self,
        source_legs: &arrow_schema::UnionFields,
        ops: &UnionArray,
        target: &Field,
        selected: &[usize],
        remap: bool,
        scratch: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<Option<ArrayRef>> {
        let Some((source_tag, source)) = source_legs.iter().find(|(_, source)| source.name() == target.name()) else {
            return Ok(Some(arrow_array::new_empty_array(target.data_type())));
        };
        let source_array = ops.child(source_tag);
        if target.name() == "put" && Self::put_leg_blocked(ops, source_tag, source, source_array, target, selected, remap) {
            return Ok(None);
        }
        if source.as_ref() == target {
            return Ok(Some(Arc::clone(source_array)));
        }
        self.relayout_child_array(source_array, source, target, scratch)
    }

    pub(super) fn align_operations(
        &self, source: &Field, array: &ArrayRef, target: &Field, selected: &[usize],
        scratch: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<Option<ArrayRef>> {
        let DataType::Union(source_legs, UnionMode::Dense) = source.data_type() else { return Ok(None); };
        let DataType::Union(target_legs, UnionMode::Dense) = target.data_type() else { return Ok(None); };
        let Some((target_tags, remap)) = Self::build_tag_remap(source_legs, target_legs)? else { return Ok(None); };
        let ops = array.as_any().downcast_ref::<UnionArray>().ok_or_else(|| invalid("Live operations must be a union"))?;
        let mut children = Vec::with_capacity(target_legs.len());
        for (_, target) in target_legs.iter() {
            let Some(child) = self.align_operation_child(source_legs, ops, target, selected, remap, scratch)? else { return Ok(None); };
            children.push(child);
        }
        let unknown_tag = || invalid("Live operations have an unknown leg");
        let tags = if remap {
            let bytes = ByteSum::of(ops.len()).plus(1024).get().ok_or_else(|| invalid("Page operation allocation overflow"))?;
            scratch.push(self.memory.reserve(bytes)?);
            ops.type_ids().iter().map(|&tag| target_tags.get(tag as usize).copied().ok_or_else(unknown_tag)).collect::<Result<Vec<_>>>()?.into()
        } else {
            ops.type_ids().clone()
        };
        let array = UnionArray::try_new(target_legs.clone(), tags, ops.offsets().cloned(), children).map_err(invalid)?;
        Ok(Some(Arc::new(array)))
    }
}

pub(super) fn copy_block_column(
    field: &Field, arrays: &[&dyn Array], positions: &[Option<(usize, usize)>], memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let mut bound = ByteSum::of(4096);
    for &(source, row) in positions.iter().flatten() {
        let array = arrays.get(source).ok_or_else(|| invalid("A selected live row has no source batch"))?;
        bound = bound.with(ByteSum::of(estimate_event_copy_cell_bytes(field, *array, row)?).times(4));
    }
    let mut charge = memory.reserve(bound.get().ok_or_else(|| invalid("Page row allocation overflow"))?)?;
    let built = copy_event_cells(arrays, positions)?;
    let retained = built.get_array_memory_size();
    let grant = Arc::get_mut(&mut charge).ok_or_else(|| invalid("A page row reservation is shared before its column is built"))?;
    grant.settle_to(retained)?;
    FundedColumn::admit_transport(built, charge, None)
}

pub(super) fn has_run_end(data_type: &DataType) -> bool {
    match data_type {
        DataType::RunEndEncoded(..) => true,
        DataType::Union(fields, _) => fields.iter().any(|(_, field)| has_run_end(field.data_type())),
        DataType::Struct(fields) => fields.iter().any(|field| has_run_end(field.data_type())),
        DataType::List(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _) => has_run_end(field.data_type()),
        _ => false,
    }
}
