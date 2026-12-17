use super::*;

/// What one staged write at `position` changed, as a read set fetched below it sees: per table, the entities it wrote,
/// each with the `_id` key bytes of its put. A table the write names without rows, or whose ids have no byte order, it
/// may have changed anywhere; a write that changes a table's schema (renews it or changes a side index) may have
/// changed every read ([`ReadFootprint::everything`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadFootprint {
    pub(super) position: u64,
    pub(super) tables: Option<BTreeMap<TableRef, TableTouch>>,
}

/// One table's part of a [`ReadFootprint`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct TableTouch {
    /// The write may have changed any row of the table.
    pub(super) whole: bool,
    /// The write included a put whose `_id` has no byte order, so range/seek reads may be affected while `rows` remains exact for point reads.
    pub(super) whole_ranges: bool,
    /// Each entity written, with the `_id` key bytes its put carried.
    pub(super) rows: BTreeMap<Iid, Option<Vec<u8>>>,
}

impl ReadFootprint {
    /// The footprint of `write`, staged at `position`.
    pub fn of(position: u64, write: &crate::live::StagedWrite) -> Result<Self> {
        if !write.index_changes().is_empty() || write.renews_tables() {
            return Ok(Self::everything(position));
        }
        let identity = ["_id".to_owned()];
        let mut tables = BTreeMap::new();
        for (table, staged) in write.tables() {
            let touch: &mut TableTouch = tables.entry(table.clone()).or_default();
            let Some(batch) = staged.batch() else {
                touch.whole = true;
                continue;
            };
            for row in 0..batch.len() {
                let event = batch.view().read_event_with_put_columns(row, Some(&identity))?;
                let key = match &event.operation {
                    StoredOperation::Put(cells) => match cells.get("_id") {
                        Some(id) => match key_bytes(id) {
                            Some(key) => Some(key.to_vec()),
                            None => {
                                touch.whole_ranges = true;
                                None
                            }
                        },
                        None => None,
                    },
                    StoredOperation::Delete(_) | StoredOperation::Erase | StoredOperation::Redacted => None,
                };
                let kept = touch.rows.entry(event.iid).or_default();
                if kept.is_none() { *kept = key; }
            }
        }
        Ok(Self { position, tables: Some(tables) })
    }

    /// A write at `position` that may have changed every read.
    pub fn everything(position: u64) -> Self { Self { position, tables: None } }

    /// The position the write was staged at.
    pub fn position(&self) -> u64 { self.position }

    /// Rebinds this footprint to `position` when order-rebinding a write whose row identities did not change.
    pub fn rebind_position(&mut self, position: u64) { self.position = position; }

    /// Replaces the tracked row keys of `table` after an order rebind changed that table's `_id` / `iid` values.
    pub fn rebind_table_rows(&mut self, table: &TableRef, rows: BTreeMap<Iid, Option<Vec<u8>>>) {
        if let Some(tables) = &mut self.tables
            && let Some(touch) = tables.get_mut(table)
        {
            touch.rows = rows;
        }
    }

    pub(super) fn table(&self, table: &TableRef) -> Option<Option<&TableTouch>> {
        self.tables.as_ref().map(|tables| tables.get(table))
    }

    /// Whether the write may have changed the entity `iid` of `table`.
    pub(super) fn meets_row(&self, table: &TableRef, iid: Iid) -> bool {
        match self.table(table) {
            None => true,
            Some(None) => false,
            Some(Some(touch)) => touch.whole || touch.rows.contains_key(&iid),
        }
    }

    /// Whether the write may have changed which rows of `table` a key range `[lo, hi)` holds, or any of `held`.
    pub(super) fn meets_range(&self, table: &TableRef, lo: &[u8], hi: &[u8], held: &[(Vec<u8>, Vec<StoredEvent>)]) -> bool {
        let touch = match self.table(table) {
            None => return true,
            Some(None) => return false,
            Some(Some(touch)) => touch,
        };
        let within = |key: &[u8]| key >= lo && (hi.is_empty() || key < hi);
        touch.whole
            || touch.whole_ranges
            || touch.rows.values().any(|key| key.as_deref().is_some_and(within))
            || held.iter().any(|(_, events)| events.iter().any(|event| touch.rows.contains_key(&event.iid)))
    }

    /// Whether the write wrote any row of `table`.
    pub(super) fn meets_table(&self, table: &TableRef) -> bool {
        match self.table(table) {
            None => true,
            Some(None) => false,
            Some(Some(touch)) => touch.whole || touch.whole_ranges || !touch.rows.is_empty(),
        }
    }
}

impl ReadSet {
    /// The keys of this set, fetched at the speculative head of `snapshot` (the position its cut ends at), that a write
    /// staged above it may have changed: `written` is the footprint of every write staged in `(snapshot, head]`, in
    /// position order. A point is changed by a write of its entity, a range or seek (every retained version of the
    /// entities in its bounds) by a put whose `_id` key lies in its bounds or a write of an entity it holds, a count by
    /// any row of its table, and a batch or cut time above `snapshot` by any write at all. A receipt, and a count taken
    /// at the cut's own time, are read at that time, which every later write advances, so any write changes them.
    pub fn touched(&self, snapshot: u64, written: &[&ReadFootprint]) -> BTreeSet<ReadKey> {
        let mut touched = BTreeSet::new();
        if written.is_empty() {
            return touched;
        }
        for ((table, iid), _) in &self.points {
            if written.iter().any(|write| write.meets_row(table, *iid)) {
                touched.insert(ReadKey::Point { table: table.clone(), iid: *iid });
            }
        }
        for ((table, lo, hi), held) in &self.ranges {
            if written.iter().any(|write| write.meets_range(table, lo, hi, held)) {
                touched.insert(ReadKey::Range { table: table.clone(), lo: lo.clone(), hi: hi.clone() });
            }
        }
        for ((table, lo, hi), held) in &self.seeks {
            if written.iter().any(|write| write.meets_range(table, lo, hi, held)) {
                touched.insert(ReadKey::Seek { table: table.clone(), lo: lo.clone(), hi: hi.clone() });
            }
        }
        for (table, range) in self.counts.keys().chain(self.clearance.keys()).chain(self.clearance_seeds.keys()) {
            if range.valid_at().is_none() || written.iter().any(|write| write.meets_table(table)) {
                touched.insert(ReadKey::Count { table: table.clone(), range: range.clone() });
            }
        }
        for (table, identity, generation) in self.coverages.keys() {
            if written.iter().any(|write| write.meets_table(table)) {
                touched.insert(ReadKey::Coverage { table: table.clone(), identity: *identity, generation: *generation });
            }
        }
        for (anchor, namespace, key) in self.receipts.keys() {
            touched.insert(ReadKey::Receipt { anchor: *anchor, namespace: *namespace, key: key.clone() });
        }
        // An attach a staged write folded changes an anchor or a marker its footprint does not name: any write changes them.
        for unit in self.anchors.keys() {
            touched.insert(ReadKey::Anchor { unit: *unit });
        }
        for (unit, cell) in self.markers.keys() {
            touched.insert(ReadKey::Marker { unit: *unit, cell: *cell });
        }
        for (point, carrier) in self.binding_premises.keys() {
            touched.insert(ReadKey::BindingPremise { point: *point, carrier: *carrier });
        }
        for pos in self.batch_times.keys().filter(|pos| **pos > snapshot) {
            touched.insert(ReadKey::BatchTime { pos: *pos });
        }
        for pos in self.cut_times.keys().filter(|pos| **pos > snapshot) {
            touched.insert(ReadKey::CutTime { pos: *pos });
        }
        touched
    }

    /// Zero-allocation check for the preresolved fast path.
    /// Returns `None` if any non-receipt read (or any other receipt) was touched by `written`.
    /// Returns `Some(false)` if nothing was touched, or `Some(true)` if only the single receipt
    /// `(anchor, namespace, key)` was touched.
    pub fn only_receipt_touched<'a, I>(
        &self,
        snapshot: u64,
        written: I,
        anchor: rtdb_value::id::Place,
        namespace: Option<[u8; 32]>,
        key: &[u8],
    ) -> Option<bool>
    where
        I: IntoIterator<Item = &'a ReadFootprint> + Clone,
    {
        if written.clone().into_iter().next().is_none() {
            return Some(false);
        }
        if !self.anchors.is_empty()
            || !self.markers.is_empty()
            || !self.binding_premises.is_empty()
            || self.batch_times.keys().any(|pos| *pos > snapshot)
            || self.cut_times.keys().any(|pos| *pos > snapshot)
        {
            return None;
        }
        let receipt_touched = match self.receipts.len() {
            0 => false,
            1 => {
                let ((a, ns, k), _) = self.receipts.iter().next().expect("checked len == 1");
                if *a != anchor || *ns != namespace || k.as_slice() != key {
                    return None;
                }
                true
            }
            _ => return None,
        };
        if self.counts.keys().chain(self.clearance.keys()).chain(self.clearance_seeds.keys())
            .any(|(table, range)| range.valid_at().is_none() || written.clone().into_iter().any(|write| write.meets_table(table)))
        {
            return None;
        }
        if self.coverages.keys().any(|(table, _, _)| written.clone().into_iter().any(|write| write.meets_table(table))) {
            return None;
        }
        if self.points.keys().any(|(table, iid)| written.clone().into_iter().any(|write| write.meets_row(table, *iid))) {
            return None;
        }
        if self.ranges.iter().any(|((table, lo, hi), held)| written.clone().into_iter().any(|write| write.meets_range(table, lo, hi, held))) {
            return None;
        }
        if self.seeks.iter().any(|((table, lo, hi), held)| written.clone().into_iter().any(|write| write.meets_range(table, lo, hi, held))) {
            return None;
        }
        Some(receipt_touched)
    }

    /// Advances the visibility instant of the sole prefetched receipt `(anchor, namespace, key)` in place
    /// when no intervening write touched its row. Returns `true` iff the receipt exists and remains absent.
    pub fn advance_untouched_receipt(
        &mut self,
        anchor: rtdb_value::id::Place,
        namespace: Option<[u8; 32]>,
        key: &[u8],
        at: Cut,
    ) -> bool {
        if self.receipts.len() != 1 {
            return false;
        }
        let Some(((a, ns, k), receipt)) = self.receipts.iter_mut().next() else {
            return false;
        };
        if *a != anchor || *ns != namespace || k.as_slice() != key {
            return false;
        }
        receipt.at = at.system_time;
        receipt.visible().is_none()
    }

    /// Brings a prefetched set forward over the ordered decisions above it, including decisions already acknowledged.
    /// The caller reads residuals at the new head: counts retain no per-row evidence, a newly nominated identity
    /// can have older tombstones without a put in the range, and catalog changes can replace the selected history.
    pub fn bring_forward(
        &mut self, touched: BTreeSet<ReadKey>, staged: &[&crate::live::StagedWrite], at: Cut,
        erasures: &rtdb_fold_core::erasure::LineageErasures, admission: &mut Admission,
    ) -> Result<BTreeSet<ReadKey>> {
        if staged.iter().any(|write| !write.index_changes().is_empty() || write.renews_tables()) {
            return Ok(touched);
        }
        let named: BTreeSet<TableRef> = touched.iter().filter_map(|key| match key {
            ReadKey::Point { table, .. } | ReadKey::Range { table, .. } | ReadKey::Seek { table, .. } => Some(table.clone()),
            ReadKey::Receipt { .. } => Some(receipts_table()),
            ReadKey::Count { .. } | ReadKey::Coverage { .. } | ReadKey::BatchTime { .. } | ReadKey::CutTime { .. }
            | ReadKey::Anchor { .. } | ReadKey::Marker { .. } | ReadKey::BindingPremise { .. } => None,
        }).collect();
        let mut events = BTreeMap::<TableRef, Option<Vec<StoredEvent>>>::new();
        for table in named {
            let mut held = Some(Vec::new());
            for write in staged {
                let Some(written) = write.tables().get(&table) else { continue };
                let (Some(batch), Some(kept)) = (written.batch(), held.as_mut()) else {
                    held = None;
                    break;
                };
                for row in 0..batch.len() {
                    if let Some(event) = masked_stored_event(erasures, &table, batch.view().read_event_with_put_columns(row, None)?) {
                        kept.push(event);
                    }
                }
            }
            events.insert(table, held);
        }
        let mut charge = Charge { admission, bytes: 0 };
        let mut residual = BTreeSet::new();
        for key in touched {
            match &key {
                ReadKey::Point { table, iid } => {
                    let (Some(Some(written)), Some(history)) = (events.get(table), self.points.get_mut(&(table.clone(), *iid))) else {
                        residual.insert(key);
                        continue;
                    };
                    for event in written.iter().filter(|event| event.iid == *iid) {
                        charge.event(event)?;
                        history.push(event.clone());
                    }
                    newest_first(history);
                }
                ReadKey::Range { table, lo, hi } | ReadKey::Seek { table, lo, hi } => {
                    let is_seek = matches!(&key, ReadKey::Seek { .. });
                    let entries = if is_seek { &mut self.seeks } else { &mut self.ranges };
                    let (Some(Some(written)), Some(entries)) = (events.get(table), entries.get_mut(&(table.clone(), lo.clone(), hi.clone()))) else {
                        residual.insert(key);
                        continue;
                    };
                    if !bring_forward_range(entries, written, &self.points, table, lo, hi, is_seek, &mut charge)? {
                        residual.insert(key);
                    }
                }
                ReadKey::Receipt { anchor, namespace, key: receipt_key } => {
                    let (Some(Some(written)), Some(receipt)) =
                        (events.get(&receipts_table()), self.receipts.get_mut(&(*anchor, *namespace, receipt_key.clone())))
                    else {
                        residual.insert(key);
                        continue;
                    };
                    for event in written.iter().filter(|event| event.iid == receipt.iid) {
                        charge.event(event)?;
                        receipt.events.push(event.clone());
                    }
                    newest_first(&mut receipt.events);
                    receipt.at = at.system_time;
                }
                ReadKey::BatchTime { pos } | ReadKey::CutTime { pos } => {
                    let times = if matches!(&key, ReadKey::BatchTime { .. }) { &mut self.batch_times } else { &mut self.cut_times };
                    if let Some(time) = times.get_mut(pos) {
                        *time = staged.iter().rev().map(|write| write.tx_key())
                            .find(|batch| u64::try_from(batch.tx_id.0).is_ok_and(|position| position <= *pos))
                            .map(|batch| batch.system_time).or(*time);
                    } else {
                        residual.insert(key);
                    }
                }
                // A write may add a segment or a file: the section is read again at the new head.
                ReadKey::Count { .. } => {
                    residual.insert(key);
                }
                ReadKey::Coverage { .. } => {
                    residual.insert(key);
                }
                // The owner's fold state at the new head: read again (SHARD-v2 §5.1).
                ReadKey::Anchor { .. } | ReadKey::Marker { .. } | ReadKey::BindingPremise { .. } => {
                    residual.insert(key);
                }
            }
        }
        self.bytes = self.bytes.saturating_add(charge.bytes);
        Ok(residual)
    }

    /// This set brought forward to `at`, the cut of a later speculative head: `fresh` holds every key of
    /// [`Self::touched`] read again at `at`. Coverage must be read again at the new cut even if no staged row
    /// touched the table, since its owners and section catalog are evidence of that decision basis.
    pub fn rebase(mut self, at: Cut, fresh: ReadSet) -> Result<Self> {
        if fresh.cut != at {
            return Err(Anomaly::from_code(crate::errors::READ_SET_CUT, "A rebased read set's touched keys were read at another cut"));
        }
        if self.cut != at {
            self.coverages.clear();
            self.settled_deadlines.clear();
            self.reaction_keys = None;
            self.reaction_layouts.clear();
        }
        self.cut = at;
        self.merge(fresh)?;
        Ok(self)
    }

    /// Rebase within a single speculative generation where no reaction enrollment changed.
    pub fn rebase_same_reactions(mut self, at: Cut, fresh: ReadSet) -> Result<Self> {
        let reactions = self.reaction_keys.take();
        let mut rebased = self.rebase(at, fresh)?;
        if rebased.reaction_keys.is_none() {
            rebased.reaction_keys = reactions;
        }
        Ok(rebased)
    }
}

/// Adds retained events to existing nominations, plus newly nominated entities whose base point history was prefetched.
pub(super) fn bring_forward_range(
    entries: &mut RangeEntries, written: &[StoredEvent], points: &BTreeMap<(TableRef, Iid), Vec<StoredEvent>>,
    table: &TableRef, lo: &[u8], hi: &[u8], is_seek: bool, charge: &mut Charge<'_>,
) -> Result<bool> {
    let held: BTreeSet<_> = entries.iter().filter_map(|(_, history)| history.first().map(|event| event.iid)).collect();
    let mut enters = BTreeMap::new();
    let range = is_seek.then(|| byte_range(lo, hi)).transpose()?;
    for event in written {
        if held.contains(&event.iid) || enters.contains_key(&event.iid) { continue; }
        let StoredOperation::Put(cells) = &event.operation else { continue; };
        let Some(id) = cells.get("_id") else { continue; };
        let nomination = if let Some(range) = &range {
            let seek = KeySeek { range, reverse: false, wanted: None };
            seek.nominee(table, id, event.iid)?.map(|(key, _)| EntityId::from_handle_bytes(&key).map(id_bytes)).transpose()?
        } else {
            match key_bytes(id) {
                Some(key) if key >= lo && (hi.is_empty() || key < hi) => Some(key.to_vec()),
                Some(_) => None,
                None if lo.is_empty() && hi.is_empty() => Some(event.iid.0.to_vec()),
                None => return Err(unordered_id(table)),
            }
        };
        let Some(key) = nomination else { continue; };
        // Points precede ranges and seeks in ReadKey order. A held point already includes this suffix.
        let Some(history) = points.get(&(table.clone(), event.iid)) else { return Ok(false); };
        enters.insert(event.iid, (key, history));
    }
    for (_, history) in entries.iter_mut() {
        let Some(iid) = history.first().map(|event| event.iid) else { continue; };
        for event in written.iter().filter(|event| event.iid == iid) {
            charge.event(event)?;
            history.push(event.clone());
        }
        newest_first(history);
    }
    for (_, (key, history)) in enters {
        for event in history {
            charge.event(event)?;
        }
        entries.push((key, history.clone()));
    }
    entries.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(true)
}
