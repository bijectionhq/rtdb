use super::*;
use rtdb_storage_encoding::{id::{Place, RowIids}, row_key::{row_prefix_range, split_key}};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod spans;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window;
pub use window::FeedWindow;
use window::{Fallen, Part, fallen};
#[path = "feed_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feed_step;
use feed_step::{self as step, Addressed};

impl FeedWindow {
    const ALL: Self = Self { since: 0, through: u64::MAX };

    /// Whether a commit of the window may have written a version at `position`.
    pub(super) fn tells(self, position: Option<rtdb_storage_encoding::time::EventPosition>) -> bool {
        self.part(position.and_then(|position| u64::try_from(position.transaction.0).ok()), false) == Part::Told
    }
}

/// How many older versions a row may gather before the ones that no longer stand are let go.
const OLDER_VERSIONS: usize = 16;

/// The versions of one row as its sources give them, in any order. A row that every commit writes again has a history without
/// bound, and only a part of it is held at any time.
#[derive(Default)]
struct RowHistory {
    told: Vec<StoredEvent>,
    older: Vec<StoredEvent>,
    /// A put that the page leaves. It names the row where no version held does.
    named: Option<StoredEvent>,
    /// An older put that the reader of labels could read. He is told of a later erase of the row.
    read: Option<StoredEvent>,
    /// The puts and named redactions that the sources gave.
    puts: usize,
    /// How many older versions the last count left standing.
    standing: usize,
}

/// Whether a reader of labels reads a put, by the rule in force when it was written.
pub type ReadsPut<'a> = &'a (dyn Fn(&StoredEvent) -> bool + Send + Sync);

/// The rows that a page reads.
pub struct PageRows<'a> {
    /// The rows that the owner's postings name as changed in the window. None where it signed none for the window.
    pub signed: Option<&'a BTreeSet<Iid>>,
    /// The signed rows that are read only if `selects` takes their key.
    pub asked: &'a BTreeSet<Iid>,
    pub selects: &'a (dyn Fn(&[u8]) -> bool + Send + Sync),
    /// The rows that an erase after the start of the window named. They are read whatever their key is.
    pub erased: &'a BTreeSet<Iid>,
}

/// The rows whose keys are looked up in one pass over the files.
const KEYS_AT_ONCE: usize = 64;

/// What a page needs of each row's history.
#[derive(Clone, Copy, Default)]
struct Needs<'a> {
    window: Option<FeedWindow>,
    reads: Option<ReadsPut<'a>>,
}

/// Project a put only when asked for its key. Counting a version never decodes its cells.
fn row_name<'a, P>(
    event: &'a StoredEvent, put: impl FnOnce(&'a rtdb_storage_encoding::ordered::StructFields<Value>) -> P,
) -> step::RowName<P, &'a [u8]> {
    match &event.operation {
        StoredOperation::Put(cells) => step::RowName::Put(put(cells)),
        StoredOperation::Redacted => step::RowName::Redacted(event.entity_key.as_deref()),
        StoredOperation::Delete(_) | StoredOperation::Erase => step::RowName::Unnamed,
    }
}

/// A put must supply its binary key. A redaction can lack one if its image is gone.
fn named_key(event: &StoredEvent) -> Result<Option<&[u8]>> {
    let source = row_name(event, |cells| match cells.get("_id") {
        Some(Value::Binary(key) | Value::FixedSizeBinary(key)) => Some(key.as_slice()),
        _ => None,
    });
    step::resolved_name(source).map_err(|()| inconsistent_key())
}

fn names(event: &StoredEvent) -> bool {
    step::names_version(row_name(event, |_| ()))
}

/// The position of the commit that wrote a version, where the version records one.
fn recorded_at(event: &StoredEvent) -> Option<u64> {
    step::position_of(
        rtdb_format::event::written_basis(event).map(rtdb_storage_encoding::coord::Cut::position),
        event.position.and_then(|position| u64::try_from(position.transaction.0).ok()),
    )
}

impl RowHistory {
    fn take(&mut self, needs: Needs<'_>, event: StoredEvent, charge: &mut Charge<'_>, pool: &BufferPool) -> Result<()> {
        if names(&event) { self.puts = step::one_more(self.puts).ok_or_else(inconsistent_key)?; }
        let at = recorded_at(&event);
        let part = needs.window.map_or(Part::Told, |window| window.part(at, matches!(event.operation, StoredOperation::Erase)));
        if step::passes_over(part == Part::Newer, self.named.is_some(), names(&event)) { return Ok(()); }
        charge.hold(feed_event_bytes(&event)?)?;
        match part {
            Part::Told => push_charged(&mut self.told, event, charge),
            Part::Newer => { self.named = Some(event); Ok(()) }
            Part::Older => self.take_older(needs, event, charge, pool),
        }
    }

    fn take_older(&mut self, needs: Needs<'_>, event: StoredEvent, charge: &mut Charge<'_>, pool: &BufferPool) -> Result<()> {
        push_charged(&mut self.older, event, charge)?;
        if step::settles(self.older.len(), OLDER_VERSIONS, self.standing) { self.settle(needs, charge, pool)?; }
        Ok(())
    }

    /// Lets the older versions go that no longer stand at the start of the window.
    fn settle(&mut self, needs: Needs<'_>, charge: &mut Charge<'_>, pool: &BufferPool) -> Result<()> {
        newest_first(&mut self.older);
        self.standing = visible::believed(&self.older, Timestamp::MIN).len();
        while self.older.len() > self.standing {
            let Some(event) = self.older.pop() else { break };
            let reads = self.read.is_none() && needs.reads.is_some_and(|reads| reads(&event));
            match fallen(self.read.is_some(), reads, self.named.is_some(), names(&event)) {
                Fallen::Read => self.read = Some(event),
                Fallen::Named => self.named = Some(event),
                Fallen::Gone => let_go(event, charge, pool)?,
            }
        }
        Ok(())
    }

    /// The versions held, newest first, with the number of puts that the sources gave.
    fn finish(mut self, needs: Needs<'_>, charge: &mut Charge<'_>, pool: &BufferPool) -> Result<(Vec<StoredEvent>, usize)> {
        self.settle(needs, charge, pool)?;
        for event in std::mem::take(&mut self.older).into_iter().chain(self.read.take()) { push_charged(&mut self.told, event, charge)?; }
        if let Some(event) = self.named.take() {
            match fallen(true, false, self.told.iter().any(names), true) {
                Fallen::Read | Fallen::Named => push_charged(&mut self.told, event, charge)?,
                Fallen::Gone => let_go(event, charge, pool)?,
            }
        }
        newest_first(&mut self.told);
        Ok((self.told, self.puts))
    }
}

/// Adds an event whose own bytes are held, and holds the room that the list grows by.
fn push_charged(events: &mut Vec<StoredEvent>, event: StoredEvent, charge: &mut Charge<'_>) -> Result<()> {
    let more = step::grows_by(events.len(), events.capacity());
    if more > 0 {
        charge.hold(more.saturating_mul(size_of::<StoredEvent>()))?;
        events.reserve_exact(more);
    }
    events.push(event);
    Ok(())
}

fn let_go(event: StoredEvent, charge: &mut Charge<'_>, pool: &BufferPool) -> Result<()> {
    let bytes = feed_event_bytes(&event)?;
    drop(event);
    pool.record_discarded_history(bytes);
    charge.bytes = step::left_after(charge.bytes, bytes);
    charge.admission.release(bytes as u64);
    Ok(())
}

/// One captured typed table. The admission keeps only the completed history on success.
pub struct FeedReader<'a> {
    reader: Reader<'a>,
    table: &'a TableRef,
    charge: Charge<'a>,
    columns: Option<Vec<String>>,
    identity: Vec<String>,
    needs: Needs<'a>,
    _projection: Arc<MemoryReservation>,
}

impl Drop for FeedReader<'_> {
    fn drop(&mut self) {
        if self.charge.bytes != 0 {
            self.reader.storage.record_discarded_history(self.charge.bytes);
            self.charge.admission.release(self.charge.bytes as u64);
        }
    }
}

struct FeedSources {
    cold: Vec<CatalogTrie>,
    _scratch: Arc<MemoryReservation>,
}

fn missing_source() -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_PAGE, "The captured feed lacks its retained table source")
}

impl<'a> FeedReader<'a> {
    pub async fn open(
        head: &crate::HeadState, storage: &'a Arc<BufferPool>, table: &'a TableRef, admission: &'a mut Admission,
        requested: Option<&BTreeSet<String>>,
    ) -> Result<Self> {
        // Reopen the authoritative warm leaf even on a resident hit so neither pass can silently lose its closed files.
        let resident;
        let head = if head.catalog().flushed(table).is_some() {
            resident = head.make_resident(std::slice::from_ref(table)).await?;
            &resident
        } else { head };
        let memory = Arc::clone(admission.reservation().budget());
        let reader = Reader::history(head, storage, Arc::clone(&memory))?;
        let snapshot = &reader.snapshot;
        let archive = snapshot.cold_archive(table);
        if step::source_lost(archive == head.cold_archive(table).filter(|archive| !archive.is_empty()),
            snapshot.table_entry(table).is_some(), archive.is_some(), snapshot.trie_catalog().has_current_tries(table))
        {
            return Err(missing_source());
        }

        use rtdb_schema::model::{EXPIRES, KEY_PREFIX, UNITS};
        let identity_names = || std::iter::once("_id")
            .chain(unit_mask_columns(snapshot.lineage_erasures(), table).iter().copied());
        let names = || identity_names()
            .chain([KEY_PREFIX, UNITS, EXPIRES, rtdb_schema_vocab::SystemColumn::WrittenBasis.name()])
            .chain(head.meta.visibility_columns(table))
            .chain(requested.into_iter().flatten().map(String::as_str));
        let add = |bytes: usize, name: &str| bytes.saturating_add(size_of::<String>()).saturating_add(name.len());
        let mut bytes = identity_names().fold(0, add);
        if requested.is_some() { bytes = names().fold(bytes, add); }
        let projection = memory.reserve(bytes)?;
        let mut identity = Vec::with_capacity(identity_names().count());
        identity.extend(identity_names().map(str::to_owned));
        let columns = requested.map(|_| {
            let mut columns = Vec::with_capacity(names().count());
            columns.extend(names().map(str::to_owned));
            columns.sort_unstable();
            columns.dedup();
            columns
        });
        Ok(Self {
            reader, table, columns, identity, needs: Needs::default(), _projection: projection,
            charge: Charge { admission, bytes: 0 },
        })
    }

    /// Leaves out the versions that a page over `window` does not need. Without a window a row is read whole. A reader of
    /// labels gives `reads`.
    pub fn within(mut self, window: Option<FeedWindow>, reads: Option<ReadsPut<'a>>) -> Self {
        self.needs = Needs { window, reads };
        self
    }

    /// Resolve authenticated cold successors once, before nomination. Both walks borrow the
    /// same descriptors and warm snapshot. An unknown partition still participates.
    async fn sources(&self, selected: EventSelection<'_>) -> Result<FeedSources> {
        let snapshot = &self.reader.snapshot;
        let warm = snapshot.trie_catalog().iter_tries(self.table).count();
        let manifests = snapshot.cold_archive(self.table).map_or(0, |archive| archive.manifests.len());
        let mut bytes = warm.saturating_mul(4 * size_of::<&CatalogTrie>())
            .saturating_add(manifests.saturating_mul(256));
        let mut scratch = self.reader.memory.reserve(bytes)?;
        let cold = crate::persisted::cold_manifests::matching_cold_tries(
            snapshot, self.reader.storage, &self.reader.memory, self.table, self.reader.effective_cold_window(), rtdb_storage_encoding::coord::Version(0),
            |entry| {
                let (lo, hi) = rtdb_format::metadata::iid_path::path_range(entry.trie_key.part())?;
                if !selected.meets(lo, hi) || entry.iids.is_some_and(|range| {
                    let (lo, hi) = range.bounds();
                    !selected.meets(lo, hi)
                }) { return Ok(false); }
                // Descriptor bodies, and the page patches they overlay, are variable, even for a single cold run.
                // Reserve before decoding the source and retaining the resolved trie.
                let mut variable = entry.data_key.as_str().len().saturating_add(entry.meta_key.as_str().len());
                if let Some(source) = &entry.source {
                    variable = variable.saturating_add(source.descriptor.len());
                }
                bytes = bytes.saturating_add(4 * size_of::<CatalogTrie>() + 1024)
                    .saturating_add(variable.saturating_mul(4));
                grow(&mut scratch, bytes)?;
                Ok(true)
            }, None,
        ).await?;
        Ok(FeedSources { cold, _scratch: scratch })
    }

    /// The history of each row, with the number of puts that its sources gave.
    async fn histories(&mut self, sources: &FeedSources, iids: &[Iid]) -> Result<Vec<(Vec<StoredEvent>, usize)>> {
        if iids.is_empty() { return Ok(Vec::new()); }
        let _rows = self.reader.memory.reserve(iids.len().saturating_mul(size_of::<RowHistory>()))?;
        let mut histories: Vec<RowHistory> = iids.iter().map(|_| RowHistory::default()).collect();
        let (charge, needs, pool) = (&mut self.charge, self.needs, self.reader.storage);
        self.reader.visit_feed(self.table, selection(iids), &sources.cold, self.columns.as_deref(),
            &self.identity, &mut |event| {
                let index = iids.binary_search(&event.iid).map_err(|_| inconsistent_key())?;
                numbered_mut(&mut histories, index)?.take(needs, event, charge, pool)
            }).await?;
        histories.into_iter().map(|history| {
            let held = history.told.len().saturating_add(history.older.len());
            let _sort = self.reader.memory.reserve(held.saturating_mul(size_of::<StoredEvent>()))?;
            history.finish(needs, &mut self.charge, pool)
        }).collect()
    }

    /// The history of each row that a page needs. With a window a row is read down to the versions that stood at its start, so
    /// a page costs the same for a row of two versions and for one of a million. Below a delete the read goes on to the newest
    /// put, which names the row. A row is read whole where that says too little: only a put after the page names it, or a mask
    /// took the put, or a reader of labels is to be told of an erase by an older put that he could read.
    async fn page_histories(&mut self, iids: &[Iid]) -> Result<Vec<Vec<StoredEvent>>> {
        if iids.is_empty() { return Ok(Vec::new()); }
        match self.needs.window {
            Some(window) => self.windowed_histories(iids, window).await,
            None => self.whole_histories(iids).await,
        }
    }

    async fn whole_histories(&mut self, iids: &[Iid]) -> Result<Vec<Vec<StoredEvent>>> {
        let sources = self.sources(selection(iids)).await?;
        Ok(self.histories(&sources, iids).await?.into_iter().map(|(events, _)| events).collect())
    }

    async fn windowed_histories(&mut self, iids: &[Iid], window: FeedWindow) -> Result<Vec<Vec<StoredEvent>>> {
        let before = self.charge.bytes;
        let charge = &mut self.charge;
        let read = self.reader.page_histories(self.table, iids, window, self.columns.as_deref(), &mut |event| charge.hold(feed_event_bytes(event)?)).await?;
        // Each event is charged again as its row takes it.
        self.release_since(before);
        let (mut rows, whole) = self.windowed_rows(iids, read)?;
        if whole.is_empty() { return Ok(rows); }
        for (iid, events) in whole.iter().zip(self.whole_histories(&whole).await?) {
            let index = iids.binary_search(iid).map_err(|_| inconsistent_key())?;
            *numbered_mut(&mut rows, index)? = events;
        }
        Ok(rows)
    }

    /// The rows that the windowed read settles, with the ids of those that have to be read whole. Such a row stays empty here.
    fn windowed_rows(&mut self, iids: &[Iid], read: Vec<visible::BelievedHistory>) -> Result<(Vec<Vec<StoredEvent>>, Vec<Iid>)> {
        // An entry whose rows the masks left in the ledger lies before the window: a feed that starts before it reads them
        // first, and `RangeErasures::new` refuses one that did not. No file holds a row of such an entry any more.
        let erased = self.reader.snapshot.lineage_erasures().named_rows(self.table, |_| false).ok().flatten();
        let (needs, pool) = (self.needs, self.reader.storage);
        let mut whole = Vec::new();
        let mut rows = Vec::with_capacity(iids.len());
        for (iid, history) in iids.iter().zip(read) {
            let recorded = erased.is_some_and(|rows| rows.contains_key(iid));
            if step::reads_whole(needs.reads.is_some(), history.holds_erase(), recorded, history.lacks_name()) {
                whole.push(*iid);
                rows.push(Vec::new());
                continue;
            }
            let mut row = RowHistory::default();
            for event in history.into_events() { row.take(needs, event, &mut self.charge, pool)?; }
            rows.push(row.finish(needs, &mut self.charge, pool)?.0);
        }
        Ok((rows, whole))
    }

    /// Gives back what was charged since the charge stood at `before`.
    fn release_since(&mut self, before: usize) {
        let held = step::left_after(self.charge.bytes, before);
        self.charge.bytes = before;
        self.charge.admission.release(held as u64);
    }

    pub async fn points(mut self, entities: impl ExactSizeIterator<Item = Iid>) -> Result<ReadSet> {
        let _scratch = self.reader.memory.reserve(entities.len().saturating_mul(size_of::<Iid>() + size_of::<Vec<StoredEvent>>()))?;
        let mut iids = entities.collect::<Vec<_>>();
        iids.sort_unstable();
        iids.dedup();
        let mut set = ReadSet::new(self.reader.cut);
        if iids.is_empty() { return Ok(set); }
        let histories = self.page_histories(&iids).await?;
        let slot = set.points.entry(self.table.clone()).or_default();
        for (iid, events) in iids.into_iter().zip(histories) {
            self.charge.hold(256 + self.table.schema.len() + self.table.table.len())?;
            slot.insert(iid, events);
        }
        set.account.charge(std::mem::take(&mut self.charge.bytes));
        Ok(set)
    }

    /// The histories of the rows that a page over the window names, without those of a key that no interest selects.
    /// The result covers the changes of the window and says nothing of the other rows of `bounds`.
    pub async fn named(
        mut self, rows: PageRows<'_>, bounds: &[(Vec<u8>, Option<Vec<u8>>)], owner: Option<rtdb_domain::cell::CellRange>,
    ) -> Result<FeedRanges> {
        let _scratch = self.reader.memory.reserve(bounds.len().saturating_mul(size_of::<(&[u8], &[u8])>())
            .saturating_add(rows.signed.map_or(0, BTreeSet::len).saturating_add(rows.erased.len())
                .saturating_mul(4 * size_of::<Iid>() + size_of::<Vec<StoredEvent>>())))?;
        let (mut iids, _held) = match rows.signed {
            Some(signed) => (signed.clone(), None),
            None => {
                let (changed, held) = self.changed(bounds, owner).await?;
                (changed, Some(held))
            }
        };
        self.leave_unselected(&mut iids, &rows).await?;
        iids.extend(rows.erased);
        if iids.is_empty() { return Ok(FeedRanges { rows: Vec::new(), bytes: 0 }); }
        let mut intervals = bounds.iter().map(|(lo, hi)| (lo.as_slice(), hi.as_deref().unwrap_or_default())).collect::<Vec<_>>();
        merge_intervals(&mut intervals);
        let iids = iids.into_iter().collect::<Vec<_>>();
        let histories = self.page_histories(&iids).await?;
        // The postings place a row in the bounds. A header and an erase name it by its id alone.
        let placed = |iid: &Iid| rows.signed.is_some_and(|signed| signed.contains(iid));
        let rows = self.addressed(histories, &intervals, placed)?;
        self.finish(rows)
    }

    /// The rows within `bounds` that a commit of the window changed, for a window that the owner signs no postings for.
    async fn changed(
        &self, bounds: &[(Vec<u8>, Option<Vec<u8>>)], owner: Option<rtdb_domain::cell::CellRange>,
    ) -> Result<(BTreeSet<Iid>, Arc<MemoryReservation>)> {
        let window = self.needs.window.unwrap_or(FeedWindow::ALL);
        let owned = owned_iids(owner)?;
        let row_iids = self.reader.snapshot.row_iids(self.table)?;
        let mut held = bounds.len().saturating_mul(size_of::<(Iid, Iid)>()).saturating_add(4096);
        let mut scratch = self.reader.memory.reserve(held)?;
        let routes = routes_of(&row_iids, owned, bounds);
        let mut changed = BTreeSet::new();
        for (lo, hi) in routes {
            if lo == hi {
                changed.insert(lo);
                continue;
            }
            let sources = self.sources(EventSelection::Span(lo, hi)).await?;
            self.reader.visit_changed(self.table, (lo, hi), &sources.cold, &self.identity, window, &mut |iid| {
                if changed.contains(&iid) { return Ok(()); }
                held = held.saturating_add(4 * size_of::<Iid>() + size_of::<Vec<StoredEvent>>());
                grow(&mut scratch, held)?;
                changed.insert(iid);
                Ok(())
            }).await?;
        }
        Ok((changed, scratch))
    }

    /// Takes the rows out of `iids` whose key no interest selects. The key of a row is in every put of it, so the read opens
    /// what stands of the row and none of its history. A row that shows no put is kept.
    async fn leave_unselected(&mut self, iids: &mut BTreeSet<Iid>, rows: &PageRows<'_>) -> Result<()> {
        let asked = rows.asked.iter().filter(|iid| step::asks_key(iids.contains(iid), rows.erased.contains(iid))).copied().collect::<Vec<_>>();
        for asked in asked.chunks(KEYS_AT_ONCE) {
            let before = self.charge.bytes;
            let charge = &mut self.charge;
            let whole = asked.iter().map(|iid| (*iid, Timestamp::MIN)).collect::<Vec<_>>();
            let standing = self.reader.believed_histories(self.table, &whole, &mut |event| charge.hold(feed_event_bytes(event)?)).await?;
            for (iid, events) in asked.iter().zip(&standing) {
                if step::unselected(feed_put_key(events)?.map(|key| (rows.selects)(key))) { iids.remove(iid); }
            }
            drop(standing);
            self.release_since(before);
        }
        Ok(())
    }

    /// Histories opened by identity take their key from their own retained puts.
    /// A row that `placed` says lies in the bounds and that does not is a contradiction. Any other one is left out.
    fn addressed(
        &mut self, histories: Vec<Vec<StoredEvent>>, intervals: &[(&[u8], &[u8])], placed: impl Fn(&Iid) -> bool,
    ) -> Result<RangeEntries> {
        self.charge.hold(histories.len().saturating_mul(size_of::<(Vec<u8>, Vec<StoredEvent>)>()))?;
        let mut rows = Vec::with_capacity(histories.len());
        for events in histories {
            let key = feed_put_key(&events)?;
            let contained = key.is_some_and(|key| contains(intervals, key));
            let placed = events.first().is_some_and(|event| placed(&event.iid));
            match (step::addressed(key.is_some(), contained, placed), key) {
                (Addressed::Keep, Some(key)) => {
                    self.charge.hold(key.len())?;
                    let key = key.to_vec();
                    rows.push((key, events));
                }
                (Addressed::Contradiction, _) => return Err(inconsistent_key()),
                // With no readable put the ledger alone can name the erase.
                (Addressed::Leave, _) | (_, None) => self.discard(events)?,
            }
        }
        Ok(rows)
    }

    fn discard(&mut self, events: Vec<StoredEvent>) -> Result<()> {
        let mut discarded = events.capacity().saturating_mul(size_of::<StoredEvent>());
        for event in &events { discarded = discarded.saturating_add(feed_event_bytes(event)?); }
        drop(events);
        self.reader.storage.record_discarded_history(discarded);
        self.charge.bytes -= discarded;
        self.charge.admission.release(discarded as u64);
        Ok(())
    }

    fn finish(mut self, mut rows: RangeEntries) -> Result<FeedRanges> {
        rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        if !rows.is_sorted_by(|left, right| left.0 != right.0) { return Err(inconsistent_key()); }
        Ok(FeedRanges { rows, bytes: std::mem::take(&mut self.charge.bytes) })
    }

    /// Keep the original bounds for ledger erases and repairs. Only typed byte addresses
    /// with a known placement can bypass identity nomination.
    pub async fn ranges(
        mut self, bounds: &[(Vec<u8>, Option<Vec<u8>>)], owner: Option<rtdb_domain::cell::CellRange>,
    ) -> Result<FeedRanges> {
        let owned = owned_iids(owner)?;
        let held = nomination_room(bounds);
        let scratch = self.reader.memory.reserve(held)?;
        let row_iids = self.reader.snapshot.row_iids(self.table)?;
        let (routes, intervals) = routed(&row_iids, owned, bounds);
        if routes.is_empty() { return Ok(FeedRanges { rows: Vec::new(), bytes: 0 }); }
        if routes.iter().all(|(lo, hi)| lo == hi) {
            let iids = routes.iter().map(|(iid, _)| *iid).collect::<Vec<_>>();
            let histories = self.page_histories(&iids).await?;
            let rows = self.addressed(histories, &intervals, |_| true)?;
            return self.finish(rows);
        }
        self.nominated(&routes, &intervals, Nominations { keys: BTreeMap::new(), held, scratch }).await
    }

    /// Finds the rows whose puts name a key in `intervals`, then reads their histories from the same sources.
    async fn nominated(
        mut self, routes: &[(Iid, Iid)], intervals: &[(&[u8], &[u8])], mut nominations: Nominations,
    ) -> Result<FeedRanges> {
        let table = self.table;
        let selection = EventSelection::Intervals { iids: routes, keys: intervals };
        let sources = self.sources(selection).await?;
        let charge = &mut self.charge;
        self.reader.visit_feed(table, selection, &sources.cold, Some(&self.identity), &self.identity,
            &mut |event| nominations.nominate(&event, table, intervals, charge)).await?;
        let iids = nominations.keys.keys().copied().collect::<Vec<_>>();
        let histories = self.histories(&sources, &iids).await?;
        self.charge.hold(iids.len().saturating_mul(size_of::<(Vec<u8>, Vec<StoredEvent>)>()))?;
        let mut rows = Vec::with_capacity(iids.len());
        for (iid, (events, puts)) in iids.into_iter().zip(histories) {
            let nomination = nominations.keys.remove(&iid).ok_or_else(inconsistent_key)?;
            nomination.confirm(iid, &events, puts)?;
            rows.push((nomination.key, events));
        }
        self.finish(rows)
    }
}

/// The room that the routes and intervals of `bounds` take before a row is nominated.
fn nomination_room(bounds: &[(Vec<u8>, Option<Vec<u8>>)]) -> usize {
    bounds.len().saturating_mul(128)
        .saturating_add(bounds.iter().map(|(lo, _)| lo.len()).max().unwrap_or(0).saturating_mul(4))
}

/// The merged ids and keys of every interval of `bounds` that has a route.
fn routed<'b>(
    row_iids: &RowIids, owned: (Iid, Iid), bounds: &'b [(Vec<u8>, Option<Vec<u8>>)],
) -> (Vec<(Iid, Iid)>, Vec<(&'b [u8], &'b [u8])>) {
    let mut routes = Vec::with_capacity(bounds.len());
    let mut intervals = Vec::with_capacity(bounds.len());
    for (lo, hi) in bounds {
        let hi = hi.as_deref().unwrap_or_default();
        let Some(route) = route(row_iids, owned, lo, hi) else { continue };
        routes.push(route);
        intervals.push((lo.as_slice(), hi));
    }
    merge_routes(&mut routes);
    merge_intervals(&mut intervals);
    (routes, intervals)
}

/// The ids of the rows in the cells that `owner` holds, all of them without one.
fn owned_iids(owner: Option<rtdb_domain::cell::CellRange>) -> Result<(Iid, Iid)> {
    let owner = owner.unwrap_or(rtdb_domain::cell::CellRange::ALL);
    let owner = rtdb_domain::cell::CellRange::new(owner.start, owner.end)?;
    Ok(spans::cells(owner.start, owner.end_wide()))
}

/// The ids within `owned` that a row with a key in `[lo, hi)` can have. An empty `hi` is no end.
fn route(row_iids: &RowIids, owned: (Iid, Iid), lo: &[u8], hi: &[u8]) -> Option<(Iid, Iid)> {
    if !rtdb_storage_encoding::index_key::KeySpan::new(lo, hi).is_open() { return None; }
    let route = feed_iid_bounds(row_iids, lo, Some(hi));
    spans::common(owned, (*route.start(), *route.end()))
}

/// The merged routes of every interval of `bounds` that has one.
fn routes_of(row_iids: &RowIids, owned: (Iid, Iid), bounds: &[(Vec<u8>, Option<Vec<u8>>)]) -> Vec<(Iid, Iid)> {
    let mut routes = bounds.iter().filter_map(|(lo, hi)| route(row_iids, owned, lo, hi.as_deref().unwrap_or_default())).collect::<Vec<_>>();
    merge_routes(&mut routes);
    routes
}

fn selection(iids: &[Iid]) -> EventSelection<'_> {
    match iids {
        [iid] => EventSelection::Span(*iid, *iid),
        _ => EventSelection::Selected(iids),
    }
}

/// Whether one of the merged `intervals` holds `key`.
pub(super) fn contains(intervals: &[(&[u8], &[u8])], key: &[u8]) -> bool { spans::contains(intervals, key) }

fn merge_intervals(intervals: &mut Vec<(&[u8], &[u8])>) {
    intervals.sort_unstable();
    *intervals = spans::merged_keys(intervals);
}

fn merge_routes(routes: &mut Vec<(Iid, Iid)>) {
    routes.sort_unstable();
    *routes = spans::merged_ids(routes);
}

pub fn feed_put_key(events: &[StoredEvent]) -> Result<Option<&[u8]>> {
    let mut key = None;
    for event in events {
        let Some(named) = named_key(event)? else { continue };
        if key.replace(named).is_some_and(|held| held != named) { return Err(inconsistent_key()); }
    }
    Ok(key)
}

/// A point names one IID, and a range contained in a key-placed table's place is confined to that place's IID prefix.
/// Without either bound, the ledger IID alone cannot rule any key out of the range.
pub fn feed_iid_bounds(row_iids: &RowIids, lo: &[u8], hi: Option<&[u8]>) -> std::ops::RangeInclusive<Iid> {
    let table = row_iids.table_iids().table();
    if !step::ids_follow_keys(rtdb_schema::model::typed_table(&table.schema, &table.table)) {
        return Iid::MIN..=Iid::MAX;
    }
    let hi = hi.unwrap_or_default();
    let place = split_key(lo).map(|(place, _)| place);
    if let Some(iid) = named_row(row_iids, lo, hi, place.as_deref()) { return iid..=iid; }
    place.and_then(|place| place_bounds(row_iids, &place, hi)).unwrap_or(Iid::MIN..=Iid::MAX)
}

/// The id of the one row that bounds name by its key.
fn named_row(row_iids: &RowIids, lo: &[u8], hi: &[u8], place: Option<&[u8]>) -> Option<Iid> {
    if !step::names_one_row(row_iids.locality_column().is_some(), row_iids.class().placed_by_key_place(), spans::one_key(lo, hi)) {
        return None;
    }
    let locality = place.map(|place| EntityId::Binary(place.to_vec()));
    row_iids.of(&EntityId::Binary(lo.to_vec()), locality.as_ref())
}

/// The ids of a place that holds every key up to `hi`, where the table places a row by its key.
fn place_bounds(row_iids: &RowIids, place: &[u8], hi: &[u8]) -> Option<std::ops::RangeInclusive<Iid>> {
    if row_iids.class().placed_by_key_place()
        && let Some((_, end)) = row_prefix_range(place)
        && spans::ends_within(hi, end.as_deref())
        && let Place::At(prefix) = row_iids.place(&EntityId::Binary(place.to_vec()))
    {
        let (first, last) = spans::place(prefix);
        return Some(first..=last);
    }
    None
}

/// The rows that a first pass over the sources found within the bounds, with the room that they take.
struct Nominations {
    keys: BTreeMap<Iid, Nomination>,
    held: usize,
    scratch: Arc<MemoryReservation>,
}

impl Nominations {
    /// Counts a put whose key lies in `intervals` for its row, a redacted one that still names it too.
    fn nominate(
        &mut self, event: &StoredEvent, table: &TableRef, intervals: &[(&[u8], &[u8])], charge: &mut Charge<'_>,
    ) -> Result<()> {
        let key = match &event.operation {
            StoredOperation::Put(cells) => ordered_key(cells.get("_id").ok_or_else(inconsistent_key)?, &event.iid, table, intervals)?,
            StoredOperation::Redacted => match &event.entity_key {
                Some(key) => key,
                None => return Ok(()),
            },
            StoredOperation::Delete(_) | StoredOperation::Erase => return Ok(()),
        };
        if !contains(intervals, key) { return Ok(()); }
        self.count(event.iid, key, charge)
    }

    /// Charges the first put of a row before it is kept. Each later one has to name the same key.
    fn count(&mut self, iid: Iid, key: &[u8], charge: &mut Charge<'_>) -> Result<()> {
        if let Some(previous) = self.keys.get_mut(&iid) {
            if previous.key.as_slice() != key { return Err(inconsistent_key()); }
            previous.puts = step::one_more(previous.puts).ok_or_else(inconsistent_key)?;
            return Ok(());
        }
        self.held = self.held.saturating_add(256 + size_of::<Iid>() + size_of::<Vec<StoredEvent>>());
        grow(&mut self.scratch, self.held)?;
        charge.hold(key.len())?;
        self.keys.insert(iid, Nomination { key: key.to_vec(), puts: 1 });
        Ok(())
    }
}

/// The bytes that order a row among `intervals`. An id without an order is taken only where every key is asked for.
fn ordered_key<'e>(id: &'e Value, iid: &'e Iid, table: &TableRef, intervals: &[(&[u8], &[u8])]) -> Result<&'e [u8]> {
    match index_key(id) {
        Some(key) => Ok(key),
        None if intervals.iter().all(|(lo, hi)| lo.is_empty() && hi.is_empty()) => Ok(&iid.0),
        None => Err(unordered_id(table)),
    }
}

struct Nomination {
    key: Vec<u8>,
    puts: usize,
}

impl Nomination {
    /// The second pass is a subset of the same captured sources. Losing even one
    /// named put here could otherwise turn an update into an apparent insertion. `puts` counts those that the pass gave,
    /// also the ones that a window left out.
    fn confirm(&self, iid: Iid, events: &[StoredEvent], puts: usize) -> Result<()> {
        let expected = self.key.as_slice();
        let same_iid = iid.0.as_slice() == expected;
        for event in events {
            let evidence = match &event.operation {
                StoredOperation::Put(cells) => {
                    let id = cells.get("_id").ok_or_else(inconsistent_key)?;
                    step::RowName::Put(index_key(id).map(|key| key == expected))
                }
                StoredOperation::Redacted => step::RowName::Redacted(event.entity_key.as_deref().map(|key| key == expected)),
                StoredOperation::Delete(_) | StoredOperation::Erase => step::RowName::Unnamed,
            };
            if !step::confirms_name(evidence, same_iid) { return Err(inconsistent_key()); }
        }
        if !step::confirms_count(puts, self.puts) { return Err(inconsistent_key()); }
        Ok(())
    }
}

fn inconsistent_key() -> Anomaly {
    Anomaly::from_code(crate::errors::CORRUPT_PAGE, "The retained versions disagree on the feed address")
}

/// Each original range borrows its ordered slice of the same captured rows.
pub struct FeedRanges {
    rows: RangeEntries,
    bytes: usize,
}

impl FeedRanges {
    pub fn bytes(&self) -> usize { self.bytes }

    pub fn rows(&self) -> &[(Vec<u8>, Vec<StoredEvent>)] { &self.rows }

    /// Intersect with the nominated union. Only the original bounds have full coverage.
    pub fn selected(&self, lo: &[u8], hi: &[u8]) -> &[(Vec<u8>, Vec<StoredEvent>)] {
        spans::selected(&self.rows, lo, hi)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persisted::seek_iids_projected_with_zone_map;
    use crate::{HeadState, catalog::PageCache, history::DbHead, live::TransactionBuffer};
    use rtdb_unit_contract::key::ObjectKey;
    use crate::persisted::read_set::believed::tests::{ROW, Store, current, dated, put, version};
    use rtdb_catalog::{ColdArchiveRoot, ColdManifest, ColdRunEntry, ForkCap, TrieCatalog, put_cold_manifest};
    use rtdb_format::{batch::build_event_batch, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory};
    use rtdb_format_keys::table_keys::TrieKey;
    use rtdb_ipc::write_file;
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_storage_encoding::{
        coord::{Cut as Basis, SpaceId, Version},
        id::StatsSeed,
        object::PhysicalObjectName,
        position::{TransactionKey, TxId},
        time::EventPosition,
    };
    use {rtdb_storage_encoding::calendar::CivilDate, rtdb_value::time::Interval};

    fn is_put(event: &StoredEvent) -> bool { matches!(event.operation, StoredOperation::Put(_)) }

    #[test]
    fn only_an_unordered_put_confirms_by_iid_and_no_version_can_go_missing() {
        use step::{RowName, confirms_count, confirms_name};

        for same in [false, true] {
            assert_eq!(confirms_name(RowName::Put(None), same), same);
            assert_eq!(confirms_name(RowName::Put(Some(same)), !same), same);
            assert_eq!(confirms_name(RowName::Redacted(Some(same)), !same), same);
            assert!(confirms_name(RowName::Redacted(None), same));
            assert!(confirms_name(RowName::Unnamed, same));
        }
        assert!(confirms_count(3, 3));
        assert!(!confirms_count(2, 3));
        assert!(!confirms_count(4, 3));
    }

    #[test]
    fn only_a_put_requires_a_key_and_only_a_named_redaction_counts() {
        use step::{RowName, names_version, resolved_name};

        assert!(names_version(RowName::<_, u8>::Put(())));
        assert_eq!(resolved_name(RowName::Put(Some(3))), Ok(Some(3)));
        assert_eq!(resolved_name(RowName::<_, u8>::Put(None)), Err(()));
        for key in [None, Some(4)] {
            assert_eq!(names_version(RowName::<(), _>::Redacted(key)), key.is_some());
            assert_eq!(resolved_name(RowName::Redacted(key)), Ok(key));
        }
        assert!(!names_version(RowName::<(), u8>::Unnamed));
        assert_eq!(resolved_name(RowName::<_, u8>::Unnamed), Ok(None));
    }

    /// The versions that `window` leaves of `events`, given to the row in this order, and the most that was charged for them.
    fn within(window: FeedWindow, events: Vec<StoredEvent>) -> (Vec<StoredEvent>, usize) {
        held(Needs { window: Some(window), reads: None }, events)
    }

    fn held(needs: Needs<'_>, events: Vec<StoredEvent>) -> (Vec<StoredEvent>, usize) {
        let pool = BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic());
        let mut admission = Admission::typed_read(&MemoryBudget::new(1 << 30)).unwrap();
        let mut charge = Charge { admission: &mut admission, bytes: 0 };
        let (mut history, mut most) = (RowHistory::default(), 0);
        for event in events {
            history.take(needs, event, &mut charge, &pool).unwrap();
            most = most.max(charge.bytes);
        }
        (history.finish(needs, &mut charge, &pool).unwrap().0, most)
    }

    fn times(events: &[StoredEvent]) -> Vec<i64> { events.iter().map(|event| event.system_from.0).collect() }

    #[test]
    fn a_page_holds_its_own_commits_of_a_long_history_and_what_stood_before_them() {
        for newest_first in [true, false] {
            for at in [20_000, 15_000] {
                let mut events: Vec<_> = (1..=20_000).map(|at| version(at, Interval::ALL, put(at))).collect();
                if newest_first { events.reverse(); }
                let one = feed_event_bytes(&events[0]).unwrap() + 2 * size_of::<StoredEvent>();
                let (held, most) = within(FeedWindow { since: at as u64 - 1, through: at as u64 }, events);
                assert_eq!(times(&held), [at, at - 1]);
                assert!(most < 64 * one, "{most} bytes were held at once");
            }
        }
    }

    #[test]
    fn a_page_keeps_an_erase_after_it_and_a_put_that_names_the_row() {
        let window = FeedWindow { since: 4, through: 5 };
        let delete = |at| version(at, Interval::ALL, StoredOperation::DELETE);
        let held = within(window, vec![
            version(1, Interval::ALL, put(1)), delete(4), delete(5), version(6, Interval::ALL, put(6)), version(7, Interval::ALL, StoredOperation::Erase),
        ]).0;
        assert_eq!(times(&held), [7, 6, 5, 4], "a newer put names the row");
        let held = within(window, vec![delete(5), version(1, Interval::ALL, put(1)), version(3, Interval::ALL, put(3)), delete(4)]).0;
        assert_eq!(held.iter().filter(|event| is_put(event)).count(), 1, "an older put names the row where no newer one does");
        let unplaced = StoredEvent { position: None, ..version(9, Interval::ALL, put(9)) };
        assert_eq!(times(&within(window, vec![unplaced]).0), [9], "a version without a position may be one of the page");
    }

    #[test]
    fn a_reader_of_labels_keeps_one_older_put_that_he_could_read() {
        let window = FeedWindow { since: 40, through: 50 };
        let mut events: Vec<_> = (1..=40).map(|at| version(at, Interval::ALL, put(at))).collect();
        events.push(version(41, Interval::ALL, StoredOperation::Erase));
        let reads = |event: &StoredEvent| (3..6).contains(&event.system_from.0);
        let kept = held(Needs { window: Some(window), reads: Some(&reads) }, events.clone()).0;
        assert_eq!(kept.iter().filter(|event| reads(event)).count(), 1);
        assert_eq!(times(&kept).get(..2), Some(&[41, 40][..]));
        assert_eq!(times(&within(window, events).0), [41, 40]);
    }

    #[test]
    fn an_older_version_is_held_while_a_part_of_it_stands() {
        let part = Interval::from_micros(0, 10).unwrap();
        let mut events: Vec<_> = (2..=40).map(|at| version(at, part, put(at))).collect();
        events.insert(0, version(1, Interval::ALL, put(1)));
        assert_eq!(times(&within(FeedWindow { since: 40, through: 50 }, events).0).last(), Some(&1));
    }

    /// The versions that a page over `(since, through]` holds of one row stored in `files`.
    async fn page_of(store: &Store, files: Vec<CatalogTrie>, since: u64, through: u64) -> Vec<i64> {
        page_in(store, store.snapshot(files), FeedWindow { since, through }).await.0
    }

    /// The versions that a page over `window` holds of one row, with the pages that it visited and the versions it judged.
    async fn page_in(store: &Store, snapshot: Snapshot, window: FeedWindow) -> (Vec<i64>, u64, u64) {
        let (storage, io) = store.storage.observe_io();
        let mut admission = Admission::typed_read(&store.memory).unwrap();
        let reader = FeedReader {
            reader: Reader::whole(snapshot, &storage, Arc::clone(&store.memory)), table: &store.table,
            columns: None, identity: vec!["_id".to_owned()], needs: Needs::default(), _projection: store.memory.reserve(0).unwrap(),
            charge: Charge { admission: &mut admission, bytes: 0 },
        };
        let set = reader.within(Some(window), None).points([ROW].into_iter()).await.unwrap();
        (times(set.point(&store.table, ROW).unwrap()), io.visited_pages(), io.history_rows())
    }

    /// Negative control: a read of the whole history visits 100 pages for each of these windows.
    #[tokio::test]
    async fn a_page_of_a_row_with_a_hundred_thousand_versions_reads_down_to_what_stood_before_it() {
        let store = Store::new();
        let pages = (0..100).map(|page| {
            (1..=1_000).rev().map(|at| version(page * 1_000 + at, Interval::ALL, put(at))).collect()
        }).collect();
        let files = vec![store.file(1, dated(100_000), pages).await];
        for (through, pages) in [(100_000, 1), (99_500, 1), (90_500, 10)] {
            let window = FeedWindow { since: through - 1, through };
            let (held, visited, judged) = page_in(&store, store.snapshot(files.clone()), window).await;
            assert_eq!(held, [through as i64, through as i64 - 1]);
            assert_eq!((visited, judged), (pages, pages * 1_000));
        }
    }

    /// A finished task: written often, then deleted. Negative control: a page that reads such a row whole visits 100 pages more.
    #[tokio::test]
    async fn a_page_of_a_deleted_row_reads_down_to_the_put_that_names_it() {
        let store = Store::new();
        let operation = |at| if at < 99_999 { put(at) } else { StoredOperation::DELETE };
        let pages = (0..100).map(|page| {
            (1..=1_000).rev().map(|at| page * 1_000 + at).map(|at| version(at, Interval::ALL, operation(at))).collect()
        }).collect();
        let files = vec![store.file(1, dated(100_000), pages).await];
        let (held, visited, _) = page_in(&store, store.snapshot(files), FeedWindow { since: 99_999, through: 100_000 }).await;
        assert_eq!((held, visited), (vec![100_000, 99_999, 99_998], 1));
    }

    /// Row versions 2, 3 and 5 are erased, and 4 is an erase that an earlier commit wrote. Negative control: a read that ends at
    /// the first erased version gives `[6]`.
    #[tokio::test]
    async fn a_page_tells_of_an_erase_below_a_later_erased_version() {
        use rtdb_fold_core::erasure::{EraseMark, LineageErasures};
        let store = Store::new();
        let versions = [(6, put(6)), (5, put(5)), (4, StoredOperation::Erase), (3, put(3)), (2, put(2))];
        let rows = versions.into_iter().map(|(at, operation)| version(at, Interval::ALL, operation)).collect();
        let mut erased = LineageErasures::default();
        erased.erase_through(&store.table, ROW, EraseMark { time: Timestamp(5), version: 5, ordinal: 0 });
        let snapshot = store.snapshot(vec![store.file(1, current(6), vec![rows]).await]).with_lineage_erasures(Arc::new(erased));
        assert_eq!(page_in(&store, snapshot, FeedWindow { since: 2, through: 6 }).await.0, [6, 4]);
    }

    /// The read of the whole history, folded by the page, is the reference.
    #[tokio::test]
    async fn random_histories_in_files_give_each_page_what_the_whole_history_gives_it() {
        let store = Store::new();
        let mut seed = 0xFEED_0B5E_u64;
        let mut next = |below: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % below
        };
        for round in 0..40_u64 {
            let count = 3 + next(9) as i64;
            let mut whole = Vec::new();
            let mut parts = [Vec::new(), Vec::new(), Vec::new()];
            for at in (1..=count).rev() {
                let from = next(20) as i64;
                let valid = if next(3) == 0 { Interval::ALL } else { Interval::from_micros(from, from + 1 + next(10) as i64).unwrap() };
                let operation = match next(8) {
                    0 | 1 => StoredOperation::DELETE,
                    2 => StoredOperation::Erase,
                    _ => put(at),
                };
                let event = version(at, valid, operation);
                whole.push(event.clone());
                parts[next(3) as usize].push(event);
            }
            let through = count as u64;
            let keys = [dated(through), current(through), TrieKey::l0(Version(through)).unwrap()];
            let mut files = Vec::new();
            for (index, (key, part)) in keys.into_iter().zip(parts).enumerate() {
                if !part.is_empty() { files.push(store.file(3 * round + index as u64 + 1, key, vec![part]).await); }
            }
            for since in 0..through {
                for through in since + 1..=through {
                    let page = page_of(&store, files.clone(), since, through).await;
                    let reference = times(&within(FeedWindow { since, through }, whole.clone()).0);
                    // Any put may name a row that shows none in the window, and the order of the files decides which one does.
                    let puts = |held: &[i64]| -> Vec<i64> {
                        held.iter().copied().filter(|at| whole.iter().any(|event| event.system_from.0 == *at && is_put(event))).collect()
                    };
                    let told = |held: &[i64]| -> Vec<i64> {
                        let puts = puts(held);
                        held.iter().copied().filter(|&at| puts != [at] || (since as i64) < at && at <= through as i64).collect()
                    };
                    assert_eq!(told(&page), told(&reference), "({since}, {through}] of {whole:?}");
                    assert_eq!(puts(&page).len(), puts(&reference).len(), "({since}, {through}] of {whole:?}");
                }
            }
        }
    }

    /// Negative control: a history judged before the cap of its file hides the undone version gives `[7, 5]`.
    #[tokio::test]
    async fn a_page_after_a_restore_holds_the_version_that_stands_and_not_the_newer_one_that_it_undid() {
        let store = Store::new();
        let puts = |times: std::ops::RangeInclusive<i64>| vec![times.rev().map(|at| version(at, Interval::ALL, put(at))).collect::<Vec<_>>()];
        let kept = store.file(1, current(3), puts(1..=3)).await;
        let undone = store.file(2, TrieKey::l0(Version(5)).unwrap(), puts(4..=5)).await
            .with_fork_cap(Some(ForkCap { at: 6, position: 3, system_time: Timestamp(3), valid_time: None }));
        let written = store.file(3, TrieKey::l0(Version(7)).unwrap(), puts(7..=7)).await;
        assert_eq!(page_of(&store, vec![kept, undone, written], 6, 7).await, [7, 3]);
    }

    #[tokio::test]
    async fn a_row_unchanged_since_the_birth_of_a_fork_stands_as_the_fork_took_it() {
        let store = Store::new();
        let puts = |times: std::ops::RangeInclusive<i64>| vec![times.rev().map(|at| version(at, Interval::ALL, put(at))).collect::<Vec<_>>()];
        let inherited = store.file(1, current(5), puts(1..=5)).await
            .with_fork_cap(Some(ForkCap { at: 4, position: 3, system_time: Timestamp(3), valid_time: None }));
        assert_eq!(page_of(&store, vec![inherited.clone()], 10, 15).await, [3], "the parent wrote 4 and 5 after the birth");
        let first = store.file(2, TrieKey::l0(Version(20)).unwrap(), puts(20..=20)).await;
        assert_eq!(page_of(&store, vec![inherited, first], 19, 20).await, [20, 3]);
    }

    /// A table was dropped at 3 and defined again. The page's commits are of the later table, or of the earlier one before the
    /// drop, and a version lets go only older ones, which are of its own table or of an earlier one.
    #[test]
    fn a_version_of_an_earlier_table_of_the_name_takes_no_later_version_away() {
        let history = || (1..=6).filter(|at| *at != 3).map(|at| version(at, Interval::ALL, put(at))).collect::<Vec<_>>();
        assert_eq!(times(&within(FeedWindow { since: 1, through: 2 }, history()).0), [2, 1]);
        assert_eq!(times(&within(FeedWindow { since: 3, through: 4 }, history()).0), [4, 2]);
        assert_eq!(times(&within(FeedWindow { since: 5, through: 6 }, history()).0), [6, 5]);
    }

    fn row(iid: u8, at: i64, value: Option<&[u8]>) -> StoredEvent {
        let operation = value.map_or(StoredOperation::DELETE, |key| StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(key.to_vec()))])));
        StoredEvent { iid: Iid([iid; 16]), ..version(at, Interval::ALL, operation) }
    }

    fn over<'a>(store: &'a Store, files: Vec<CatalogTrie>, storage: &'a Arc<BufferPool>, admission: &'a mut Admission) -> FeedReader<'a> {
        FeedReader {
            reader: Reader::whole(store.snapshot(files), storage, Arc::clone(&store.memory)), table: &store.table,
            columns: None, identity: vec!["_id".to_owned()], needs: Needs::default(), _projection: store.memory.reserve(0).unwrap(),
            charge: Charge { admission, bytes: 0 },
        }
    }

    fn histories_of(set: &FeedRanges) -> Vec<(Vec<u8>, Vec<i64>)> {
        set.rows().iter().map(|(key, events)| (key.clone(), times(events))).collect()
    }

    /// The keys and versions that a page over `(since, through]` reads of the rows it names, with the versions it decoded.
    async fn named_of(
        store: &Store, files: Vec<CatalogTrie>, window: FeedWindow, rows: PageRows<'_>, bounds: &[(Vec<u8>, Option<Vec<u8>>)],
    ) -> (Vec<(Vec<u8>, Vec<i64>)>, u64) {
        let (storage, io) = store.storage.observe_io();
        let mut admission = Admission::typed_read(&store.memory).unwrap();
        let set = over(store, files, &storage, &mut admission).within(Some(window), None).named(rows, bounds, None).await.unwrap();
        (histories_of(&set), io.history_rows())
    }

    /// A page tells only of versions in its window, so a row without one is of no page, whatever took its later versions away.
    /// The read of every row is the reference: the page has each row of it with a version in the window, with the same history.
    /// Row 2 lost its newest version to one cap and row 3 to another.
    #[tokio::test]
    async fn a_page_misses_no_row_of_the_wide_read_with_a_version_in_its_window() {
        fn every_key(_: &[u8]) -> bool { true }
        let store = Store::new();
        let capped = async |segment, last, at, position, rows| store.file(segment, TrieKey::l0(Version(last)).unwrap(), vec![rows]).await
            .with_fork_cap(Some(ForkCap { at, position, system_time: Timestamp(position as i64), valid_time: None }));
        let files = vec![
            capped(1, 9, 12, 5, vec![row(1, 4, Some(b"a")), row(2, 9, Some(b"b")), row(2, 3, Some(b"b"))]).await,
            capped(2, 17, 20, 15, vec![row(3, 17, Some(b"c")), row(3, 14, Some(b"c")), row(4, 13, Some(b"d"))]).await,
            store.file(3, TrieKey::l0(Version(30)).unwrap(), vec![vec![row(1, 25, Some(b"a")), row(5, 30, Some(b"e")), row(5, 22, None)]]).await,
        ];
        let (none, whole) = (BTreeSet::new(), [(Vec::new(), None)]);
        for since in 0..=30 {
            for through in since..=30 {
                let window = FeedWindow { since, through };
                let mut admission = Admission::typed_read(&store.memory).unwrap();
                let wide = over(&store, files.clone(), &store.storage, &mut admission).within(Some(window), None).ranges(&whole, None).await.unwrap();
                let told = histories_of(&wide).into_iter()
                    .filter(|(_, at)| at.iter().any(|&at| since < at as u64 && at as u64 <= through)).collect::<Vec<_>>();
                let rows = PageRows { signed: None, asked: &none, selects: &every_key, erased: &none };
                let (page, _) = named_of(&store, files.clone(), window, rows, &whole).await;
                assert_eq!(page, told, "({since}, {through}]");
                assert!(!page.iter().any(|(_, at)| at.contains(&9) || at.contains(&17)), "no page holds what the caps hide");
            }
        }
    }

    /// Row 1 changes in the window, row 2 ends in it, and row 3 has a history of 500 versions before it. Negative control: a
    /// pass over every row of the bounds decodes more than 500 versions.
    #[tokio::test]
    async fn a_page_without_postings_reads_only_the_rows_that_its_window_changed() {
        let store = Store::new();
        let mut old = vec![row(1, 501, Some(b"a")), row(2, 502, Some(b"b"))];
        old.extend((1..=500).rev().map(|at| row(3, at, Some(b"c"))));
        let old = store.file(1, current(502), vec![old]).await;
        let new = store.file(2, TrieKey::l0(Version(601)).unwrap(), vec![vec![row(1, 600, Some(b"a")), row(2, 601, None)]]).await;
        let (none, window) = (BTreeSet::new(), FeedWindow { since: 599, through: 601 });
        fn every_key(_: &[u8]) -> bool { true }
        let whole = [(Vec::new(), None)];
        let erased = BTreeSet::from([Iid([3; 16])]);
        // A fork reads its parent's file under a cap, and the version that the parent wrote after the birth is not the fork's.
        let inherited = store.file(3, current(700), vec![{
            let mut rows = vec![row(1, 501, Some(b"a")), row(2, 502, Some(b"b")), row(3, 700, Some(b"c"))];
            rows.extend((1..=500).rev().map(|at| row(3, at, Some(b"c"))));
            rows
        }]).await.with_fork_cap(Some(ForkCap { at: 503, position: 502, system_time: Timestamp(502), valid_time: None }));
        for old in [old, inherited] {
            let files = || vec![old.clone(), new.clone()];
            let rows = PageRows { signed: None, asked: &none, selects: &every_key, erased: &none };
            let (rows, decoded) = named_of(&store, files(), window, rows, &whole).await;
            assert_eq!(rows, [(b"a".to_vec(), vec![600, 501]), (b"b".to_vec(), vec![601, 502])]);
            assert!(decoded < 10, "{decoded} versions");

            let rows = PageRows { signed: None, asked: &none, selects: &every_key, erased: &erased };
            let (rows, _) = named_of(&store, files(), window, rows, &whole).await;
            assert_eq!(rows.last(), Some(&(b"c".to_vec(), vec![500])), "an erase names a row that the window did not write");
            let rows = PageRows { signed: None, asked: &none, selects: &every_key, erased: &erased };
            let (rows, _) = named_of(&store, files(), window, rows, &[(b"a".to_vec(), Some(b"b".to_vec()))]).await;
            assert_eq!(rows, [(b"a".to_vec(), vec![600, 501])], "a row outside the bounds is left out");
        }
    }

    #[tokio::test]
    async fn a_signed_row_whose_key_no_interest_selects_is_left_without_its_history() {
        let store = Store::new();
        let pages = (0..10).map(|page| {
            (1..=100).rev().map(|at| row(1, page * 100 + at, Some(b"other"))).chain((page == 9).then(|| row(2, 1_001, Some(b"wanted")))).collect::<Vec<_>>()
        }).collect();
        let files = vec![store.file(1, dated(1_001), pages).await];
        let (none, both) = (BTreeSet::new(), BTreeSet::from([Iid([1; 16]), Iid([2; 16])]));
        let window = FeedWindow { since: 999, through: 1_001 };
        let whole = [(Vec::new(), None)];
        for (asked, erased, read) in [(&both, &none, 1), (&none, &none, 2), (&both, &both, 2)] {
            let rows = PageRows { signed: Some(&both), asked, selects: &|key| key == b"wanted", erased };
            let (rows, decoded) = named_of(&store, files.clone(), window, rows, &whole).await;
            assert_eq!(rows.len(), read);
            assert_eq!(rows.last(), Some(&(b"wanted".to_vec(), vec![1_001])));
            assert_eq!(decoded < 100, read == 1, "{decoded} versions");
        }
    }

    #[tokio::test]
    async fn two_points_and_overlapping_ranges_share_closed_and_cold_predecessors_at_head() {
        let table = TableRef::new("app", "products");
        let store = rtdb_unit_store::memory::writer();
        let pool = BufferPool::new(store.clone(), 16 << 20, rtdb_effects::system::monotonic());
        let memory = MemoryBudget::new(32 << 20);
        let cut = Cut { basis: Basis::new([1; 16], 3), system_time: Timestamp(300) };
        let base = HeadState::empty(
            SpaceId([1; 32]), DbHead::genesis([1; 16]).advance(cut).unwrap(),
            &store, PageCache::new(memory.clone()), Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        let mut batch = TransactionBuffer::new(base.snapshot().clone(),
            TransactionKey { tx_id: TxId(3), system_time: cut.system_time }, memory.clone()).unwrap();
        let mut prior = Vec::new();
        for (ordinal, id) in [b'a', b'c'].into_iter().enumerate() {
            let cells = |score| StructFields::from([
                ("_id".into(), Value::Binary(vec![id])), ("score".into(), Value::I64(score)),
                ("notes".into(), Value::Binary(vec![id; 128 << 10])),
            ]);
            batch.put_byte_key(table.clone(), cells(3), Interval::ALL).unwrap();
            prior.push(StoredEvent {
                position: Some(EventPosition { transaction: TxId(1), ordinal: ordinal as u64 }),
                origin: None, commit_position: 0, entity_key: None, iid: batch.last_buffered_event(&table).unwrap().iid,
                system_from: Timestamp(100), valid_time: Interval::ALL, recency: Some(Timestamp(200)),
                operation: StoredOperation::Put(cells(1)),
            });
        }
        let live = base.snapshot().with_applied(&batch.stage().unwrap()).unwrap();
        let (a, c) = (prior[0].iid, prior[1].iid);
        prior.sort_by_key(|event| event.iid);
        let fields = StructFields::from([
            ("_id".into(), Value::Binary(Vec::new()).logical_type()), ("score".into(), Value::I64(0).logical_type()),
            ("notes".into(), Value::Binary(Vec::new()).logical_type()),
        ]);
        let page = build_event_batch(&prior, Some(fields.clone()), None).unwrap();
        let data = write_file(&page.schema(), std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let mut builder = MetadataBuilder::new(true, false, StatsSeed::from_subkey(&[1; 32]));
        builder.write_leaf(&page).unwrap();
        let (metadata, _) = builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
        let meta = metadata.with_page_directory(&directory).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000029/00".parse().unwrap();
        let object = |sequence| ObjectKey::new(PhysicalObjectName { sequence, ..producer }.to_string()).unwrap();
        let data_key = object(1);
        let meta_key = object(2);
        let data = store.put_unit(&UnitName::new(data_key.clone()).unwrap(), &ARROW_FILE, data.into()).await.unwrap();
        let meta = store.put_unit(&UnitName::new(meta_key.clone()).unwrap(), &ARROW_FILE, meta.into()).await.unwrap();
        let run = ColdRunEntry {
            source: None, data_key, meta_key,
            trie_key: TrieKey::new(2, Some(CivilDate::from_epoch_day(10).unwrap()), vec![], Version(1)).unwrap(),
            min_system_from: Timestamp(100), max_system_from: Timestamp(100),
            min_recency: Timestamp(200), max_recency: Timestamp(200),
            byte_len: data.length, meta_byte_len: Some(meta.length),
            data_sha256: Some(data.sha256), meta_sha256: Some(meta.sha256), first: Some(Version(1)),
            compartment_unit: None, erase_settled_through: Version(0), iids: None,
        };
        let tries = TrieCatalog::default().with_live_tries(table.clone(), [run.to_catalog_trie(None).unwrap()]).unwrap();
        let closed = base.clone().with_snapshot(live.clone().with_trie_catalog(Arc::new(tries)));
        let manifest = ColdManifest::new(vec![run.clone()]).unwrap();
        let mut archive = ColdArchiveRoot::default();
        let summary = put_cold_manifest(&store, ObjectKey::new("~objects/cold/products.rcm").unwrap(), &manifest).await.unwrap();
        archive.push_summary(summary).unwrap();
        let missing_table = base.with_cold_archive(table.clone(), archive.clone()).unwrap();
        let head = base.with_snapshot(live);
        let cold = head.with_cold_archive(table.clone(), archive.clone()).unwrap();
        for captured in [&closed, &cold] {
            let (storage, io) = pool.observe_io();
            let mut admission = Admission::typed_read(&memory).unwrap();
            let points = FeedReader::open(captured, &storage, &table, &mut admission, None).await.unwrap()
                .points([c, a, c].into_iter()).await.unwrap();
            assert_eq!((io.routed_files(), io.visited_pages()), (1, 1));
            assert_eq!(points.bytes() as u64, admission.charged());
            let full_bytes = io.history_event_bytes();
            assert!(full_bytes >= 4 * (128 << 10));
            for iid in [a, c] {
                let events = points.point(&table, iid).unwrap();
                assert_eq!(events.iter().map(|event| event.system_from).collect::<Vec<_>>(), [Timestamp(300), Timestamp(100)]);
            }
            let (storage, io) = pool.observe_io();
            let mut admission = Admission::typed_read(&memory).unwrap();
            let bounds = [(b"a".to_vec(), Some(b"c".to_vec())), (b"c".to_vec(), None), (b"a".to_vec(), None)];
            let ranges = FeedReader::open(captured, &storage, &table, &mut admission, None).await.unwrap().ranges(&bounds, None).await.unwrap();
            assert_eq!((io.routed_files(), io.visited_pages()), (2, 2));
            assert_eq!(ranges.bytes() as u64, admission.charged());
            assert_eq!((io.identity_rows(), io.history_rows()), (4, 4));
            let nomination = Nomination { key: b"a".to_vec(), puts: 2 };
            let events = points.point(&table, a).unwrap();
            assert!(nomination.confirm(a, &events[..1], 1).is_err());
            assert!(nomination.confirm(a, points.point(&table, c).unwrap(), 2).is_err());
            assert_eq!(ranges.selected(b"a", b"c").len(), 1);
            assert_eq!(ranges.selected(b"b", b"c").len(), 0);
            let rows = ranges.selected(b"a", &[]);
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].1.as_slice(), points.point(&table, a).unwrap());
            assert_eq!(rows[1].1.as_slice(), points.point(&table, c).unwrap());
            assert!(std::ptr::eq(&rows[1], &ranges.selected(b"c", &[])[0]));

            let columns = BTreeSet::from(["score".to_owned()]);
            let point = |key| (vec![key], Some(vec![key, 0]));
            for (bounds, count) in [(vec![point(b'a')], 1), (vec![point(b'c'), point(b'a'), point(b'c')], 2)] {
                let (storage, io) = pool.observe_io();
                let mut admission = Admission::typed_read(&memory).unwrap();
                let narrow = FeedReader::open(captured, &storage, &table, &mut admission, Some(&columns)).await.unwrap()
                    .ranges(&bounds, None).await.unwrap();
                assert_eq!((io.routed_files(), io.visited_pages()), (1, 1));
                assert_eq!((io.identity_rows(), io.history_rows()), (0, count * 2));
                assert!(io.history_event_bytes() < full_bytes / 4);
                assert!(narrow.bytes() < points.bytes() / 4);
                assert_eq!(narrow.rows().len() as u64, count);
                for (key, events) in narrow.rows() {
                    let mut expected = ranges.selected(key, &[])[0].1.clone();
                    for event in &mut expected {
                        let StoredOperation::Put(cells) = &mut event.operation else { panic!("put") };
                        let _ = cells.remove("notes");
                    }
                    assert_eq!(events, &expected);
                }
            }

            let (storage, io) = pool.observe_io();
            let mut admission = Admission::typed_read(&memory).unwrap();
            let narrow = FeedReader::open(captured, &storage, &table, &mut admission, Some(&columns)).await.unwrap()
                .ranges(&[(b"c".to_vec(), Some(b"d".to_vec())), (b"a".to_vec(), Some(b"b".to_vec()))], None).await.unwrap();
            assert_eq!(narrow.rows().len(), 2);
            assert_eq!((io.identity_rows(), io.history_rows()), (4, 4));
            assert!(io.history_event_bytes() < full_bytes / 4);
        }

        // A wide intervening page is outside both exact keys. Derive canonical addresses
        // in distant physical buckets under this capture's actual lineage key.
        let mut pages = Vec::new();
        let mut branches = [None; 4];
        let mut points = Vec::new();
        let mut builder = MetadataBuilder::new(true, false, StatsSeed::from_subkey(&[1; 32]));
        let iids = head.snapshot().iids(&table);
        for (bucket, prefix) in [(0usize, b'a'), (1, b'm'), (3, b'z')] {
            let (key, iid) = (0..4096u32).find_map(|suffix| {
                let key = rtdb_storage_encoding::row_key::row_key(b"home", &[&[prefix][..], &suffix.to_be_bytes()].concat());
                let iid = iids.of(&EntityId::Binary(key.clone()));
                (usize::from(iid.0[0] >> 6) == bucket).then_some((key, iid))
            }).unwrap();
            let mut event = prior[0].clone();
            event.iid = iid;
            event.position = Some(EventPosition { transaction: TxId(1), ordinal: pages.len() as u64 });
            event.operation = StoredOperation::Put(StructFields::from([
                ("_id".into(), Value::Binary(key.clone())), ("score".into(), Value::I64(9)),
                ("notes".into(), Value::Binary(vec![prefix; 128 << 10])),
            ]));
            let page = build_event_batch(&[event], Some(fields.clone()), None).unwrap();
            branches[bucket] = Some(builder.write_leaf(&page).unwrap());
            pages.push(page);
            if bucket != 1 { points.push((key.clone(), Some([key.as_slice(), &[0]].concat()))); }
        }
        builder.write_iid_branch(branches).unwrap();
        let (metadata, _) = builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
        let data = write_file(&pages[0].schema(), &pages, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
        let meta = metadata.with_page_directory(&directory).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let (data_key, meta_key) = (object(3), object(4));
        let data = store.put_unit(&UnitName::new(data_key.clone()).unwrap(), &ARROW_FILE, data.into()).await.unwrap();
        let meta = store.put_unit(&UnitName::new(meta_key.clone()).unwrap(), &ARROW_FILE, meta.into()).await.unwrap();
        let manifest = ColdManifest::new(vec![ColdRunEntry {
            data_key, meta_key, byte_len: data.length, meta_byte_len: Some(meta.length),
            data_sha256: Some(data.sha256), meta_sha256: Some(meta.sha256), ..run
        }]).unwrap();
        let mut separated = ColdArchiveRoot::default();
        let summary = put_cold_manifest(&store, ObjectKey::new("~objects/cold/separated.rcm").unwrap(), &manifest).await.unwrap();
        separated.push_summary(summary).unwrap();
        let separated = head.with_cold_archive(table.clone(), separated).unwrap();
        let columns = BTreeSet::from(["score".to_owned()]);
        let upper = rtdb_domain::cell::CellRange::new(1 << 63, None).unwrap();
        for (owner, start) in [(None, 0), (Some(upper), 1)] {
            let (storage, io) = pool.observe_io();
            let mut admission = Admission::typed_read(&memory).unwrap();
            let answer = FeedReader::open(&separated, &storage, &table, &mut admission, Some(&columns)).await.unwrap()
                .ranges(&points, owner).await.unwrap();
            assert_eq!(answer.rows().len(), points.len() - start);
            assert_eq!(answer.rows()[0].0, points[start].0);
            assert_eq!((io.identity_rows(), io.history_rows()), (0, (points.len() - start) as u64));
            assert_eq!((io.routed_files(), io.visited_pages()), (1, (points.len() - start) as u64));
            assert!(io.history_event_bytes() < 128 << 10);
        }

        let storage = Arc::new(pool);
        let mut admission = Admission::typed_read(&memory).unwrap();
        assert!(FeedReader::open(&missing_table, &storage, &table, &mut admission, None).await.is_err());
        assert_eq!(admission.charged(), 0);

        let limited = MemoryBudget::new(64 << 10);
        let mut admission = Admission::typed_read(&limited).unwrap();
        let (observed, io) = storage.observe_io();
        let reader = FeedReader::open(&head, &observed, &table, &mut admission, None).await.unwrap();
        assert!(reader.points([a].into_iter()).await.is_err());
        assert_eq!((io.history_rows(), io.history_event_bytes()), (1, 0));
        assert_eq!(limited.used_bytes(), 0);
        let columns = BTreeSet::from(["score".to_owned()]);
        let reader = FeedReader::open(&head, &observed, &table, &mut admission, Some(&columns)).await.unwrap();
        let projected = reader.points([a].into_iter()).await.unwrap();
        assert_eq!(projected.point(&table, a).unwrap().len(), 1);
        assert_eq!(admission.charged(), projected.bytes() as u64);

        let mut admission = Admission::typed_read(&memory).unwrap();
        admission.charge(42).unwrap();
        let mut partial = FeedReader::open(&head, &observed, &table, &mut admission, None).await.unwrap();
        partial.charge.hold(128).unwrap();
        drop(partial);
        assert_eq!(io.discarded_history_bytes(), 128);
        assert_eq!(admission.charged(), 42);

        archive.manifests[0].manifest_sha256[0] ^= 1;
        let broken = head.with_cold_archive(table.clone(), archive).unwrap();
        let mut admission = Admission::typed_read(&memory).unwrap();
        let reader = FeedReader::open(&broken, &storage, &table, &mut admission, None).await.unwrap();
        assert!(reader.points([a, c].into_iter()).await.is_err());
        let reader = FeedReader::open(&broken, &storage, &table, &mut admission, None).await.unwrap();
        assert!(reader.ranges(&[(Vec::new(), None)], None).await.is_err());
        assert_eq!(admission.charged(), 0);
    }

    /// A closed version outside the read's window can still be where a shown row starts. Archiving it must not move that
    /// start.
    #[tokio::test]
    async fn a_row_starts_where_an_archived_newer_version_ended() {
        let table = TableRef::new("app", "products");
        let store = rtdb_unit_store::memory::writer();
        let pool = Arc::new(BufferPool::new(store.clone(), 16 << 20, rtdb_effects::system::monotonic()));
        let memory = MemoryBudget::new(32 << 20);
        let cut = Cut { basis: Basis::new([1; 16], 3), system_time: Timestamp(300) };
        let base = HeadState::empty(
            SpaceId([1; 32]), DbHead::genesis([1; 16]).advance(cut).unwrap(),
            &store, PageCache::new(memory.clone()), Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        let cells = |id: u8| StructFields::from([("_id".into(), Value::Binary(vec![id])), ("score".into(), Value::I64(1))]);
        let mut batch = TransactionBuffer::new(base.snapshot().clone(),
            TransactionKey { tx_id: TxId(3), system_time: cut.system_time }, memory.clone()).unwrap();
        batch.put_byte_key(table.clone(), cells(b'z'), Interval::ALL).unwrap();
        let live = base.snapshot().with_applied(&batch.stage().unwrap()).unwrap();
        let iid = live.iids(&table).of(&EntityId::Binary(vec![b'a']));
        // Transaction 1 writes the row from 50 on. Transaction 2 then writes it over [0, 100).
        let version = |transaction: i64, valid: Interval, recency: Timestamp| StoredEvent {
            position: Some(EventPosition { transaction: TxId(transaction), ordinal: 0 }),
            origin: None, commit_position: 0, entity_key: None, iid,
            system_from: Timestamp(100 * transaction), valid_time: valid, recency: Some(recency),
            operation: StoredOperation::Put(cells(b'a')),
        };
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000029/00".parse().unwrap();
        let mut runs = Vec::new();
        for (at, day, event) in [
            (1, None, version(1, Interval::from_micros(50, i64::MAX).unwrap(), Timestamp::MAX)),
            (2, Some(CivilDate::from_epoch_day(10).unwrap()), version(2, Interval::from_micros(0, 100).unwrap(), Timestamp(100))),
        ] {
            let fields = StructFields::from([
                ("_id".into(), Value::Binary(Vec::new()).logical_type()), ("score".into(), Value::I64(0).logical_type()),
            ]);
            let page = build_event_batch(std::slice::from_ref(&event), Some(fields), None).unwrap();
            let data = write_file(&page.schema(), std::slice::from_ref(&page), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
            let mut builder = MetadataBuilder::new(true, false, StatsSeed::from_subkey(&[1; 32]));
            builder.write_leaf(&page).unwrap();
            let (metadata, _) = builder.finish(rtdb_fold_core::erasure::VALID_TIME_GRAIN_MICROS).unwrap();
            let directory = PageDirectory::capture_bytes(&data, &memory).unwrap();
            let meta = metadata.with_page_directory(&directory).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
            let object = |sequence| ObjectKey::new(PhysicalObjectName { sequence, ..producer }.to_string()).unwrap();
            let (data_key, meta_key) = (object(2 * at), object(2 * at + 1));
            let data = store.put_unit(&UnitName::new(data_key.clone()).unwrap(), &ARROW_FILE, data.into()).await.unwrap();
            let meta = store.put_unit(&UnitName::new(meta_key.clone()).unwrap(), &ARROW_FILE, meta.into()).await.unwrap();
            let recency = event.recency.unwrap();
            runs.push(ColdRunEntry {
                source: None, data_key, meta_key,
                trie_key: TrieKey::new(2, day, vec![], Version(at)).unwrap(),
                min_system_from: event.system_from, max_system_from: event.system_from,
                min_recency: recency, max_recency: recency,
                byte_len: data.length, meta_byte_len: Some(meta.length),
                data_sha256: Some(data.sha256), meta_sha256: Some(meta.sha256), first: Some(Version(at)),
                compartment_unit: None, erase_settled_through: Version(0), iids: None,
            });
        }
        let (newer, older) = (runs.pop().unwrap(), runs.pop().unwrap());
        let hot = |runs: &[&ColdRunEntry]| {
            let tries = TrieCatalog::default()
                .with_live_tries(table.clone(), runs.iter().map(|run| run.to_catalog_trie(None).unwrap())).unwrap();
            base.clone().with_snapshot(live.clone().with_trie_catalog(Arc::new(tries)))
        };
        let manifest = ColdManifest::new(vec![newer.clone()]).unwrap();
        let mut archive = ColdArchiveRoot::default();
        archive.push_summary(
            put_cold_manifest(&store, ObjectKey::new("~objects/cold/starts.rcm").unwrap(), &manifest).await.unwrap(),
        ).unwrap();
        let archived = hot(&[&older]).with_cold_archive(table.clone(), archive).unwrap();
        for head in [hot(&[&older, &newer]), archived] {
            let mut admission = Admission::typed_read(&memory).unwrap();
            let (histories, _) = seek_iids_projected_with_zone_map(
                &head, &pool, &table, cut, rtdb_read::filter::ValidSelect::At(200), Timestamp(200), &[iid], None,
                &mut admission, None, None, |_| Ok(Some(())), |_| 0,
            ).await.unwrap();
            let mut timeline = rtdb_index::derive::Timeline::new();
            let shown: Vec<_> = histories[0].iter().flat_map(|event| timeline.take(rtdb_index::derive::Edit {
                lo: event.header.valid_time.lower().0, hi: event.header.valid_time.upper().0, shows: event.put.is_some(), erases: false,
            })).filter(|&(from, to)| from <= 200 && 200 < to).collect();
            assert_eq!(shown, [(100, i64::MAX)]);
        }
    }
}
