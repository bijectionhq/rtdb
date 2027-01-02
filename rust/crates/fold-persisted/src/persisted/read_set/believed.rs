//! The read of a row that a write of it depends on ([`ReadKey::Believed`]), the read of a row since a basis
//! ([`ReadKey::Since`]), and the read of the rows that a page of a feed tells of.
//!
//! A row that every commit writes again has one version that stands, and all its history behind it. The read takes the live
//! versions first and then the files, the one written last first, and leaves each file whose last position is below the
//! version that settles the row. So it reads what the decision needs, not what the history holds.

use rtdb_format::metadata::iid_path::path_contains;
use rtdb_format_keys::table_keys::TableSlug;

use super::*;
use crate::persisted::{
    cold_manifests::matching_cold_tries,
    page_choice, page_fetch,
    page_reader::{RoutedPages, point_cancelled, route_pages, visit_routed_pages},
    point_routes::Files,
    visible::{BelievedHistory, Window},
};
use rtdb_format::{page_ids, page_walk::leaves_out};
use rtdb_storage_encoding::coord::Version;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod believed_step;
use believed_step::{LiveRun, OpenMode, PageRoute, Prefix, Visit};

// A version that a restore undid is never offered: the file that holds it is read under the cap of the restore, which hides
// the version before it is judged, a file written later has the cap applied, and the live versions start again at the cut.

/// How a read opens the versions that it holds.
#[derive(Clone, Copy, Default)]
struct Opening<'c> {
    /// The columns to read of a put, all of them without a list.
    columns: Option<&'c [String]>,
    /// The read is for a page of a feed: it is charged before a version is opened, counted, and reads files ahead.
    page: bool,
    /// A cell that no reader decodes is left out of its put and named, instead of ending the read.
    aside: bool,
}

/// The memory held while a version is opened.
type Lease = Option<Arc<MemoryReservation>>;

fn live_run(opening: Opening<'_>, headers: &[EventHeader]) -> LiveRun {
    if opening.page { LiveRun::Feed } else {
        LiveRun::Row { newest_first: headers.is_sorted_by(|a, b| !later::is_later(Some(a.precedence()), b.precedence())) }
    }
}

const INLINE_LOCATED: usize = 4;

enum LocatedRun<R> {
    Inline { len: usize, buf: [Option<(EventHeader, R)>; INLINE_LOCATED] },
    Heap(Vec<(EventHeader, R)>),
}

impl<R> LocatedRun<R> {
    fn new() -> Self {
        Self::Inline { len: 0, buf: [const { None }; INLINE_LOCATED] }
    }

    fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => *len,
            Self::Heap(v) => v.len(),
        }
    }

    #[cfg(test)]
    fn first(&self) -> Option<&(EventHeader, R)> {
        match self {
            Self::Inline { len, buf } => (*len > 0).then(|| buf[0].as_ref()).flatten(),
            Self::Heap(v) => v.first(),
        }
    }

    fn push_live(&mut self, item: (EventHeader, R), scratch: &mut Option<Arc<MemoryReservation>>, memory: &Arc<MemoryBudget>) -> Result<()> {
        match self {
            Self::Inline { len, buf } => {
                if let Some(slot) = buf.get_mut(*len) {
                    *slot = Some(item);
                    *len += 1;
                    return Ok(());
                }
                let mut vec = Vec::new();
                let mut res = memory.reserve(0)?;
                for slot in buf {
                    reserve_location(&mut vec, &mut res)?;
                    if let Some(entry) = slot.take() {
                        vec.push(entry);
                    }
                }
                reserve_location(&mut vec, &mut res)?;
                vec.push(item);
                *scratch = Some(res);
                *self = Self::Heap(vec);
                Ok(())
            }
            Self::Heap(vec) => {
                let res = match scratch {
                    Some(res) => res,
                    None => scratch.insert(memory.reserve(0)?),
                };
                reserve_location(vec, res)?;
                vec.push(item);
                Ok(())
            }
        }
    }

    fn retain(&mut self, mut keep: impl FnMut(&(EventHeader, R)) -> bool) {
        match self {
            Self::Inline { len, buf } => {
                let mut retained = 0;
                for slot in buf.iter_mut().take(*len) {
                    if slot.as_ref().is_some_and(&mut keep) {
                        retained += 1;
                    } else {
                        *slot = None;
                    }
                }
                buf.sort_by_key(Option::is_none);
                *len = retained;
            }
            Self::Heap(vec) => vec.retain(keep),
        }
    }

    fn sort_by_precedence_desc(&mut self) {
        match self {
            Self::Inline { buf, .. } => {
                buf.sort_by_key(|entry| std::cmp::Reverse(entry.as_ref().map(|(header, _)| header.precedence())));
            }
            Self::Heap(vec) => vec.sort_by_key(|(header, _)| std::cmp::Reverse(header.precedence())),
        }
    }

    fn with_headers<T>(&self, f: impl FnOnce(&[EventHeader]) -> T) -> T {
        let (inline, heap): (&[_], &[_]) = match self {
            Self::Inline { buf, .. } => (buf, &[]),
            Self::Heap(vec) => (&[], vec),
        };
        let headers = inline.iter().flatten().chain(heap).map(|(header, _)| *header);
        let mut stack = [EventHeader {
            position: None,
            commit_position: 0,
            iid: Iid::MIN,
            system_from: Timestamp::MIN,
            valid_time: rtdb_value::time::Interval::ALL,
            op: EventOp::Put,
        }; 8];
        if let Some(prefix) = stack.get_mut(..self.len()) {
            for (dst, header) in prefix.iter_mut().zip(headers) {
                *dst = header;
            }
            f(prefix)
        } else {
            f(&headers.collect::<Vec<_>>())
        }
    }

    fn take_first(&mut self, wanted: usize, mut f: impl FnMut(EventHeader, R) -> Result<bool>) -> Result<()> {
        match self {
            Self::Inline { len, buf } => {
                let count = believed_step::take_count(wanted, *len);
                for slot in buf.iter_mut().take(count) {
                    if let Some((header, row)) = slot.take()
                        && !f(header, row)?
                    {
                        break;
                    }
                }
            }
            Self::Heap(vec) => {
                for (header, row) in vec.drain(..believed_step::take_count(wanted, vec.len())) {
                    if !f(header, row)? {
                        break;
                    }
                }
            }
        }
        Ok(())
    }
}

fn reserve_location<R>(located: &mut Vec<(EventHeader, R)>, scratch: &mut Arc<MemoryReservation>) -> Result<()> {
    let stride = size_of::<(EventHeader, R)>();
    if let Some((more, bytes)) = believed_step::location_growth(located.len(), located.capacity(), stride) {
        Arc::get_mut(scratch).ok_or_else(miss)?.extend(bytes)?;
        located.reserve_exact(more);
    }
    Ok(())
}

/// Select live locations before acquiring batch handles. A live leaf
/// orders equal IIDs by insertion, which need not be version precedence.
/// Only a proven newest-first run can stop at an early settling prefix.
/// Feed windows must also notice puts newer than the page, so keep their
/// entire admitted run for the page walker.
fn live_locations(
    history: &BelievedHistory, headers: &[EventHeader], opening: Opening<'_>, admits: impl Fn(EventHeader) -> bool,
    memory: &Arc<MemoryBudget>,
) -> Result<(LocatedRun<usize>, Option<Arc<MemoryReservation>>)> {
    let mut plan = believed_step::first_check(live_run(opening, headers));
    let mut located = LocatedRun::new();
    let mut scratch = None;
    for (offset, header) in headers.iter().copied().enumerate() {
        if !admits(header) { continue; }
        located.push_live((header, offset), &mut scratch, memory)?;
        if believed_step::checks_prefix(plan, located.len()) {
            let wanted = located.with_headers(|prefix| history.wanted(prefix));
            let Some(next) = believed_step::after_check(located.len(), wanted) else { break };
            plan = next;
        }
    }
    if matches!(plan, Prefix::SortAll) { located.sort_by_precedence_desc(); }
    Ok((located, scratch))
}

/// The rows of one read: their ids, in order, and what is held of each.
struct Rows<'i> {
    iids: &'i [Iid],
    histories: &'i mut [BelievedHistory],
    opening: Opening<'i>,
}

impl Rows<'_> {
    /// The rows that a file in `part` whose last position is `last` may still add to.
    fn open_to(&self, part: &[u8], last: Option<u64>) -> Vec<Iid> {
        rtdb_storage_encoding::rows::gather(self.iids.len(), |at| {
            let (iid, history) = (self.iids.get(at)?, self.histories.get(at)?);
            believed_step::is_open(path_contains(part, *iid), history.takes_file(last)).then_some(*iid)
        })
    }

    /// Whether a page of rows within `bounds` whose newest version has the system time `newest` may still add to one.
    fn takes_page(&self, bounds: Option<(Iid, Iid)>, newest: Option<Timestamp>) -> bool {
        page_fetch::any_takes(self.histories, page_ids::selected_on(self.iids, bounds), |history| history.takes_page(newest))
    }

    /// The least settling position, or zero while any row is open.
    fn settled_from(&self) -> Option<u64> {
        self.histories.iter().map(|history| believed_step::position_of(history.settled_at()))
            .reduce(believed_step::earlier_settled)
    }
}

impl Reader<'_> {
    /// The versions of each row of `asked` that stand at the cut from its least valid time on, newest first: down to those that
    /// settle that time, or to its newest erase. The caller supplies distinct ids in increasing order.
    pub(super) async fn believed_histories(
        &self, table: &TableRef, asked: &[(Iid, Timestamp)], charge: &mut ChargeEvent<'_>,
    ) -> Result<Vec<Vec<StoredEvent>>> {
        let mut ids = Vec::with_capacity(asked.len());
        let mut histories = Vec::with_capacity(asked.len());
        for &(iid, from) in asked {
            ids.push(iid);
            histories.push(BelievedHistory::over(Window::standing(from)));
        }
        self.windowed_histories_parts(table, &ids, &mut histories, Opening::default(), charge).await?;
        Ok(histories.into_iter().map(BelievedHistory::into_events).collect())
    }

    /// As [`Self::believed_histories`], with a cell that no reader decodes left out of its put. Beside the versions of a row
    /// come the columns of such cells, for whoever may not go on without them.
    pub(super) fn standing_histories_live(
        &self, table: &TableRef, asked: &[(Iid, Timestamp)], charge: &mut ChargeEvent<'_>,
    ) -> Result<impl Iterator<Item = (Vec<StoredEvent>, visible::Aside)> + use<>> {
        let opening = Opening { aside: true, ..Opening::default() };
        let (single, many) = if let &[(iid, from)] = asked {
            let mut history = BelievedHistory::over(Window::standing(from));
            let stride = believed_step::history_stride(size_of::<Iid>(), size_of::<BelievedHistory>());
            let _scratch = self.memory.reserve_owned(believed_step::scratch_bytes(1, stride))?;
            let mut rows = Rows { iids: &[iid], histories: std::slice::from_mut(&mut history), opening };
            self.take_live_rows(table, &mut rows, charge)?;
            (Some(history), Vec::new())
        } else {
            let mut ids = Vec::with_capacity(asked.len());
            let mut histories = Vec::with_capacity(asked.len());
            for &(iid, from) in asked {
                ids.push(iid);
                histories.push(BelievedHistory::over(Window::standing(from)));
            }
            let stride = believed_step::history_stride(size_of::<Iid>(), size_of::<BelievedHistory>());
            let _scratch = self.memory.reserve_owned(believed_step::scratch_bytes(ids.len(), stride))?;
            let mut rows = Rows { iids: &ids, histories: &mut histories, opening };
            self.take_live_rows(table, &mut rows, charge)?;
            (None, histories)
        };
        Ok(single.into_iter().chain(many).map(BelievedHistory::into_parts))
    }

    pub(super) async fn standing_histories(
        &self, table: &TableRef, asked: &[(Iid, Timestamp)], charge: &mut ChargeEvent<'_>,
    ) -> Result<impl Iterator<Item = (Vec<StoredEvent>, visible::Aside)> + use<>> {
        let opening = Opening { aside: true, ..Opening::default() };
        let (single, many) = if let &[(iid, from)] = asked {
            let mut history = BelievedHistory::over(Window::standing(from));
            self.windowed_histories_parts(table, &[iid], std::slice::from_mut(&mut history), opening, charge).await?;
            (Some(history), Vec::new())
        } else {
            let mut ids = Vec::with_capacity(asked.len());
            let mut histories = Vec::with_capacity(asked.len());
            for &(iid, from) in asked {
                ids.push(iid);
                histories.push(BelievedHistory::over(Window::standing(from)));
            }
            self.windowed_histories_parts(table, &ids, &mut histories, opening, charge).await?;
            (None, histories)
        };
        Ok(single.into_iter().chain(many).map(BelievedHistory::into_parts))
    }

    /// Synchronous live-only variant of [`Self::histories_since`] when `table` has no persisted files.
    pub(super) fn histories_since_live(
        &self, table: &TableRef, asked: &[(Iid, u64)], charge: &mut ChargeEvent<'_>,
    ) -> Result<Vec<Vec<StoredEvent>>> {
        let opening = Opening::default();
        if let &[(iid, basis)] = asked {
            let mut history = BelievedHistory::over(Window::since(basis));
            let stride = believed_step::history_stride(size_of::<Iid>(), size_of::<BelievedHistory>());
            let _scratch = self.memory.reserve_owned(believed_step::scratch_bytes(1, stride))?;
            let mut rows = Rows { iids: &[iid], histories: std::slice::from_mut(&mut history), opening };
            self.take_live_rows(table, &mut rows, charge)?;
            return Ok(vec![history.into_events()]);
        }
        let mut ids = Vec::with_capacity(asked.len());
        let mut histories = Vec::with_capacity(asked.len());
        for &(iid, basis) in asked {
            ids.push(iid);
            histories.push(BelievedHistory::over(Window::since(basis)));
        }
        let stride = believed_step::history_stride(size_of::<Iid>(), size_of::<BelievedHistory>());
        let _scratch = self.memory.reserve_owned(believed_step::scratch_bytes(ids.len(), stride))?;
        let mut rows = Rows { iids: &ids, histories: &mut histories, opening };
        self.take_live_rows(table, &mut rows, charge)?;
        Ok(histories.into_iter().map(BelievedHistory::into_events).collect())
    }

    /// The versions of each row of `asked` written after the position of its basis, or without a position, and those that stood
    /// at that basis, newest first and without the masks of an erase. The caller supplies distinct ids in increasing order.
    pub(super) async fn histories_since(
        &self, table: &TableRef, asked: &[(Iid, u64)], charge: &mut ChargeEvent<'_>,
    ) -> Result<Vec<Vec<StoredEvent>>> {
        let mut ids = Vec::with_capacity(asked.len());
        let mut histories = Vec::with_capacity(asked.len());
        for &(iid, basis) in asked {
            ids.push(iid);
            histories.push(BelievedHistory::over(Window::since(basis)));
        }
        self.windowed_histories_parts(table, &ids, &mut histories, Opening::default(), charge).await?;
        Ok(histories.into_iter().map(BelievedHistory::into_events).collect())
    }

    /// The versions of each row of `iids` that a page over `window` tells of, each later erase of the row, and those that stood
    /// at its start. Of a put only `columns` are read. The caller supplies distinct ids in increasing order.
    pub(super) async fn page_histories(
        &self, table: &TableRef, iids: &[Iid], window: FeedWindow, columns: Option<&[String]>, charge: &mut ChargeEvent<'_>,
    ) -> Result<Vec<BelievedHistory>> {
        let window = Window::told(window.since, window.through);
        let mut histories: Vec<_> = iids.iter().map(|_| BelievedHistory::over(window)).collect();
        self.windowed_histories_parts(table, iids, &mut histories, Opening { columns, page: true, aside: false }, charge).await?;
        Ok(histories)
    }

    fn take_live_rows(&self, table: &TableRef, rows: &mut Rows<'_>, charge: &mut ChargeEvent<'_>) -> Result<()> {
        let iids = rows.iids;
        let opening = rows.opening;
        for segment in self.snapshot.iter_segments(table) {
            let (single, many) = if let &[iid] = iids {
                let prepaid = self.memory.is_prepaid().then_some(&self.memory);
                (Some(segment.iid_rows(iid, prepaid)?), Vec::new())
            } else {
                (None, segment.read_set_rows(iids, &self.memory)?)
            };
            for ((leaf, range), history) in single.into_iter().chain(many).zip(rows.histories.iter_mut()) {
                let Some(leaf) = leaf else { continue; };
                let headers = leaf.headers.get(range.clone()).ok_or_else(miss)?;
                let locations = leaf.located.get(range).ok_or_else(miss)?;
                let (located, _live) = live_locations(history, headers, opening, |header| self.admits_header(header), &self.memory)?;
                let read = |offset: usize| {
                    let row = segment.row_at(*numbered(locations, offset, miss)?)?;
                    let (event, unread, lease) = self.open_live_version(&row.batch, row.row, opening)?;
                    Ok::<_, Anomaly>((Some(event), unread, lease))
                };
                self.take_wanted(table, history, located, opening, read, charge)?;
            }
        }
        Ok(())
    }

    async fn windowed_histories_parts(
        &self, table: &TableRef, iids: &[Iid], histories: &mut [BelievedHistory], opening: Opening<'_>, charge: &mut ChargeEvent<'_>,
    ) -> Result<()> {
        let stride = believed_step::history_stride(size_of::<Iid>(), size_of::<BelievedHistory>());
        let _scratch = self.memory.reserve_owned(believed_step::scratch_bytes(iids.len(), stride))?;
        let mut rows = Rows { iids, histories, opening };
        self.take_live_rows(table, &mut rows, charge)?;
        if let Some(entry) = self.snapshot.table_entry(table) {
            let point = believed_step::sole_point(iids).copied();
            let mut files = self.files(table, point)?;
            // A file without a known last position is always opened. Behind the others, its pages can be left by their times.
            files.sort_by_key(|file| std::cmp::Reverse((file.written_through(), file.key.through())));
            for file in files {
                Box::pin(self.take_file(table, &entry.slug, file, &mut rows, charge)).await?;
            }
            if self.snapshot.cold_archive(table).is_some() {
                // The key of an archived run says nothing of this history where a fork or a restore inherits runs.
                let inherits = self.snapshot.inherited_cold_cap(table, Version(0)).is_some();
                let written = Version(believed_step::archive_floor(inherits, rows.settled_from()));
                let cold = Box::pin(matching_cold_tries(
                    &self.snapshot, self.storage, &self.memory, table, self.effective_cold_window(), written,
                    |entry| Ok(iids.iter().any(|&iid| entry.matches_iid(iid))), None,
                )).await?;
                for file in cold.iter().rev() {
                    Box::pin(self.take_file(table, &entry.slug, file, &mut rows, charge)).await?;
                }
            }
        }
        Ok(())
    }

    fn check_history_read(&self) -> Result<()> {
        if self.cancellation.is_cancelled() { Err(point_cancelled()) } else { Ok(()) }
    }

    async fn route_history(&self, slug: &TableSlug, file: &CatalogTrie, rows: &Rows<'_>) -> Result<Option<(Vec<Iid>, RoutedPages)>> {
        let open = rows.open_to(file.key.part(), file.written_through().map(|last| last.0));
        if open.is_empty() { return Ok(None); }
        let selected = EventSelection::Selected(&open);
        let check = || self.check_history_read();
        check()?;
        let evidence = &self.snapshot.live().point_routes;
        let pool = self.storage.read_memory();
        let files = Files::of(file);
        use super::reader::Bounds;
        let seen = SeenFile { trie: file, partition: None, evidence, pool, files };
        if leaves_out(seen.partition(), seen.recorded(), |id| seen.may_hold(id), |lower, upper| selected.meets(*lower, *upper), selected.small_points()) { return Ok(None); }
        let mut routed = route_pages(self.storage, &self.memory, check, slug, file, |first, last| selected.meets(first, last)).await?;
        let learning = learned_route(evidence, pool, selected, files, file, &routed);
        if let Some(route) = routed.retain_points(&self.memory, check, &open, learning).await? { evidence.publish(route); }
        Ok(Some((open, routed)))
    }

    /// Adds what one file holds of the rows that are open to it.
    async fn take_file(
        &self, table: &TableRef, slug: &TableSlug, file: &CatalogTrie, rows: &mut Rows<'_>, charge: &mut ChargeEvent<'_>,
    ) -> Result<()> {
        let Some((open, mut routed)) = self.route_history(slug, file, rows).await? else { return Ok(()) };
        let check = || self.check_history_read();
        match believed_step::page_route(rows.opening.page, routed.pages.len(), open.len()) {
            PageRoute::Prefetch => {
                return visit_routed_pages(
                    routed, &self.memory, &self.cancellation, rows.opening.columns, None, self.prefetch,
                    |_, events| self.take_page(table, file, (events, false, None), rows, charge),
                ).await;
            }
            PageRoute::Direct => {
                let pages: Vec<usize> = routed.pages.keys().copied().collect();
                for page in pages {
                    check()?;
                    let (events, sorted, _charge) = routed.routed_page(page, &self.memory).await?;
                    self.take_page(table, file, (&events, sorted, None), rows, charge)?;
                }
                return Ok(());
            }
            PageRoute::NewestFirst => {}
        }
        drop(routed);
        self.take_split(table, slug, file, rows, charge, open).await
    }

    async fn take_split(
        &self, table: &TableRef, slug: &TableSlug, file: &CatalogTrie, rows: &mut Rows<'_>, charge: &mut ChargeEvent<'_>, open: Vec<Iid>,
    ) -> Result<()> {
        let check = || self.check_history_read();
        // More pages than rows: the file parts the history of a row by time, and the newest page comes first.
        let mut keyed = self.open_history_file(slug, file).await?;
        let mut pages: Vec<_> = matching_pages(&keyed.pages, self.looks(page_choice::Rows::Each(&open)))
            .map(|page| (page.page, page.iids, page.times.max_system_from))
            .collect();
        pages.sort_by_key(|(_, _, newest)| std::cmp::Reverse(believed_step::page_rank(newest.map(|time| time.0))));
        for (page, bounds, newest) in pages {
            check()?;
            if !rows.takes_page(bounds, newest) || !keyed.admits_points(page, &open, &self.memory).await? { continue; }
            let (events, sorted, _charge) = keyed.event_page_with_order(page, &self.memory, rows.opening.columns).await?;
            self.storage.record_page_visit(|| events.arrow().get_array_memory_size());
            self.take_page(table, file, (&events, sorted, bounds), rows, charge)?;
        }
        Ok(())
    }

    /// Adds the versions that stand on one page, given with whether its rows are in the order of their ids and with its bounds.
    fn take_page(
        &self, table: &TableRef, file: &CatalogTrie, (events, sorted, bounds): (&EventBatch, bool, Option<(Iid, Iid)>),
        rows: &mut Rows<'_>, charge: &mut ChargeEvent<'_>,
    ) -> Result<()> {
        let mut held = collect_matching_page_rows(file, events, sorted, rows.iids, bounds, &|header| self.admits_header(header))?;
        let opening = rows.opening;
        held.sort_by_key(|(index, _, header)| (*index, std::cmp::Reverse(header.precedence())));
        for one in held.chunk_by(|(left, ..), (right, ..)| left == right) {
            let Some((index, ..)) = one.first() else { continue };
            let located = LocatedRun::Heap(one.iter().map(|(_, row, header)| (*header, *row)).collect());
            let history = numbered_mut(rows.histories, *index)?;
            let read = |row| {
                let (event, unread, lease) = self.open_version(events, row, opening)?;
                Ok::<_, Anomaly>((file.clip_event(event), unread, lease))
            };
            self.take_wanted(table, history, located, opening, read, charge)?;
        }
        Ok(())
    }

    fn open_live_version(&self, batch: &crate::live::IndexBatch, row: usize, opening: Opening<'_>) -> Result<(StoredEvent, Vec<String>, Lease)> {
        if !batch.is_compact() {
            return self.open_version(batch.view(), row, opening);
        }
        match believed_step::open_mode(opening.aside, opening.page) {
            OpenMode::SetAside | OpenMode::Whole => Ok((batch.read_event(row)?, Vec::new(), None)),
            OpenMode::Feed => {
                let lease = batch.reserve_event_read(row, opening.columns, &self.memory)?;
                let event = batch.read_event_with_put_columns(row, opening.columns)?;
                self.storage.record_feed_event(false, || feed_event_bytes(&event).ok());
                Ok((event, Vec::new(), Some(lease)))
            }
        }
    }

    fn open_version(&self, batch: &EventBatch, row: usize, opening: Opening<'_>) -> Result<(StoredEvent, Vec<String>, Lease)> {
        match believed_step::open_mode(opening.aside, opening.page) {
            OpenMode::SetAside => {
                let (event, unread) = batch.read_event_set_aside(row)?;
                Ok((event, unread, None))
            }
            OpenMode::Whole => Ok((batch.read_event(row)?, Vec::new(), None)),
            OpenMode::Feed => {
                let lease = batch.reserve_event_read(row, opening.columns, &self.memory)?;
                let event = batch.read_event_with_put_columns(row, opening.columns)?;
                self.storage.record_feed_event(false, || feed_event_bytes(&event).ok());
                Ok((event, Vec::new(), Some(lease)))
            }
        }
    }

    fn wanted_prefix<R>(
        &self, located: &mut LocatedRun<R>, history: &mut BelievedHistory, opening: Opening<'_>,
    ) -> Option<(usize, bool)> {
        if opening.page {
            for _ in 0..located.len() { self.storage.record_feed_visit(false); }
        }
        located.retain(|(header, _)| !history.leaves_out(*header));
        let len = located.len();
        if believed_step::no_locations(len) { return None; }
        let wanted = located.with_headers(|headers| history.wanted(headers));
        let older = believed_step::leaves_older(wanted, len);
        Some((wanted, older))
    }

    fn masked_visit(
        &self, table: &TableRef, history: &BelievedHistory, page: bool, header: EventHeader, event: Option<StoredEvent>, unread: Vec<String>,
    ) -> Visit<StoredEvent, Vec<String>> {
        let erased = self.snapshot.lineage_erasures();
        let Some(event) = event else { return Visit::Pass };
        let event = if history.is_raw() {
            Some(event)
        } else if page {
            masked_feed_event(erased, table, event)
        } else {
            masked_stored_event(erased, table, event)
        };
        let passes = event.is_none() && history.passes_erased(header);
        let tagged = event.map(|event| {
            let put = matches!(event.operation, StoredOperation::Put(_));
            (event, put)
        });
        believed_step::after_mask(tagged, passes, unread)
    }

    /// Reads those versions of one source, newest first, that stand beside the ones held, and leaves the rest undecoded.
    /// A version that an erase redacted still stands in its place, and one that an erase of the row took away took every
    /// older one with it, so none below either shows.
    fn take_wanted<R>(
        &self, table: &TableRef, history: &mut BelievedHistory, mut located: LocatedRun<R>, opening: Opening<'_>,
        mut read: impl FnMut(R) -> Result<(Option<StoredEvent>, Vec<String>, Lease)>, charge: &mut ChargeEvent<'_>,
    ) -> Result<()> {
        let Some((wanted, older)) = self.wanted_prefix(&mut located, history, opening) else { return Ok(()) };
        let mut events = Vec::with_capacity(wanted);
        located.take_first(wanted, |header, row| {
            let (event, unread, _lease) = read(row)?;
            match self.masked_visit(table, history, opening.page, header, event, unread) {
                Visit::Pass => Ok(true),
                Visit::Stop => {
                    history.erase(header);
                    Ok(false)
                }
                Visit::Offer(event, marks) => {
                    if let Some(columns) = marks { history.leave_unread(header, columns); }
                    charge(&event)?;
                    events.push(event);
                    Ok(true)
                }
            }
        })?;
        if older { history.leave_older(); }
        history.take(events);
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_catalog::{ForkCap, TableCatalog, TrieCatalog, proto::publication, sealed_under};
    use rtdb_fold_core::erasure::{EraseMark, LineageErasures, VALID_TIME_GRAIN_MICROS};
    use rtdb_format::{batch::build_event_batch_with_recency, ipc::pages::ARROW_FILE, metadata::MetadataBuilder, page_directory::PageDirectory, trie::TrieConfig};
    use rtdb_format_keys::table_keys::TrieKey;
    use rtdb_ipc::write_file;
    use rtdb_unit_contract::unit_name::UnitName;
    use rtdb_storage_encoding::{id::StatsSeed, object::PhysicalObjectName, position::TxId, time::EventPosition};
    use {rtdb_storage_encoding::calendar::CivilDate, rtdb_value::time::Interval};

    use super::*;
    use crate::live::LiveIndex;

    pub(crate) const ROW: Iid = Iid([0x42; 16]);

    pub(crate) fn version(at: i64, valid_time: Interval, operation: StoredOperation) -> StoredEvent {
        StoredEvent {
            origin: None, entity_key: None, iid: ROW, commit_position: 0, recency: None,
            position: Some(EventPosition { transaction: TxId(at), ordinal: 0 }), system_from: Timestamp(at), valid_time, operation,
        }
    }

    pub(crate) fn put(at: i64) -> StoredOperation { StoredOperation::Put(StructFields::from([("v".into(), Value::I64(at))])) }

    pub(crate) struct Store {
        pub(crate) storage: Arc<BufferPool>,
        pub(crate) memory: Arc<MemoryBudget>,
        pub(crate) table: TableRef,
    }

    impl Store {
        pub(crate) fn new() -> Self {
            Self {
                storage: Arc::new(BufferPool::new(rtdb_unit_store::memory::writer(), 64 << 20, rtdb_effects::system::monotonic())),
                memory: MemoryBudget::new(256 << 20), table: TableRef::new("app", "rows"),
            }
        }

        /// Publishes `pages` as the file `key`. The pages of a dated file part one row by time.
        pub(crate) async fn file(&self, sequence: u64, key: TrieKey, mut pages: Vec<Vec<StoredEvent>>) -> CatalogTrie {
            let dated = key.recency().is_some();
            if dated {
                for event in pages.iter_mut().flatten() { event.recency = Some(Timestamp(event.system_from.0 + 1)); }
            }
            // Every page of a file declares the columns that its puts have.
            let columns: StructFields<_> = pages.iter().flatten().filter_map(|event| match &event.operation {
                StoredOperation::Put(cells) => Some(cells),
                _ => None,
            }).flat_map(|cells| cells.iter().map(|(name, value)| (name.clone(), value.logical_type()))).collect();
            let mut metadata = MetadataBuilder::new(dated, false, StatsSeed::from_subkey(&[0; 32]));
            let mut batches = Vec::new();
            let mut leaves = Vec::new();
            for page in &pages {
                let batch = build_event_batch_with_recency(page, Some(columns.clone()), None, dated).unwrap();
                let upper = page.iter().filter_map(|event| event.recency).max().unwrap_or(Timestamp::MAX);
                leaves.push((upper, metadata.write_leaf(&batch).unwrap()));
                batches.push(batch);
            }
            if dated { metadata.write_recency_branch(leaves).unwrap(); }
            let data = write_file(&batches[0].schema(), &batches, &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
            let directory = PageDirectory::capture_bytes(&data, &self.memory).unwrap();
            let (metadata, _) = metadata.finish(VALID_TIME_GRAIN_MICROS).unwrap();
            let metadata = metadata.with_page_directory(&directory).unwrap().write(&rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
            let producer: PhysicalObjectName = "~objects/00000000000040008000000000000007/00".parse().unwrap();
            let mut stored = Vec::new();
            for (offset, bytes) in [data, metadata].into_iter().enumerate() {
                let name = PhysicalObjectName { sequence: sequence * 2 + offset as u64, ..producer };
                let unit = UnitName::new(ObjectKey::new(name.to_string()).unwrap()).unwrap();
                let object = self.storage.object_store().put_unit(&unit, &ARROW_FILE, bytes.into()).await.unwrap();
                stored.push(publication::PhysicalObject {
                    name: Some(name.history_name().into()), sha256: Some(object.sha256.to_vec()), length: Some(object.length),
                    version: None, sealed: sealed_under(object.sealed.map(|sealed| (sealed.seal, sealed.pages))),
                });
            }
            let mut stored = stored.into_iter();
            CatalogTrie::published(&publication::File {
                data: stored.next(), metadata: stored.next(), trie_key: Some(key.to_string()), ..Default::default()
            }).unwrap()
        }

        pub(crate) fn snapshot(&self, files: Vec<CatalogTrie>) -> Snapshot {
            let tables = TableCatalog::default().with_entries_for([self.table.clone()]).unwrap();
            let tries = TrieCatalog::default().with_live_tries(self.table.clone(), files).unwrap();
            Snapshot::new(Arc::new(tries), Arc::new(tables), Arc::new(LiveIndex::new(None, TrieConfig::default())), rtdb_keys::memory::lineage_keys())
        }

        /// The row's believed versions from `from` on, and the pages that the read visited.
        async fn read(&self, files: Vec<CatalogTrie>, from: Timestamp) -> (Vec<StoredEvent>, u64) {
            let (storage, io) = self.storage.observe_io();
            let reader = Reader::whole(self.snapshot(files), &storage, Arc::clone(&self.memory));
            let mut histories = reader.believed_histories(&self.table, &[(ROW, from)], &mut |_| Ok(())).await.unwrap();
            (histories.remove(0), io.visited_pages())
        }

        /// The system times of the versions that a read since `basis` holds, and the pages that it visited.
        async fn times_since(&self, files: Vec<CatalogTrie>, basis: u64) -> (Vec<i64>, u64) {
            let (storage, io) = self.storage.observe_io();
            let reader = Reader::whole(self.snapshot(files), &storage, Arc::clone(&self.memory));
            let events = reader.histories_since(&self.table, &[(ROW, basis)], &mut |_| Ok(())).await.unwrap().remove(0);
            (events.iter().map(|event| event.system_from.0).collect(), io.visited_pages())
        }

        async fn believed_times(&self, files: Vec<CatalogTrie>) -> (Vec<i64>, u64) {
            let (events, visited) = self.read(files, Timestamp::MIN).await;
            (events.iter().map(|event| event.system_from.0).collect(), visited)
        }

        async fn whole(&self, files: Vec<CatalogTrie>) -> Vec<StoredEvent> {
            let reader = Reader::whole(self.snapshot(files), &self.storage, Arc::clone(&self.memory));
            reader.point_histories(&self.table, &[ROW], &mut AsideCells::default(), &mut |_| Ok(())).await.unwrap().remove(0)
        }
    }

    pub(crate) fn dated(through: u64) -> TrieKey { TrieKey::new(1, Some(CivilDate::from_epoch_day(0).unwrap()), Vec::new(), Version(through)).unwrap() }

    pub(crate) fn current(through: u64) -> TrieKey { TrieKey::new(1, None, Vec::new(), Version(through)).unwrap() }

    #[tokio::test]
    async fn a_row_has_one_history_alone_and_in_a_batch_and_a_batch_reads_a_page_once() {
        let store = Store::new();
        let rows: Vec<Iid> = (1..=9).map(|row| Iid([row; 16])).collect();
        let page = rows.iter().flat_map(|&iid| {
            [3, 2, 1].map(|at| StoredEvent { iid, ..version(at, Interval::ALL, put(at + i64::from(iid.0[0]))) })
        }).collect();
        let files = vec![store.file(1, current(3), vec![page]).await];
        let histories = async |iids: &[Iid]| {
            let (storage, io) = store.storage.observe_io();
            let reader = Reader::whole(store.snapshot(files.clone()), &storage, Arc::clone(&store.memory));
            (reader.point_histories(&store.table, iids, &mut AsideCells::default(), &mut |_| Ok(())).await.unwrap(), io.visited_pages())
        };
        let mut alone = Vec::new();
        for &row in &rows { alone.extend(histories(&[row]).await.0); }
        assert!(alone.iter().all(|history| history.len() == 3));
        for count in [2, 8, 9] {
            assert_eq!(histories(&rows[..count]).await, (alone[..count].to_vec(), 1));
        }
    }

    #[tokio::test]
    async fn a_single_standing_read_keeps_the_same_versions_as_its_place_in_a_batch() {
        use crate::live::{IndexBatch, StagedWrite, TableWrite};
        use rtdb_storage_encoding::position::TransactionKey;

        let store = Store::new();
        let ids = [1, 2, 3, 4].map(|n| Iid([n; 16]));
        let page = ids[..2].iter().map(|&iid| StoredEvent { iid, ..version(1, Interval::ALL, put(1)) }).collect();
        let file = store.file(1, current(1), vec![page]).await;
        let live = [ids[0], ids[2]].map(|iid| StoredEvent { iid, position: None, ..version(2, Interval::ALL, put(2)) });
        let batch = IndexBatch::copy_events(&live, &StructFields::new(), &store.memory).unwrap();
        let write = TableWrite::new(StructFields::new(), Some(batch));
        let tx = TransactionKey { tx_id: TxId(2), system_time: Timestamp(2) };
        let staged = StagedWrite::new(tx, None, BTreeMap::from([(store.table.clone(), write)])).unwrap();
        let snapshot = store.snapshot(vec![file]).with_applied_group(&[&staged]).unwrap();
        let reader = Reader::whole(snapshot, &store.storage, Arc::clone(&store.memory));
        let asked = ids.map(|iid| (iid, Timestamp::MIN));
        let mut charged = 0;
        let rows: Vec<_> = reader.standing_histories(&store.table, &asked, &mut |_| {
            charged += 1;
            Ok(())
        }).await.unwrap().collect();
        assert_eq!(rows.len(), asked.len());
        assert_eq!(charged, 3);
        for ((key, (events, aside)), at) in asked.iter().zip(&rows).zip([Some(2), Some(1), Some(2), None]) {
            assert!(aside.is_empty());
            assert_eq!(events.len(), usize::from(at.is_some()));
            assert_eq!(events.first().map(|event| (event.iid, event.system_from.0)), at.map(|t| (key.0, t)));
            let mut billed = 0;
            let alone: Vec<_> = reader.standing_histories(&store.table, std::slice::from_ref(key), &mut |_| {
                billed += 1;
                Ok(())
            }).await.unwrap().collect();
            assert_eq!(billed, events.len());
            assert_eq!(alone.len(), 1);
            assert_eq!(&alone[0].0, events);
            assert!(alone[0].1.is_empty());
        }
    }

    #[test]
    fn retained_locations_keep_their_order_across_inline_and_heap_storage() {
        let memory = MemoryBudget::new(1 << 16);
        for count in [4, 5, 12] {
            let mut rows = LocatedRun::new();
            let mut scratch = None;
            for at in 1..=count {
                rows.push_live((version(at, Interval::ALL, put(at)).header(), at), &mut scratch, &memory).unwrap();
            }
            rows.retain(|(_, at)| *at != 2);
            let mut expected: Vec<_> = (1..=count).filter(|at| *at != 2).collect();
            assert_eq!(rows.with_headers(|headers| headers.iter().map(|h| h.system_from.0).collect::<Vec<_>>()), expected);
            rows.sort_by_precedence_desc();
            expected.reverse();
            let mut visited = Vec::new();
            rows.take_first(usize::MAX, |_, at| {
                visited.push(at);
                Ok(true)
            }).unwrap();
            assert_eq!(visited, expected);
        }
    }

    #[test]
    fn a_live_history_stops_at_a_settling_prefix_only_when_its_order_allows_it() {
        let mut headers: Vec<_> = (1..=100_000).rev().map(|at| version(at, Interval::ALL, put(at)).header()).collect();
        let memory = MemoryBudget::new(1 << 16);
        let standing = BelievedHistory::over(Window::standing(Timestamp::MIN));
        let since = BelievedHistory::over(Window::since(49_990));
        for (history, expected) in [(&standing, 8), (&since, 16)] {
            let (rows, _charge) = live_locations(history, &headers, Opening::default(),
                |header| header.system_from <= Timestamp(50_000), &memory).unwrap();
            assert_eq!(rows.len(), expected);
            assert_eq!(rows.first().unwrap().1, 50_000);
        }
        headers.truncate(12);
        {
            let feed = Opening { page: true, ..Opening::default() };
            let (rows, _charge) = live_locations(&standing, &headers, feed, |_| true, &memory).unwrap();
            assert_eq!(rows.len(), 12);
        }
        headers.swap(0, 11);
        let (rows, _charge) = live_locations(&standing, &headers, Opening::default(), |_| true, &memory).unwrap();
        assert_eq!(rows.len(), 12);
        assert_eq!(rows.first().unwrap().1, 11);
    }

    #[tokio::test]
    async fn a_write_of_a_row_with_a_hundred_thousand_versions_reads_one_page() {
        let store = Store::new();
        let pages = (0..100).map(|page| {
            (1..=1_000).rev().map(|at| version(page * 1_000 + at, Interval::ALL, put(at))).collect()
        }).collect();
        let history = store.file(1, dated(100_000), pages).await;

        assert_eq!(store.believed_times(vec![history.clone()]).await, (vec![100_000], 1), "the newest page settles the row");

        let newest = version(100_001, Interval::ALL, put(1));
        let head = store.file(2, current(100_001), vec![vec![newest]]).await;
        assert_eq!(store.believed_times(vec![history.clone(), head]).await, (vec![100_001], 1), "the history stays closed");

        let deleted = version(100_002, Interval::ALL, StoredOperation::DELETE);
        let head = store.file(3, current(100_002), vec![vec![deleted]]).await;
        assert_eq!(store.believed_times(vec![history, head]).await, (vec![100_002], 1), "a delete settles its row");
    }

    #[tokio::test]
    async fn a_write_from_now_on_reads_one_page_of_a_row_whose_versions_each_hold_from_their_commit_on() {
        let store = Store::new();
        let pages = (0..100).map(|page| {
            (1..=1_000).rev().map(|at| page * 1_000 + at).map(|at| version(at, Interval::from_micros(at, i64::MAX).unwrap(), put(at))).collect()
        }).collect();
        let files = vec![store.file(1, dated(100_000), pages).await];
        let times = |events: Vec<StoredEvent>| events.iter().map(|event| event.system_from.0).collect::<Vec<_>>();
        for from in [100_000, 200_000] {
            let (events, visited) = store.read(files.clone(), Timestamp(from)).await;
            assert_eq!((times(events), visited), (vec![100_000], 1));
        }
        let (events, visited) = store.read(files.clone(), Timestamp(99_998)).await;
        assert_eq!((times(events), visited), (vec![100_000, 99_999, 99_998], 1), "a write into the past reads the versions that it ends");
    }

    #[tokio::test]
    async fn a_check_since_a_basis_reads_the_changes_after_it_of_a_row_with_a_hundred_thousand_versions() {
        let store = Store::new();
        let pages = (0..100).map(|page| {
            (1..=1_000).rev().map(|at| version(page * 1_000 + at, Interval::ALL, put(at))).collect()
        }).collect();
        let files = vec![store.file(1, dated(100_000), pages).await];
        assert_eq!(store.times_since(files.clone(), 100_000).await, (vec![100_000], 1), "an unchanged row");
        assert_eq!(store.times_since(files.clone(), 99_998).await, (vec![100_000, 99_999, 99_998], 1));
        let (times, visited) = store.times_since(files, 99_000).await;
        assert_eq!((times.len(), times.last(), visited), (1_001, Some(&99_000), 2), "the version of the basis lies on the next page");
    }

    #[tokio::test]
    async fn a_read_at_an_old_cut_opens_no_page_of_the_hundred_thousand_versions_written_since() {
        let store = Store::new();
        let pages = (0..100).map(|page| {
            (1..=1_000).rev().map(|at| version(page * 1_000 + at, Interval::ALL, put(at))).collect()
        }).collect();
        let snapshot = store.snapshot(vec![store.file(1, dated(100_000), pages).await]);
        for cut in [500, 1_000, 1_500] {
            let (storage, io) = store.storage.observe_io();
            let mut reader = Reader::whole(snapshot.clone(), &storage, Arc::clone(&store.memory));
            reader.cut.system_time = Timestamp(cut);
            let events = reader.believed_histories(&store.table, &[(ROW, Timestamp::MIN)], &mut |_| Ok(())).await.unwrap().remove(0);
            assert_eq!(events.iter().map(|event| event.system_from.0).collect::<Vec<_>>(), [cut]);
            assert!(io.visited_pages() <= 2, "the page of the cut, and the next one where its rounded bound meets the cut");

            let tries = reader.history_files(&store.table).unwrap();
            let mut keyed = reader.open_history_files(&store.table, &tries).await.unwrap();
            let mut allowance = RowWindowAllowance::new(std::num::NonZeroUsize::MIN);
            let mut decoded = BTreeMap::new();
            let histories = reader.seek_histories(
                &store.table, &tries, &mut keyed, &[ROW], &mut decoded, SeekVersions::Visible, Some(&mut allowance),
                &|source: EventSource<'_>, row, _: EventHeader| source.event_batch().read_event(row).map(Some), &mut |_| Ok(()),
            ).await.unwrap();
            assert_eq!(histories[0].iter().map(|event| event.system_from.0).collect::<Vec<_>>(), [cut]);
            assert!(decoded.len() <= 2, "a bounded read of one row is not refused for the age of its cut");
        }
    }

    #[tokio::test]
    async fn the_position_decides_between_two_versions_of_the_cuts_own_time() {
        let store = Store::new();
        let placed = |position| StoredEvent {
            position: Some(EventPosition { transaction: TxId(position), ordinal: 0 }), ..version(1_000, Interval::ALL, put(position))
        };
        let files = vec![
            store.file(1, current(10), vec![vec![placed(10)]]).await,
            store.file(2, TrieKey::l0(Version(11)).unwrap(), vec![vec![placed(11)]]).await,
        ];
        for at in [10, 11] {
            let mut reader = Reader::whole(store.snapshot(files.clone()), &store.storage, Arc::clone(&store.memory));
            reader.cut = Cut { basis: rtdb_storage_encoding::coord::Cut::new([0; 16], at as u64), system_time: Timestamp(1_000) };
            let events = reader.believed_histories(&store.table, &[(ROW, Timestamp::MIN)], &mut |_| Ok(())).await.unwrap().remove(0);
            assert_eq!(events.iter().map(|event| event.operation.clone()).collect::<Vec<_>>(), [put(at)]);
        }
    }

    #[tokio::test]
    async fn an_erased_row_opens_one_file_of_its_history() {
        let store = Store::new();
        let mut files = Vec::new();
        for at in 1..=20 {
            let valid = Interval::from_micros(at, at + 1).unwrap();
            files.push(store.file(at as u64, TrieKey::l0(Version(at as u64)).unwrap(), vec![vec![version(at, valid, put(at))]]).await);
        }
        let mut erased = LineageErasures::default();
        erased.erase_through(&store.table, ROW, EraseMark { time: Timestamp(20), version: 20, ordinal: 0 });
        let snapshot = store.snapshot(files).with_lineage_erasures(Arc::new(erased));
        let (storage, io) = store.storage.observe_io();
        let reader = Reader::whole(snapshot, &storage, Arc::clone(&store.memory));
        assert!(reader.believed_histories(&store.table, &[(ROW, Timestamp::MIN)], &mut |_| Ok(())).await.unwrap().remove(0).is_empty());
        assert_eq!(io.visited_pages(), 1);
    }

    #[tokio::test]
    async fn random_histories_in_files_leave_what_the_whole_history_shows() {
        let store = Store::new();
        let mut seed = 0xD1CE_F00D_u64;
        let mut next = |below: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (seed >> 33) % below
        };
        for round in 0..80_u64 {
            let count = 3 + next(12) as i64;
            let mut parts = [Vec::new(), Vec::new(), Vec::new()];
            for at in (1..=count).rev() {
                let from = next(20) as i64;
                let valid = if next(3) == 0 { Interval::ALL } else { Interval::from_micros(from, from + 1 + next(10) as i64).unwrap() };
                let operation = if next(4) == 0 { StoredOperation::DELETE } else { put(at) };
                parts[next(3) as usize].push(version(at, valid, operation));
            }
            let (mut files, mut stand) = (Vec::new(), 0);
            for (part, events) in parts.into_iter().enumerate() {
                let Some(last) = events.first().map(|event| event.system_from.0 as u64) else { continue };
                let key = if part == 0 { dated(last) } else { TrieKey::l0(Version(last)).unwrap() };
                let pages = if part == 0 { events.rchunks(3).map(<[_]>::to_vec).collect() } else { vec![events.clone()] };
                let mut file = store.file(10 + round * 3 + part as u64, key, pages).await;
                // A restore undid what this file holds above the cut.
                let undid = (round % 2 == 1 && part != 0).then(|| next(count as u64) as i64);
                if let Some(cut) = undid {
                    file = file.with_fork_cap(Some(ForkCap { at: last, position: cut as u64, system_time: Timestamp(cut), valid_time: None }));
                }
                stand += events.iter().filter(|event| undid.is_none_or(|cut| event.system_from.0 <= cut)).count();
                files.push(file);
            }
            let whole = store.whole(files.clone()).await;
            assert_eq!(whole.len(), stand, "an undone version is not read");
            for from in [Timestamp::MIN, Timestamp(next(32) as i64), Timestamp(next(32) as i64)] {
                assert_eq!(store.read(files.clone(), from).await.0, visible::believed(&whole, from));
            }
            let mut reader = Reader::whole(store.snapshot(files), &store.storage, Arc::clone(&store.memory));
            for basis in 0..=count as u64 {
                let since = reader.histories_since(&store.table, &[(ROW, basis)], &mut |_| Ok(())).await.unwrap().remove(0);
                assert_eq!(since, visible::changed_since(&whole, basis));
            }
            reader.cut.system_time = Timestamp(1 + next(count as u64) as i64);
            let older = reader.point_histories(&store.table, &[ROW], &mut AsideCells::default(), &mut |_| Ok(())).await.unwrap().remove(0);
            let standing = reader.believed_histories(&store.table, &[(ROW, Timestamp::MIN)], &mut |_| Ok(())).await.unwrap().remove(0);
            assert_eq!(standing, visible::believed(&older, Timestamp::MIN), "a page left out for the cut held a version that it admits");
        }
    }
}
