//! Immutable value pages shared by the block index and retained feed edits.
//! The parent authenticates each extent. A copied fork reads inherited pages
//! only when it has to publish them under new names.
use std::{collections::BTreeMap, sync::Arc};
use bytes::Bytes;
use rtdb_storage_encoding::{hash::Digest, object::ObjectName};
use rtdb_value::error::Result;
use crate::page_names::{PageNames, PageRef, corrupt, sha256};
use imbl::OrdMap;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use sha2::{Digest as _, Sha256};

/// Reads authenticated value pages without retaining the installed head's memory lease.
#[async_trait::async_trait]
pub(crate) trait SeriesPageReader: std::fmt::Debug + Send + Sync {
    async fn fetch(&self, page: PageRef) -> Result<Bytes>;
}

/// Occurrences in blocks and in the retained feed have independent lifetimes.
#[derive(Debug)]
pub(crate) struct ValueDelta {
    pub(crate) length: u64,
    pub(crate) added: usize,
    pub(crate) removed: usize,
    pub(crate) payload: Option<Bytes>,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_w40_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_w43_step;

use series_w43_step::{DigestSource, Revision};

/// The delta can outlive its prepared catalog. Its slices share this lease
/// until the last byte owner goes away, including on a failed publication.
pub(crate) struct Buffered {
    bytes: Bytes,
    _reservation: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for Buffered {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

impl Buffered {
    pub(crate) fn hold(bytes: Bytes, reservation: Arc<MemoryReservation>) -> Bytes {
        Bytes::from_owner(Self { bytes, _reservation: reservation })
    }
}

#[derive(Clone, Debug)]
struct Segment {
    length: u64,
    count: usize,
    pages: Arc<[PageRef]>,
}

#[derive(Clone, Debug)]
enum Source {
    Prepared(Bytes),
    Import(SeriesPages),
}

#[derive(Clone, Debug, Default)]
pub(crate) struct SeriesPages {
    entries: OrdMap<Digest, Segment>,
    // A range by page name finds precisely the publication interval, even
    // when the chosen base is older than the installed checkpoint.
    parts: OrdMap<PageRef, (Digest, usize)>,
    pending: OrdMap<Digest, Arc<Source>>,
    store: Option<Arc<dyn SeriesPageReader>>,
}

impl PartialEq for SeriesPages {
    fn eq(&self, other: &Self) -> bool { self.entries.keys().eq(other.entries.keys()) }
}
impl Eq for SeriesPages {}

impl SeriesPages {
    pub(crate) const WIDTH: usize = series_w40_step::PAGE as usize;
    pub(crate) fn install(&mut self, id: Digest, length: u64, count: u64, pages: Vec<PageRef>) -> Result<()> {
        Self::check_paged(length, &pages)?;
        match series_w43_step::digest_source(&pages) {
            DigestSource::Empty => {
                if id != sha256(&[]) { return Err(corrupt("Wrong empty series value digest")); }
            }
            DigestSource::Single(only) => {
                if only.digest != id { return Err(corrupt("Wrong series page digest")); }
            }
            DigestSource::Multipart => {}
        }
        let count = series_w43_step::resident_size(count).ok_or_else(|| corrupt("Oversized series occurrence count"))?;
        if !series_w43_step::may_install(count, self.entries.contains_key(&id)) {
            return Err(corrupt("Repeated or unreferenced series value"));
        }
        self.insert(id, Segment { length, count, pages: pages.into() });
        Ok(())
    }

    fn insert(&mut self, id: Digest, segment: Segment) {
        for (index, &page) in segment.pages.iter().enumerate() { self.parts.insert(page, (id, index)); }
        self.entries.insert(id, segment);
    }

    pub(crate) fn stored(&mut self, store: Arc<dyn SeriesPageReader>) {
        self.pending = OrdMap::new();
        self.attach(store);
    }

    fn check_paged(length: u64, pages: &[PageRef]) -> Result<()> {
        if !series_w40_step::is_paged(length, pages.len() as u64) { return Err(corrupt("Wrong series page count")); }
        Ok(())
    }

    pub(crate) fn attach(&mut self, store: Arc<dyn SeriesPageReader>) {
        self.store = Some(store);
    }

    pub(crate) fn directory(&self, id: &Digest) -> Option<(u64, u64, &[PageRef])> {
        self.entries.get(id).map(|s| (s.length, s.count as u64, s.pages.as_ref()))
    }

    pub(crate) fn ids(&self) -> impl Iterator<Item = &Digest> { self.entries.keys() }

    pub(crate) fn changes<'a>(&'a self, next: &'a Self) -> impl Iterator<Item = (PageRef, bool)> + 'a {
        use imbl::ordmap::DiffItem;
        self.parts.diff(&next.parts).filter_map(|change| {
            let (page, before, after) = match change {
                DiffItem::Add(page, _) => (page, false, true),
                DiffItem::Remove(page, _) => (page, true, false),
                DiffItem::Update { new: (page, _), .. } => (page, true, true),
            };
            series_w43_step::page_change(before, after).map(|added| (*page, added))
        })
    }

    pub(crate) fn pages(&self) -> impl Iterator<Item = PageRef> + '_ { self.parts.keys().copied() }

    pub(crate) fn matches(&self, id: &Digest, len: u64, count: usize) -> bool {
        self.entries.get(id).is_some_and(|s| series_w43_step::entry_matches(s.length, s.count, len, count))
    }

    pub(crate) fn contains(&self, id: &Digest, len: u64) -> bool {
        series_w43_step::has_length(self.entries.get(id).map(|segment| segment.length), len)
    }

    pub(crate) fn load_scratch(length: u64) -> u64 {
        series_w40_step::scratch(length)
    }

    pub(crate) fn len(&self) -> usize { self.entries.len() }

    pub(crate) async fn load(&self, id: Digest, length: u64) -> Result<Bytes> {
        self.load_prefix(id, length, |_| series_w43_step::resident_size(length).ok_or_else(|| corrupt("Oversized series value"))).await
    }

    /// Authenticate all pages in order even when only a prefix is retained.
    pub(crate) async fn load_prefix(
        &self, id: Digest, length: u64, keep: impl FnOnce(&[u8]) -> Result<usize>,
    ) -> Result<Bytes> {
        let (holder, segment) = self.holder(&id, length)?;
        let payload = if let Some(Source::Prepared(bytes)) = holder.pending.get(&id).map(Arc::as_ref) {
            bytes.clone()
        } else {
            let store = || holder.store.as_deref().ok_or_else(|| corrupt("Detached series value directory"));
            Self::check_paged(length, &segment.pages)?;
            match segment.pages.as_ref() {
                [] => Bytes::new(),
                [page] => store()?.fetch(*page).await?,
                [first, rest @ ..] => return Self::assemble_prefix(store()?, id, length, *first, rest, keep).await,
            }
        };
        if !series_w43_step::authenticated(payload.len() as u64, length, || sha256(&payload) == id) {
            return Err(corrupt("A series value differs from its index"));
        }
        let wanted = keep(&payload)?;
        if !series_w43_step::prefix_fits(wanted, length) { return Err(corrupt("Oversized series prefix")); }
        Ok(payload.slice(..wanted))
    }

    /// The directory that holds the bytes of a value or stores them, behind every import of it.
    fn holder(&self, id: &Digest, length: u64) -> Result<(&Self, &Segment)> {
        let mut holder = self;
        loop {
            let segment = holder.entries.get(id).ok_or_else(|| corrupt("Missing series value"))?;
            if !series_w43_step::has_length(Some(segment.length), length) {
                return Err(corrupt("Wrong series value length"));
            }
            let Some(Source::Import(other)) = holder.pending.get(id).map(Arc::as_ref) else { return Ok((holder, segment)) };
            holder = other;
        }
    }

    async fn assemble_prefix(
        store: &dyn SeriesPageReader, id: Digest, length: u64, first: PageRef, rest: &[PageRef],
        keep: impl FnOnce(&[u8]) -> Result<usize>,
    ) -> Result<Bytes> {
        let first = store.fetch(first).await?;
        if !series_w43_step::full_first_page(first.len(), Self::WIDTH) {
            return Err(corrupt("Wrong series page length"));
        }
        let wanted = keep(&first)?;
        if !series_w43_step::prefix_fits(wanted, length) { return Err(corrupt("Oversized series prefix")); }
        let mut out = Vec::with_capacity(wanted);
        let take = series_w40_step::taken(first.len(), wanted, 0);
        out.extend_from_slice(first.get(..take).ok_or_else(|| corrupt("Wrong series page length"))?);
        let mut hash = Sha256::new_with_prefix(&first);
        let mut remaining = length.checked_sub(first.len() as u64).ok_or_else(|| corrupt("Short series value"))?;
        drop(first);
        for &page in rest {
            let part = store.fetch(page).await?;
            let size = series_w40_step::part_of(remaining);
            remaining = series_w43_step::page_remainder(remaining, size, part.len() as u64)
                .ok_or_else(|| corrupt("Wrong series page length"))?;
            hash.update(&part);
            let take = series_w40_step::taken(part.len(), wanted, out.len());
            out.extend_from_slice(part.get(..take).ok_or_else(|| corrupt("Wrong series page length"))?);
        }
        Self::check_value(remaining, hash, id)?;
        Ok(Bytes::from(out))
    }

    /// Refuses pages that end early or do not hash to the value that the index names.
    fn check_value(remaining: u64, hash: Sha256, id: Digest) -> Result<()> {
        if !series_w43_step::authenticated(remaining, 0, || Digest::from(hash.finalize()) == id) {
            return Err(corrupt("A series value differs from its index"));
        }
        Ok(())
    }

    pub(crate) fn revised(
        &self, root: &mut impl PageNames, inherited: &Self, values: BTreeMap<Digest, ValueDelta>,
    ) -> Result<(Self, Vec<Digest>)> {
        let mut next = self.clone();
        let mut dirty = Vec::new();
        for (id, change) in values {
            match self.revision_for(&id, &change)? {
                Revision::Unchanged => continue,
                Revision::Retire => {
                    let segment = next.entries.remove(&id).ok_or_else(|| corrupt("Missing retired series value"))?;
                    for page in segment.pages.iter() { next.parts.remove(page); }
                    next.pending.remove(&id);
                }
                Revision::Store(count) => {
                    if let Some(segment) = next.entries.get_mut(&id) {
                        segment.count = count;
                    } else {
                        next.add_value(root, inherited, id, change, count)?;
                    }
                }
            }
            dirty.push(id);
        }
        Ok((next, dirty))
    }

    fn revision_for(&self, id: &Digest, change: &ValueDelta) -> Result<Revision> {
        let old = self.entries.get(id).map(|s| (s.length, s.count));
        let held = series_w43_step::prior_count(old, change.length)
            .ok_or_else(|| corrupt("Series value length changed"))?;
        let count = series_w40_step::occurrences(held, change.removed, change.added)
            .ok_or_else(|| corrupt("Invalid series occurrence delta"))?;
        Ok(series_w43_step::revision(held, count))
    }

    fn add_value(&mut self, root: &mut impl PageNames, inherited: &Self, id: Digest, change: ValueDelta, count: usize) -> Result<()> {
        let (pages, source) = if let Some(data) = change.payload {
            let pages = data.chunks(Self::WIDTH).map(|part| root.name_bytes(part))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            (pages, Source::Prepared(data))
        } else {
            let held = inherited.entries.get(&id).filter(|s| series_w43_step::has_length(Some(s.length), change.length))
                .ok_or_else(|| corrupt("A fork lost a series value"))?;
            let pages = held.pages.iter().map(|page| root.rename(page.digest))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            (pages, Source::Import(inherited.clone()))
        };
        if series_w43_step::needs_source(pages.len()) { self.pending.insert(id, Arc::new(source)); }
        self.insert(id, Segment { length: change.length, count, pages: pages.into() });
        Ok(())
    }

    async fn buffer(&self, id: Digest, length: u64, budget: &Arc<MemoryBudget>) -> Result<Bytes> {
        let size = series_w43_step::resident_size(length).ok_or_else(|| corrupt("Oversized series value"))?;
        let retained = budget.reserve(size)?;
        let _scratch = budget.reserve(Self::load_scratch(length) as usize)?;
        Ok(Buffered::hold(self.load(id, length).await?, retained))
    }

    pub(crate) async fn prepared(&self, range: std::ops::Range<PageRef>, budget: &Arc<MemoryBudget>) -> Result<Self> {
        let mut next = self.clone();
        for (_, &(id, _)) in self.parts.range(range) {
            if matches!(next.pending.get(&id).map(Arc::as_ref), Some(Source::Prepared(_))) { continue; }
            let segment = self.entries.get(&id).ok_or_else(|| corrupt("Unowned series page"))?;
            let bytes = self.buffer(id, segment.length, budget).await?;
            next.pending.insert(id, Arc::new(Source::Prepared(bytes)));
        }
        Ok(next)
    }

    /// Moves each value with a page in `range`. The old and the new names can overlap, so every old page of all these values
    /// goes before the first new one comes.
    pub(crate) fn shifted(&self, range: std::ops::Range<PageRef>, shift: impl Fn(PageRef) -> Result<PageRef>) -> Result<Self> {
        let mut next = self.clone();
        let mut moved = BTreeMap::new();
        for (_, &(id, _)) in self.parts.range(range) {
            let segment = self.entries.get(&id).ok_or_else(|| corrupt("Unowned series page"))?;
            if moved.insert(id, segment.clone()).is_some() { continue; }
            for page in segment.pages.iter() { next.parts.remove(page); }
        }
        for (id, mut segment) in moved {
            for page in Arc::make_mut(&mut segment.pages) { *page = shift(*page)?; }
            if !self.pending.contains_key(&id) { next.pending.insert(id, Arc::new(Source::Import(self.clone()))); }
            next.insert(id, segment);
        }
        Ok(next)
    }

    pub(crate) async fn localized(&self, root: &mut impl PageNames, budget: &Arc<MemoryBudget>) -> Result<Self> {
        let mut next = self.clone();
        for (&id, old) in self.entries.iter() {
            if old.pages.iter().all(|page| page.name.space == rtdb_storage_encoding::object::ObjectSpace::from(root.database_id())) { continue; }
            let bytes = self.buffer(id, old.length, budget).await?;
            let mut segment = old.clone();
            for page in Arc::make_mut(&mut segment.pages) {
                next.parts.remove(page);
                *page = root.rename(page.digest)?;
            }
            next.pending.insert(id, Arc::new(Source::Prepared(bytes)));
            next.insert(id, segment);
        }
        Ok(next)
    }

    pub(crate) fn write(&self, range: std::ops::Range<PageRef>, out: &mut Vec<(ObjectName, Bytes)>) -> Result<()> {
        for (page, &(id, slot)) in self.parts.range(range) {
            let Some(Source::Prepared(bytes)) = self.pending.get(&id).map(Arc::as_ref) else {
                return Err(corrupt("Unprepared series page"));
            };
            let start = slot * Self::WIDTH;
            let end = series_w43_step::page_end(bytes.len(), start + Self::WIDTH);
            out.push((page.name, bytes.slice(start..end)));
        }
        Ok(())
    }
}
