//! Immutable value pages shared by the block index and retained feed edits.
//! The parent authenticates each extent. A copied fork reads inherited pages
//! only when it has to publish them under new names.
use super::{Bytes, PageRef, PageStore, RootImage, ObjectName, Digest, Result, Arc, BTreeMap, corrupt, sha256};
use sha2::{Digest as _, Sha256};

pub(super) type Directory = Vec<(Digest, u64, Vec<PageRef>)>;

#[derive(Clone, Debug)]
enum Source {
    Stored,
    Prepared(Bytes),
    Import(SeriesPages),
}

#[derive(Clone, Debug)]
struct Segment {
    length: u64,
    pages: Vec<PageRef>,
    source: Source,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct SeriesPages {
    entries: Arc<BTreeMap<Digest, Segment>>,
    // The installed image cache outlives a reader and its head reservation.
    store: Option<Arc<PageStore>>,
}

impl PartialEq for SeriesPages {
    fn eq(&self, other: &Self) -> bool { self.entries.keys().eq(other.entries.keys()) }
}
impl Eq for SeriesPages {}

impl SeriesPages {
    pub(crate) const WIDTH: usize = 256 << 10;
    pub(super) fn installed(directory: Directory) -> Result<Self> {
        let mut entries = BTreeMap::new();
        for (id, length, pages) in directory {
            if length.div_ceil(Self::WIDTH as u64) != pages.len() as u64 { return Err(corrupt("Wrong series page count")); }
            match pages.as_slice() {
                [] if id != sha256(&[]) => return Err(corrupt("Wrong empty series value digest")),
                [only] if only.digest != id => return Err(corrupt("Wrong series page digest")),
                _ => {}
            }
            if entries.last_key_value().is_some_and(|(previous, _)| *previous >= id) {
                return Err(corrupt("The series directory repeats or misorders a value"));
            }
            entries.insert(id, Segment { length, pages, source: Source::Stored });
        }
        Ok(Self { entries: Arc::new(entries), store: None })
    }

    pub(super) fn attach(&mut self, store: &PageStore) {
        self.store = Some(Arc::new(PageStore { memory: None, ..store.clone() }));
    }

    pub(super) fn held_bytes(&self) -> usize {
        let entries = self.entries.len().saturating_mul(3 * std::mem::size_of::<(Digest, Segment)>());
        self.entries.values().fold(entries, |held, value| {
            held.saturating_add(std::mem::size_of_val(value.pages.as_slice()))
        })
    }

    pub(super) fn directory(&self) -> Directory {
        self.entries.iter().map(|(id, segment)| (*id, segment.length, segment.pages.clone())).collect()
    }

    pub(super) fn pages(&self) -> impl Iterator<Item = PageRef> + '_ {
        self.entries.values().flat_map(|segment| segment.pages.iter().copied())
    }

    pub(crate) fn contains(&self, id: &Digest, len: u64) -> bool {
        self.entries.get(id).is_some_and(|segment| segment.length == len)
    }

    pub(crate) fn load_scratch(length: u64) -> u64 {
        if length > Self::WIDTH as u64 { Self::WIDTH as u64 } else { 0 }
    }

    pub(crate) fn len(&self) -> usize { self.entries.len() }

    pub(crate) async fn load(&self, id: Digest, length: u64) -> Result<Bytes> {
        self.load_prefix(id, length, |_| usize::try_from(length).map_err(|_| corrupt("Oversized series value"))).await
    }

    /// Authenticate all pages in order even when only a prefix is retained.
    pub(crate) async fn load_prefix(
        &self, id: Digest, length: u64, keep: impl FnOnce(&[u8]) -> Result<usize>,
    ) -> Result<Bytes> {
        let mut source = self;
        let payload = loop {
            let segment = source.entries.get(&id).ok_or_else(|| corrupt("Missing series value"))?;
            if segment.length != length { return Err(corrupt("Wrong series value length")); }
            match &segment.source {
                Source::Import(other) => source = other,
                Source::Prepared(bytes) => break bytes.clone(),
                Source::Stored => {
                    let store = source.store.as_ref().ok_or_else(|| corrupt("Detached series value directory"))?;
                    if length.div_ceil(Self::WIDTH as u64) != segment.pages.len() as u64 {
                        return Err(corrupt("Wrong series page count"));
                    }
                    match segment.pages.as_slice() {
                        [] => break Bytes::new(),
                        [page] => break store.fetch(*page).await?,
                        [first, rest @ ..] => return Self::assemble_prefix(store, id, length, *first, rest, keep).await,
                    }
                }
            }
        };
        if payload.len() as u64 != length || sha256(&payload) != id {
            return Err(corrupt("A series value differs from its index"));
        }
        let wanted = keep(&payload)?;
        if wanted > payload.len() { return Err(corrupt("Oversized series prefix")); }
        Ok(payload.slice(..wanted))
    }

    async fn assemble_prefix(
        store: &PageStore, id: Digest, length: u64, first: PageRef, rest: &[PageRef],
        keep: impl FnOnce(&[u8]) -> Result<usize>,
    ) -> Result<Bytes> {
        let first = store.fetch(first).await?;
        if first.len() != Self::WIDTH { return Err(corrupt("Wrong series page length")); }
        let wanted = keep(&first)?;
        if wanted as u64 > length { return Err(corrupt("Oversized series prefix")); }
        let mut out = Vec::with_capacity(wanted);
        out.extend_from_slice(&first[..wanted.min(first.len())]);
        let mut hash = Sha256::new_with_prefix(&first);
        let mut remaining = length.checked_sub(first.len() as u64).ok_or_else(|| corrupt("Short series value"))?;
        drop(first);
        for &page in rest {
            let part = store.fetch(page).await?;
            let size = remaining.min(Self::WIDTH as u64);
            if part.len() as u64 != size { return Err(corrupt("Wrong series page length")); }
            remaining -= size;
            hash.update(&part);
            let take = part.len().min(wanted - out.len());
            out.extend_from_slice(&part[..take]);
        }
        if remaining != 0 || Digest::from(hash.finalize()) != id {
            return Err(corrupt("A series value differs from its index"));
        }
        Ok(Bytes::from(out))
    }

    pub(super) fn revised(
        &self, root: &mut RootImage, inherited: &Self, values: BTreeMap<Digest, (u64, Option<Bytes>)>,
    ) -> Result<Self> {
        let mut next = BTreeMap::new();
        for (id, (length, value)) in values {
            let segment = if let Some(prior) = self.entries.get(&id) {
                prior.clone()
            } else if let Some(data) = value {
                let pages = data.chunks(Self::WIDTH).map(|part| root.name_bytes(part)).collect::<std::result::Result<_, _>>()?;
                Segment { length, pages, source: Source::Prepared(data) }
            } else {
                let held = inherited.entries.get(&id).ok_or_else(|| corrupt("A fork lost a series value"))?;
                let pages = held.pages.iter().map(|page| root.rename(page.digest)).collect::<std::result::Result<_, _>>()?;
                Segment { length, pages, source: Source::Import(inherited.clone()) }
            };
            next.insert(id, Segment { length, ..segment });
        }
        Ok(Self { entries: Arc::new(next), store: self.store.clone() })
    }

    pub(super) async fn prepared(&self, fresh: impl Fn(&PageRef) -> bool) -> Result<Self> {
        let mut next = self.clone();
        for (id, segment) in self.entries.iter() {
            if !matches!(segment.source, Source::Prepared(_)) && segment.pages.iter().any(&fresh) {
                let bytes = self.load(*id, segment.length).await?;
                Arc::make_mut(&mut next.entries).insert(*id, Segment { source: Source::Prepared(bytes), ..segment.clone() });
            }
        }
        Ok(next)
    }

    pub(super) fn shifted(&self, shift: impl Fn(PageRef) -> Result<PageRef>) -> Result<Self> {
        let mut next = self.clone();
        for segment in Arc::make_mut(&mut next.entries).values_mut() {
            for page in &mut segment.pages { *page = shift(*page)?; }
        }
        Ok(next)
    }

    pub(super) async fn localized(&self, root: &mut RootImage) -> Result<Self> {
        let mut next = self.clone();
        for (id, segment) in Arc::make_mut(&mut next.entries) {
            if segment.pages.iter().all(|page| page.name.space == rtdb_value::object::ObjectSpace::from(root.database_id)) { continue; }
            let bytes = self.load(*id, segment.length).await?;
            for page in &mut segment.pages { *page = root.rename(page.digest)?; }
            segment.source = Source::Prepared(bytes);
        }
        Ok(next)
    }

    pub(super) fn write(&self, fresh: &impl Fn(&PageRef) -> bool, out: &mut Vec<(ObjectName, Bytes)>) -> Result<()> {
        for segment in self.entries.values() {
            for (slot, page) in segment.pages.iter().enumerate().filter(|(_, page)| fresh(page)) {
                let Source::Prepared(bytes) = &segment.source else { return Err(corrupt("Unprepared series page")); };
                let start = slot * Self::WIDTH;
                out.push((page.name, bytes.slice(start..bytes.len().min(start + Self::WIDTH))));
            }
        }
        Ok(())
    }
}
