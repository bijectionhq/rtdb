//! Single-writer transactions and lock-free snapshot publication.

use std::{
    cell::OnceCell,
    collections::BTreeMap,
    io::{self, ErrorKind},
    sync::{
        atomic::{AtomicU64, Ordering::SeqCst},
        Mutex, MutexGuard, TryLockError,
    },
};

use crate::{
    format::{FreeList, Superblock, ENTRIES_PER_PAGE},
    Page, PageDevice,
};

pub const MAX_READERS: usize = 256;
const UNPINNED: u64 = u64::MAX;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct SnapshotTxId(pub u64);

// The writer fills the inactive copy first. A reader that sees the same
// transaction before and after the copy cannot have raced a slot overwrite.
// All publication and pin accesses participate in the same SeqCst order.
#[derive(Default)]
struct Head {
    root: AtomicU64,
    free_list: AtomicU64,
    count: AtomicU64,
}

impl Head {
    fn store(&self, meta: Superblock) {
        self.root.store(meta.root_page_id, SeqCst);
        self.free_list.store(meta.free_list_page_id, SeqCst);
        self.count.store(meta.page_count, SeqCst);
    }

    fn load(&self, tx_id: u64) -> Superblock {
        Superblock {
            tx_id,
            root_page_id: self.root.load(SeqCst),
            free_list_page_id: self.free_list.load(SeqCst),
            page_count: self.count.load(SeqCst),
        }
    }
}

pub struct ShadowPager<D: PageDevice> {
    device: D,
    writer: Mutex<Option<Superblock>>,
    published: AtomicU64,
    meta_a: Head,
    meta_b: Head,
    readers: [AtomicU64; MAX_READERS],
}

impl<D: PageDevice> ShadowPager<D> {
    /// Format an empty device. Only MetaA is valid until the first commit.
    pub fn create(device: D) -> io::Result<Self> {
        if !device.is_empty()? {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let initial = Superblock::EMPTY.encode()?;
        device.write_page(1, &Page::default())?;
        device.write_page(0, &initial)?;
        device.sync()?;
        Ok(Self::mount(device, Superblock::EMPTY))
    }

    /// Read exactly the two superblocks. Missing or torn copies are invalid.
    /// Propagate other I/O errors instead of silently rolling back a commit.
    pub fn open_recover(device: D) -> io::Result<Self> {
        let [a, b] = [0, 1].map(|id| match device.read_page(id) {
            Ok(page) => Ok(Superblock::decode(id, &page)),
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => Ok(None),
            Err(e) => Err(e),
        });
        let latest = [a?, b?]
            .into_iter()
            .flatten()
            .max_by_key(|meta| meta.tx_id)
            .ok_or_else(|| io::Error::new(ErrorKind::InvalidData, "no valid superblock"))?;
        Ok(Self::mount(device, latest))
    }

    fn mount(device: D, meta: Superblock) -> Self {
        let pager = Self {
            device,
            writer: Mutex::new(Some(meta)),
            published: AtomicU64::new(meta.tx_id),
            meta_a: Head::default(),
            meta_b: Head::default(),
            readers: [const { AtomicU64::new(UNPINNED) }; MAX_READERS],
        };
        pager.head(meta.tx_id).store(meta);
        pager
    }

    fn head(&self, tx_id: u64) -> &Head {
        if tx_id % 2 == 0 {
            &self.meta_a
        } else {
            &self.meta_b
        }
    }

    pub fn into_device(self) -> D {
        self.device
    }

    /// Pin before sampling the head. Zero temporarily protects every
    /// generation. A writer that missed this pin can only reuse pages
    /// already retired before this reader's first publication load.
    pub fn snapshot(&self) -> io::Result<ReadSnapshot<'_, D>> {
        let pin = self
            .readers
            .iter()
            .find(|slot| slot.compare_exchange(UNPINNED, 0, SeqCst, SeqCst).is_ok())
            .ok_or_else(|| io::Error::new(ErrorKind::WouldBlock, "reader slots full"))?;
        loop {
            let tx = self.published.load(SeqCst);
            let meta = self.head(tx).load(tx);
            if self.published.load(SeqCst) == tx {
                pin.store(tx, SeqCst);
                return Ok(ReadSnapshot {
                    device: &self.device,
                    pin,
                    meta,
                    free_list: OnceCell::new(),
                });
            }
        }
    }

    /// Take the sole writer slot without waiting. Dropping the transaction
    /// before commit discards its private pages without touching the device.
    pub fn begin_write(&self) -> io::Result<WriteTransaction<'_, D>> {
        let current = self.writer.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => io::Error::from(ErrorKind::WouldBlock),
            TryLockError::Poisoned(_) => io::Error::other("writer poisoned, recover device"),
        })?;
        let old = (*current).ok_or_else(|| io::Error::other("commit failed, recover device"))?;
        let tx_id = old
            .tx_id
            .checked_add(1)
            .filter(|&tx| tx != UNPINNED)
            .ok_or_else(|| io::Error::other("transaction IDs exhausted"))?;
        let FreeList {
            nodes,
            mut pending_free,
        } = FreeList::load(&self.device, old)?;
        let oldest = self
            .readers
            .iter()
            .map(|slot| slot.load(SeqCst))
            .min()
            .unwrap_or(UNPINNED);
        // Select candidates once. No retirement made by this transaction
        // can re-enter its own allocator, including old free-list nodes.
        let reusable = pending_free
            .iter()
            .rev()
            .filter_map(|(&id, &freed_in)| {
                (tx_id - freed_in >= 2 && freed_in < oldest).then_some(id)
            })
            .collect();
        if old.root_page_id != 0 {
            pending_free.insert(old.root_page_id, tx_id);
        }
        for node in nodes {
            pending_free.insert(node, tx_id);
        }
        Ok(WriteTransaction {
            pager: self,
            current,
            next: Superblock { tx_id, ..old },
            pending_free,
            reusable,
            writes: BTreeMap::new(),
        })
    }
}

/// A snapshot borrows its pager and releases its pin on drop. Independent
/// readers share no mutable state beyond the atomic pin table.
pub struct ReadSnapshot<'a, D: PageDevice> {
    device: &'a D,
    pin: &'a AtomicU64,
    meta: Superblock,
    free_list: OnceCell<FreeList>,
}

impl<D: PageDevice> ReadSnapshot<'_, D> {
    pub fn tx_id(&self) -> SnapshotTxId {
        SnapshotTxId(self.meta.tx_id)
    }

    /// Zero for the initial empty snapshot.
    pub fn root_page_id(&self) -> u64 {
        self.meta.root_page_id
    }

    /// The root needs only one device read. For other IDs, consult this
    /// snapshot's own allocation state lazily, so guessing a stale ID cannot
    /// expose another generation's bytes.
    pub fn read_page(&self, id: u64) -> io::Result<Box<Page>> {
        if !self.meta.contains(id) {
            return Err(ErrorKind::InvalidInput.into());
        }
        if id != self.meta.root_page_id {
            let live = if let Some(list) = self.free_list.get() {
                list.available_to_reader(id)
            } else {
                let list = FreeList::load(self.device, self.meta)?;
                let live = list.available_to_reader(id);
                let _ = self.free_list.set(list);
                live
            };
            if !live {
                return Err(ErrorKind::InvalidInput.into());
            }
        }
        self.device.read_page(id)
    }
}

impl<D: PageDevice> Drop for ReadSnapshot<'_, D> {
    fn drop(&mut self) {
        self.pin.store(UNPINNED, SeqCst);
    }
}

pub struct WriteTransaction<'a, D: PageDevice> {
    pager: &'a ShadowPager<D>,
    current: MutexGuard<'a, Option<Superblock>>,
    next: Superblock,
    pending_free: BTreeMap<u64, u64>,
    reusable: Vec<u64>,
    writes: BTreeMap<u64, Box<Page>>,
}

impl<D: PageDevice> WriteTransaction<'_, D> {
    fn allocate(&mut self) -> io::Result<u64> {
        if let Some(id) = self.reusable.pop() {
            self.pending_free.remove(&id);
            return Ok(id);
        }
        let id = self.next.page_count;
        self.next.page_count = id.checked_add(1).ok_or(ErrorKind::FileTooLarge)?;
        Ok(id)
    }

    /// Stage a new child page. Its physical ID can be embedded in a parent.
    pub fn write_page(&mut self, page: Page) -> io::Result<u64> {
        let id = self.allocate()?;
        self.writes.insert(id, Box::new(page));
        Ok(id)
    }

    /// Retire a previously committed child after removing its last reference.
    /// The old root and free-list chain are retired automatically.
    pub fn free_page(&mut self, id: u64) -> io::Result<()> {
        if !self.next.contains(id)
            || self.writes.contains_key(&id)
            || self.pending_free.contains_key(&id)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        self.pending_free.insert(id, self.next.tx_id);
        Ok(())
    }

    fn stage_free_list(&mut self) -> io::Result<()> {
        // Reserve the entire chain before serializing it. Reusing an eligible
        // page for the chain itself removes that page from the entries.
        let mut nodes = Vec::new();
        while nodes.len() < self.pending_free.len().div_ceil(ENTRIES_PER_PAGE) {
            nodes.push(self.allocate()?);
        }
        let mut entries = std::mem::take(&mut self.pending_free).into_iter();
        let mut next = 0;
        for id in nodes {
            let page = FreeList::encode_node(self.next.tx_id, id, next, &mut entries)?;
            self.writes.insert(id, page);
            next = id;
        }
        self.next.free_list_page_id = next;
        Ok(())
    }

    /// Install a fresh root. Errors after device I/O starts leave the old
    /// snapshot readable but disable further writes until open_recover.
    pub fn commit(mut self, root: Page) -> io::Result<SnapshotTxId> {
        self.next.root_page_id = self.write_page(root)?;
        self.stage_free_list()?;
        let meta = self.next.encode()?;
        let device = &self.pager.device;
        *self.current = None;
        for (id, page) in self.writes {
            device.write_page(id, &page)?;
        }
        device.sync()?;
        device.write_page(self.next.tx_id % 2, &meta)?;
        device.sync()?;

        self.pager.head(self.next.tx_id).store(self.next);
        self.pager.published.store(self.next.tx_id, SeqCst);
        *self.current = Some(self.next);
        Ok(SnapshotTxId(self.next.tx_id))
    }
}
