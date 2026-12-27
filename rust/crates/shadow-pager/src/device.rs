//! The pager owns one device for the lifetime of every reader and writer.

use std::{
    io,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        Mutex, MutexGuard, OnceLock,
    },
};

#[cfg(any(unix, windows))]
use std::{fs::File, path::Path};

mod device_step;

pub const PAGE_SIZE: usize = 4096;

#[repr(C, align(4096))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page(pub [u8; PAGE_SIZE]);

impl Default for Page {
    fn default() -> Self {
        Self([0; PAGE_SIZE])
    }
}

/// A single pager issues writes and barriers in order. Readers may concurrently
/// read other pages. After a successful sync, all preceding writes must be
/// durable and readable. Report a short or missing page as UnexpectedEof.
pub trait PageDevice: Send + Sync {
    /// Used only by explicit creation. Recovery never queries device length.
    fn is_empty(&self) -> io::Result<bool>;
    fn read_page(&self, id: u64) -> io::Result<Box<Page>>;
    fn write_page(&self, id: u64, page: &Page) -> io::Result<()>;
    fn sync(&self) -> io::Result<()>;
}

/// An exclusively locked file. All I/O uses explicit offsets, including reads
/// from snapshots that overlap the writer's sync.
#[cfg(any(unix, windows))]
pub struct FilePageDevice(File);

#[cfg(any(unix, windows))]
impl FilePageDevice {
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        file.try_lock()?;
        Ok(Self(file))
    }

    fn offset(id: u64) -> io::Result<u64> {
        device_step::page_offset(id, PAGE_SIZE as u64)
            .ok_or_else(|| io::ErrorKind::InvalidInput.into())
    }
}

#[cfg(any(unix, windows))]
impl PageDevice for FilePageDevice {
    fn is_empty(&self) -> io::Result<bool> {
        Ok(device_step::is_new_file(self.0.metadata()?.len()))
    }

    fn read_page(&self, id: u64) -> io::Result<Box<Page>> {
        let mut page = Box::<Page>::default();
        let offset = Self::offset(id)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.0.read_exact_at(&mut page.0, offset)?;
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::FileExt;
            let mut rest = page.0.as_mut_slice();
            while !rest.is_empty() {
                let pos = offset + (PAGE_SIZE - rest.len()) as u64;
                let n = self.0.seek_read(rest, pos)?;
                if n == 0 {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                rest = rest.split_at_mut(n).1;
            }
        }
        Ok(page)
    }

    fn write_page(&self, id: u64, page: &Page) -> io::Result<()> {
        let offset = Self::offset(id)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::FileExt;
            self.0.write_all_at(&page.0, offset)?;
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::FileExt;
            let mut rest = page.0.as_slice();
            while !rest.is_empty() {
                let pos = offset + (PAGE_SIZE - rest.len()) as u64;
                let n = self.0.seek_write(rest, pos)?;
                if n == 0 {
                    return Err(io::ErrorKind::WriteZero.into());
                }
                rest = rest.split_at(n).1;
            }
        }
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        self.0.sync_all()
    }
}

// Slots never move. The writer only modifies pages that no snapshot can
// address. The pager's atomic publication orders these words before reads.
type Slot = OnceLock<Box<[AtomicU64; PAGE_SIZE / 8]>>;

/// A bounded device with separate volatile writes and durable page images.
/// Only the writer touches the volatile queue. Reads see the durable image.
pub struct MemoryPageDevice {
    pages: Vec<Slot>,
    dirty: Mutex<Vec<(u64, Box<Page>)>>,
    tear_meta: AtomicBool,
}

impl Default for MemoryPageDevice {
    fn default() -> Self {
        Self::with_capacity(16_384)
    }
}

impl MemoryPageDevice {
    /// Reserve directory entries only. Page buffers are allocated on first sync.
    pub fn with_capacity(pages: usize) -> Self {
        Self {
            pages: (0..pages).map(|_| OnceLock::new()).collect(),
            dirty: Mutex::default(),
            tear_meta: AtomicBool::new(false),
        }
    }

    /// Lose power during the next superblock barrier. Persist the new header
    /// but leave the previous digest in place, then report a failed sync.
    pub fn tear_next_superblock(&self) {
        self.tear_meta.store(true, Relaxed);
    }

    /// Discard all writes since the last successful barrier.
    pub fn power_loss(&mut self) {
        self.dirty = Mutex::default();
        self.tear_meta.store(false, Relaxed);
    }

    fn slot(&self, id: u64) -> Option<&Slot> {
        self.pages.get(device_step::slot_of(id, self.pages.len())?)
    }

    fn queue(&self) -> io::Result<MutexGuard<'_, Vec<(u64, Box<Page>)>>> {
        self.dirty
            .lock()
            .map_err(|_| io::Error::other("write queue poisoned"))
    }

    /// Persist one queued page, and answer whether the power was lost while its superblock was written.
    fn persist(&self, id: u64, page: &Page) -> io::Result<bool> {
        let slot = self.slot(id).ok_or(io::ErrorKind::StorageFull)?;
        let words = slot.get_or_init(|| Box::new([const { AtomicU64::new(0) }; PAGE_SIZE / 8]));
        let torn = device_step::is_superblock(id) && self.tear_meta.swap(false, Relaxed);
        let count = device_step::persisted_words(torn, crate::format::HEADER_SIZE, PAGE_SIZE);
        for (word, bytes) in words.iter().zip(page.0.as_chunks::<8>().0).take(count) {
            word.store(u64::from_le_bytes(*bytes), Relaxed);
        }
        Ok(torn)
    }
}

impl PageDevice for MemoryPageDevice {
    fn is_empty(&self) -> io::Result<bool> {
        let waiting = self.queue()?;
        let persisted = self.pages.iter().any(|slot| slot.get().is_some());
        Ok(device_step::holds_nothing(waiting.len(), persisted))
    }

    fn read_page(&self, id: u64) -> io::Result<Box<Page>> {
        let words = self
            .slot(id)
            .and_then(OnceLock::get)
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        let mut page = Box::<Page>::default();
        for (out, word) in page.0.as_chunks_mut::<8>().0.iter_mut().zip(words.iter()) {
            *out = word.load(Relaxed).to_le_bytes();
        }
        Ok(page)
    }

    fn write_page(&self, id: u64, page: &Page) -> io::Result<()> {
        self.slot(id).ok_or(io::ErrorKind::StorageFull)?;
        self.queue()?.push((id, Box::new(page.clone())));
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        for (id, page) in self.queue()?.drain(..) {
            if self.persist(id, &page)? {
                return Err(io::Error::other("power lost during superblock sync"));
            }
        }
        Ok(())
    }
}
