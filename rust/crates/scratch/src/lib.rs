//! Always-sealed temporary scratch storage over `rtdb-seal::Frames`.
//!
//! Every [`ScratchRegion`] generates a process-only ephemeral [`KeyMaterial<EphemeralScratchKey>`]
//! held only in memory and zeroized on drop. Every scratch file is chunked into 64 KiB
//! `Frames` blocks sealed with AES-256-GCM under a per-file, per-block [`Binding`] and a salt
//! derived from it and the block's content, so a machine resumed from a snapshot repeats no nonce.
//! There is no plain mode and no `sealed: bool` switch.

#![forbid(unsafe_code)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![cfg_attr(not(test), deny(clippy::disallowed_methods))]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;
mod local;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod scratch_step;

pub use local::LocalDirectory;

/// Local filesystem root selected by the embedded and hosted Unix assemblies.
pub const SCRATCH_PARENT: &str = "/tmp";

use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

use bijection_effects::Entropy;
use rtdb_storage_encoding::page_layout::{FIXED_PAGE_BYTES, PageLayout};
use rtdb_seal::{
    Binding, Frames, KeyMaterial, KeySource, SINGLE_CHUNK_OVERHEAD, Sealed,
};
use rtdb_value::error::Result as RtdbResult;

/// Plaintext bytes per sealed scratch block (64 KiB).
pub const SCRATCH_BLOCK_BYTES: usize = FIXED_PAGE_BYTES as usize;
/// Exact sealed overhead per non-empty `Frames` block (fixed header + 1 chunk entry + 16-byte GCM tag).
pub const SCRATCH_BLOCK_OVERHEAD: u64 = SINGLE_CHUNK_OVERHEAD;
/// Exact on-disk byte length of one full sealed block.
pub const SEALED_FULL_BLOCK_BYTES: u64 = SCRATCH_BLOCK_BYTES as u64 + SCRATCH_BLOCK_OVERHEAD;

/// The submitted closure owns its files and reservations until the I/O finishes.
pub async fn offload_blocking<T: Send + 'static>(
    runtime: &dyn bijection_effects::Monotonic,
    work: impl FnOnce() -> RtdbResult<T> + Send + 'static,
) -> std::result::Result<RtdbResult<T>, &'static str> {
    bijection_effects::run_offloaded(runtime, move || std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)))
        .await.map_err(|_| "Scratch I/O task panicked")
}

/// Process-only ephemeral key source for scratch files.
pub struct EphemeralScratchKey;

impl KeySource for EphemeralScratchKey {
    const DOMAIN: &'static str = "rtdb/scratch/ephemeral/v1";
}

enum ScratchDirectory {
    /// Created under the supplied parent on first spill.
    Lazy(PathBuf, OnceLock<LocalDirectory>),
    Owned(LocalDirectory),
}

impl ScratchDirectory {
    fn path(&self) -> io::Result<&Path> {
        match self {
            Self::Lazy(parent, cell) => {
                if let Some(directory) = cell.get() {
                    return Ok(directory.path());
                }
                let created = LocalDirectory::create_in(parent)?;
                Ok(cell.get_or_init(|| created).path())
            }
            Self::Owned(directory) => Ok(directory.path()),
        }
    }
}

/// Passive: a quota-bounded scratch region whose files are always sealed under one process-only
/// ephemeral key.
pub struct ScratchRegion {
    directory: ScratchDirectory,
    key: KeyMaterial<EphemeralScratchKey>,
    limit: u64,
    used: AtomicU64,
    peak: AtomicU64,
    next_file_id: AtomicU64,
}

impl ScratchRegion {
    /// A lazy temporary scratch region with `limit` sealed bytes.
    pub fn new(entropy: &dyn Entropy, parent: &Path, limit: u64) -> io::Result<Arc<Self>> {
        Self::build(entropy, ScratchDirectory::Lazy(parent.to_owned(), OnceLock::new()), limit)
    }

    /// A scratch region holding its temporary directory inside `parent`.
    pub fn in_directory(entropy: &dyn Entropy, parent: &Path, limit: u64) -> io::Result<Arc<Self>> {
        Self::build(entropy, ScratchDirectory::Owned(LocalDirectory::create_in(parent)?), limit)
    }

    /// A scratch region inside `directory`, after removing the regions that dead processes left there (their
    /// ephemeral keys died with them).
    pub fn open_clean(entropy: &dyn Entropy, directory: &Path, limit: u64) -> io::Result<Arc<Self>> {
        let directory: PathBuf = directory.components().collect();
        std::fs::create_dir_all(&directory)?;
        if !std::fs::symlink_metadata(&directory)?.is_dir() {
            return Err(io::Error::new(io::ErrorKind::NotADirectory, "expected a managed scratch directory"));
        }
        LocalDirectory::sweep(&directory)?;
        Self::in_directory(entropy, &directory, limit)
    }

    fn build(entropy: &dyn Entropy, directory: ScratchDirectory, limit: u64) -> io::Result<Arc<Self>> {
        let key = KeyMaterial::<EphemeralScratchKey>::random(entropy)
            .map_err(|error| io::Error::other(error.to_string()))?;
        Ok(Arc::new(Self {
            directory,
            key,
            limit,
            used: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            next_file_id: AtomicU64::new(1),
        }))
    }

    /// Exact sealed byte size required to store `plaintext_bytes`.
    pub fn sealed_size_for(plaintext_bytes: u64) -> Option<u64> {
        scratch_step::sealed_size_for(plaintext_bytes, SCRATCH_BLOCK_OVERHEAD)
    }

    pub fn limit_bytes(&self) -> u64 {
        self.limit
    }

    pub fn retained_bytes(&self) -> u64 {
        self.used.load(Ordering::Acquire)
    }

    pub fn peak_bytes(&self) -> u64 {
        self.peak.load(Ordering::Relaxed)
    }

    /// Checks whether `plaintext_bytes` (including framing and authentication tags) fits within
    /// the remaining quota.
    pub fn check_capacity(&self, plaintext_bytes: u64) -> io::Result<()> {
        let sealed = Self::sealed_size_for(plaintext_bytes).ok_or_else(quota_exceeded)?;
        self.admitted(self.used.load(Ordering::Acquire), sealed)
            .map(drop)
            .ok_or_else(quota_exceeded)
    }

    /// Checks whether a file currently holding `current_plaintext` bytes (with `already_charged`
    /// sealed bytes already committed to `used`) can grow by `additional_plaintext` bytes without
    /// exceeding the region's sealed-byte limit.
    pub fn check_growth(
        &self,
        current_plaintext: u64,
        additional_plaintext: u64,
        already_charged: u64,
    ) -> io::Result<()> {
        let total_plaintext = current_plaintext
            .checked_add(additional_plaintext)
            .ok_or_else(quota_exceeded)?;
        let total_sealed = Self::sealed_size_for(total_plaintext).ok_or_else(quota_exceeded)?;
        let delta = scratch_step::growth_delta(total_sealed, already_charged);
        self.admitted(self.used.load(Ordering::Acquire), delta)
            .map(drop)
            .ok_or_else(quota_exceeded)
    }

    fn admitted(&self, used: u64, bytes: u64) -> Option<u64> {
        scratch_step::quota_admitted(used, bytes, self.limit)
    }

    fn reserve_sealed(&self, bytes: u64) -> io::Result<()> {
        let prev = self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                self.admitted(used, bytes)
            })
            .map_err(|_| quota_exceeded())?;
        self.peak.fetch_max(prev + bytes, Ordering::Relaxed);
        Ok(())
    }

    fn release_sealed(&self, bytes: u64) {
        self.used.fetch_sub(bytes, Ordering::AcqRel);
    }

    /// Starts a new always-sealed scratch file inside this region.
    pub fn create(self: &Arc<Self>) -> io::Result<ScratchWriter> {
        let file_id = self.next_file_id.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| io::Error::other("Scratch file identities exhausted"))?;
        let dir = self.directory.path()?;
        let file = tempfile::NamedTempFile::new_in(dir)?.into_parts();
        Ok(ScratchWriter {
            file: Some(file),
            region: Arc::clone(self),
            file_id,
            block_index: 0,
            plaintext_len: 0,
            charged_bytes: 0,
            buffer: Vec::with_capacity(SCRATCH_BLOCK_BYTES.min(8192)),
        })
    }

    /// Convenience: seals `plaintext` into a finished [`ScratchFile`] in one call.
    pub fn seal_bytes(self: &Arc<Self>, plaintext: &[u8]) -> io::Result<ScratchFile> {
        self.check_capacity(plaintext.len() as u64)?;
        let mut writer = self.create()?;
        writer.write_all(plaintext)?;
        writer.finish()
    }
}

#[derive(Debug)]
struct QuotaExceeded;

impl std::fmt::Display for QuotaExceeded {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Scratch byte limit exceeded")
    }
}

impl std::error::Error for QuotaExceeded {}

fn quota_exceeded() -> io::Error {
    io::Error::new(io::ErrorKind::StorageFull, QuotaExceeded)
}

/// Distinguishes the region's quota from a filesystem failure with the same I/O kind.
#[cfg(test)]
pub fn is_quota_exceeded(error: &io::Error) -> bool {
    error.get_ref().is_some_and(|cause| cause.is::<QuotaExceeded>())
}

fn block_binding(file_id: u64, block_index: u64) -> Binding {
    Binding::new("rtdb/scratch/block/v1")
        .with_u64(file_id)
        .with_u64(block_index)
}

struct ScratchEntry {
    path: Option<tempfile::TempPath>,
    region: Arc<ScratchRegion>,
    file_id: u64,
    plaintext_len: u64,
    charged_bytes: u64,
}

impl Drop for ScratchEntry {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            retire(path, &self.region, self.charged_bytes);
        }
    }
}

fn writer_failed() -> io::Error {
    io::Error::other("Scratch writer has failed")
}

fn retire(path: tempfile::TempPath, region: &ScratchRegion, charge: u64) {
    let closed = path.close();
    let release = match &closed {
        Ok(()) => scratch_step::retire_releases_charge(true, false),
        Err(error) => scratch_step::retire_releases_charge(false, error.kind() == io::ErrorKind::NotFound),
    };
    if release {
        region.release_sealed(charge);
    }
}

/// Streaming writer that seals every 64 KiB block with `rtdb-seal::Frames` before touching disk.
pub struct ScratchWriter {
    file: Option<(File, tempfile::TempPath)>,
    region: Arc<ScratchRegion>,
    file_id: u64,
    block_index: u64,
    plaintext_len: u64,
    charged_bytes: u64,
    buffer: Vec<u8>,
}

impl ScratchWriter {
    fn reserve_write(&mut self, total: usize) -> io::Result<()> {
        let next_plaintext = self
            .plaintext_len
            .checked_add(total as u64)
            .ok_or_else(|| io::Error::other("Scratch file length overflow"))?;
        let next_sealed =
            ScratchRegion::sealed_size_for(next_plaintext).ok_or_else(quota_exceeded)?;
        let delta = scratch_step::growth_delta(next_sealed, self.charged_bytes);
        if delta > 0 {
            self.region.reserve_sealed(delta)?;
            self.charged_bytes += delta;
        }
        Ok(())
    }

    fn append_blocks(&mut self, mut bytes: &[u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            let take = scratch_step::write_chunk_take(bytes.len(), self.buffer.len(), SCRATCH_BLOCK_BYTES);
            let (block, rest) = bytes.split_at(take);
            self.buffer.extend_from_slice(block);
            self.plaintext_len += take as u64;
            bytes = rest;
            if scratch_step::flush_due(self.buffer.len(), SCRATCH_BLOCK_BYTES) {
                if let Err(error) = self.flush_block() {
                    self.retire_file();
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    /// Plaintext byte offset written so far.
    pub fn plaintext_position(&self) -> u64 {
        self.plaintext_len
    }

    /// Sealed bytes charged to this file.
    /// The charge includes the eventual sealed size of any buffered partial block.
    pub fn sealed_bytes_written(&self) -> u64 {
        self.charged_bytes
    }

    fn flush_block(&mut self) -> io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let block_len = self.buffer.len();
        let layout = PageLayout::fixed(block_len as u64);
        let binding = block_binding(self.file_id, self.block_index);
        let sealed = Frames::seal_derived(&self.region.key, &binding, &layout, &self.buffer)
            .map_err(|error| io::Error::other(error.to_string()))?;
        self.live_file()?.write_all(sealed.as_bytes())?;
        self.block_index += 1;
        self.buffer.clear();
        Ok(())
    }

    /// Seals any remaining buffered plaintext and returns an immutable seekable [`ScratchFile`].
    pub fn finish(mut self) -> io::Result<ScratchFile> {
        self.check_live()?;
        self.flush_block()?;
        self.flush()?;
        let (file, path) = self.file.take().ok_or_else(writer_failed)?;
        drop(file);
        let charged_bytes = self.charged_bytes;
        self.charged_bytes = 0;
        Ok(ScratchFile(Arc::new(ScratchEntry {
            path: Some(path),
            region: Arc::clone(&self.region),
            file_id: self.file_id,
            plaintext_len: self.plaintext_len,
            charged_bytes,
        })))
    }

    fn check_live(&self) -> io::Result<()> {
        if self.file.is_none() {
            return Err(writer_failed());
        }
        Ok(())
    }

    fn live_file(&mut self) -> io::Result<&mut File> {
        self.file.as_mut().map(|(file, _)| file).ok_or_else(writer_failed)
    }

    fn retire_file(&mut self) {
        if let Some((file, path)) = self.file.take() {
            drop(file);
            retire(path, &self.region, self.charged_bytes);
        }
    }
}

impl Write for ScratchWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.check_live()?;
        let total = bytes.len();
        if total == 0 {
            return Ok(0);
        }
        self.reserve_write(total)?;
        self.append_blocks(bytes)?;
        Ok(total)
    }

    fn flush(&mut self) -> io::Result<()> {
        let result = self.live_file()?.flush();
        if result.is_err() {
            self.retire_file();
        }
        result
    }
}

impl Drop for ScratchWriter {
    fn drop(&mut self) {
        self.retire_file();
    }
}

/// An immutable, always-sealed scratch file. Dropping the last handle and reader deletes it and
/// returns its sealed byte charge to its [`ScratchRegion`].
#[derive(Clone)]
pub struct ScratchFile(Arc<ScratchEntry>);

impl ScratchFile {
    /// Plaintext byte length of this scratch file.
    pub fn len(&self) -> u64 {
        self.0.plaintext_len
    }

    pub fn is_empty(&self) -> bool {
        self.0.plaintext_len == 0
    }

    /// Sealed bytes held on disk and charged against the [`ScratchRegion`].
    pub fn sealed_bytes(&self) -> u64 {
        self.0.charged_bytes
    }

    /// Path to the sealed file on disk (ciphertext only).
    #[allow(clippy::expect_used, reason = "Only the entry's `Drop` takes the path.")]
    pub fn path(&self) -> &Path {
        self.0.path.as_deref().expect("Scratch entry owns its path")
    }

    /// Opens an authenticating, seekable plaintext reader over this scratch file.
    pub fn open(&self) -> io::Result<ScratchReader> {
        let file = File::open(self.path())?;
        let reader = ScratchReader {
            file,
            entry: Arc::clone(&self.0),
            position: 0,
            cached_block: None,
        };
        reader.check_extent()?;
        Ok(reader)
    }

    /// Reads and authenticates the entire plaintext of this scratch file.
    pub fn read_all(&self) -> io::Result<Vec<u8>> {
        let capacity = usize::try_from(self.len())
            .map_err(|_| io::Error::other("Scratch file exceeds addressable memory"))?;
        let mut out = Vec::with_capacity(capacity);
        self.open()?.read_to_end(&mut out)?;
        Ok(out)
    }
}

/// Seekable, authenticating plaintext reader over a [`ScratchFile`].
pub struct ScratchReader {
    file: File,
    entry: Arc<ScratchEntry>,
    position: u64,
    cached_block: Option<(u64, Vec<u8>)>,
}

impl ScratchReader {
    fn read_sealed_block(&mut self, block_index: u64, expected_sealed: u64) -> io::Result<Vec<u8>> {
        let disk_offset = block_index
            .checked_mul(SEALED_FULL_BLOCK_BYTES)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Scratch disk offset overflow"))?;
        self.file.seek(SeekFrom::Start(disk_offset))?;
        let mut raw = vec![0u8; expected_sealed as usize];
        self.file.read_exact(&mut raw)?;
        Ok(raw)
    }

    pub fn check_extent(&self) -> io::Result<()> {
        if !scratch_step::extent_matches(self.file.metadata()?.len(), self.entry.charged_bytes) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "Scratch file extent mismatch"));
        }
        Ok(())
    }

    fn load_block(&mut self, block_index: u64) -> io::Result<&[u8]> {
        let block = match self.cached_block.take() {
            Some((cached, block)) if cached == block_index => block,
            _ => self.read_block(block_index)?,
        };
        let (_, block) = self.cached_block.insert((block_index, block));
        Ok(block)
    }

    fn read_block(&mut self, block_index: u64) -> io::Result<Vec<u8>> {
        let block_start = block_index
            .checked_mul(SCRATCH_BLOCK_BYTES as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Scratch block overflow"))?;
        let expected_plain = scratch_step::block_slice_len(
            self.entry.plaintext_len,
            block_start,
            SCRATCH_BLOCK_BYTES as u64,
        );
        if expected_plain == 0 {
            return Ok(Vec::new());
        }
        let expected_sealed = expected_plain + SCRATCH_BLOCK_OVERHEAD;
        let raw = self.read_sealed_block(block_index, expected_sealed)?;
        let binding = block_binding(self.entry.file_id, block_index);
        let opened = Frames::open(
            &self.entry.region.key,
            &binding,
            &Sealed::<EphemeralScratchKey>::from_bytes(raw),
        )
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
        if !scratch_step::opened_block_matches(opened.len() as u64, expected_plain) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Scratch block length mismatch",
            ));
        }
        Ok(opened.to_vec())
    }
}

impl Read for ScratchReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() || self.position >= self.entry.plaintext_len {
            return Ok(0);
        }
        let block_index = self.position / SCRATCH_BLOCK_BYTES as u64;
        let offset_in_block = (self.position % SCRATCH_BLOCK_BYTES as u64) as usize;
        let block = self.load_block(block_index)?;
        // The position is below the plaintext length, and a block is as long as that length says.
        let mut available = block.get(offset_in_block..)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Scratch block length mismatch"))?;
        let count = available.read(buf)?;
        self.position += count as u64;
        Ok(count)
    }
}

impl Seek for ScratchReader {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let target = match pos {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::End(delta) => scratch_step::seek_target(self.entry.plaintext_len, delta),
            SeekFrom::Current(delta) => scratch_step::seek_target(self.position, delta),
        }
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Seek before start of scratch file"))?;
        self.position = target;
        Ok(self.position)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refused_entropy_prevents_scratch_creation() {
        struct Refuse;
        impl Entropy for Refuse {
            fn fill_bytes(&self, _: &mut [u8]) -> Result<(), bijection_effects::EntropyFailed> {
                Err(bijection_effects::EntropyFailed)
            }
        }
        let root = tempfile::tempdir().unwrap();
        assert!(ScratchRegion::new(&Refuse, root.path(), 1024).is_err());
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
    }

    #[test]
    fn lazy_files_stay_below_the_supplied_parent() {
        let root = tempfile::tempdir().unwrap();
        let region = ScratchRegion::new(rtdb_effects::system::entropy().as_ref(), root.path(), 1 << 20).unwrap();
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        let file = region.seal_bytes(b"private").unwrap();
        assert!(file.path().starts_with(root.path()));
    }

    #[test]
    fn scratch_always_seals_on_disk_and_supports_random_seek() {
        let region = ScratchRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), 1 << 20).unwrap();
        let secret = b"sensitive erased row payload that must never appear in plaintext on disk";
        let mut body = Vec::new();
        for _ in 0..2000 {
            body.extend_from_slice(secret);
        }
        let mut writer = region.create().unwrap();
        writer.write_all(&body).unwrap();
        let file = writer.finish().unwrap();

        assert_eq!(file.len(), body.len() as u64);
        assert_eq!(
            file.sealed_bytes(),
            ScratchRegion::sealed_size_for(body.len() as u64).unwrap()
        );
        assert_eq!(region.retained_bytes(), file.sealed_bytes());

        let on_disk = std::fs::read(file.path()).unwrap();
        assert_eq!(on_disk.len() as u64, file.sealed_bytes());
        assert!(
            !on_disk.windows(secret.len()).any(|w| w == secret),
            "plaintext never touches disk"
        );

        let mut reader = file.open().unwrap();
        let offset = SCRATCH_BLOCK_BYTES as u64 + 17;
        reader.seek(SeekFrom::Start(offset)).unwrap();
        let mut slice = vec![0u8; 512];
        reader.read_exact(&mut slice).unwrap();
        assert_eq!(slice.as_slice(), &body[offset as usize..offset as usize + 512]);

        assert_eq!(file.read_all().unwrap(), body);

        let path = file.path().to_path_buf();
        drop(file);
        assert!(path.exists(), "open reader keeps file alive");
        drop(reader);
        assert!(!path.exists(), "dropping final handle unlinks scratch file");
        assert_eq!(region.retained_bytes(), 0);
    }

    #[test]
    fn tampered_scratch_block_is_refused_and_quota_charges_tags() {
        let region = ScratchRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), ScratchRegion::sealed_size_for(10).unwrap()).unwrap();
        let file = region.seal_bytes(b"0123456789").unwrap();
        assert!(region.seal_bytes(b"x").is_err(), "quota accounts for frame overhead");

        let mut raw = std::fs::read(file.path()).unwrap();
        let last = raw.len() - 1;
        raw[last] ^= 0xff;
        std::fs::write(file.path(), &raw).unwrap();
        let err = file.read_all().unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn scratch_rejects_truncated_and_extended_physical_extents() {
        let region = ScratchRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), 1 << 20).unwrap();
        let file = region.seal_bytes(b"complete extent").unwrap();
        let physical = File::options().write(true).open(file.path()).unwrap();
        for bytes in [file.sealed_bytes() - 1, file.sealed_bytes() + 1] {
            physical.set_len(bytes).unwrap();
            assert_eq!(file.open().err().unwrap().kind(), io::ErrorKind::InvalidData);
        }
    }

    #[test]
    fn scratch_losing_writer_observes_typed_quota_at_acquisition() {
        let region = ScratchRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), ScratchRegion::sealed_size_for(1).unwrap()).unwrap();
        let mut first = region.create().unwrap();
        let mut second = region.create().unwrap();
        region.check_capacity(1).unwrap();
        region.check_capacity(1).unwrap();
        first.write_all(&[1]).unwrap();
        let error = second.write_all(&[2]).unwrap_err();
        assert!(is_quota_exceeded(&error));
        assert!(!is_quota_exceeded(&io::Error::new(io::ErrorKind::StorageFull, "device full")));
        let first = first.finish().unwrap();
        assert_eq!(region.retained_bytes(), first.sealed_bytes());
        drop(first);
        second.write_all(&[2]).unwrap();
        assert_eq!(second.finish().unwrap().read_all().unwrap(), [2]);
    }

    #[test]
    fn scratch_keeps_quota_when_retirement_fails() {
        let region = ScratchRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), 1 << 20).unwrap();
        let file = region.seal_bytes(b"charged").unwrap();
        let charge = file.sealed_bytes();
        let path = file.path().to_path_buf();
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        drop(file);
        assert_eq!(region.retained_bytes(), charge);
    }

    #[test]
    fn open_clean_removes_only_what_a_dead_process_left() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("spill");
        let live = ScratchRegion::open_clean(rtdb_effects::system::entropy().as_ref(), &dir, 1 << 20).unwrap();
        let file = live.seal_bytes(b"a live process's rows").unwrap();
        let saved = std::fs::read(file.path()).unwrap();
        let left = local::tests::abandon(&dir, "dead");
        std::fs::write(dir.join("keep"), b"keep").unwrap();

        let after = ScratchRegion::open_clean(rtdb_effects::system::entropy().as_ref(), &dir, 1 << 20).unwrap();
        assert!(!left.exists());
        assert_eq!(std::fs::read(dir.join("keep")).unwrap(), b"keep");
        assert_eq!(file.read_all().unwrap(), b"a live process's rows");
        let reopened = Frames::open(
            &after.key,
            &block_binding(1, 0),
            &Sealed::<EphemeralScratchKey>::from_bytes(saved),
        );
        assert!(reopened.is_err(), "each region has a distinct ephemeral key");
    }

    #[test]
    fn a_repeated_block_position_repeats_no_nonce_for_another_content() {
        let region = ScratchRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), 1 << 20).unwrap();
        let stored = |content: &[u8]| {
            // A machine resumed twice from one snapshot continues with the same key and file identity.
            region.next_file_id.store(7, Ordering::Relaxed);
            std::fs::read(region.seal_bytes(content).unwrap().path()).unwrap()
        };
        let salt = |stored: &[u8]| *rtdb_seal::FrameHeader::parse(stored).unwrap().salt();
        let first = stored(b"one resume");
        assert_eq!(first, stored(b"one resume"));
        assert_ne!(salt(&first), salt(&stored(b"other one!")));
    }
}

#[cfg(all(test, unix))]
mod clean_tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    #[test]
    fn managed_scratch_refuses_a_symlink_as_its_directory() {
        let temp = tempfile::tempdir().unwrap();
        let outside = temp.path().join("outside");
        fs::create_dir(&outside).unwrap();
        let sentinel = outside.join("keep");
        fs::write(&sentinel, b"keep").unwrap();
        let link = temp.path().join("scratch");
        symlink(&outside, &link).unwrap();
        let error = ScratchRegion::open_clean(rtdb_effects::system::entropy().as_ref(), &link.join(""), SEALED_FULL_BLOCK_BYTES).err().unwrap();
        assert_eq!(error.kind(), io::ErrorKind::NotADirectory);
        assert_eq!(fs::read(&sentinel).unwrap(), b"keep");
    }
}
