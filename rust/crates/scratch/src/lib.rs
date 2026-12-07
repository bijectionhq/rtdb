//! Always-sealed temporary scratch storage over `rtdb-seal::Frames`.
//!
//! Every [`ScratchRegion`] generates a process-only ephemeral [`KeyMaterial<EphemeralScratchKey>`]
//! held only in memory and zeroized on drop. Every scratch file is chunked into 64 KiB
//! `Frames` blocks sealed with AES-256-GCM under random salts and a per-file, per-block
//! [`Binding`]. There is no plain mode and no `sealed: bool` switch.

#![forbid(unsafe_code)]

use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

use ring::rand::{SecureRandom, SystemRandom};
use rtdb_budget::page_layout::{FIXED_PAGE_BYTES, PageLayout};
use rtdb_effects::Entropy;
use rtdb_seal::{
    Binding, FIXED_HEADER_BYTES, FRAME_TAG_BYTES, Frames, KeyMaterial, KeySource, SaltMode, Sealed,
};
use rtdb_value::error::{Anomaly, Result as RtdbResult};

/// Plaintext bytes per sealed scratch block (64 KiB).
pub const SCRATCH_BLOCK_BYTES: usize = FIXED_PAGE_BYTES as usize;
/// Exact sealed overhead per non-empty `Frames` block (fixed header + 1 chunk entry + 16-byte GCM tag).
pub const SCRATCH_BLOCK_OVERHEAD: u64 = FIXED_HEADER_BYTES as u64 + 7 + FRAME_TAG_BYTES;
/// Exact on-disk byte length of one full sealed block.
pub const SEALED_FULL_BLOCK_BYTES: u64 = SCRATCH_BLOCK_BYTES as u64 + SCRATCH_BLOCK_OVERHEAD;

/// Process-only ephemeral key source for scratch files.
pub struct EphemeralScratchKey;

impl KeySource for EphemeralScratchKey {
    const DOMAIN: &'static str = "rtdb/scratch/ephemeral/v1";
}

struct OsEntropy(SystemRandom);

impl OsEntropy {
    fn new() -> Self {
        Self(SystemRandom::new())
    }
}

impl Entropy for OsEntropy {
    fn fill_bytes(&self, dest: &mut [u8]) -> RtdbResult<()> {
        self.0
            .fill(dest)
            .map_err(|_| Anomaly::fault("rtdb.crypt/randomness", "System randomness unavailable"))
    }

    fn draw_u64(&self) -> RtdbResult<u64> {
        let mut bytes = [0u8; 8];
        self.fill_bytes(&mut bytes)?;
        Ok(u64::from_le_bytes(bytes))
    }
}

enum ScratchDirectory {
    /// Lazily created in the system temporary directory on first spill.
    LazyTemp(OnceLock<tempfile::TempDir>),
    /// Owned temporary directory inside a caller-chosen parent directory.
    OwnedTemp(tempfile::TempDir),
    /// Caller-managed directory emptied on open; individual temp files unlink on drop.
    ManagedDir(PathBuf),
}

impl ScratchDirectory {
    fn path(&self) -> io::Result<&Path> {
        match self {
            Self::LazyTemp(cell) => {
                if let Some(dir) = cell.get() {
                    return Ok(dir.path());
                }
                let created = tempfile::TempDir::new()?;
                Ok(cell.get_or_init(|| created).path())
            }
            Self::OwnedTemp(dir) => Ok(dir.path()),
            Self::ManagedDir(path) => Ok(path.as_path()),
        }
    }
}

/// Passive: a quota-bounded scratch region whose files are always sealed under one process-only
/// ephemeral key.
pub struct ScratchRegion {
    directory: ScratchDirectory,
    key: KeyMaterial<EphemeralScratchKey>,
    entropy: Arc<dyn Entropy>,
    limit: u64,
    used: AtomicU64,
    peak: AtomicU64,
    next_file_id: AtomicU64,
}

impl ScratchRegion {
    /// A lazy temporary scratch region with `limit` sealed bytes.
    pub fn new(limit: u64) -> io::Result<Arc<Self>> {
        Self::build(
            ScratchDirectory::LazyTemp(OnceLock::new()),
            limit,
            Arc::new(OsEntropy::new()),
        )
    }

    /// A scratch region holding its temporary directory inside `parent`.
    pub fn in_directory(parent: &Path, limit: u64) -> io::Result<Arc<Self>> {
        let dir = tempfile::TempDir::new_in(parent)?;
        Self::build(
            ScratchDirectory::OwnedTemp(dir),
            limit,
            Arc::new(OsEntropy::new()),
        )
    }

    /// Opens `directory`, removing any files a previous process left behind (their ephemeral key
    /// died with that process), and creates a fresh scratch region inside it.
    pub fn open_clean(directory: &Path, limit: u64) -> io::Result<Arc<Self>> {
        if directory.exists() {
            std::fs::remove_dir_all(directory)?;
        }
        std::fs::create_dir_all(directory)?;
        Self::build(
            ScratchDirectory::ManagedDir(directory.to_path_buf()),
            limit,
            Arc::new(OsEntropy::new()),
        )
    }

    /// Deterministic or custom-entropy constructor.
    pub fn with_entropy(
        parent: Option<&Path>,
        limit: u64,
        entropy: Arc<dyn Entropy>,
    ) -> io::Result<Arc<Self>> {
        let directory = match parent {
            Some(dir) => ScratchDirectory::OwnedTemp(tempfile::TempDir::new_in(dir)?),
            None => ScratchDirectory::LazyTemp(OnceLock::new()),
        };
        Self::build(directory, limit, entropy)
    }

    fn build(
        directory: ScratchDirectory,
        limit: u64,
        entropy: Arc<dyn Entropy>,
    ) -> io::Result<Arc<Self>> {
        let key = KeyMaterial::<EphemeralScratchKey>::random(entropy.as_ref())
            .map_err(|error| io::Error::other(error.to_string()))?;
        Ok(Arc::new(Self {
            directory,
            key,
            entropy,
            limit,
            used: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            next_file_id: AtomicU64::new(1),
        }))
    }

    /// Exact sealed byte size required to store `plaintext_bytes`.
    pub fn sealed_size_for(plaintext_bytes: u64) -> Option<u64> {
        if plaintext_bytes == 0 {
            return Some(0);
        }
        let block = SCRATCH_BLOCK_BYTES as u64;
        let full_blocks = plaintext_bytes / block;
        let rem = plaintext_bytes % block;
        let full_bytes = full_blocks.checked_mul(SEALED_FULL_BLOCK_BYTES)?;
        let tail_bytes = if rem == 0 {
            0
        } else {
            rem.checked_add(SCRATCH_BLOCK_OVERHEAD)?
        };
        full_bytes.checked_add(tail_bytes)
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
        let delta = total_sealed.saturating_sub(already_charged);
        self.admitted(self.used.load(Ordering::Acquire), delta)
            .map(drop)
            .ok_or_else(quota_exceeded)
    }

    fn admitted(&self, used: u64, bytes: u64) -> Option<u64> {
        used.checked_add(bytes).filter(|total| *total <= self.limit)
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
        let dir = self.directory.path()?;
        let (writer, path) = tempfile::NamedTempFile::new_in(dir)?.into_parts();
        let file_id = self.next_file_id.fetch_add(1, Ordering::Relaxed);
        Ok(ScratchWriter {
            writer,
            path: Some(path),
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

fn quota_exceeded() -> io::Error {
    io::Error::new(io::ErrorKind::StorageFull, "Scratch byte limit exceeded")
}

fn block_binding(file_id: u64, block_index: u64) -> Binding {
    Binding::new("rtdb/scratch/block/v1")
        .with_u64(file_id)
        .with_u64(block_index)
}

struct ScratchEntry {
    // Drop the temp file before returning its charged bytes to the region.
    path: tempfile::TempPath,
    region: Arc<ScratchRegion>,
    file_id: u64,
    plaintext_len: u64,
    charged_bytes: u64,
}

impl Drop for ScratchEntry {
    fn drop(&mut self) {
        self.region.release_sealed(self.charged_bytes);
    }
}

/// Streaming writer that seals every 64 KiB block with `rtdb-seal::Frames` before touching disk.
pub struct ScratchWriter {
    writer: File,
    path: Option<tempfile::TempPath>,
    region: Arc<ScratchRegion>,
    file_id: u64,
    block_index: u64,
    plaintext_len: u64,
    charged_bytes: u64,
    buffer: Vec<u8>,
}

impl ScratchWriter {
    /// Plaintext byte offset written so far.
    pub fn plaintext_position(&self) -> u64 {
        self.plaintext_len
    }

    /// Sealed bytes already charged to the region for this file (excluding any buffered partial block).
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
        let sealed = Frames::seal(
            &self.region.key,
            &binding,
            &layout,
            SaltMode::Random(self.region.entropy.as_ref()),
            &self.buffer,
        )
        .map_err(|error| io::Error::other(error.to_string()))?
        .map_err(|_| io::Error::other("Scratch key stopped"))?;
        self.writer.write_all(sealed.as_bytes())?;
        self.block_index += 1;
        self.buffer.clear();
        Ok(())
    }

    /// Seals any remaining buffered plaintext and returns an immutable seekable [`ScratchFile`].
    pub fn finish(mut self) -> io::Result<ScratchFile> {
        self.flush_block()?;
        self.writer.flush()?;
        let path = self.path.take().expect("ScratchWriter holds its temp path");
        let charged_bytes = self.charged_bytes;
        self.charged_bytes = 0;
        Ok(ScratchFile(Arc::new(ScratchEntry {
            path,
            region: Arc::clone(&self.region),
            file_id: self.file_id,
            plaintext_len: self.plaintext_len,
            charged_bytes,
        })))
    }
}

impl Write for ScratchWriter {
    fn write(&mut self, mut bytes: &[u8]) -> io::Result<usize> {
        let total = bytes.len();
        if total == 0 {
            return Ok(0);
        }
        let next_plaintext = self
            .plaintext_len
            .checked_add(total as u64)
            .ok_or_else(|| io::Error::other("Scratch file length overflow"))?;
        let next_sealed =
            ScratchRegion::sealed_size_for(next_plaintext).ok_or_else(quota_exceeded)?;
        let delta = next_sealed.saturating_sub(self.charged_bytes);
        if delta > 0 {
            self.region.reserve_sealed(delta)?;
            self.charged_bytes += delta;
        }

        while !bytes.is_empty() {
            let space = SCRATCH_BLOCK_BYTES - self.buffer.len();
            let take = bytes.len().min(space);
            self.buffer.extend_from_slice(&bytes[..take]);
            self.plaintext_len += take as u64;
            bytes = &bytes[take..];
            if self.buffer.len() == SCRATCH_BLOCK_BYTES {
                self.flush_block()?;
            }
        }
        Ok(total)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

impl Drop for ScratchWriter {
    fn drop(&mut self) {
        // Drop temp file before refunding charged quota on abandoned writes.
        let _ = self.path.take();
        if self.charged_bytes > 0 {
            self.region.release_sealed(self.charged_bytes);
        }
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
    pub fn path(&self) -> &Path {
        self.0.path.as_ref()
    }

    /// Opens an authenticating, seekable plaintext reader over this scratch file.
    pub fn open(&self) -> io::Result<ScratchReader> {
        let file = File::open(&self.0.path)?;
        Ok(ScratchReader {
            file,
            entry: Arc::clone(&self.0),
            position: 0,
            cached_block: None,
        })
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
    fn load_block(&mut self, block_index: u64) -> io::Result<&[u8]> {
        if self.cached_block.as_ref().is_some_and(|(idx, _)| *idx == block_index) {
            return Ok(&self.cached_block.as_ref().expect("checked").1);
        }
        let block_start = block_index
            .checked_mul(SCRATCH_BLOCK_BYTES as u64)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Scratch block overflow"))?;
        if block_start >= self.entry.plaintext_len {
            return Ok(&[]);
        }
        let expected_plain = (self.entry.plaintext_len - block_start).min(SCRATCH_BLOCK_BYTES as u64);
        let expected_sealed = expected_plain + SCRATCH_BLOCK_OVERHEAD;
        let disk_offset = block_index
            .checked_mul(SEALED_FULL_BLOCK_BYTES)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "Scratch disk offset overflow"))?;
        self.file.seek(SeekFrom::Start(disk_offset))?;
        let mut raw = vec![0u8; expected_sealed as usize];
        self.file.read_exact(&mut raw)?;
        let binding = block_binding(self.entry.file_id, block_index);
        let opened = Frames::open(
            &self.entry.region.key,
            &binding,
            &Sealed::<EphemeralScratchKey>::from_bytes(raw),
        )
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
        if opened.len() as u64 != expected_plain {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Scratch block length mismatch",
            ));
        }
        self.cached_block = Some((block_index, opened.to_vec()));
        Ok(&self.cached_block.as_ref().expect("populated").1)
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
        let available = &block[offset_in_block..];
        let count = buf.len().min(available.len());
        buf[..count].copy_from_slice(&available[..count]);
        self.position += count as u64;
        Ok(count)
    }
}

impl Seek for ScratchReader {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let target = match pos {
            SeekFrom::Start(offset) => Some(offset),
            SeekFrom::End(delta) => self.entry.plaintext_len.checked_add_signed(delta),
            SeekFrom::Current(delta) => self.position.checked_add_signed(delta),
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
    fn scratch_always_seals_on_disk_and_supports_random_seek() {
        let region = ScratchRegion::new(1 << 20).unwrap();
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
        let region = ScratchRegion::new(ScratchRegion::sealed_size_for(10).unwrap()).unwrap();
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
    fn open_clean_empties_previous_process_files_and_cannot_open_them() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("spill");
        let before = ScratchRegion::open_clean(&dir, 1 << 20).unwrap();
        let file = before.seal_bytes(b"prior process secret").unwrap();
        let saved = std::fs::read(file.path()).unwrap();
        let path = file.path().to_path_buf();
        std::mem::forget(file);
        assert!(path.exists());

        let after = ScratchRegion::open_clean(&dir, 1 << 20).unwrap();
        assert!(!path.exists(), "open_clean removes stale spill files");
        let reopened = Frames::open(
            &after.key,
            &block_binding(1, 0),
            &Sealed::<EphemeralScratchKey>::from_bytes(saved),
        );
        assert!(reopened.is_err(), "new process has a distinct ephemeral key");
    }
}
