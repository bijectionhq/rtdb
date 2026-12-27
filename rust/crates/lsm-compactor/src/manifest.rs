//! Single-writer version edits and the MANIFEST v1 record format.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, Cursor, Read, Seek, SeekFrom, Write},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{Error, Result};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod manifest_step;
mod manifest_w35_step;
use manifest_step::Standing;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum Level {
    L0,
    L1,
    L2,
}

/// Inclusive user-key bounds in lexicographic byte order.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileMeta {
    pub number: u64,
    pub level: Level,
    pub size_bytes: u64,
    pub smallest: Vec<u8>,
    pub largest: Vec<u8>,
}

impl FileMeta {
    pub fn contains(&self, key: &[u8]) -> bool {
        manifest_w35_step::holds_key(self.smallest.as_slice().cmp(key), key.cmp(self.largest.as_slice()))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum VersionEdit {
    AddFile(FileMeta),
    RemoveFile { level: Level, number: u64 },
    NextFileNum(u64),
    CompactionPointer { level: Level, key: Vec<u8> },
}

/// All changes in one record name the same base version and commit together.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EditBatch {
    pub base_revision: u64,
    pub edits: Vec<VersionEdit>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Version {
    revision: u64,
    next_file_num: u64,
    files: BTreeMap<u64, FileMeta>,
    pointers: BTreeMap<Level, Vec<u8>>,
}

impl Default for Version {
    fn default() -> Self {
        Self {
            revision: 0,
            next_file_num: 1,
            files: BTreeMap::new(),
            pointers: BTreeMap::new(),
        }
    }
}

impl Version {
    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn next_file_num(&self) -> u64 {
        self.next_file_num
    }

    pub fn files(&self) -> impl Iterator<Item = &FileMeta> {
        self.files.values()
    }

    pub fn level(&self, level: Level) -> impl Iterator<Item = &FileMeta> {
        self.files().filter(move |file| file.level == level)
    }

    pub fn compaction_pointer(&self, level: Level) -> Option<&[u8]> {
        self.pointers.get(&level).map(Vec::as_slice)
    }

    pub fn edit(&self, edits: impl IntoIterator<Item = VersionEdit>) -> EditBatch {
        EditBatch {
            base_revision: self.revision,
            edits: edits.into_iter().collect(),
        }
    }

    // Validate the final layout, so a replacement may be listed before its removals.
    // Keep only the delta until sync succeeds. L0 flushes need no scan of live files.
    fn validate(&self, batch: &EditBatch) -> Result<u64> {
        self.require_current(batch)?;
        let mut draft = Draft::new(self.next_file_num);
        for edit in &batch.edits {
            draft.take(self, edit)?;
        }
        let next = manifest_step::next_number(draft.stated_next, draft.minimum)
            .ok_or(Error::InvalidEdit("next file number would allow reuse"))?;
        for (level, added) in draft.additions {
            self.require_disjoint(level, added, &draft.removed)?;
        }
        Ok(next)
    }

    fn require_current(&self, batch: &EditBatch) -> Result<()> {
        match manifest_step::standing(batch.base_revision, self.revision, batch.edits.len()) {
            Standing::Current => Ok(()),
            Standing::Stale => Err(Error::StaleEdit {
                base: batch.base_revision,
                current: self.revision,
            }),
            Standing::Unusable => Err(Error::InvalidEdit("empty batch or exhausted revision")),
        }
    }

    /// Below L0, no two files that stay or come share a key.
    fn require_disjoint<'a>(
        &'a self,
        level: Level,
        mut ranges: Vec<&'a FileMeta>,
        removed: &BTreeSet<u64>,
    ) -> Result<()> {
        ranges.extend(
            self.level(level)
                .filter(|file| !removed.contains(&file.number)),
        );
        ranges.sort_unstable_by(|a, b| a.smallest.cmp(&b.smallest));
        for (left, right) in ranges.iter().zip(ranges.iter().skip(1)) {
            if !manifest_w35_step::ends_before(left.largest.cmp(&right.smallest)) {
                return Err(Error::InvalidEdit("overlapping files below L0"));
            }
        }
        Ok(())
    }

    fn install(&mut self, batch: EditBatch, next_file_num: u64) {
        for edit in batch.edits {
            match edit {
                VersionEdit::AddFile(file) => {
                    self.files.insert(file.number, file);
                },
                VersionEdit::RemoveFile { number, .. } => {
                    self.files.remove(&number);
                },
                VersionEdit::NextFileNum(_) => {},
                VersionEdit::CompactionPointer { level, key } => {
                    self.pointers.insert(level, key);
                },
            }
        }
        self.next_file_num = next_file_num;
        self.revision += 1;
    }
}

/// What the edits of one batch come to, before any of them is installed.
struct Draft<'a> {
    first_number: u64,
    minimum: u64,
    stated_next: Option<u64>,
    added: BTreeSet<u64>,
    removed: BTreeSet<u64>,
    pointers: BTreeSet<Level>,
    additions: BTreeMap<Level, Vec<&'a FileMeta>>,
}

impl<'a> Draft<'a> {
    fn new(next_file_num: u64) -> Self {
        Self {
            first_number: next_file_num,
            minimum: next_file_num,
            stated_next: None,
            added: BTreeSet::new(),
            removed: BTreeSet::new(),
            pointers: BTreeSet::new(),
            additions: BTreeMap::new(),
        }
    }

    fn take(&mut self, version: &Version, edit: &'a VersionEdit) -> Result<()> {
        match edit {
            VersionEdit::AddFile(file) => self.add(file),
            VersionEdit::RemoveFile { level, number } => self.remove(version, *level, *number),
            VersionEdit::NextFileNum(number) => self.state_next(*number),
            VersionEdit::CompactionPointer { level, .. } => self.point(*level),
        }
    }

    fn add(&mut self, file: &'a FileMeta) -> Result<()> {
        let first = self.added.insert(file.number);
        if !manifest_step::is_new_number(file.number, self.first_number, first) {
            return Err(Error::InvalidEdit("reused file number"));
        }
        if !manifest_step::is_sound_file(file.size_bytes, file.smallest <= file.largest) {
            return Err(Error::InvalidEdit("invalid file size or key bounds"));
        }
        self.minimum = manifest_step::free_after(self.minimum, file.number)
            .ok_or(Error::InvalidEdit("file number exhausted"))?;
        if file.level != Level::L0 {
            self.additions.entry(file.level).or_default().push(file);
        }
        Ok(())
    }

    fn remove(&mut self, version: &Version, level: Level, number: u64) -> Result<()> {
        let at_level = version.files.get(&number).map(|file| file.level == level);
        if !manifest_step::is_live_input(at_level, self.removed.insert(number)) {
            return Err(Error::InvalidEdit("missing or repeated input file"));
        }
        Ok(())
    }

    fn state_next(&mut self, number: u64) -> Result<()> {
        if self.stated_next.replace(number).is_some() {
            return Err(Error::InvalidEdit("repeated next file number"));
        }
        Ok(())
    }

    fn point(&mut self, level: Level) -> Result<()> {
        if !manifest_step::takes_pointer(level == Level::L2, self.pointers.insert(level)) {
            return Err(Error::InvalidEdit("invalid or repeated compaction pointer"));
        }
        Ok(())
    }
}

/// Exclusive, seekable storage. Sync must persist both bytes and file length.
pub trait ManifestStorage: Read + Write + Seek {
    fn truncate(&mut self, len: u64) -> io::Result<()>;
    fn sync(&mut self) -> io::Result<()>;
}

impl ManifestStorage for File {
    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.set_len(len)
    }

    fn sync(&mut self) -> io::Result<()> {
        self.sync_all()
    }
}

/// Volatile storage for callers simulating a sequence of durable byte prefixes.
impl ManifestStorage for Cursor<Vec<u8>> {
    fn truncate(&mut self, len: u64) -> io::Result<()> {
        self.get_mut()
            .truncate(usize::try_from(len).map_err(io::Error::other)?);
        Ok(())
    }

    fn sync(&mut self) -> io::Result<()> {
        Ok(())
    }
}

const MAGIC: &[u8; 8] = b"BIJLSM01";
const MAX_PAYLOAD: usize = 16 * 1024 * 1024;
type Checksum = [u8; 32];

fn header_hash(previous: &Checksum, length: [u8; 4]) -> Checksum {
    Sha256::new()
        .chain_update(previous)
        .chain_update(MAGIC)
        .chain_update(length)
        .finalize()
        .into()
}

fn record_hash(header: &Checksum, payload: &[u8]) -> Checksum {
    Sha256::new()
        .chain_update(header)
        .chain_update(payload)
        .finalize()
        .into()
}

/// Reads a field whose bytes are known and answers how much is left behind it, or `None` where the storage ends inside it.
/// A missing suffix is recoverable only when the bytes present match the expected prefix.
fn read_expected<const N: usize>(
    reader: &mut impl Read,
    expected: &[u8; N],
    remaining: u64,
    offset: u64,
) -> Result<Option<u64>> {
    let mut buffer = [0; N];
    let bytes = buffer
        .get_mut(..manifest_step::present(remaining, N))
        .ok_or(Error::CorruptFrame(offset))?;
    reader.read_exact(bytes)?;
    if !manifest_step::begins_with(expected, bytes) {
        return Err(Error::CorruptFrame(offset));
    }
    Ok(manifest_step::left_behind(remaining, N))
}

/// The length field as it is stored, with what is left behind it. `None` where the storage ends inside the field.
fn read_length(reader: &mut impl Read, remaining: u64) -> Result<Option<([u8; 4], u64)>> {
    let mut length = [0; 4];
    let Some(left) = manifest_step::left_behind(remaining, length.len()) else {
        return Ok(None);
    };
    reader.read_exact(&mut length)?;
    Ok(Some((length, left)))
}

/// The payload, with what is left behind it. `None` where the storage ends inside it.
fn read_payload(
    reader: &mut impl Read,
    len: usize,
    remaining: u64,
) -> Result<Option<(Vec<u8>, u64)>> {
    let Some(left) = manifest_step::left_behind(remaining, len) else {
        return Ok(None);
    };
    let mut payload = vec![0; len];
    reader.read_exact(&mut payload)?;
    Ok(Some((payload, left)))
}

fn read_record(
    reader: &mut impl Read,
    previous: &Checksum,
    offset: u64,
    remaining: u64,
) -> Result<Option<(EditBatch, Checksum)>> {
    let Some(remaining) = read_expected(reader, MAGIC, remaining, offset)? else {
        return Ok(None);
    };
    let Some((length, remaining)) = read_length(reader, remaining)? else {
        return Ok(None);
    };
    let len = u32::from_le_bytes(length) as usize;
    if !manifest_step::is_payload_length(len, MAX_PAYLOAD) {
        return Err(Error::CorruptFrame(offset));
    }
    // A damaged size must not turn a complete record and its successors into a torn tail.
    let header = header_hash(previous, length);
    let Some(remaining) = read_expected(reader, &header, remaining, offset)? else {
        return Ok(None);
    };
    let Some((payload, remaining)) = read_payload(reader, len, remaining)? else {
        return Ok(None);
    };
    let digest = record_hash(&header, &payload);
    if read_expected(reader, &digest, remaining, offset)?.is_none() {
        return Ok(None);
    }
    Ok(Some((serde_json::from_slice(&payload)?, digest)))
}

/// A single writer. After an uncertain append, recover the storage before writing again.
pub struct ManifestLog<S> {
    storage: S,
    version: Version,
    head: Checksum,
    recovery_required: bool,
}

impl<S: ManifestStorage> ManifestLog<S> {
    /// Open an empty or existing MANIFEST, repairing only an incomplete final append.
    pub fn replay(mut storage: S) -> Result<Self> {
        let end = storage.seek(SeekFrom::End(0))?;
        storage.rewind()?;
        let mut log = Self {
            storage,
            version: Version::default(),
            head: [0; 32],
            recovery_required: false,
        };
        let mut offset = 0;
        while let Some(remaining) = manifest_w35_step::unread(offset, end) {
            let Some((batch, digest)) =
                read_record(&mut log.storage, &log.head, offset, remaining)?
            else {
                log.storage.truncate(offset)?;
                log.storage.seek(SeekFrom::Start(offset))?;
                break;
            };
            let next = log.version.validate(&batch)?;
            log.version.install(batch, next);
            log.head = digest;
            offset = log.storage.stream_position()?;
        }
        // A previous writer may have failed its last sync after writing a full frame.
        log.storage.sync()?;
        Ok(log)
    }

    pub fn version(&self) -> &Version {
        &self.version
    }

    pub fn into_storage(self) -> S {
        self.storage
    }

    /// The caller must sync all new tables before appending their metadata.
    pub fn append(&mut self, batch: EditBatch) -> Result<()> {
        if self.recovery_required {
            return Err(Error::RecoveryRequired);
        }
        let next = self.version.validate(&batch)?;
        let payload = serde_json::to_vec(&batch)?;
        let length = manifest_w35_step::stated_length(payload.len(), MAX_PAYLOAD)
            .ok_or(Error::EditTooLarge)?
            .to_le_bytes();
        let header = header_hash(&self.head, length);
        let digest = record_hash(&header, &payload);

        self.recovery_required = true;
        self.storage.write_all(MAGIC)?;
        self.storage.write_all(&length)?;
        self.storage.write_all(&header)?;
        self.storage.write_all(&payload)?;
        self.storage.write_all(&digest)?;
        self.storage.sync()?;
        self.version.install(batch, next);
        self.head = digest;
        self.recovery_required = false;
        Ok(())
    }
}
