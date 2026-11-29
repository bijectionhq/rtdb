//! The disk cache's on-disk block log: region files of checksummed block records, and the tombstones that keep an invalidated object's records from being recovered.

use std::{collections::HashMap, fs::{self, File, OpenOptions}, io::Write, os::unix::fs::FileExt, path::{Path, PathBuf}};

use crate::{Error, ObjectKey, Result};

/// The directory under the cache root that holds region files and the tombstone file.
pub(crate) const BLOCKS: &str = ".blocks";
const TOMBSTONES: &str = "tombstones";
const REGION_SUFFIX: &str = ".region";
const REGION_MAGIC: &[u8; 8] = b"RTDBBLK1";
/// magic, log, three reserved bytes, the block size the region's records were cut to, and a checksum.
pub(crate) const REGION_HEADER: u64 = 20;
const RECORD_MAGIC: u32 = 0x5254_4231;
/// magic, key length, sequence, block, object size, payload length and payload checksum.
const RECORD_FIXED: usize = 40;
const MAXIMUM_KEY: usize = 4096;

/// The two queues of the cache's S3-FIFO policy: blocks enter probation unless they have earned a place in main.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Log { Probation, Main }
impl Log {
    fn byte(self) -> u8 { match self { Log::Probation => 0, Log::Main => 1 } }
    fn from_byte(byte: u8) -> Option<Self> { match byte { 0 => Some(Log::Probation), 1 => Some(Log::Main), _ => None } }
}

/// An append-only file of block records, read by position while it is appended to and after it is unlinked.
pub(crate) struct Region { pub id: u64, pub log: Log, pub block_bytes: u32, pub path: PathBuf, file: File }
impl Region {
    pub fn create(directory: &Path, id: u64, log: Log, block_bytes: u32) -> Result<Self> {
        let path = directory.join(format!("{id:020}{REGION_SUFFIX}"));
        let file = OpenOptions::new().create_new(true).read(true).write(true).open(&path).map_err(|error| Error::io(&path, error))?;
        let mut header = [0u8; REGION_HEADER as usize];
        header[..8].copy_from_slice(REGION_MAGIC);
        header[8] = log.byte();
        header[12..16].copy_from_slice(&block_bytes.to_le_bytes());
        let checksum = crc32fast::hash(&header[..16]);
        header[16..].copy_from_slice(&checksum.to_le_bytes());
        file.write_all_at(&header, 0).map_err(|error| Error::io(&path, error))?;
        Ok(Self { id, log, block_bytes, path, file })
    }

    /// Writes a record at `offset`, returning where its payload starts and the offset after it.
    pub fn append(&self, offset: u64, key: &ObjectKey, record: &Record, payload: &[u8]) -> Result<(u64, u64)> {
        let header = encode_record(key, record);
        let payload_offset = offset + header.len() as u64;
        let mut bytes = header;
        bytes.extend_from_slice(payload);
        self.file.write_all_at(&bytes, offset).map_err(|error| Error::io(&self.path, error))?;
        Ok((payload_offset, payload_offset + payload.len() as u64))
    }

    /// Reads a payload, or `None` where its bytes no longer match the checksum they were written with.
    pub fn read(&self, offset: u64, length: u32, checksum: u32) -> Result<Option<Vec<u8>>> {
        let mut bytes = vec![0; length as usize];
        self.file.read_exact_at(&mut bytes, offset).map_err(|error| Error::io(&self.path, error))?;
        Ok((crc32fast::hash(&bytes) == checksum).then_some(bytes))
    }

    pub fn remove(&self) {
        if let Err(error) = fs::remove_file(&self.path) && error.kind() != std::io::ErrorKind::NotFound {
            tracing::warn!("Disk cache kept an evicted region at {}: {error}", self.path.display());
        }
    }
}

/// What a block record says about its block; the key and payload are stored beside it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Record { pub seq: u64, pub block: u64, pub object_size: u64, pub payload_len: u32, pub payload_crc: u32 }

pub(crate) fn record_overhead(key: &ObjectKey) -> u64 { (RECORD_FIXED + key.as_str().len() + 4) as u64 }

fn encode_record(key: &ObjectKey, record: &Record) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(record_overhead(key) as usize);
    bytes.extend_from_slice(&RECORD_MAGIC.to_le_bytes());
    bytes.extend_from_slice(&(key.as_str().len() as u32).to_le_bytes());
    bytes.extend_from_slice(&record.seq.to_le_bytes());
    bytes.extend_from_slice(&record.block.to_le_bytes());
    bytes.extend_from_slice(&record.object_size.to_le_bytes());
    bytes.extend_from_slice(&record.payload_len.to_le_bytes());
    bytes.extend_from_slice(&record.payload_crc.to_le_bytes());
    bytes.extend_from_slice(key.as_str().as_bytes());
    let checksum = crc32fast::hash(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

fn u32_at(bytes: &[u8], at: usize) -> u32 { u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes")) }
fn u64_at(bytes: &[u8], at: usize) -> u64 { u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes")) }

/// A record found on reopening, with the offset of its payload.
pub(crate) struct Recovered { pub key: ObjectKey, pub record: Record, pub payload_offset: u64 }

/// A region found on reopening: its records up to the first that does not parse, and the length of its file.
pub(crate) struct RecoveredRegion { pub region: Region, pub records: Vec<Recovered>, pub length: u64, pub modified: std::time::SystemTime }

/// The region files of the block directory cut to `block_bytes`, in id order.
/// A file that is not a region is removed, and so is a region whose header does not parse or whose blocks are of another size.
pub(crate) fn recover_regions(directory: &Path, block_bytes: u32) -> Result<Vec<RecoveredRegion>> {
    let mut regions = Vec::new();
    for item in fs::read_dir(directory).map_err(|error| Error::io(directory, error))? {
        let item = item.map_err(|error| Error::io(directory, error))?;
        let path = item.path();
        let name = item.file_name();
        let Some(name) = name.to_str() else { remove_stray(&path); continue };
        if name == TOMBSTONES { continue; }
        let id = name.strip_suffix(REGION_SUFFIX).filter(|id| id.len() == 20).and_then(|id| id.parse::<u64>().ok());
        let metadata = fs::symlink_metadata(&path).map_err(|error| Error::io(&path, error))?;
        let (Some(id), true) = (id, metadata.is_file()) else { remove_stray(&path); continue };
        match recover_region(&path, id)? {
            Some(region) if region.region.block_bytes == block_bytes => regions.push(region),
            _ => remove_stray(&path),
        }
    }
    regions.sort_by_key(|region| region.region.id);
    Ok(regions)
}

fn remove_stray(path: &Path) {
    let removed = if fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir()) { fs::remove_dir_all(path) } else { fs::remove_file(path) };
    if let Err(error) = removed { tracing::warn!("Disk cache kept a stray block file at {}: {error}", path.display()); }
}

fn recover_region(path: &Path, id: u64) -> Result<Option<RecoveredRegion>> {
    let file = OpenOptions::new().read(true).write(true).open(path).map_err(|error| Error::io(path, error))?;
    let metadata = file.metadata().map_err(|error| Error::io(path, error))?;
    let length = metadata.len();
    let mut header = [0u8; REGION_HEADER as usize];
    if length < REGION_HEADER || file.read_exact_at(&mut header, 0).is_err() { return Ok(None); }
    if &header[..8] != REGION_MAGIC || u32_at(&header, 16) != crc32fast::hash(&header[..16]) { return Ok(None); }
    let block_bytes = u32_at(&header, 12);
    let Some(log) = Log::from_byte(header[8]) else { return Ok(None) };
    let mut records = Vec::new();
    let mut offset = REGION_HEADER;
    let mut fixed = [0u8; RECORD_FIXED];
    while offset + RECORD_FIXED as u64 <= length && file.read_exact_at(&mut fixed, offset).is_ok() {
        let key_len = u32_at(&fixed, 4) as usize;
        if u32_at(&fixed, 0) != RECORD_MAGIC || key_len == 0 || key_len > MAXIMUM_KEY { break; }
        let mut rest = vec![0u8; key_len + 4];
        if file.read_exact_at(&mut rest, offset + RECORD_FIXED as u64).is_err() { break; }
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&fixed);
        hasher.update(&rest[..key_len]);
        if hasher.finalize() != u32_at(&rest, key_len) { break; }
        let Some(key) = String::from_utf8(rest[..key_len].to_vec()).ok().and_then(|key| ObjectKey::new(key).ok()) else { break };
        let record = Record { seq: u64_at(&fixed, 8), block: u64_at(&fixed, 16), object_size: u64_at(&fixed, 24), payload_len: u32_at(&fixed, 32), payload_crc: u32_at(&fixed, 36) };
        let payload_offset = offset + (RECORD_FIXED + key_len + 4) as u64;
        let end = payload_offset + u64::from(record.payload_len);
        if end > length { break; }
        records.push(Recovered { key, record, payload_offset });
        offset = end;
    }
    let modified = metadata.modified().unwrap_or(std::time::SystemTime::UNIX_EPOCH);
    Ok(Some(RecoveredRegion { region: Region { id, log, block_bytes, path: path.to_owned(), file }, records, length, modified }))
}

/// The newest tombstone sequence of each invalidated key, read up to the first entry that does not parse.
pub(crate) fn read_tombstones(directory: &Path) -> Result<HashMap<ObjectKey, u64>> {
    let path = directory.join(TOMBSTONES);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(error) => return Err(Error::io(&path, error)),
    };
    let mut tombstones = HashMap::new();
    let mut at = 0;
    while at + 12 <= bytes.len() {
        let seq = u64_at(&bytes, at);
        let key_len = u32_at(&bytes, at + 8) as usize;
        if key_len == 0 || key_len > MAXIMUM_KEY || at + 12 + key_len + 4 > bytes.len() { break; }
        let entry = &bytes[at..at + 12 + key_len];
        if crc32fast::hash(entry) != u32_at(&bytes, at + 12 + key_len) { break; }
        let Some(key) = std::str::from_utf8(&entry[12..]).ok().and_then(|key| ObjectKey::new(key).ok()) else { break };
        let newest = tombstones.entry(key).or_insert(seq);
        *newest = (*newest).max(seq);
        at += 12 + key_len + 4;
    }
    Ok(tombstones)
}

fn encode_tombstone(key: &ObjectKey, seq: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(16 + key.as_str().len());
    bytes.extend_from_slice(&seq.to_le_bytes());
    bytes.extend_from_slice(&(key.as_str().len() as u32).to_le_bytes());
    bytes.extend_from_slice(key.as_str().as_bytes());
    let checksum = crc32fast::hash(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

/// The tombstone file, appended to and synced for every invalidation of an object whose records may be on disk.
pub(crate) struct Tombstones { directory: PathBuf, file: File, pub appended: usize }
impl Tombstones {
    pub fn open(directory: &Path) -> Result<Self> {
        let path = directory.join(TOMBSTONES);
        let file = OpenOptions::new().create(true).append(true).open(&path).map_err(|error| Error::io(&path, error))?;
        Ok(Self { directory: directory.to_owned(), file, appended: 0 })
    }

    pub fn append(&mut self, key: &ObjectKey, seq: u64) -> Result<()> {
        let path = self.directory.join(TOMBSTONES);
        self.file.write_all(&encode_tombstone(key, seq)).map_err(|error| Error::io(&path, error))?;
        self.file.sync_data().map_err(|error| Error::io(&path, error))?;
        self.appended += 1;
        Ok(())
    }

    /// Replaces the file with the tombstones newer than `oldest_record`, the oldest record sequence any region may still hold.
    pub fn retain_newer_than(&mut self, oldest_record: u64) -> Result<()> {
        let kept: Vec<u8> = read_tombstones(&self.directory)?.into_iter().filter(|(_, seq)| *seq > oldest_record)
            .flat_map(|(key, seq)| encode_tombstone(&key, seq)).collect();
        let path = self.directory.join(TOMBSTONES);
        let mut temporary = tempfile::NamedTempFile::new_in(&self.directory).map_err(|error| Error::io(&self.directory, error))?;
        temporary.write_all(&kept).map_err(|error| Error::io(temporary.path(), error))?;
        temporary.as_file().sync_data().map_err(|error| Error::io(temporary.path(), error))?;
        temporary.persist(&path).map_err(|error| Error::io(&path, error.error))?;
        self.file = OpenOptions::new().append(true).open(&path).map_err(|error| Error::io(&path, error))?;
        self.appended = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_region_recovers_its_records_up_to_a_torn_tail() {
        let directory = tempfile::tempdir().unwrap();
        let region = Region::create(directory.path(), 7, Log::Main, 10).unwrap();
        drop(Region::create(directory.path(), 8, Log::Main, 20).unwrap());
        let key = ObjectKey::new("db/tables/docs/data/file.arrow").unwrap();
        let mut offset = REGION_HEADER;
        for block in 0..3u64 {
            let payload = vec![block as u8; 10];
            let record = Record { seq: 40 + block, block, object_size: 30, payload_len: 10, payload_crc: crc32fast::hash(&payload) };
            offset = region.append(offset, &key, &record, &payload).unwrap().1;
        }
        drop(region);
        let path = directory.path().join(format!("{:020}{REGION_SUFFIX}", 7));
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.set_len(offset - 3).unwrap();
        std::fs::write(directory.path().join("stray"), b"not a region").unwrap();

        let regions = recover_regions(directory.path(), 10).unwrap();
        assert!(!directory.path().join("stray").exists());
        assert!(!directory.path().join(format!("{:020}{REGION_SUFFIX}", 8)).exists(), "a region of another block size is removed");
        assert_eq!(regions.len(), 1);
        let recovered = &regions[0];
        assert_eq!((recovered.region.id, recovered.region.log), (7, Log::Main));
        assert_eq!(recovered.records.iter().map(|record| (record.record.seq, record.record.block)).collect::<Vec<_>>(), [(40, 0), (41, 1)]);
        let second = &recovered.records[1];
        assert_eq!(recovered.region.read(second.payload_offset, 10, second.record.payload_crc).unwrap(), Some(vec![1; 10]));
        assert_eq!(recovered.region.read(second.payload_offset, 10, 0).unwrap(), None, "a checksum mismatch reads as nothing");
    }

    #[test]
    fn tombstones_keep_the_newest_sequence_and_retain_only_those_newer_than_the_oldest_record() {
        let directory = tempfile::tempdir().unwrap();
        let (first, second) = (ObjectKey::new("db/a").unwrap(), ObjectKey::new("db/b").unwrap());
        let mut tombstones = Tombstones::open(directory.path()).unwrap();
        tombstones.append(&first, 3).unwrap();
        tombstones.append(&first, 9).unwrap();
        tombstones.append(&second, 5).unwrap();
        assert_eq!(read_tombstones(directory.path()).unwrap(), HashMap::from([(first.clone(), 9), (second.clone(), 5)]));
        tombstones.retain_newer_than(6).unwrap();
        tombstones.append(&second, 11).unwrap();
        assert_eq!(read_tombstones(directory.path()).unwrap(), HashMap::from([(first, 9), (second, 11)]));
    }
}
