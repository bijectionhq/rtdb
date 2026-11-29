//! Region files: an append-only log of extent records, sealed with an index of its records.
//!
//! A region starts with a header naming its queue and block size.
//! Each record is a header (key, sequence, first block, object size, payload length, one checksum per block) followed by its payload.
//! Sealing appends every record header again, with its payload offset, and a trailer locating them, so that reopening reads one footer per sealed region.

use std::{fs::{self, File, OpenOptions}, os::unix::fs::FileExt, path::{Path, PathBuf}};

use crate::{Error, ObjectKey, Result};

const MAGIC: &[u8; 8] = b"RTDBREG2";
pub(super) const HEADER: u64 = 20;
const RECORD_MAGIC: u32 = 0x5254_4552;
/// magic, key length, sequence, first block, object size, payload length, block count.
const RECORD_FIXED: usize = 40;
const TRAILER_MAGIC: u32 = 0x5254_4654;
/// footer offset, footer length, footer checksum, magic.
pub(super) const TRAILER: u64 = 24;
const MAXIMUM_KEY: usize = 4096;
const SUFFIX: &str = ".region";

/// The two queues of S3-FIFO: a new extent enters probation unless it has earned a place in main.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Log { Probation, Main }
impl Log {
    fn byte(self) -> u8 { match self { Log::Probation => 0, Log::Main => 1 } }
    fn from_byte(byte: u8) -> Option<Self> { match byte { 0 => Some(Log::Probation), 1 => Some(Log::Main), _ => None } }
}

/// An extent record: `blocks` consecutive blocks of an object starting at block `first`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Record { pub key: ObjectKey, pub seq: u64, pub first: u64, pub object_size: u64, pub checksums: Vec<u32>, pub payload_len: u32 }
impl Record {
    pub fn header_len(&self) -> u64 { (RECORD_FIXED + self.key.as_str().len() + 4 * self.checksums.len() + 4) as u64 }

    fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.header_len() as usize);
        bytes.extend_from_slice(&RECORD_MAGIC.to_le_bytes());
        bytes.extend_from_slice(&(self.key.as_str().len() as u32).to_le_bytes());
        bytes.extend_from_slice(&self.seq.to_le_bytes());
        bytes.extend_from_slice(&self.first.to_le_bytes());
        bytes.extend_from_slice(&self.object_size.to_le_bytes());
        bytes.extend_from_slice(&self.payload_len.to_le_bytes());
        bytes.extend_from_slice(&(self.checksums.len() as u32).to_le_bytes());
        bytes.extend_from_slice(self.key.as_str().as_bytes());
        for checksum in &self.checksums { bytes.extend_from_slice(&checksum.to_le_bytes()); }
        let checksum = crc32fast::hash(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes
    }

    /// Decodes a header from the start of `bytes`, returning it with its length.
    fn decode(bytes: &[u8]) -> Option<(Self, usize)> {
        let fixed = bytes.get(..RECORD_FIXED)?;
        let key_len = u32_at(fixed, 4) as usize;
        let count = u32_at(fixed, 36) as usize;
        if u32_at(fixed, 0) != RECORD_MAGIC || key_len == 0 || key_len > MAXIMUM_KEY { return None; }
        let length = RECORD_FIXED + key_len + 4 * count + 4;
        let header = bytes.get(..length)?;
        if crc32fast::hash(&header[..length - 4]) != u32_at(header, length - 4) { return None; }
        let key = std::str::from_utf8(&header[RECORD_FIXED..RECORD_FIXED + key_len]).ok().and_then(|key| ObjectKey::new(key).ok())?;
        let checksums = (0..count).map(|index| u32_at(header, RECORD_FIXED + key_len + 4 * index)).collect();
        Some((Self { key, seq: u64_at(fixed, 8), first: u64_at(fixed, 16), object_size: u64_at(fixed, 24), payload_len: u32_at(fixed, 32), checksums }, length))
    }

    /// Whether the record's payload is exactly its blocks of an object of its size, cut to `block_bytes`.
    pub fn fits(&self, block_bytes: u64) -> bool {
        let start = self.first.checked_mul(block_bytes);
        let end = self.first.checked_add(self.checksums.len() as u64).and_then(|end| end.checked_mul(block_bytes)).map(|end| end.min(self.object_size));
        match (start, end) {
            (Some(start), Some(end)) => !self.checksums.is_empty() && start < end && u64::from(self.payload_len) == end - start
                && (self.payload_len as u64).div_ceil(block_bytes) == self.checksums.len() as u64,
            _ => false,
        }
    }
}

fn u32_at(bytes: &[u8], at: usize) -> u32 { u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes")) }
fn u64_at(bytes: &[u8], at: usize) -> u64 { u64::from_le_bytes(bytes[at..at + 8].try_into().expect("eight bytes")) }

/// A region file, read by position while it is appended to and after it is unlinked.
pub(super) struct Region { pub id: u64, pub log: Log, path: PathBuf, file: File }

/// A record written to a region, with where its payload starts.
pub(super) struct Placed { pub record: Record, pub payload_offset: u64 }

/// A reopened region: its records, its length, and whether it was sealed.
pub(super) struct Reopened { pub region: Region, pub records: Vec<Placed>, pub length: u64 }

impl Region {
    pub fn path(directory: &Path, id: u64) -> PathBuf { directory.join(format!("{id:020}{SUFFIX}")) }

    pub fn create(directory: &Path, id: u64, log: Log, block_bytes: u64) -> Result<Self> {
        let path = Self::path(directory, id);
        let file = OpenOptions::new().create_new(true).read(true).write(true).open(&path).map_err(|error| Error::io(&path, error))?;
        let mut header = [0u8; HEADER as usize];
        header[..8].copy_from_slice(MAGIC);
        header[8] = log.byte();
        header[12..16].copy_from_slice(&(block_bytes as u32).to_le_bytes());
        let checksum = crc32fast::hash(&header[..16]);
        header[16..].copy_from_slice(&checksum.to_le_bytes());
        file.write_all_at(&header, 0).map_err(|error| Error::io(&path, error))?;
        Ok(Self { id, log, path, file })
    }

    /// Writes `record` and its payload at `offset`, returning the placed record and the offset after it.
    pub fn append(&self, offset: u64, record: Record, payload: &[u8]) -> Result<(Placed, u64)> {
        let header = record.encode();
        let payload_offset = offset + header.len() as u64;
        self.file.write_all_at(&header, offset).and_then(|()| self.file.write_all_at(payload, payload_offset)).map_err(|error| Error::io(&self.path, error))?;
        Ok((Placed { record, payload_offset }, payload_offset + payload.len() as u64))
    }

    /// The bytes sealing appends after the records of `placed`.
    pub fn footer_len(placed: &[Placed]) -> u64 { placed.iter().map(|placed| placed.record.header_len() + 8).sum::<u64>() + TRAILER }

    /// Appends the index of `placed` at `offset`, returning the region's final length.
    pub fn seal(&self, offset: u64, placed: &[Placed]) -> Result<u64> {
        let mut footer = Vec::new();
        for placed in placed {
            footer.extend_from_slice(&placed.record.encode());
            footer.extend_from_slice(&placed.payload_offset.to_le_bytes());
        }
        let checksum = crc32fast::hash(&footer);
        let length = footer.len() as u64;
        footer.extend_from_slice(&offset.to_le_bytes());
        footer.extend_from_slice(&length.to_le_bytes());
        footer.extend_from_slice(&checksum.to_le_bytes());
        footer.extend_from_slice(&TRAILER_MAGIC.to_le_bytes());
        self.file.write_all_at(&footer, offset).map_err(|error| Error::io(&self.path, error))?;
        Ok(offset + footer.len() as u64)
    }

    /// Reads `length` payload bytes at `offset` that cover whole blocks of `block_bytes`, or `None` where a block no longer matches its checksum.
    pub fn read(&self, offset: u64, length: usize, block_bytes: u64, checksums: &[u32]) -> Result<Option<Vec<u8>>> {
        let mut bytes = vec![0; length];
        self.file.read_exact_at(&mut bytes, offset).map_err(|error| Error::io(&self.path, error))?;
        let intact = bytes.chunks(block_bytes as usize).zip(checksums).all(|(block, checksum)| crc32fast::hash(block) == *checksum);
        Ok(intact.then_some(bytes))
    }

    /// Removes the region's file, returning whether it is gone.
    pub fn remove(&self) -> bool {
        match fs::remove_file(&self.path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                tracing::warn!("Disk cache kept an evicted region at {}: {error}", self.path.display());
                false
            }
            _ => true,
        }
    }

    /// The regions of `directory` cut to `block_bytes`, in id order.
    /// Anything else in the directory, including a region of another block size, is removed.
    pub fn reopen_all(directory: &Path, block_bytes: u64) -> Result<Vec<Reopened>> {
        let mut regions = Vec::new();
        for item in fs::read_dir(directory).map_err(|error| Error::io(directory, error))? {
            let item = item.map_err(|error| Error::io(directory, error))?;
            let path = item.path();
            let id = item.file_name().to_str().and_then(|name| name.strip_suffix(SUFFIX)).filter(|id| id.len() == 20).and_then(|id| id.parse().ok());
            let file = fs::symlink_metadata(&path).map_err(|error| Error::io(&path, error))?.is_file();
            match (id, file) {
                (Some(id), true) => match Self::reopen(&path, id, block_bytes)? {
                    Some(region) => regions.push(region),
                    None => remove(&path),
                },
                _ => remove(&path),
            }
        }
        regions.sort_by_key(|region| region.region.id);
        Ok(regions)
    }

    fn reopen(path: &Path, id: u64, block_bytes: u64) -> Result<Option<Reopened>> {
        let file = OpenOptions::new().read(true).write(true).open(path).map_err(|error| Error::io(path, error))?;
        let length = file.metadata().map_err(|error| Error::io(path, error))?.len();
        let mut header = [0u8; HEADER as usize];
        if length < HEADER || file.read_exact_at(&mut header, 0).is_err() { return Ok(None); }
        if &header[..8] != MAGIC || u32_at(&header, 16) != crc32fast::hash(&header[..16]) || u64::from(u32_at(&header, 12)) != block_bytes { return Ok(None); }
        let Some(log) = Log::from_byte(header[8]) else { return Ok(None) };
        let region = Region { id, log, path: path.to_owned(), file };
        let records = match region.footer(length)? {
            Some(records) => records,
            None => region.scan(length),
        };
        let records = records.into_iter().filter(|placed| placed.record.fits(block_bytes)
            && placed.payload_offset.checked_add(u64::from(placed.record.payload_len)).is_some_and(|end| end <= length)).collect();
        Ok(Some(Reopened { region, records, length }))
    }

    fn footer(&self, length: u64) -> Result<Option<Vec<Placed>>> {
        let mut trailer = [0u8; TRAILER as usize];
        if length < HEADER + TRAILER || self.file.read_exact_at(&mut trailer, length - TRAILER).is_err() { return Ok(None); }
        let (offset, footer_len) = (u64_at(&trailer, 0), u64_at(&trailer, 8));
        if u32_at(&trailer, 20) != TRAILER_MAGIC || offset.checked_add(footer_len).and_then(|end| end.checked_add(TRAILER)) != Some(length) { return Ok(None); }
        let mut footer = vec![0u8; footer_len as usize];
        self.file.read_exact_at(&mut footer, offset).map_err(|error| Error::io(&self.path, error))?;
        if crc32fast::hash(&footer) != u32_at(&trailer, 16) { return Ok(None); }
        let mut records = Vec::new();
        let mut at = 0;
        while at < footer.len() {
            let Some((record, used)) = Record::decode(&footer[at..]) else { return Ok(None) };
            let Some(offset) = footer.get(at + used..at + used + 8) else { return Ok(None) };
            records.push(Placed { record, payload_offset: u64_at(offset, 0) });
            at += used + 8;
        }
        Ok(Some(records))
    }

    /// The records of an unsealed region, up to the first that does not parse.
    fn scan(&self, length: u64) -> Vec<Placed> {
        let mut records = Vec::new();
        let mut offset = HEADER;
        let mut fixed = [0u8; RECORD_FIXED];
        while offset + RECORD_FIXED as u64 <= length && self.file.read_exact_at(&mut fixed, offset).is_ok() {
            let header_len = RECORD_FIXED as u64 + u64::from(u32_at(&fixed, 4)) + 4 * u64::from(u32_at(&fixed, 36)) + 4;
            if offset + header_len > length { break; }
            let mut header = vec![0u8; header_len as usize];
            if self.file.read_exact_at(&mut header, offset).is_err() { break; }
            let Some((record, used)) = Record::decode(&header) else { break };
            let payload_offset = offset + used as u64;
            offset = payload_offset + u64::from(record.payload_len);
            if offset > length { break; }
            records.push(Placed { record, payload_offset });
        }
        records
    }
}

fn remove(path: &Path) {
    let removed = if fs::symlink_metadata(path).is_ok_and(|metadata| metadata.is_dir()) { fs::remove_dir_all(path) } else { fs::remove_file(path) };
    if let Err(error) = removed { tracing::warn!("Disk cache kept a stray file at {}: {error}", path.display()); }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(key: &ObjectKey, seq: u64, first: u64, payload: &[u8]) -> Record {
        Record { key: key.clone(), seq, first, object_size: 40, checksums: payload.chunks(10).map(crc32fast::hash).collect(), payload_len: payload.len() as u32 }
    }

    #[test]
    fn a_sealed_region_reopens_from_its_footer_and_an_unsealed_one_up_to_its_torn_tail() {
        let directory = tempfile::tempdir().unwrap();
        let key = ObjectKey::new("db/file").unwrap();
        let (sealed, open) = (Region::create(directory.path(), 1, Log::Main, 10).unwrap(), Region::create(directory.path(), 2, Log::Probation, 10).unwrap());
        let mut placed = Vec::new();
        let (mut sealed_end, mut open_end) = (HEADER, HEADER);
        for (seq, first) in [(5, 0), (6, 2)] {
            let payload = vec![first as u8; 20];
            let (written, end) = sealed.append(sealed_end, record(&key, seq, first, &payload), &payload).unwrap();
            placed.push(written);
            sealed_end = end;
            open_end = open.append(open_end, record(&key, seq + 10, first, &payload), &payload).unwrap().1;
        }
        sealed.seal(sealed_end, &placed).unwrap();
        drop((sealed, open));
        OpenOptions::new().write(true).open(Region::path(directory.path(), 2)).unwrap().set_len(open_end - 1).unwrap();
        drop(Region::create(directory.path(), 3, Log::Main, 20).unwrap());
        std::fs::write(directory.path().join("stray"), b"not a region").unwrap();

        let regions = Region::reopen_all(directory.path(), 10).unwrap();
        assert_eq!(regions.iter().map(|region| region.region.id).collect::<Vec<_>>(), [1, 2], "the region of another block size and the stray file are removed");
        assert!(!directory.path().join("stray").exists());
        let seqs = |region: &Reopened| region.records.iter().map(|placed| placed.record.seq).collect::<Vec<_>>();
        assert_eq!((seqs(&regions[0]), seqs(&regions[1])), (vec![5, 6], vec![15]));
        let second = &regions[0].records[1];
        assert_eq!(regions[0].region.read(second.payload_offset, 20, 10, &second.record.checksums).unwrap(), Some(vec![2; 20]));
        assert_eq!(regions[0].region.read(second.payload_offset, 20, 10, &[0, 0]).unwrap(), None, "a block that fails its checksum reads as nothing");
    }

    #[test]
    fn an_appended_record_reads_back_and_reopens_and_one_whose_payload_never_landed_reads_as_nothing() {
        let directory = tempfile::tempdir().unwrap();
        let key = ObjectKey::new("db/file").unwrap();
        let region = Region::create(directory.path(), 1, Log::Probation, 10).unwrap();
        let (first, second) = ((0..20u8).collect::<Vec<_>>(), (20..40u8).collect::<Vec<_>>());
        let (placed, end) = region.append(HEADER, record(&key, 1, 0, &first), &first).unwrap();
        assert_eq!(placed.payload_offset, HEADER + placed.record.header_len());
        assert_eq!(end, placed.payload_offset + 20);
        let (torn, torn_end) = region.append(end, record(&key, 2, 2, &second), &second).unwrap();
        assert_eq!(region.read(placed.payload_offset, 20, 10, &placed.record.checksums).unwrap(), Some(first.clone()));
        assert_eq!(region.read(torn.payload_offset, 20, 10, &torn.record.checksums).unwrap(), Some(second));
        drop(region);

        let path = Region::path(directory.path(), 1);
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all_at(&[0; 20], torn.payload_offset).unwrap();
        let reopened = Region::reopen_all(directory.path(), 10).unwrap();
        let records = &reopened[0].records;
        assert_eq!(records.iter().map(|placed| placed.record.seq).collect::<Vec<_>>(), [1, 2]);
        assert_eq!(reopened[0].region.read(records[0].payload_offset, 20, 10, &records[0].record.checksums).unwrap(), Some(first));
        assert_eq!(reopened[0].region.read(records[1].payload_offset, 20, 10, &records[1].record.checksums).unwrap(), None,
            "a header without its payload fails its block checksums");
        drop(reopened);

        file.set_len(torn_end - 20).unwrap();
        let reopened = Region::reopen_all(directory.path(), 10).unwrap();
        assert_eq!(reopened[0].records.iter().map(|placed| placed.record.seq).collect::<Vec<_>>(), [1], "a header past which the file ends is dropped");
    }

    #[test]
    fn a_record_fits_only_the_blocks_of_its_object() {
        let key = ObjectKey::new("db/file").unwrap();
        assert!(record(&key, 0, 3, &[0; 10]).fits(10), "the last block of a 40-byte object");
        assert!(!record(&key, 0, 3, &[0; 5]).fits(10), "too short for its block");
        assert!(!record(&key, 0, 4, &[0; 10]).fits(10), "past the end of the object");
        assert!(!record(&key, 0, 0, &[0; 20]).fits(20), "cut to another block size");
    }
}
