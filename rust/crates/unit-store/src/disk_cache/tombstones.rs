//! The invalidations a reopened cache must honour: a key whose records were written before its tombstone is not recovered.

use std::{collections::HashMap, fs::{File, OpenOptions}, io::Write, path::{Path, PathBuf}};

use rtdb_blob::{error::Error, key::ObjectKey, error::Result};

const MAXIMUM_KEY: usize = 4096;

fn encode(key: &ObjectKey, seq: u64) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(16 + key.as_str().len());
    bytes.extend_from_slice(&seq.to_le_bytes());
    bytes.extend_from_slice(&(key.as_str().len() as u32).to_le_bytes());
    bytes.extend_from_slice(key.as_str().as_bytes());
    let checksum = crc32fast::hash(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

/// The newest tombstone of each key, read up to the first entry that does not parse.
fn read(path: &Path) -> Result<HashMap<ObjectKey, u64>> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(HashMap::new()),
        Err(error) => return Err(Error::io(path, error)),
    };
    let mut tombstones = HashMap::new();
    let mut at = 0;
    while let Some(fixed) = bytes.get(at..at + 12) {
        let seq = u64::from_le_bytes(fixed[..8].try_into().expect("eight bytes"));
        let key_len = u32::from_le_bytes(fixed[8..].try_into().expect("four bytes")) as usize;
        if key_len == 0 || key_len > MAXIMUM_KEY { break; }
        let Some(entry) = bytes.get(at..at + 12 + key_len + 4) else { break };
        if crc32fast::hash(&entry[..12 + key_len]).to_le_bytes() != entry[12 + key_len..] { break; }
        let Some(key) = std::str::from_utf8(&entry[12..12 + key_len]).ok().and_then(|key| ObjectKey::new(key).ok()) else { break };
        let newest = tombstones.entry(key).or_insert(seq);
        *newest = (*newest).max(seq);
        at += entry.len();
    }
    Ok(tombstones)
}

/// The tombstone file, synced on every append; rewritten on opening and as it grows, keeping only the tombstones a region may still need.
pub(super) struct Tombstones { path: PathBuf, file: File, appended: usize }
impl Tombstones {
    /// Opens the file, returning the tombstones it holds.
    pub fn open(path: PathBuf) -> Result<(Self, HashMap<ObjectKey, u64>)> {
        let tombstones = read(&path)?;
        let file = OpenOptions::new().create(true).append(true).open(&path).map_err(|error| Error::io(&path, error))?;
        Ok((Self { path, file, appended: 0 }, tombstones))
    }

    pub fn append(&mut self, key: &ObjectKey, seq: u64) -> Result<()> {
        self.file.write_all(&encode(key, seq)).map_err(|error| Error::io(&self.path, error))?;
        self.file.sync_data().map_err(|error| Error::io(&self.path, error))?;
        self.appended += 1;
        Ok(())
    }

    pub fn appended(&self) -> usize { self.appended }

    /// Keeps only the tombstones newer than `oldest`, the oldest record sequence any region may hold, cutting off any torn tail.
    pub(crate) fn retain_newer_than(&mut self, oldest: u64) -> Result<()> {
        let kept: Vec<u8> = read(&self.path)?.into_iter().filter(|(_, seq)| *seq > oldest).flat_map(|(key, seq)| encode(&key, seq)).collect();
        let directory = self.path.parent().ok_or_else(|| Error::InvalidKey(self.path.display().to_string()))?;
        let mut temporary = tempfile::NamedTempFile::new_in(directory).map_err(|error| Error::io(directory, error))?;
        temporary.write_all(&kept).map_err(|error| Error::io(temporary.path(), error))?;
        temporary.as_file().sync_data().map_err(|error| Error::io(temporary.path(), error))?;
        temporary.persist(&self.path).map_err(|error| Error::io(&self.path, error.error))?;
        rtdb_store::open_for_sync(directory).and_then(|file| file.sync_all()).map_err(|error| Error::io(directory, error))?;
        self.file = OpenOptions::new().append(true).open(&self.path).map_err(|error| Error::io(&self.path, error))?;
        self.appended = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tombstones_keep_the_newest_sequence_and_retaining_cuts_a_torn_tail_and_the_old_ones() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("tombstones");
        let (first, second) = (ObjectKey::new("db/a").unwrap(), ObjectKey::new("db/b").unwrap());
        let (mut tombstones, read_back) = Tombstones::open(path.clone()).unwrap();
        assert!(read_back.is_empty());
        for (key, seq) in [(&first, 3), (&first, 9), (&second, 5)] { tombstones.append(key, seq).unwrap(); }
        drop(tombstones);
        std::fs::OpenOptions::new().append(true).open(&path).unwrap().write_all(&[1, 2, 3]).unwrap();
        let (mut tombstones, read_back) = Tombstones::open(path.clone()).unwrap();
        assert_eq!(read_back, HashMap::from([(first.clone(), 9), (second.clone(), 5)]));
        tombstones.retain_newer_than(6).unwrap();
        tombstones.append(&second, 11).unwrap();
        assert_eq!(Tombstones::open(path).unwrap().1, HashMap::from([(first, 9), (second, 11)]), "the torn tail no longer hides later tombstones");
    }
}
