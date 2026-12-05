use std::io::{self, Read, Seek, Write};
use std::path::Path;
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};

pub trait SpillStorage: Send + Sync {
    fn directory(&self) -> io::Result<Box<dyn SpillDirectory>>;
    fn key(&self) -> io::Result<[u8; 16]>;
}

pub trait SpillDirectory: Send + Sync {
    fn create(&self) -> io::Result<OpenSpill>;
}

pub struct OpenSpill {
    pub writer: Box<dyn Write + Send + Sync>,
    pub file: Box<dyn SpillFile>,
}

pub trait SpillFile: Send + Sync {
    fn open(&self) -> io::Result<Box<dyn SpillReader>>;
    fn path(&self) -> &Path;
}

pub trait SpillReader: Read + Seek + Send + Sync {}

pub struct LocalSpillStorage;

impl LocalSpillStorage {
    pub fn region_in(parent: &Path, limit: u64) -> io::Result<Arc<SpillRegion>> {
        Ok(SpillRegion::new(Box::new(tempfile::TempDir::new_in(parent)?), limit))
    }
}

impl SpillStorage for LocalSpillStorage {
    fn directory(&self) -> io::Result<Box<dyn SpillDirectory>> {
        Ok(Box::new(tempfile::TempDir::new()?))
    }

    fn key(&self) -> io::Result<[u8; 16]> {
        use ring::rand::{SecureRandom, SystemRandom};

        let mut key = [0; 16];
        SystemRandom::new().fill(&mut key)
            .map_err(|_| io::Error::other("The system random source refused a spill key"))?;
        Ok(key)
    }
}

impl SpillDirectory for tempfile::TempDir {
    fn create(&self) -> io::Result<OpenSpill> {
        let (writer, file) = tempfile::NamedTempFile::new_in(self.path())?.into_parts();
        Ok(OpenSpill { writer: Box::new(writer), file: Box::new(file) })
    }
}

impl SpillFile for tempfile::TempPath {
    fn open(&self) -> io::Result<Box<dyn SpillReader>> {
        Ok(Box::new(std::fs::File::open(self)?))
    }

    fn path(&self) -> &Path { self.as_ref() }
}

impl SpillReader for std::fs::File {}

pub struct SpillRegion {
    directory: Box<dyn SpillDirectory>,
    limit: u64,
    used: AtomicU64,
}

impl SpillRegion {
    fn new(directory: Box<dyn SpillDirectory>, limit: u64) -> Arc<Self> {
        Arc::new(Self { directory, limit, used: AtomicU64::new(0) })
    }

    pub fn check_capacity(&self, bytes: u64) -> io::Result<()> {
        self.admitted(self.used.load(Ordering::Acquire), bytes).map(drop).ok_or_else(quota_exceeded)
    }

    fn admitted(&self, used: u64, bytes: u64) -> Option<u64> {
        used.checked_add(bytes).filter(|total| *total <= self.limit)
    }

    pub fn create(self: &Arc<Self>) -> io::Result<SpillWriter> {
        let OpenSpill { writer, file } = self.directory.create()?;
        Ok(SpillWriter { writer, file: SpillEntry { file, charge: SpillCharge { region: self.clone(), bytes: 0 } } })
    }
}

fn quota_exceeded() -> io::Error { io::Error::other("Spill byte limit exceeded") }

struct SpillCharge {
    region: Arc<SpillRegion>,
    bytes: u64,
}

impl Drop for SpillCharge {
    fn drop(&mut self) { self.region.used.fetch_sub(self.bytes, Ordering::AcqRel); }
}

struct SpillEntry {
    // Drop the file before returning its bytes to the region.
    file: Box<dyn SpillFile>,
    charge: SpillCharge,
}

pub struct SpillWriter {
    writer: Box<dyn Write + Send + Sync>,
    file: SpillEntry,
}

impl Write for SpillWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let count = bytes.len() as u64;
        let charge = &mut self.file.charge;
        charge.region.used.fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| charge.region.admitted(used, count))
            .map_err(|_| quota_exceeded())?;
        charge.bytes += count;
        let result = self.writer.write(bytes);
        let written = result.as_ref().map_or(0, |written| *written as u64);
        if written < count {
            charge.bytes -= count - written;
            charge.region.used.fetch_sub(count - written, Ordering::AcqRel);
        }
        result
    }

    fn flush(&mut self) -> io::Result<()> { self.writer.flush() }
}

impl SpillWriter {
    pub fn finish(mut self) -> io::Result<SpilledFile> {
        self.writer.flush()?;
        let Self { writer, file } = self;
        drop(writer);
        Ok(SpilledFile(Arc::new(file)))
    }
}

pub struct SpilledFile(Arc<SpillEntry>);

impl SpilledFile {
    pub fn path(&self) -> &Path { self.0.file.path() }

    pub fn open(&self) -> io::Result<SpilledReader> {
        Ok(SpilledReader { reader: self.0.file.open()?, _file: self.0.clone() })
    }
}

pub struct SpilledReader {
    reader: Box<dyn SpillReader>,
    _file: Arc<SpillEntry>,
}

impl Read for SpilledReader {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> { self.reader.read(bytes) }
}

impl Seek for SpilledReader {
    fn seek(&mut self, position: io::SeekFrom) -> io::Result<u64> { self.reader.seek(position) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dropping_the_spill_file_removes_it_while_its_directory_stays_open() {
        let directory = tempfile::TempDir::new().unwrap();
        let OpenSpill { mut writer, file } = directory.create().unwrap();
        writer.write_all(b"spill").unwrap();
        writer.flush().unwrap();
        drop(writer);
        let mut bytes = Vec::new();
        file.open().unwrap().read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"spill");
        assert_eq!(directory.path().read_dir().unwrap().count(), 1);
        drop(file);
        assert!(directory.path().read_dir().unwrap().next().is_none());
    }

    #[test]
    fn spill_quota_follows_open_readers_and_releases_abandoned_writes() {
        let region = SpillRegion::new(LocalSpillStorage.directory().unwrap(), 6);
        let mut writer = region.create().unwrap();
        writer.write_all(b"four").unwrap();
        let file = writer.finish().unwrap();
        let path = file.path().to_owned();
        let mut reader = file.open().unwrap();
        drop(file);

        let mut next = region.create().unwrap();
        assert!(next.write_all(b"too").is_err());
        next.write_all(b"ok").unwrap();
        assert!(region.check_capacity(1).is_err());
        drop(next);
        assert!(region.check_capacity(2).is_ok());

        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"four");
        assert!(path.exists());
        drop(reader);
        assert!(!path.exists());
        assert!(region.check_capacity(6).is_ok());
    }
}
