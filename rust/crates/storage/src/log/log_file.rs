use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use fs2::FileExt;
use uuid::Uuid;

use rtdb_types::kernel::Pos;

use super::{LogOffset, RetainedReplayStart, local::{HEADER_BYTES, TRAILER_BYTES, corrupt}};
use crate::{AppleSync, Error, Result, sync_directory, sync_file};

const MAGIC: [u8; 8] = *b"\x1aRTDBJ01";
const RETAINED_MAGIC: [u8; 8] = *b"\x1aRTDBJ02";
const LINEAGE_HEADER_BYTES: u64 = 24;
const RETAINED_HEADER_BYTES: u64 = LINEAGE_HEADER_BYTES + 24;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct RetainedBase {
    through: Pos,
    after: LogOffset,
    first: LogOffset,
}

impl RetainedBase {
    pub(super) fn new(through: Pos, after: LogOffset, first: LogOffset) -> Option<Self> {
        let minimum_frame = (HEADER_BYTES + TRAILER_BYTES) as i64;
        (through.0 > 0
            && after.0 >= 0
            && first.0 >= minimum_frame
            && first.0 < (1 << 48)
            && after.0 <= first.0 - minimum_frame
            && through.0 - 1 <= (after.0 / minimum_frame) as u64)
            .then_some(Self { through, after, first })
    }

    pub(super) fn through(self) -> Pos { self.through }

    pub(super) fn replay_start(self) -> RetainedReplayStart {
        RetainedReplayStart { after: self.after, first: self.first }
    }

    fn read(file: &mut File) -> Option<Self> {
        let mut bytes = [0; 24];
        file.read_exact(&mut bytes).ok()?;
        Self::new(
            Pos(u64::from_be_bytes(bytes[..8].try_into().unwrap())),
            LogOffset(i64::from_be_bytes(bytes[8..16].try_into().unwrap())),
            LogOffset(i64::from_be_bytes(bytes[16..].try_into().unwrap())),
        )
    }
}

fn initialization_name(destination: &Path) -> OsString {
    let mut name = OsString::from(".");
    name.push(destination.file_name().expect("canonical log file name"));
    name.push(".rtdb-lineage-initializing");
    name
}

fn discard_interrupted_initialization(destination: &Path, apple_sync: AppleSync) -> Result<()> {
    let staged = destination.with_file_name(initialization_name(destination));
    match fs::remove_file(&staged) {
        Ok(()) => {
            let directory = destination.parent().expect("canonical log directory");
            sync_directory(directory, apple_sync).map_err(|error| Error::io(directory, error))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(Error::io(staged, error)),
    }
}

fn sync_parent_directory(path: &Path, apple_sync: AppleSync) -> Result<()> {
    let directory = path.parent().filter(|parent| !parent.as_os_str().is_empty()).unwrap_or(Path::new("."));
    sync_directory(directory, apple_sync).map_err(|error| Error::io(directory, error))
}

pub(crate) struct LogFile {
    file: File,
    lineage: Option<Uuid>,
    retained: Option<RetainedBase>,
    apple_sync: AppleSync,
}

impl LogFile {
    #[cfg(target_vendor = "apple")]
    pub(super) fn full_sync_device(&self) -> Option<u64> {
        use std::os::unix::fs::MetadataExt;

        if self.apple_sync == AppleSync::Full {
            self.file.metadata().ok().map(|metadata| metadata.dev())
        } else {
            None
        }
    }

    fn inspect_header(mut file: File, path: &Path, apple_sync: AppleSync) -> Result<Self> {
        let mut magic = [0; MAGIC.len()];
        let (lineage, retained) = if file.read(&mut magic[..1]).map_err(|error| Error::io(path, error))? == 1 && magic[0] == MAGIC[0] {
            let invalid = || corrupt(path, 0, "invalid replica log lineage header");
            file.read_exact(&mut magic[1..]).map_err(|_| invalid())?;
            if magic != MAGIC && magic != RETAINED_MAGIC { return Err(invalid()); }
            let mut id = [0; 16];
            file.read_exact(&mut id).map_err(|_| invalid())?;
            let lineage = Uuid::from_bytes(id);
            if lineage.is_nil() { return Err(invalid()); }
            let retained = if magic == RETAINED_MAGIC {
                Some(RetainedBase::read(&mut file).ok_or_else(invalid)?)
            } else {
                None
            };
            (Some(lineage), retained)
        } else {
            file.rewind().map_err(|error| Error::io(path, error))?;
            (None, None)
        };
        Ok(Self { file, lineage, retained, apple_sync })
    }

    /// Whether `path` still names this open file, so that reading through it reads the log at that path.
    pub(super) fn is_at(&self, path: &Path) -> Result<bool> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let current = match fs::metadata(path) {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
                Err(error) => return Err(Error::io(path, error)),
            };
            let held = self.file.metadata().map_err(|error| Error::io(path, error))?;
            Ok((held.dev(), held.ino()) == (current.dev(), current.ino()))
        }
        #[cfg(not(unix))]
        { let _ = path; Ok(false) }
    }

    pub(super) fn open(path: &Path, expected: Option<Uuid>) -> Result<Option<Self>> {
        let db_log = match File::open(path) {
            Ok(file) => Some(Self::inspect_header(file, path, AppleSync::Full)?),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(Error::io(path, error)),
        };
        if expected.is_some() && db_log.as_ref().and_then(Self::lineage) != expected {
            return Err(corrupt(path, 0, "replica log lineage changed after open"));
        }
        Ok(db_log)
    }

    pub(crate) fn lock(path: &Path, create: bool, apple_sync: AppleSync) -> Result<Self> {
        let file = OpenOptions::new().read(true).write(true).create(create).truncate(false).open(path)
            .map_err(|error| Error::io(path, error))?;
        FileExt::try_lock_exclusive(&file).map_err(|error| Error::io(path, error))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let held = file.metadata().map_err(|error| Error::io(path, error))?;
            let current = fs::metadata(path).map_err(|error| Error::io(path, error))?;
            if (held.dev(), held.ino()) != (current.dev(), current.ino()) {
                return Err(corrupt(path, 0, "log file was replaced while acquiring its writer lock"));
            }
        }
        Self::inspect_header(file, path, apple_sync)
    }

    pub(super) fn initialize_lineage(self, path: &Path) -> Result<Self> {
        if self.lineage.is_some() || self.records_len().map_err(|error| Error::io(path, error))? != 0 {
            return Err(corrupt(path, 0, "replica log lineage requires a fresh log"));
        }
        let lineage = Uuid::new_v4();
        let apple_sync = self.apple_sync;
        let io = |error| Error::io(path, error);
        let destination = fs::canonicalize(path).map_err(io)?;
        let directory = destination.parent().ok_or_else(|| corrupt(path, 0, "replica log has no owner directory"))?;
        discard_interrupted_initialization(&destination, apple_sync)?;
        let mut staged = tempfile::Builder::new().prefix(&initialization_name(&destination)).rand_bytes(0).tempfile_in(directory).map_err(io)?;
        let permissions = self.file.metadata().map_err(io)?.permissions();
        staged.write_all(&MAGIC).map_err(io)?;
        staged.write_all(lineage.as_bytes()).map_err(io)?;
        staged.as_file().set_permissions(permissions).map_err(io)?;
        // Hold both inodes locked across publication so the replacement has no unlocked interval.
        FileExt::try_lock_exclusive(staged.as_file()).map_err(io)?;
        sync_file(staged.as_file(), apple_sync).map_err(io)?;
        let file = staged.persist(&destination).map_err(|error| io(error.error))?;
        sync_directory(directory, apple_sync).map_err(io)?;
        Ok(Self { file, lineage: Some(lineage), retained: None, apple_sync })
    }

    pub(super) fn lineage(&self) -> Option<Uuid> { self.lineage }

    pub(super) fn retained_base(&self) -> Option<RetainedBase> { self.retained }

    pub(super) fn first_offset(&self) -> u64 { self.retained.map_or(0, |base| base.first.0 as u64) }

    pub(super) fn replay_start(&self) -> RetainedReplayStart {
        self.retained.map_or(
            RetainedReplayStart { after: LogOffset(-1), first: LogOffset(0) },
            RetainedBase::replay_start,
        )
    }

    fn records_start(&self) -> u64 {
        if self.retained.is_some() { RETAINED_HEADER_BYTES }
        else if self.lineage.is_some() { LINEAGE_HEADER_BYTES }
        else { 0 }
    }

    pub(super) fn records_len(&self) -> io::Result<u64> {
        let metadata = self.file.metadata()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if metadata.nlink() == 0 {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "log file was unlinked"));
            }
        }
        let stored = metadata.len().checked_sub(self.records_start())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "replica log lineage header was truncated"))?;
        stored.checked_add(self.first_offset())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "log offset overflow"))
    }

    pub(super) fn truncate_records(&self, length: u64) -> io::Result<()> {
        self.file.set_len(self.physical_offset(length)?)
    }

    pub(super) fn sync(&self) -> io::Result<()> { sync_file(&self.file, self.apple_sync) }

    pub(super) fn sync_open(&self, path: &Path) -> Result<()> {
        let io = |error| Error::io(path, error);
        self.sync().map_err(io)?;
        let destination = if self.lineage.is_some() { fs::canonicalize(path).map_err(io)? } else { path.to_path_buf() };
        sync_parent_directory(&destination, self.apple_sync)
    }

    fn physical_offset(&self, offset: u64) -> io::Result<u64> {
        offset.checked_sub(self.first_offset()).and_then(|offset| offset.checked_add(self.records_start()))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "offset is outside the retained log"))
    }
}

impl Read for LogFile {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> { self.file.read(buffer) }
}

impl Write for LogFile {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> { self.file.write(buffer) }
    fn write_vectored(&mut self, buffers: &[io::IoSlice<'_>]) -> io::Result<usize> { self.file.write_vectored(buffers) }
    fn flush(&mut self) -> io::Result<()> { self.file.flush() }
}

impl Seek for LogFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let position = match position {
            SeekFrom::Start(offset) => SeekFrom::Start(self.physical_offset(offset)?),
            position => position,
        };
        self.file.seek(position)?.checked_sub(self.records_start())
            .and_then(|offset| offset.checked_add(self.first_offset()))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "seek is outside the retained log"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replica_log_lineage_sync_accepts_a_bare_relative_path() -> Result<()> {
        sync_parent_directory(Path::new("REPLICA_LOG"), AppleSync::Full)
    }
}
