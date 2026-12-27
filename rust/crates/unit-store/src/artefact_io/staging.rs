#[path = "staging_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod staging_step;

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use self::staging_step::Use;
use super::{ArtefactStager, StagingDirectory, StagingFile};

pub struct LocalArtefactStager<'a>(pub &'a Path);

struct LocalStagingDirectory(rtdb_scratch::LocalDirectory);

impl StagingDirectory for LocalStagingDirectory {
    fn path(&self) -> &Path { self.0.path() }
}

struct LocalStagingFile(File);

impl Read for LocalStagingFile {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> { self.0.read(buffer) }
}

impl Write for LocalStagingFile {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> { self.0.write(buffer) }
    fn flush(&mut self) -> io::Result<()> { self.0.flush() }
}

impl Seek for LocalStagingFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> { self.0.seek(position) }
}

impl StagingFile for LocalStagingFile {
    fn length(&self) -> io::Result<u64> { Ok(self.0.metadata()?.len()) }
}

fn opened(path: &Path, wanted: Use) -> io::Result<Box<dyn StagingFile>> {
    let file = OpenOptions::new()
        .read(staging_step::reads(wanted))
        .write(staging_step::writes(wanted))
        .create_new(staging_step::must_be_absent(wanted))
        .create(staging_step::may_be_absent(wanted))
        .truncate(staging_step::empties(wanted))
        .open(path)?;
    Ok(Box::new(LocalStagingFile(file)))
}

impl ArtefactStager for LocalArtefactStager<'_> {
    fn directory(&self) -> io::Result<Box<dyn StagingDirectory>> {
        Ok(Box::new(LocalStagingDirectory(rtdb_scratch::LocalDirectory::create_in(self.0)?)))
    }

    fn create(&self, path: &Path) -> io::Result<Box<dyn StagingFile>> {
        opened(path, Use::New)
    }

    fn replace(&self, path: &Path) -> io::Result<Box<dyn StagingFile>> {
        opened(path, Use::Replaced)
    }

    fn open(&self, path: &Path) -> io::Result<Box<dyn StagingFile>> {
        opened(path, Use::Finished)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_keeps_its_file_until_the_work_directory_is_dropped() {
        let parent = std::env::temp_dir();
        let stager = LocalArtefactStager(&parent);
        let dir = stager.directory().unwrap();
        let path = dir.path().join("result");
        let mut file = stager.create(&path).unwrap();
        file.write_all(b"postings").unwrap();
        assert_eq!(file.length().unwrap(), 8);
        drop(file);
        let mut bytes = Vec::new();
        stager.open(&path).unwrap().read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"postings");
        drop(dir);
        assert!(!path.exists());
    }

    #[test]
    fn a_new_file_refuses_one_that_is_there_and_a_replaced_one_empties_it() {
        let parent = std::env::temp_dir();
        let stager = LocalArtefactStager(&parent);
        let dir = stager.directory().unwrap();
        let path = dir.path().join("result");
        assert!(stager.open(&path).is_err());
        stager.create(&path).unwrap().write_all(b"postings").unwrap();
        assert!(stager.create(&path).is_err());
        assert!(stager.open(&path).unwrap().write_all(b"x").is_err());
        assert_eq!(stager.open(&path).unwrap().length().unwrap(), 8);
        assert_eq!(stager.replace(&path).unwrap().length().unwrap(), 0);
    }
}
