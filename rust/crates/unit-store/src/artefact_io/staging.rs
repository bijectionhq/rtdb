use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;

use super::{ArtefactStager, StagingDirectory, StagingFile};

pub struct LocalArtefactStager;

struct LocalStagingDirectory(tempfile::TempDir);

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

impl ArtefactStager for LocalArtefactStager {
    fn directory(&self, prefix: &str) -> io::Result<Box<dyn StagingDirectory>> {
        let directory = tempfile::Builder::new().prefix(prefix).tempdir()?;
        Ok(Box::new(LocalStagingDirectory(directory)))
    }

    fn create(&self, path: &Path) -> io::Result<Box<dyn StagingFile>> {
        let file = OpenOptions::new().read(true).write(true).create_new(true).open(path)?;
        Ok(Box::new(LocalStagingFile(file)))
    }

    fn replace(&self, path: &Path) -> io::Result<Box<dyn StagingFile>> {
        Ok(Box::new(LocalStagingFile(File::create(path)?)))
    }

    fn open(&self, path: &Path) -> io::Result<Box<dyn StagingFile>> {
        Ok(Box::new(LocalStagingFile(File::open(path)?)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_keeps_its_file_until_the_work_directory_is_dropped() {
        let stager = LocalArtefactStager;
        let dir = stager.directory("index-staging-").unwrap();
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
}
