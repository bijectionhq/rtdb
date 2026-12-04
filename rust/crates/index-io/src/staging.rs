use std::fs::{File, OpenOptions};
use std::{io, path::Path};

use async_trait::async_trait;
use rtdb_index_artefact::{ArtefactStager, StagingDirectory, StagingFile};

pub struct LocalArtefactStager;

impl StagingDirectory for tempfile::TempDir {
    fn path(&self) -> &Path { self.path() }
}

impl StagingFile for File {
    fn length(&self) -> io::Result<u64> { Ok(self.metadata()?.len()) }
}

#[async_trait]
impl ArtefactStager for LocalArtefactStager {
    fn directory(&self, prefix: &str) -> io::Result<Box<dyn StagingDirectory>> {
        Ok(Box::new(tempfile::Builder::new().prefix(prefix).tempdir()?))
    }

    fn create(&self, path: &Path) -> io::Result<Box<dyn StagingFile>> {
        Ok(Box::new(OpenOptions::new().read(true).write(true).create_new(true).open(path)?))
    }

    fn replace(&self, path: &Path) -> io::Result<Box<dyn StagingFile>> {
        Ok(Box::new(File::create(path)?))
    }

    fn open(&self, path: &Path) -> io::Result<Box<dyn StagingFile>> {
        Ok(Box::new(File::open(path)?))
    }

    fn allocation_id(&self) -> [u8; 16] {
        *uuid::Uuid::new_v4().as_bytes()
    }

    async fn run_blocking(&self, work: Box<dyn FnOnce() + Send>) -> io::Result<()> {
        tokio::task::spawn_blocking(work).await.map_err(io::Error::other)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    #[tokio::test]
    async fn staging_keeps_its_file_until_the_work_directory_is_dropped() {
        let stager = LocalArtefactStager;
        let dir = stager.directory("index-staging-").unwrap();
        let path = dir.path().join("result");
        let output = path.clone();
        let size = rtdb_index_artefact::stage_blocking(&stager, move || {
            let mut file = LocalArtefactStager.create(&output)?;
            file.write_all(b"postings")?;
            file.length()
        }).await.unwrap().unwrap();
        assert_eq!(size, 8);
        let mut bytes = Vec::new();
        stager.open(&path).unwrap().read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"postings");
        drop(dir);
        assert!(!path.exists());
    }
}
