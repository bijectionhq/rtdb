use std::io::{self, Read, Seek, Write};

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
}

pub trait SpillReader: Read + Seek + Send + Sync {}

pub struct LocalSpillStorage;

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
}

impl SpillReader for std::fs::File {}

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
}
