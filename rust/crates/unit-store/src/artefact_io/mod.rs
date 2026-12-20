mod digest;
mod input;
mod staging;

pub use digest::{staged_file_sha256, staged_reader_sha256};
pub use input::{create_file, download_to, open_file, read_input_bytes, try_reserve_input_read};
pub use staging::LocalArtefactStager;

use std::io::{self, Read, Seek, Write};
use std::path::Path;

pub trait StagingDirectory: Send + Sync {
    fn path(&self) -> &Path;
}

pub trait StagingFile: Read + Write + Seek + Send {
    fn length(&self) -> io::Result<u64>;
}

pub trait ArtefactStager: Send + Sync {
    fn directory(&self, prefix: &str) -> io::Result<Box<dyn StagingDirectory>>;
    fn create(&self, path: &Path) -> io::Result<Box<dyn StagingFile>>;
    fn replace(&self, path: &Path) -> io::Result<Box<dyn StagingFile>>;
    fn open(&self, path: &Path) -> io::Result<Box<dyn StagingFile>>;
}
