mod digest;
mod input;
mod staging;

pub use digest::{staged_file_sha256, staged_reader_sha256};
pub use input::{create_file, download, download_sized, open_file, read_input_bytes, try_reserve_input_read};
pub use staging::LocalArtefactStager;

use std::io::{self, Read, Seek, Write};
use std::path::Path;
use std::sync::mpsc;

use async_trait::async_trait;

pub trait StagingDirectory: Send + Sync {
    fn path(&self) -> &Path;
}

pub trait StagingFile: Read + Write + Seek + Send {
    fn length(&self) -> io::Result<u64>;
}

#[async_trait]
pub trait ArtefactStager: Send + Sync {
    fn directory(&self, prefix: &str) -> io::Result<Box<dyn StagingDirectory>>;
    fn create(&self, path: &Path) -> io::Result<Box<dyn StagingFile>>;
    fn replace(&self, path: &Path) -> io::Result<Box<dyn StagingFile>>;
    fn open(&self, path: &Path) -> io::Result<Box<dyn StagingFile>>;
    fn allocation_id(&self) -> [u8; 16];
    async fn run_blocking(&self, work: Box<dyn FnOnce() + Send>) -> io::Result<()>;
}

pub async fn stage_blocking<T: Send + 'static>(
    stager: &dyn ArtefactStager, work: impl FnOnce() -> T + Send + 'static,
) -> io::Result<T> {
    let (send, receive) = mpsc::sync_channel(1);
    stager.run_blocking(Box::new(move || {
        let _ = send.send(work());
    })).await?;
    receive.try_recv().map_err(io::Error::other)
}
