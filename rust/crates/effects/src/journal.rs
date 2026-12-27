//! A passive writer receives a journal from its host. The host chooses the
//! installation and media. The journal orders opaque decisions and completes
//! physical retirement before acknowledging the replacement checkpoint.
use std::io;

#[derive(Clone, Copy)]
pub enum Kind { Database, Family }

pub trait JournalDirectory {
    fn create(self, kind: Kind, id: [u8; 16], key: [u8; 32], image: &[u8]) -> io::Result<Box<dyn Journal>>;
    fn open(self, kind: Kind, id: [u8; 16], key: [u8; 32]) -> io::Result<Box<dyn Journal>>;
}

pub type Replay<'a> = dyn FnMut(u64, &[u8]) -> io::Result<()> + 'a;

pub trait Journal: Send + Sync {
    /// Refuse a cached observation after another opening takes over.
    fn ensure_current(&self) -> io::Result<()>;
    fn root(&self) -> (u64, &[u8]);
    fn end(&self) -> u64;
    /// Durably append one record. An uncertain result requires a new open.
    fn append(&mut self, body: &[u8]) -> io::Result<()>;
    /// Deliver the entire consecutive suffix after the root.
    fn replay(&self, apply: &mut Replay<'_>) -> io::Result<()>;
    fn checkpoint(&mut self, image: &[u8]) -> io::Result<()>;
}
