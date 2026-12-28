//! A database directory and the session that protects its image.
use std::{io, path::{Path, PathBuf}};
use crate::{site, log, decision_log::{CreateLog, DecisionLog, OpenLog, ReplayLog, Tip}};
use rtdb_local_log::own_installation;

/// A directory that one log owns.
#[derive(Clone)]
pub struct Directory {
    path: PathBuf,
    effects: rtdb_effects::Effects,
}

impl Directory {
    pub fn new(path: impl AsRef<Path>, effects: rtdb_effects::Effects) -> Self {
        Self { path: path.as_ref().to_owned(), effects }
    }

    /// False for an empty site or an interrupted creation. Only the same storage kind can restart it.
    /// A published or unrecognized directory is occupied, even when it cannot be opened.
    pub fn present(&self) -> io::Result<bool> { site::present(self.path()) }

    pub(crate) fn path(&self) -> &Path { &self.path }
}

impl CreateLog for Directory {
    fn create(self, id: [u8; 16], key: [u8; 32], tip: Tip, image: &[u8]) -> io::Result<Box<dyn DecisionLog>> {
        let site = site::create(self.path())?;
        Ok(Box::new(log::create(site, id, &key, own_installation(&id)?, self.effects, tip, image)?.log))
    }
}

impl OpenLog for Directory {
    fn open(self, id: [u8; 16], key: [u8; 32]) -> io::Result<impl ReplayLog> {
        let site = site::open(self.path())?;
        log::open(site, id, &key, own_installation(&id)?, self.effects)
    }
}
