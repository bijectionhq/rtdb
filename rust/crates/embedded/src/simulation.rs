//! One database without a file system: Logkeeper's simulated disk, and the images beside it.
use std::{io, sync::{Arc, atomic::{AtomicBool, Ordering}}};

use logkeeper_local::LocalMemory;

use crate::site::{AlreadyOpen, Files, Session, Shelf, Site};

/// What stays of an embedded database when its process ends. Clones share it. Keep one, drop the database, crash the disk
/// ([`LocalMemory::disk`]) and open the database again.
#[derive(Clone)]
pub struct Simulation(Arc<Parts>);

struct Parts {
    memory: LocalMemory,
    images: Shelf,
    created: AtomicBool,
    open: AtomicBool,
}

struct Held(Arc<Parts>);

impl Drop for Held {
    fn drop(&mut self) { self.0.open.store(false, Ordering::Release); }
}

impl Simulation {
    /// No database yet. Its keeper is going to write to the disk of `memory`.
    pub fn over(memory: LocalMemory) -> Self {
        let (created, open) = (AtomicBool::new(false), AtomicBool::new(false));
        Self(Arc::new(Parts { memory, images: Shelf::default(), created, open }))
    }

    pub fn memory(&self) -> &LocalMemory { &self.0.memory }

    /// Whether the keeper's disk or an image has `bytes` in it, also in space that a crash could bring back.
    pub fn holds(&self, bytes: &[u8]) -> bool {
        self.0.memory.disk().scan_all_files_for(bytes).is_some() || self.0.images.holds(bytes)
    }

    pub(crate) fn present(&self) -> bool { self.0.created.load(Ordering::Acquire) }

    pub(crate) fn created(&self) { self.0.created.store(true, Ordering::Release); }

    pub(crate) fn create(&self) -> io::Result<Site> {
        let session = self.session()?;
        if self.present() { return Err(io::ErrorKind::AlreadyExists.into()); }
        Ok(self.site(session))
    }

    pub(crate) fn open(&self) -> io::Result<Site> {
        let session = self.session()?;
        if !self.present() { return Err(io::ErrorKind::NotFound.into()); }
        Ok(self.site(session))
    }

    fn session(&self) -> io::Result<Session> {
        if self.0.open.swap(true, Ordering::AcqRel) { return Err(AlreadyOpen.into()); }
        Ok(Arc::new(Held(self.0.clone())))
    }

    fn site(&self, session: Session) -> Site {
        Site::simulated(session, self.0.memory.clone(), self.0.clone(), self.clone())
    }
}

impl Parts {
    /// The images are on the machine of the disk. So nothing changes them while it has no power.
    fn powered(&self) -> io::Result<&Shelf> {
        if self.memory.disk().lost_power() { Err(io::Error::other("the machine has no power")) } else { Ok(&self.images) }
    }
}

impl Files for Parts {
    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()> { self.powered()?.put(name, bytes) }
    fn get(&self, name: &str) -> io::Result<Vec<u8>> { self.powered()?.get(name) }
    fn names(&self) -> io::Result<Vec<String>> { self.powered()?.names() }
    fn remove(&self, name: &str) -> io::Result<()> { self.powered()?.remove(name) }
}
