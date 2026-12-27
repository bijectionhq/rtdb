//! One database on a simulated disk. The site and its images share the keeper's power and fault schedule.
use std::{io, sync::Arc};

use logkeeper_local::LocalMemory;

use crate::site::{AlreadyOpen, CREATING, Files, IMAGES, ImageTurns, Session, Site};

mod simulation_step;
mod simulation_w41_step;

// The host mount is flat. An empty file stands for the images directory, even if it loses every image.
const SITE: &str = "rtdb/site";
const IMAGE_PREFIX: &str = "images-";

/// Called when every task of the log waits. It ends the earliest wait of the clock that the log was opened with.
pub type Idle = Arc<dyn Fn() + Send + Sync>;

/// What stays of an embedded database when its process ends. Clones share it. Keep one, drop the database, crash the disk
/// ([`LocalMemory::disk`]) and open the database again.
#[derive(Clone)]
pub struct Simulation {
    memory: LocalMemory,
    /// Every opening has its own, as the session keeps all others out and a crash ends the locks of a process.
    turns: Arc<ImageTurns>,
    idle: Option<Idle>,
}

impl Simulation {
    /// Every handle over the same memory shares the site, including its session lock.
    pub fn over(memory: LocalMemory) -> Self { Self { memory, turns: Arc::default(), idle: None } }

    /// The same, and the log runs on one thread, on the time of the host's clock. The clock never ends a wait by itself:
    /// `idle` does, whenever nothing else is left to run.
    pub fn stepped(memory: LocalMemory, idle: Idle) -> Self { Self { idle: Some(idle), ..Self::over(memory) } }

    /// The site as one session opened it.
    fn opened(&self, memory: LocalMemory) -> Self { Self { idle: self.idle.clone(), ..Self::over(memory) } }

    pub(crate) fn idle(&self) -> Option<&Idle> { self.idle.as_ref() }

    pub fn memory(&self) -> &LocalMemory { &self.memory }

    /// Whether the keeper's disk or an image has `bytes` in it, also in space that a crash could bring back.
    pub fn holds(&self, bytes: &[u8]) -> bool { self.memory.disk().finds(bytes) }

    pub fn present(&self) -> io::Result<bool> {
        let names = self.memory.disk().list(SITE, "", None, usize::MAX)?;
        Ok(simulation_step::is_published(names.len(), names.iter().any(|name| name == CREATING)))
    }

    pub(crate) fn created(&self) -> io::Result<()> { self.memory.finish_creation() }

    pub fn create(&self) -> io::Result<Site> {
        let disk = self.memory.disk();
        let session = disk.try_lock(SITE).ok_or(AlreadyOpen)?;
        let names = disk.list(SITE, "", None, usize::MAX)?;
        if names.iter().any(|name| simulation_w41_step::is_foreign(name == IMAGES, name == CREATING, name.starts_with(IMAGE_PREFIX))) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let creator = self.opened(self.memory.begin_creation(&session, CREATING)?);
        for name in self.names()? { self.remove(&name)?; }
        disk.put(SITE, IMAGES, &[])?;
        creator.site(Arc::new(session))
    }

    pub fn open(&self) -> io::Result<Site> {
        let disk = self.memory.disk();
        let session = disk.try_lock(SITE).ok_or(AlreadyOpen)?;
        let recovered = self.opened(self.memory.recover_publication(&session, CREATING)?);
        if !disk.list(SITE, "", None, usize::MAX)?.iter().any(|name| name == IMAGES) {
            return Err(io::ErrorKind::NotFound.into());
        }
        recovered.site(Arc::new(session))
    }

    fn site(&self, session: Session) -> io::Result<Site> {
        let image_turn = self.turns.lock()?;
        Ok(Site::simulated(session, image_turn, self.memory.clone(), Arc::new(self.clone()), self.clone()))
    }
}

impl Files for Simulation {
    fn lock_images(&self) -> io::Result<Session> { self.turns.lock() }

    fn guard_images(&self) -> io::Result<Session> { self.turns.guard() }

    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        self.memory.disk().put(SITE, &format!("{IMAGE_PREFIX}{name}"), bytes).map_err(Into::into)
    }

    fn get(&self, name: &str) -> io::Result<Vec<u8>> {
        self.memory.disk().read(SITE, &format!("{IMAGE_PREFIX}{name}"))?.ok_or_else(|| io::ErrorKind::NotFound.into())
    }

    fn names(&self) -> io::Result<Vec<String>> {
        Ok(self.memory.disk().list(SITE, "", None, usize::MAX)?.into_iter().filter_map(|name| {
            name.strip_prefix(IMAGE_PREFIX).map(str::to_owned)
        }).collect())
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.memory.disk().remove(SITE, &format!("{IMAGE_PREFIX}{name}"))?;
        self.memory.disk().sync(SITE)
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_local::{DiskFaults, FaultDisk, SimDisk};

    use super::*;

    fn initialize_keeper(site: &Site) -> io::Result<()> {
        use crate::client::{Client, Opening};

        let client = Client::open(
            &site.medium, logkeeper_contract::Key32::new([7; 32]), crate::own_installation(&[3; 16])?,
            logkeeper::NodePorts::host(), Opening::Create,
        )?;
        client.close();
        Ok(())
    }

    fn cut_power() -> DiskFaults {
        DiskFaults { power_loss: 1000, ..DiskFaults::NONE }
    }

    #[test]
    fn a_cut_before_the_creation_barrier_leaves_an_unpublished_site() -> io::Result<()> {
        let disk = Arc::new(FaultDisk::new(1, DiskFaults::NONE));
        let simulation = Simulation::over(LocalMemory::on(disk.clone()));
        let other = Simulation::over(simulation.memory().clone());
        let site = simulation.create()?;
        assert_eq!(other.create().err().unwrap().kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(site.created().unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        initialize_keeper(&site)?;
        site.files.put("root", b"unfinished")?;
        disk.set_faults(cut_power());
        assert!(site.created().is_err());
        assert!(disk.lost_power());
        assert!(other.present().is_err());
        drop(site);
        disk.crash();
        disk.set_faults(DiskFaults::NONE);

        assert_eq!(other.open().err().unwrap().kind(), io::ErrorKind::NotFound);
        let site = other.create()?;
        assert!(site.files.names()?.is_empty());
        initialize_keeper(&site)?;
        site.files.put("root", b"finished")?;
        site.created()?;
        assert_eq!(simulation.open().err().unwrap().kind(), io::ErrorKind::ResourceBusy);
        drop(site);
        disk.crash();
        assert_eq!(simulation.open()?.files.get("root")?, b"finished");
        Ok(())
    }

    #[test]
    fn reopening_settles_an_uncertain_creation_and_an_image_write_can_lose_power() -> io::Result<()> {
        let disk = Arc::new(FaultDisk::new(2, DiskFaults::NONE));
        let simulation = Simulation::over(LocalMemory::on(disk.clone()));
        let site = simulation.create()?;
        initialize_keeper(&site)?;
        site.files.put("root", b"before")?;
        disk.set_faults(DiskFaults { failed_sync: 1000, ..DiskFaults::NONE });
        assert!(site.created().is_err());
        drop(site);
        disk.set_faults(DiskFaults::NONE);

        let site = simulation.open()?;
        disk.set_faults(cut_power());
        assert!(site.files.put("root", b"after").is_err());
        assert!(disk.lost_power());
        drop(site);
        disk.crash();
        disk.set_faults(DiskFaults::NONE);
        assert_eq!(simulation.open()?.files.get("root")?, b"before");
        assert!(!simulation.holds(b"after"));
        Ok(())
    }
}
