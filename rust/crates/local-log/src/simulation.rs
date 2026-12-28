//! One database on a simulated disk. The log, the site and its images share the power and the faults of that disk.
use std::{io, sync::Arc};

use logkeeper_local::{LocalMemory, SimDisk};

use crate::site::{AlreadyOpen, Files, ImageTurns, Kind, Profile, Session, Site, is_unfinished, markers, registered_profile};

mod simulation_step;
mod simulation_w41_step;
use simulation_w41_step::{IMAGE_PREFIX, image};

/// Where the files beside the log are. Logkeeper has namespaces of its own on the disk.
const APP: &str = "app";

/// Called when every task of the log waits. It ends the earliest wait of the clock that the log was opened with.
pub type Idle = Arc<dyn Fn() + Send + Sync>;

/// What stays of an embedded database when its process ends. Clones share it. Keep one, drop the database, crash the disk
/// ([`SimDisk::crash`]) and open the database again.
///
/// An opening has the disk for itself, also one of a family: no second process takes a simulated log over.
#[derive(Clone)]
pub struct Simulation {
    memory: LocalMemory,
    /// Every opening has its own, as the session keeps all others out and a crash ends the locks of a process.
    turns: Arc<ImageTurns>,
    idle: Option<Idle>,
}

impl Simulation {
    /// The one database of `disk`, which may be empty. The caller keeps the disk to set its faults. Every handle over the same
    /// disk shares the site, including its session lock.
    pub fn over(disk: Arc<dyn SimDisk>) -> Self {
        Self { memory: LocalMemory::on(disk), turns: Arc::default(), idle: None }
    }

    /// The same, and the log runs on one thread, on the time of the host's clock. The clock never ends a wait by itself:
    /// `idle` does, whenever nothing else is left to run.
    pub fn stepped(disk: Arc<dyn SimDisk>, idle: Idle) -> Self { Self { idle: Some(idle), ..Self::over(disk) } }

    /// The site as one session opened it.
    fn opened(&self, memory: LocalMemory) -> Self { Self { memory, turns: Arc::default(), idle: self.idle.clone() } }

    pub(crate) fn idle(&self) -> Option<&Idle> { self.idle.as_ref() }

    pub fn disk(&self) -> &Arc<dyn SimDisk> { self.memory.disk() }

    /// Whether the log or an image has `bytes` in it, also in space that a crash could bring back.
    pub fn holds(&self, bytes: &[u8]) -> bool { self.disk().finds(bytes) }

    fn listed(&self) -> io::Result<Vec<String>> { self.disk().list(APP, "", None, usize::MAX) }

    /// Whether a site was published on the disk.
    pub fn present(&self) -> io::Result<bool> {
        let names = self.listed()?;
        Ok(simulation_step::is_published(names.len(), names.iter().any(|name| is_unfinished(name))))
    }

    pub(crate) fn created(&self) -> io::Result<()> { self.memory.finish_creation() }

    /// Makes an empty site of a standalone database, or empties one whose creation was interrupted.
    pub fn create(&self) -> io::Result<Site> { self.create_as(Profile::Standalone) }

    /// Holds the published site of a standalone database for one session.
    pub fn open(&self) -> io::Result<Site> { self.open_as(Profile::Standalone) }

    pub fn create_registered(&self, kind: Kind) -> io::Result<Site> {
        self.create_as(registered_profile(kind))
    }

    pub fn open_registered(&self, kind: Kind) -> io::Result<Site> {
        self.open_as(registered_profile(kind))
    }

    pub(crate) fn create_as(&self, profile: Profile) -> io::Result<Site> {
        let (creating, ready) = markers(profile);
        let session = self.disk().try_lock(APP).ok_or(AlreadyOpen)?;
        if self.listed()?.iter().any(|name| {
            simulation_w41_step::is_foreign(name == ready, name == creating, name.starts_with(IMAGE_PREFIX))
        }) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let creator = self.opened(self.memory.begin_creation(&session, creating)?);
        for name in self.names()? { self.remove(&name)?; }
        // It counts once the marker of the creation is gone, and then also where every image is lost.
        self.disk().put(APP, ready, &[])?;
        creator.site(Arc::new(session))
    }

    pub(crate) fn open_as(&self, profile: Profile) -> io::Result<Site> {
        let (creating, ready) = markers(profile);
        let session = self.disk().try_lock(APP).ok_or(AlreadyOpen)?;
        let recovered = self.opened(self.memory.recover_publication(&session, creating)?);
        self.disk().read(APP, ready)?.ok_or(io::ErrorKind::NotFound)?;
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

    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()> { Ok(self.disk().put(APP, &image(name), bytes)?) }

    fn get(&self, name: &str) -> io::Result<Vec<u8>> {
        self.disk().read(APP, &image(name))?.ok_or_else(|| io::ErrorKind::NotFound.into())
    }

    fn names(&self) -> io::Result<Vec<String>> {
        let found = self.disk().list(APP, IMAGE_PREFIX, None, usize::MAX)?;
        Ok(found.iter().filter_map(|name| name.strip_prefix(IMAGE_PREFIX).map(str::to_owned)).collect())
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.disk().remove(APP, &image(name))?;
        self.disk().sync(APP)
    }
}

#[cfg(test)]
mod tests {
    use logkeeper_local::{DiskFaults, FaultDisk};

    use super::*;

    fn initialize_keeper(site: &Site) -> io::Result<()> {
        use crate::client::{Client, Opening};

        let client = Client::open(
            &site.medium, logkeeper_primitives::Key32::new([7; 32]), crate::own_installation(&[3; 16])?,
            rtdb_effects::system::effects(), Opening::Create,
        )?;
        client.close();
        Ok(())
    }

    fn on(seed: u64) -> (Arc<FaultDisk>, Simulation) {
        let disk = Arc::new(FaultDisk::new(seed, DiskFaults::NONE));
        (disk.clone(), Simulation::over(disk))
    }

    fn cut_power() -> DiskFaults { DiskFaults { power_loss: 1_000, ..DiskFaults::NONE } }

    #[test]
    fn a_cut_before_the_creation_barrier_leaves_an_unpublished_site() -> io::Result<()> {
        let (disk, simulation) = on(1);
        let other = Simulation::over(disk.clone());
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
        let (disk, simulation) = on(2);
        let site = simulation.create()?;
        initialize_keeper(&site)?;
        site.files.put("root", b"before")?;
        disk.set_faults(DiskFaults { failed_sync: 1_000, ..DiskFaults::NONE });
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

    #[test]
    fn image_names_cannot_overwrite_publication_markers() -> io::Result<()> {
        let (_, simulation) = on(5);
        let (_, ready) = markers(Profile::Standalone);
        simulation.disk().put(APP, ready, b"")?;
        simulation.put(ready, b"image")?;
        assert_eq!(simulation.names()?, [ready]);
        assert_eq!(simulation.get(ready)?, b"image");
        simulation.remove(ready)?;
        assert_eq!(simulation.listed()?, [ready]);
        Ok(())
    }

    #[test]
    fn an_unrelated_file_blocks_creation_before_any_image_is_removed() -> io::Result<()> {
        let (_, simulation) = on(4);
        simulation.put("keep", b"saved")?;
        simulation.disk().put(APP, "unrelated", b"foreign")?;
        assert_eq!(simulation.create().err().unwrap().kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(simulation.get("keep")?, b"saved");
        Ok(())
    }

    #[test]
    fn one_disk_has_one_kind_of_site() -> io::Result<()> {
        let (disk, simulation) = on(3);
        drop(simulation.create()?);
        disk.crash();
        assert_eq!(simulation.create_as(Profile::Family).err().unwrap().kind(), io::ErrorKind::AlreadyExists);
        let site = simulation.create()?;
        initialize_keeper(&site)?;
        site.created()?;
        drop(site);
        assert!(simulation.present()?);
        assert_eq!(simulation.open_as(Profile::Family).err().unwrap().kind(), io::ErrorKind::NotFound);
        assert_eq!(simulation.create_as(Profile::Family).err().unwrap().kind(), io::ErrorKind::AlreadyExists);
        assert!(simulation.open().is_ok());
        Ok(())
    }
}
