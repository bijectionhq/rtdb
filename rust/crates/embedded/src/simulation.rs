//! One database on a simulated disk. The site and its images share the keeper's power and fault schedule.
use std::{io, sync::Arc};

use logkeeper_local::LocalMemory;

use crate::site::{AlreadyOpen, CREATING, Files, IMAGES, Session, Site};

mod simulation_step;

// The host mount is flat. An empty file stands for the images directory, even if it loses every image.
const IMAGE_PREFIX: &str = "images-";

/// What stays of an embedded database when its process ends. Clones share it. Keep one, drop the database, crash the disk
/// ([`LocalMemory::disk`]) and open the database again.
#[derive(Clone)]
pub struct Simulation(LocalMemory);

impl Simulation {
    /// Every handle over the same memory shares the site, including its session lock.
    pub fn over(memory: LocalMemory) -> Self { Self(memory) }

    pub fn memory(&self) -> &LocalMemory { &self.0 }

    /// Whether the keeper's disk or an image has `bytes` in it, also in space that a crash could bring back.
    pub fn holds(&self, bytes: &[u8]) -> bool { self.0.disk().scan_all_files_for(bytes).is_some() }

    pub(crate) fn present(&self) -> io::Result<bool> {
        let names = self.0.disk().host_files()?;
        Ok(simulation_step::is_published(names.len(), names.iter().any(|name| name == CREATING)))
    }

    pub(crate) fn created(&self) -> io::Result<()> { self.0.finish_creation() }

    pub(crate) fn create(&self) -> io::Result<Site> {
        let disk = self.0.disk();
        let session = disk.try_lock_host().ok_or(AlreadyOpen)?;
        let names = disk.host_files()?;
        if names.iter().any(|name| name != IMAGES && name != CREATING && !name.starts_with(IMAGE_PREFIX)) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let creator = Self(self.0.begin_creation(&session, CREATING)?);
        for name in self.names()? { self.remove(&name)?; }
        disk.put_host_file(IMAGES, &[])?;
        Ok(creator.site(session))
    }

    pub(crate) fn open(&self) -> io::Result<Site> {
        let disk = self.0.disk();
        let session = disk.try_lock_host().ok_or(AlreadyOpen)?;
        let recovered = Self(self.0.recover_publication(&session, CREATING)?);
        if !disk.host_files()?.iter().any(|name| name == IMAGES) {
            return Err(io::ErrorKind::NotFound.into());
        }
        Ok(recovered.site(session))
    }

    fn site(&self, session: Session) -> Site {
        Site::simulated(session, self.0.clone(), Arc::new(self.clone()), self.clone())
    }
}

impl Files for Simulation {
    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        self.0.disk().put_host_file(&format!("{IMAGE_PREFIX}{name}"), bytes)
    }

    fn get(&self, name: &str) -> io::Result<Vec<u8>> {
        self.0.disk().read_host_file(&format!("{IMAGE_PREFIX}{name}"))
    }

    fn names(&self) -> io::Result<Vec<String>> {
        Ok(self.0.disk().host_files()?.into_iter().filter_map(|name| {
            name.strip_prefix(IMAGE_PREFIX).map(str::to_owned)
        }).collect())
    }

    fn remove(&self, name: &str) -> io::Result<()> { self.0.disk().remove_host_file(&format!("{IMAGE_PREFIX}{name}")) }
}

#[cfg(test)]
mod tests {
    use logkeeper_keeper::SimDiskFaults;

    use super::*;

    fn initialize_keeper(site: &Site) -> io::Result<()> {
        use crate::client::{Client, Opening};

        let client = Client::open(
            &site.medium, logkeeper_contract::Key32::new([7; 32]), crate::own_installation(&[3; 16])?,
            Arc::default(), logkeeper::NodePorts::host(), Opening::Create,
        )?;
        client.close();
        Ok(())
    }

    fn cut_power() -> SimDiskFaults {
        SimDiskFaults { enabled: true, power_loss_ppm: 1_000_000, ..SimDiskFaults::calm() }
    }

    #[test]
    fn a_cut_before_the_creation_barrier_leaves_an_unpublished_site() -> io::Result<()> {
        let simulation = Simulation::over(LocalMemory::new(1, SimDiskFaults::calm()));
        let other = Simulation::over(simulation.memory().clone());
        let disk = simulation.memory().disk();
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
        disk.set_faults(SimDiskFaults::calm());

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
        let simulation = Simulation::over(LocalMemory::new(2, SimDiskFaults::calm()));
        let disk = simulation.memory().disk();
        let site = simulation.create()?;
        initialize_keeper(&site)?;
        site.files.put("root", b"before")?;
        disk.set_faults(SimDiskFaults { enabled: true, fail_before_sync_ppm: 1_000_000, ..SimDiskFaults::calm() });
        assert!(site.created().is_err());
        drop(site);
        disk.set_faults(SimDiskFaults::calm());

        let site = simulation.open()?;
        disk.set_faults(cut_power());
        assert!(site.files.put("root", b"after").is_err());
        assert!(disk.lost_power());
        drop(site);
        disk.crash();
        disk.set_faults(SimDiskFaults::calm());
        assert_eq!(simulation.open()?.files.get("root")?, b"before");
        assert!(!simulation.holds(b"after"));
        Ok(())
    }
}
