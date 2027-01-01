//! RTDB owns its site marker and encrypted images. Logkeeper owns its own
//! simulated media. All handles on a machine share power and opening exclusion.
use std::{io, sync::Arc};

use bytes::Bytes;
use rtdb_unit_store::nvme_cache::{Block, MemoryDisk, NvmeCachePort};
pub use rtdb_unit_store::nvme_cache::{NvmeCache, NvmeFault};
use parking_lot::Mutex;
use rtdb_local_log::{DiskFaults, Idle, LogDisk, Medium};

use crate::site::{Files, ImageTurns, Profile, Session, Shelf, SimulatedCreation, Site};
use self::simulation_step::{Creation, Opening, Publication};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod simulation_step;

struct Media {
    log: Arc<LogDisk>,
    images: Shelf,
    publication: Publication<Profile>,
    initialized: bool,
    faults: DiskFaults,
    capacity: Option<u64>,
    off: bool,
    seed: u64,
}

impl Media {
    fn powered(&self) -> io::Result<()> {
        if self.off || self.log.lost_power() { return Err(io::ErrorKind::NotConnected.into()); }
        Ok(())
    }

    fn fails(&self, rate: u32) -> io::Result<bool> {
        if rate == 0 { return Ok(false); }
        Ok(simulation_step::strikes(self.log.draw()?, rate))
    }

    fn read(&self) -> io::Result<()> {
        self.powered()?;
        if self.fails(self.faults.failed_read)? { return Err(io::ErrorKind::Other.into()); }
        Ok(())
    }

    fn publish(&mut self) -> io::Result<()> {
        self.powered()?;
        if self.fails(self.faults.failed_write)? || self.fails(self.faults.partial_write)? {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.sync_publication()
    }

    fn sync_publication(&mut self) -> io::Result<()> {
        if self.fails(self.faults.power_loss)? {
            self.off = true;
            return Err(io::ErrorKind::NotConnected.into());
        }
        if self.fails(self.faults.failed_sync)? { return Err(io::ErrorKind::Interrupted.into()); }
        Ok(())
    }
}

/// A simulated machine, including the RTDB files outside the log directory.
pub struct FaultDisk {
    media: Mutex<Media>,
    nvme: MemoryDisk,
    sessions: ImageTurns,
}

#[async_trait::async_trait]
impl NvmeCachePort for FaultDisk {
    async fn read(&self, block: &Block) -> io::Result<Bytes> {
        self.media.lock().read()?;
        self.nvme.read(block).await
    }

    fn write(&self, block: &Block, ciphertext: &Bytes) -> io::Result<()> {
        let media = self.media.lock();
        media.powered()?;
        if simulation_step::exceeds_capacity(media.capacity, block.offset(), block.length() as u64) {
            return Err(io::ErrorKind::StorageFull.into());
        }
        if media.fails(media.faults.failed_write)? { return Err(io::ErrorKind::WriteZero.into()); }
        self.nvme.write(block, ciphertext)
    }
}

impl FaultDisk {
    pub fn new(seed: u64, faults: DiskFaults) -> Self {
        Self {
            nvme: MemoryDisk::default(),
            media: Mutex::new(Media {
                log: Arc::new(LogDisk::new(seed, faults)), images: Shelf::default(),
                publication: Publication::Empty, initialized: false, faults, capacity: None, off: false, seed,
            }),
            sessions: ImageTurns::default(),
        }
    }

    pub fn inject_nvme(&self, fault: NvmeFault) { self.nvme.inject(fault); }

    pub fn set_faults(&self, faults: DiskFaults) {
        let mut media = self.media.lock();
        media.log.set_faults(faults);
        media.faults = faults;
    }

    pub fn set_capacity(&self, bytes: Option<u64>) {
        let mut media = self.media.lock();
        media.log.set_capacity(bytes);
        media.capacity = bytes;
    }

    pub fn lost_power(&self) -> bool {
        let media = self.media.lock();
        media.off || media.log.lost_power()
    }

    pub fn crash(&self) {
        let mut media = self.media.lock();
        media.log.crash();
        media.off = false;
        media.publication = simulation_step::crashed(media.publication);
    }
}

#[derive(Clone)]
pub struct Simulation {
    disk: Arc<FaultDisk>,
    idle: Option<Idle>,
}

impl Simulation {
    pub fn over(disk: Arc<FaultDisk>) -> Self { Self { disk, idle: None } }
    pub fn stepped(disk: Arc<FaultDisk>, idle: Idle) -> Self { Self { disk, idle: Some(idle) } }

    /// Storage simulations mount this on a sealed provider alongside the live embedded head.
    pub fn nvme_cache(&self, capacity: u64) -> Arc<NvmeCache> {
        NvmeCache::simulated(capacity, self.disk.clone())
    }

    pub fn holds(&self, bytes: &[u8]) -> bool {
        let media = self.disk.media.lock();
        media.images.holds(bytes) || media.log.finds(bytes) || self.disk.nvme.holds(bytes)
    }

    pub fn present(&self) -> io::Result<bool> {
        let media = self.disk.media.lock();
        media.read()?;
        Ok(simulation_step::is_present(&media.publication))
    }

    pub fn create(&self) -> io::Result<Site> { self.create_as(Profile::Standalone) }
    pub fn open(&self) -> io::Result<Site> { self.open_as(Profile::Standalone) }

    pub fn create_registered(&self, kind: crate::site::Kind) -> io::Result<Site> { self.create_as(crate::site::registered_profile(kind)) }
    pub fn open_registered(&self, kind: crate::site::Kind) -> io::Result<Site> { self.open_as(crate::site::registered_profile(kind)) }

    pub(crate) fn create_as(&self, profile: Profile) -> io::Result<Site> {
        let session = self.disk.sessions.lock()?;
        let mut media = self.disk.media.lock();
        media.read()?;
        let own = simulation_step::holder(media.publication) == Some(profile);
        match simulation_step::creation(&media.publication, own, media.images.names()?.is_empty()) {
            Creation::Fresh => {}
            Creation::Restarts => {
                media.seed = media.seed.wrapping_add(1);
                media.log = Arc::new(LogDisk::new(media.seed, media.faults));
                media.log.set_capacity(media.capacity);
                media.images = Shelf::default();
            }
            Creation::Occupied => return Err(io::ErrorKind::AlreadyExists.into()),
        }
        media.publication = Publication::Creating(profile);
        media.initialized = false;
        self.site(session, &media)
    }

    pub(crate) fn open_as(&self, profile: Profile) -> io::Result<Site> {
        let session = self.disk.sessions.lock()?;
        let mut media = self.disk.media.lock();
        media.read()?;
        let own = simulation_step::holder(media.publication) == Some(profile);
        match simulation_step::opening(&media.publication, own) {
            Opening::Serves => {}
            Opening::Settles => {
                media.publish()?;
                media.publication = Publication::Ready(profile);
            }
            Opening::Absent => return Err(io::ErrorKind::NotFound.into()),
        }
        self.site(session, &media)
    }

    fn site(&self, session: Session, media: &Media) -> io::Result<Site> {
        let turn = media.images.lock_images()?;
        let medium = Medium::Memory(media.log.clone(), self.idle.clone());
        Ok(Site::simulated(session, turn, medium, Arc::new(self.clone()), self.disk.clone()))
    }
}

impl SimulatedCreation for FaultDisk {
    fn initialized(&self) { self.media.lock().initialized = true; }

    fn created(&self) -> io::Result<()> {
        let mut media = self.media.lock();
        let Publication::Creating(profile) = media.publication else { return Err(io::ErrorKind::AlreadyExists.into()) };
        if !media.initialized { return Err(io::ErrorKind::PermissionDenied.into()); }
        let done = media.publish();
        let uncertain = done.as_ref().err().map(|error| error.kind() == io::ErrorKind::Interrupted);
        media.publication = simulation_step::concluded(profile, uncertain);
        done
    }
}

impl Files for Simulation {
    fn lock_images(&self) -> io::Result<Session> { self.disk.media.lock().images.lock_images() }
    fn guard_images(&self) -> io::Result<Session> { self.disk.media.lock().images.guard_images() }

    fn put(&self, name: &str, bytes: Bytes) -> io::Result<()> {
        let mut media = self.disk.media.lock();
        media.publish()?;
        media.images.put(name, bytes)
    }

    fn get(&self, name: &str) -> io::Result<Bytes> {
        let media = self.disk.media.lock();
        media.read()?;
        media.images.get(name)
    }

    fn names(&self) -> io::Result<Vec<String>> {
        let media = self.disk.media.lock();
        media.read()?;
        media.images.names()
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let mut media = self.disk.media.lock();
        media.publish()?;
        media.images.remove(name)
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    fn initialize_keeper(site: &Site) -> io::Result<()> {
        use rtdb_local_log::Opening;

        let client = site.connect(
            bijection_effects::Key32::new([7; 32]), rtdb_local_log::own_installation(&[3; 16])?,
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
    fn image_snapshots_keep_the_last_publication_across_power_loss() -> io::Result<()> {
        let (disk, simulation) = on(6);
        let (control, replay) = on(6);
        simulation.put("image", Bytes::from_static(b"published"))?;
        replay.put("image", Bytes::from_static(b"published"))?;
        let snapshot = disk.media.lock().images.clone();
        let original = snapshot.get("image")?;
        for (machine, files) in [(&disk, &simulation), (&control, &replay)] {
            machine.set_faults(cut_power());
            assert_eq!(files.remove("image").unwrap_err().kind(), io::ErrorKind::NotConnected);
            machine.crash();
            machine.set_faults(DiskFaults::NONE);
            assert_eq!(files.get("image")?, original);
            files.put("image", Bytes::from_static(b"next"))?;
            assert_eq!(files.get("image")?.as_ref(), b"next");
        }
        assert_eq!(disk.media.lock().log.draw()?, control.media.lock().log.draw()?);
        assert_eq!(snapshot.get("image")?.as_ptr(), original.as_ptr());
        assert_eq!(snapshot.get("image")?.as_ref(), b"published");
        Ok(())
    }

    #[test]
    fn a_cut_before_the_creation_barrier_leaves_an_unpublished_site() -> io::Result<()> {
        let (disk, simulation) = on(1);
        let other = Simulation::over(disk.clone());
        let site = simulation.create()?;
        assert_eq!(other.create().err().unwrap().kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(site.created().unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        initialize_keeper(&site)?;
        site.files.put("root", Bytes::from_static(b"unfinished"))?;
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
        site.files.put("root", Bytes::from_static(b"finished"))?;
        site.created()?;
        assert_eq!(simulation.open().err().unwrap().kind(), io::ErrorKind::ResourceBusy);
        drop(site);
        disk.crash();
        assert_eq!(simulation.open()?.files.get("root")?.as_ref(), b"finished");
        Ok(())
    }

    #[test]
    fn reopening_settles_an_uncertain_creation_and_an_image_write_can_lose_power() -> io::Result<()> {
        let (disk, simulation) = on(2);
        let site = simulation.create()?;
        initialize_keeper(&site)?;
        site.files.put("root", Bytes::from_static(b"before"))?;
        disk.set_faults(DiskFaults { failed_sync: 1_000, ..DiskFaults::NONE });
        assert!(site.created().is_err());
        drop(site);
        disk.set_faults(DiskFaults::NONE);

        let site = simulation.open()?;
        disk.set_faults(cut_power());
        assert!(site.files.put("root", Bytes::from_static(b"after")).is_err());
        assert!(disk.lost_power());
        drop(site);
        disk.crash();
        disk.set_faults(DiskFaults::NONE);
        assert_eq!(simulation.open()?.files.get("root")?.as_ref(), b"before");
        assert!(!simulation.holds(b"after"));
        Ok(())
    }

    #[test]
    fn an_unrelated_file_blocks_creation_before_any_image_is_removed() -> io::Result<()> {
        let (_, simulation) = on(4);
        simulation.put("keep", Bytes::from_static(b"saved"))?;
        assert_eq!(simulation.create().err().unwrap().kind(), io::ErrorKind::AlreadyExists);
        assert_eq!(simulation.get("keep")?.as_ref(), b"saved");
        Ok(())
    }

    #[test]
    fn image_names_cannot_overwrite_publication_markers() -> io::Result<()> {
        let (_, simulation) = on(5);
        let site = simulation.create()?;
        initialize_keeper(&site)?;
        site.created()?;
        let (_, ready) = crate::site::markers(Profile::Standalone);
        site.files.put(ready, Bytes::from_static(b"image"))?;
        assert_eq!(site.files.names()?, [ready]);
        assert_eq!(site.files.get(ready)?.as_ref(), b"image");
        site.files.remove(ready)?;
        drop(site);
        assert!(simulation.open().is_ok());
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

/// A published unit on a private provider, read through the simulated disk under test.
#[cfg(feature = "test-support")]
pub async fn sealed_fixture(
    effects: &rtdb_effects::Effects, cache: Arc<NvmeCache>, body: &'static [u8],
) -> rtdb_unit_contract::error::Result<(rtdb_unit_store::cache::BufferPool, rtdb_unit_contract::key::ObjectKey, rtdb_unit_store::SealedPages)> {
    use rtdb_unit_contract::key::ObjectKey;
    use rtdb_unit_store::{cache::BufferPool, memory};
    let runtime = rtdb_keys::keyrings::key_runtime(effects);
    let keys = rtdb_keys::memory::memory_keyrings_on(rtdb_keys::keyrings::key_lease_time(&runtime), runtime)?;
    let leaf = rtdb_blob::memory::MemoryBlobStore::new("simulation");
    let units = memory::units_of(&leaf, keys).with_nvme_cache(cache, ObjectKey::new("domain/simulation")?);
    let writer = memory::publisher(&units, memory::WRITER_LINEAGE);
    let key = ObjectKey::new("~objects/simulation/0")?;
    let receipt = memory::put(&writer, &key, &rtdb_storage_encoding::page_layout::FIXED, Bytes::from_static(body)).await?;
    let pages = receipt.sealed.ok_or_else(|| rtdb_unit_contract::error::Error::InvalidKey(key.to_string()))?;
    Ok((BufferPool::new(Arc::new(units), 1 << 20, effects.monotonic().clone()), key, pages))
}
