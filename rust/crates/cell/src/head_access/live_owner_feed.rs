//! A subscription's selected read installation over checked passive archive openings.

use std::sync::Arc;

use parking_lot::Mutex;
use rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Result}};
use rtdb_writer::runtime::{BaseCapabilities, InstallationGeneration, OwnerFeed, OwnerFeedLease, ReadPipeline, RuntimeSlot};
use tokio::sync::OnceCell;

use super::{OwnerArchive, Pool};

/// One subscription's lazy route to its logical Home.
pub struct LiveOwnerFeed {
    database: DatabaseId,
    pool: Pool,
    runtime: Mutex<RuntimeSlot>,
    registration: OnceCell<Box<dyn OwnerFeedLease>>,
}

/// The selected live capability as judged by this page's checked archive.
pub struct LiveOwnerRead<'a> {
    reader: Arc<dyn ReadPipeline>,
    generation: InstallationGeneration,
    first_place: Option<Version>,
    registration: &'a OnceCell<Box<dyn OwnerFeedLease>>,
}

impl LiveOwnerFeed {
    pub async fn open(archive: &OwnerArchive) -> Result<Self> {
        let mut runtime = RuntimeSlot::default();
        if !archive.terminal() {
            let base = BaseCapabilities::authenticated(Arc::clone(&archive.stream)).await?;
            runtime.open(archive.opener.database_runtimes(), base)?;
        }
        Ok(Self {
            database: DatabaseId(archive.home.cut().basis.database_id()),
            pool: archive.home_pool.clone(),
            runtime: Mutex::new(runtime),
            registration: OnceCell::new(),
        })
    }

    pub async fn read(&self, archive: &OwnerArchive) -> Result<Option<LiveOwnerRead<'_>>> {
        if archive.home.cut().basis.database_id() != self.database.0 || archive.home_pool != self.pool {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "An owner feed cannot change its Home binding"));
        }
        if archive.terminal() {
            return Ok(None);
        }
        let base = BaseCapabilities::authenticated(Arc::clone(&archive.stream)).await?;
        let bundle = self.runtime.lock().open(archive.opener.database_runtimes(), base)?;
        let first_place = bundle.read.feed_placement(&archive.home.state().meta, archive.applied).first;
        Ok(Some(LiveOwnerRead {
            reader: bundle.read, generation: bundle.generation, first_place,
            registration: &self.registration,
        }))
    }
}

impl LiveOwnerRead<'_> {
    /// Before first Place, even an admitted reader has no placed feed operation.
    pub fn feed(&self) -> Option<&dyn OwnerFeed> {
        if self.first_place.is_some() { self.reader.owner_feed() } else { None }
    }

    pub async fn ensure_registered(&self) -> Result<()> {
        if let Some(feed) = self.feed() {
            self.registration.get_or_try_init(|| feed.register()).await?;
        }
        Ok(())
    }

    pub fn same_installation(&self, current: &Self) -> bool {
        self.generation == current.generation && self.first_place == current.first_place
    }
}
