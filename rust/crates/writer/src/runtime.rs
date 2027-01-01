//! Per-database pipelines and the base capabilities they compose.

#[allow(clippy::indexing_slicing, reason = "The byte comparison checks the fixed array bounds.")]
#[path = "runtime_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod runtime_step;

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_fold_persisted::{
    durable_roots::ColdImage,
    history::DbHead,
    persisted::history::ForkFrom,
};
use rtdb_tx::floor::FloorRaise;
use rtdb_storage_encoding::coord::{Lsn, Version};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

use crate::{Parked, Restored, WriterHandle};

mod followed;
pub use followed::FollowedServices;

/// Selection evidence issued by a writer or reader after opening its checked prefix.
#[derive(Clone)]
pub struct AuthenticatedOpening {
    database: [u8; 16],
    admits_placed_family: bool,
}

impl AuthenticatedOpening {
    pub(crate) fn from_head(database: [u8; 16], head: &DbHead) -> Self {
        Self { database, admits_placed_family: head.placed() }
    }

    /// Captures the same authenticated prefix the replica publishes to its readers.
    pub fn followed(follower: &rtdb_tx::follower::Follower) -> Option<Self> {
        if !runtime_step::may_capture(follower.regressed().is_some()) {
            return None;
        }
        let head = follower.head()?;
        Some(Self::from_head(follower.codec().database().into_bytes(), &head.meta))
    }

    pub fn database(&self) -> [u8; 16] { self.database }

    pub fn admits_placed_family(&self) -> bool { self.admits_placed_family }

    fn require_home(&self) -> Result<()> {
        if self.admits_placed_family() {
            return Err(Anomaly::from_code(rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED,
                "This process has no runtime for the admitted catalog family"));
        }
        Ok(())
    }
}

/// Identity of one installation. Captures retain it while they use either pipeline.
#[derive(Clone, Default)]
pub struct InstallationGeneration(Arc<()>);

impl PartialEq for InstallationGeneration {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.0, &other.0) }
}

impl Eq for InstallationGeneration {}

#[derive(Clone)]
pub struct RuntimeBundle {
    pub lifecycle: Arc<dyn LifecyclePipeline>,
    pub read: Arc<dyn ReadPipeline>,
    pub generation: InstallationGeneration,
}

/// The current installation at one live attachment.
#[derive(Default)]
pub struct RuntimeSlot {
    installed: Option<(AuthenticatedOpening, RuntimeBundle)>,
}

impl RuntimeSlot {
    pub fn open(&mut self, base: BaseCapabilities) -> Result<RuntimeBundle> {
        base.opening.require_home()?;
        if let Some((current, bundle)) = &self.installed {
            if !runtime_step::same_database(&current.database(), &base.opening.database()) {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "An attachment cannot switch its database"));
            }
            return Ok(bundle.clone());
        }
        let opening = base.opening.clone();
        let bundle = base.into_bundle();
        self.installed = Some((opening, bundle.clone()));
        Ok(bundle)
    }
}

/// A single stream on the existing ordered writer task. Opening a bundle starts no task.
pub struct BaseCapabilities {
    opening: AuthenticatedOpening,
    stream: Arc<WriterHandle>,
    reader: Option<Arc<dyn ReadPipeline>>,
}

impl BaseCapabilities {
    pub async fn authenticated(stream: Arc<WriterHandle>) -> Result<Self> {
        let meta = stream.authenticated_head_meta().await?;
        let opening = AuthenticatedOpening::from_head(stream.database_id(), &meta);
        Ok(Self { opening, stream, reader: None })
    }

    pub fn followed(
        opening: AuthenticatedOpening, stream: Arc<WriterHandle>, reader: Arc<dyn ReadPipeline>,
    ) -> Result<Self> {
        let same = runtime_step::same_database(&opening.database(), &stream.database_id());
        let Some((opening, stream, reader)) = runtime_step::followed_services(opening, stream, reader, same) else {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "The followed runtime belongs to another database"));
        };
        Ok(Self { opening, stream, reader: Some(reader) })
    }

    pub fn open(self) -> Result<RuntimeBundle> {
        self.opening.require_home()?;
        Ok(self.into_bundle())
    }

    fn into_bundle(self) -> RuntimeBundle {
        let pipeline = Arc::new(BasePipeline(self.stream));
        RuntimeBundle {
            lifecycle: pipeline.clone(),
            read: runtime_step::select_reader(self.reader, pipeline),
            generation: InstallationGeneration::default(),
        }
    }
}

pub enum ForkRequest {
    /// Asks which position of this database's own log holds `version`.
    Position { version: Version },
    Certified,
}



pub enum ForkImageRequest {
    Cold {
        child: Uuid,
        from: ForkFrom,
        /// The window the child was asked to keep. `None` keeps its parent's.
        window: Option<Duration>,
        birth_time: Timestamp,
        witnessed_floor: Option<Timestamp>,
        terms: rtdb_history::lineage::BirthTerms,
    },
    Ordinary {
        child: Uuid,
        from: ForkFrom,
        window: Option<Duration>,
        terms: rtdb_history::lineage::BirthTerms,
    },
}

#[async_trait]
pub trait LifecyclePipeline: Send + Sync {
    async fn flush(&self) -> Result<Option<Lsn>>;
    async fn park(&self) -> Result<Parked>;
    async fn raise_floor(&self, requested: Version) -> Result<FloorRaise>;
    async fn restore(&self, time: Timestamp) -> Result<Restored>;
    async fn fork(&self, request: ForkRequest) -> Result<Lsn>;
    async fn fork_image(&self, request: ForkImageRequest) -> Result<ColdImage>;
}

#[async_trait]
pub trait ReadPipeline: Send + Sync {
    async fn applied_frontier(&self) -> Result<rtdb_fold_contract::head::AppliedFrontier>;
}

struct BasePipeline(Arc<WriterHandle>);

#[async_trait]
impl LifecyclePipeline for BasePipeline {
    async fn flush(&self) -> Result<Option<Lsn>> { self.0.flush().await }

    async fn park(&self) -> Result<Parked> { self.0.park().await }

    async fn raise_floor(&self, requested: Version) -> Result<FloorRaise> { self.0.raise_floor(requested.0).await }

    async fn restore(&self, time: Timestamp) -> Result<Restored> {
        self.0.restore_to(time).await
    }

    async fn fork(&self, request: ForkRequest) -> Result<Lsn> {
        let ForkRequest::Position { version } = request else {
            return Err(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED, "An aligned runtime cannot compose a certified fork"));
        };
        let stream = self.0.capture_answer_custody(|core| core.version_line()).await?;
        stream.own_lsn(version)
    }


    async fn fork_image(&self, request: ForkImageRequest) -> Result<ColdImage> {
        match request {
            ForkImageRequest::Cold { child, from, window, birth_time, witnessed_floor, terms } => {
                use runtime_step::Witness;
                let point = self.0.cold_fork_point(child, from).await?.with_birth_time(birth_time);
                let origin = match runtime_step::witnessed_origin(point, witnessed_floor) {
                    Witness::Bound(origin, floor) => origin.with_witnessed_floor(floor),
                    Witness::Inherited(origin) => origin,
                };
                self.0.shared_birth(child, &origin, runtime_step::retained_window(window, origin.point.window), terms).await
            }
            ForkImageRequest::Ordinary { child, from, window, terms } => {
                self.0.fork_image(child, from, window, terms).await
            }
        }
    }



}

#[async_trait]
impl ReadPipeline for BasePipeline {
    async fn applied_frontier(&self) -> Result<rtdb_fold_contract::head::AppliedFrontier> { self.0.applied_frontier().await }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::{
        catalog::roots::base_inventory,
        history::ReservationSnapshot,
    };
    use rtdb_format_keys::log_record::{Record, reservation::ReservationRecord};
    use rtdb_history::admission::SchemaAdmitted;
    use rtdb_storage_encoding::schema::Schema;

    #[test]
    fn only_a_placed_catalog_family_is_refused_at_selection() {
        let database = [1; 16];
        let inventory = base_inventory();
        let head = DbHead::genesis(database);
        for (family, id) in [
            (ReservationSnapshot::NAME, ReservationSnapshot::ID),
            (ReservationRecord::NAME, ReservationRecord::ID),
            (Record::NAME, Record::ID),
        ] {
            let admitted = head.admit_schemas(SchemaAdmitted::from_single(family, id), &inventory).unwrap();
            assert!(AuthenticatedOpening::from_head(database, &admitted).require_home().is_ok(), "{family}");
        }
        let birth = rtdb_fold_persisted::test_admission::admit_retired_family(&head).unwrap();
        assert_eq!(AuthenticatedOpening::from_head(database, &birth).require_home().unwrap_err().code,
            rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED);
    }

    #[tokio::test]
    async fn a_base_installation_refuses_a_child_with_an_inherited_placed_catalog() {
        use crate::pipeline::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let stream = Arc::new(WriterHandle::new(cell.writer(DATABASE, 1).await));
        let admitted = rtdb_fold_persisted::test_admission::admit_retired_family(&DbHead::genesis(DATABASE.into_bytes())).unwrap();
        let opening = AuthenticatedOpening::from_head(DATABASE.into_bytes(), &admitted);
        let result = BaseCapabilities { opening, stream, reader: None }.open();
        assert_eq!(result.err().unwrap().code, rtdb_frame_evidence::errors::FRAME_EXTENSION_UNSUPPORTED);
    }

    #[tokio::test]
    async fn a_certified_fork_is_refused_by_the_single_log_lifecycle() {
        use crate::pipeline::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let stream = Arc::new(WriterHandle::new(cell.writer(DATABASE, 1).await));
        let base = BaseCapabilities::authenticated(stream).await.unwrap();
        let runtime = base.open().unwrap();

        let refused = runtime.lifecycle.fork(ForkRequest::Certified).await.err().unwrap();
        assert_eq!(refused.code, crate::errors::SHARD_UNSUPPORTED);
    }

    #[test]
    fn installation_generation_tracks_the_bundle_identity() {
        let opened = InstallationGeneration::default();
        assert!(opened == opened.clone());
        assert!(opened != InstallationGeneration::default());
    }
}
