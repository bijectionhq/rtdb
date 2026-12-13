//! Shard decisions over an authenticated database opening.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;
use rtdb_log::{log_error, restorable_floor::RestorableFloor};
use rtdb_value::{coord::Version, error::Result};
use rtdb_writer::{
    Parked, Restored,
    runtime::{BaseCapabilities, ForkComposition, ForkImageRequest, ForkRequest, LifecyclePipeline, RegisteredForkFloor, RuntimeBundle, RuntimeFactory},
};
use rtdb_tx::floor::FloorRaise;
use rtdb_value::timestamp::Timestamp;
use logkeeper_contract::Lsn;

pub struct ShardRuntimeFactory;

impl RuntimeFactory for ShardRuntimeFactory {
    fn codecs(&self) -> Option<&'static dyn rtdb_writer::runtime::RuntimeCodecs> {
        Some(&crate::multi::ShardRuntimeCodecs)
    }

    fn open(&self, base: BaseCapabilities) -> Result<RuntimeBundle> {
        let mut bundle = base.open();
        bundle.lifecycle = Arc::new(ShardLifecycle { base: bundle.lifecycle });
        Ok(bundle)
    }
}

struct ShardLifecycle {
    base: Arc<dyn LifecyclePipeline>,
}

#[async_trait]
impl LifecyclePipeline for ShardLifecycle {
    async fn flush(&self) -> Result<Option<Lsn>> { self.base.flush().await }

    async fn park(&self) -> Result<Parked> { self.base.park().await }

    async fn raise_floor(&self, requested: Version) -> Result<FloorRaise> { self.base.raise_floor(requested).await }

    async fn restore(&self, time: Timestamp, keep_undone: Option<String>) -> Result<Restored> {
        self.base.restore(time, keep_undone).await
    }

    async fn fork(&self, request: ForkRequest<'_>) -> Result<ForkComposition> {
        let ForkRequest { log, observed, archive, version } = request;
        let placed_from = observed.placement_mark().map(|mark| crate::mark_placed_from(&mark, log.db.db.0.to_be_bytes())).transpose()?;
        if placed_from.is_some_and(|first| first <= version) {
            return Ok(ForkComposition::RequiresCertificate);
        }
        crate::placed_fork_cut_lsn(log, observed, version, archive).await.map(ForkComposition::LogPosition)
    }

    async fn check_registered_fork_floor(&self, request: RegisteredForkFloor<'_>) -> Result<()> {
        let RegisteredForkFloor { log, observed, store, birth, version } = request;
        if observed.placement_mark().is_some() {
            let fork = birth.fork();
            let source = RegisteredRetainedRoot::require(store, log.database(), Lsn(fork.at), fork.root).await?;
            let floor = RestorableFloor::from_head(&observed.head).map_err(log_error)?;
            source.check_fork_floor(store, version, Version(floor.position)).await?;
        }
        Ok(())
    }

    async fn fork_image(&self, request: ForkImageRequest) -> Result<rtdb_fold_persisted::durable_roots::ColdImage> {
        self.base.fork_image(request).await
    }
}
