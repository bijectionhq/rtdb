//! Issues the placed evidence carried by a registered fork birth.

use std::sync::Arc;

use rtdb_fold_persisted::head::HeadState;
use rtdb_history::{certificate::{ReadKind, Selection}, evidence::PlacedEvidence};
use rtdb_value::{cell::CellRange, coord::Version, error::Result};
use rtdb_writer::runtime::{OwnerFeed, OwnerFeedLease, RetainedForkCertificate, SeatedRead};
use uuid::Uuid;

use crate::{Home, ShardDatabases, ShardPort, ShardReader, multi::reads::certificate::{LogCertificateFrames, build}};

pub(crate) struct LiveForkRead {
    pub(crate) database: Uuid,
    pub(crate) home: Arc<Home>,
    pub(crate) reader: ShardReader,
    pub(crate) logs: Arc<dyn ShardDatabases>,
}

#[async_trait::async_trait]
impl OwnerFeed for LiveForkRead {
    async fn register(&self) -> Result<Box<dyn OwnerFeedLease>> {
        crate::HomeRegistration::open(self.home.clone()).await.map(|hold| Box::new(hold) as Box<dyn OwnerFeedLease>)
    }

    async fn request_mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> {
        self.home.mark(through, principal).await
    }
}

#[async_trait::async_trait]
impl SeatedRead for LiveForkRead {
    async fn fork_certificate(&self, cut: Version) -> Result<Option<PlacedEvidence>> {
        let before = self.home.placement();
        let from = before.mark_fold_state().placed_from();
        if from == 0 || cut.0 < from {
            return Ok(None);
        }
        if before.mark_w().unwrap_or(0) < cut.0 {
            self.home.mark(cut, None).await?;
        }
        let after = self.home.placement();
        let head = self.reader.head();
        let placement = head.as_ref().map(|head| head.meta.shard_placement())
            .filter(|placement| placement.mark_w() > after.mark_w()).unwrap_or(&after);
        let incarnation = after.mark_fold_state().incarnation().marker_position();
        let selection = Selection { tables: Vec::new(), windows: vec![CellRange::ALL] };
        let logs = LogCertificateFrames(Arc::clone(&self.logs));
        let certificate = build(&logs, self.database, placement, head.as_ref(), cut, &selection, &ReadKind::Coverage, incarnation).await?;
        certificate.evidence().map(Some).map_err(rtdb_history::certificate::Invalid::anomaly)
    }
}

pub(super) async fn retained(head: HeadState, request: RetainedForkCertificate<'_>) -> Result<Option<PlacedEvidence>> {
    let RetainedForkCertificate { storage, log, cut } = request;
    let placement = head.meta.shard_placement();
    let from = placement.mark_fold_state().placed_from();
    if from == 0 || cut.0 < from {
        return Ok(None);
    }

    let database = log.database();
    let logs = crate::shard_databases(storage, database, log).await?;
    crate::authenticate_retained_evidence(logs.as_ref(), database, placement, cut).await
}
