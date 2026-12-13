//! Per-stream record agreement and authenticated replay handoff.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use logkeeper_contract::Lsn;
use rtdb_fold_persisted::{catalog::roots::Catalogs, history::DbHead};
use rtdb_log::segment_log::{ExtensionKind, SegmentLog};
use rtdb_tx::replay::{Committed, PlacedReplay, ReplayError};
use rtdb_value::coord::Version;

use super::{AuthenticatedOpening, DatabaseRuntimes};
use crate::{plane::ContinuingAppender, record_protection::{FrameAgreement, LogRecordProtection}};

/// Code and evidence interpretation supplied by the selected runtime.
#[async_trait]
pub trait RuntimeCodecs: Send + Sync {
    fn agreement(&self) -> &'static dyn FrameAgreement;
    fn appender(&self, head: &DbHead) -> Option<&'static dyn ContinuingAppender>;
    fn placed_from(&self, head: &DbHead) -> Option<Version>;
    fn replay(&self) -> &'static dyn PlacedReplay;

    async fn resume(
        &self, log: &SegmentLog, catalogs: &Catalogs, retention: Duration, at: Lsn, through: Lsn, kind: ExtensionKind, prefix: Committed,
    ) -> std::result::Result<Committed, ReplayError>;
}

impl DatabaseRuntimes {
    fn codecs_for(&self, head: &DbHead) -> Option<&'static dyn RuntimeCodecs> {
        self.select(&AuthenticatedOpening::from_head(head.head().basis.database_id(), head))?.codecs()
    }

    pub(crate) fn agreement(&self, head: &DbHead) -> Option<&'static dyn FrameAgreement> {
        self.codecs_for(head).map(RuntimeCodecs::agreement)
    }

    pub(crate) fn appender(&self, head: &DbHead) -> Option<&'static dyn ContinuingAppender> {
        self.codecs_for(head)?.appender(head)
    }

    pub(crate) fn placed_from(&self, head: &DbHead) -> Option<Version> {
        self.codecs_for(head)?.placed_from(head)
    }

    /// Replay checks the catalog admission at each prefix before it invokes this interpreter.
    pub(crate) fn placed_replay(&self) -> Option<&'static dyn PlacedReplay> {
        self.placed.as_ref()?.codecs().map(RuntimeCodecs::replay)
    }

    pub(crate) async fn resume_extension(
        &self, log: &mut SegmentLog, protection: &LogRecordProtection, catalogs: &Catalogs, retention: Duration,
        stopped: std::result::Result<Committed, ReplayError>,
    ) -> std::result::Result<Committed, ReplayError> {
        let (at, through, kind, resume) = match stopped {
            Err(ReplayError::Extension { at, through, kind, resume }) => (at, through, kind, resume),
            result => return result,
        };
        let Some(codecs) = self.codecs_for(&resume.transactions.head().meta) else {
            return Err(ReplayError::Extension { at, through, kind, resume });
        };
        *log = log.clone().with_record_protection(Arc::new(protection.with_agreement(codecs.agreement())));
        codecs.resume(log, catalogs, retention, at, through, kind, *resume).await
    }
}
