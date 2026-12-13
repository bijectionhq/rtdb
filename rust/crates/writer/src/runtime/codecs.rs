//! Per-stream record agreement and authenticated replay handoff.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use logkeeper_contract::Lsn;
use rtdb_fold_persisted::{catalog::roots::Catalogs, history::DbHead};
use rtdb_log::segment_log::{ExtensionKind, SegmentLog};
use rtdb_value::{coord::Version, error::Result};

use super::{AuthenticatedOpening, DatabaseRuntimes};
use crate::record_protection::{FrameAgreement, LogRecordProtection};

/// Seals a continuing Home frame using the appender selected by its authenticated prefix.
#[async_trait]
pub trait ContinuingAppender: Send + Sync {
    async fn append(
        &self, log: &rtdb_log::segment_log::SegmentLog, segment: logkeeper_contract::SegmentId, at: logkeeper_contract::Lsn,
        stream: rtdb_history::frame_header::FrameCoordinates,
        entry: &mut rtdb_log::segment_log::Entry<rtdb_format::log_record::ContinuingRecord>,
    ) -> Result<rtdb_log::segment_log::PreparedFrame>;
}

/// Code and evidence interpretation supplied by the selected runtime.
#[async_trait]
pub trait RuntimeCodecs: Send + Sync {
    fn agreement(&self) -> &'static dyn FrameAgreement;
    fn appender(&self, head: &DbHead) -> Option<&'static dyn ContinuingAppender>;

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



}
