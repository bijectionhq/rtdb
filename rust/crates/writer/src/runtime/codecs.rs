//! Per-stream record agreement and authenticated replay handoff.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use logkeeper_contract::Lsn;
use rtdb_fold_persisted::{catalog::roots::Catalogs, history::DbHead};
use rtdb_log::segment_log::{ExtensionKind, SegmentLog};
use rtdb_tx::replay::{Committed, PlacedReplay, ReplayError};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use rtdb_history::evidence::PlacedEvidence;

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
    fn placed_from(&self, head: &DbHead) -> Option<Version>;
    fn replay(&self) -> &'static dyn PlacedReplay;
    fn certified_cut(&self, evidence: &PlacedEvidence) -> Result<(Version, rtdb_value::coord::Lsn)>;

    async fn resume(
        &self, log: &SegmentLog, catalogs: &Catalogs, retention: Duration, at: Lsn, through: Lsn, kind: ExtensionKind, prefix: Committed,
    ) -> std::result::Result<Committed, ReplayError>;
}

impl DatabaseRuntimes {
    /// Opens the opaque evidence arm for a caller that has no authenticated database opening.
    pub fn certified_cut(&self, evidence: &PlacedEvidence) -> Result<(Version, rtdb_value::coord::Lsn)> {
        let codecs = self.placed.as_ref().and_then(|factory| factory.codecs()).ok_or_else(|| {
            Anomaly::from_code(rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED,
                "This process has no verifier for a placed cut")
        })?;
        codecs.certified_cut(evidence)
    }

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uninstalled_certificate_evidence_refuses_typed() {
        let evidence = PlacedEvidence::framed(rtdb_history::evidence::EvidenceTag::CUT_CERTIFICATE, &b"certificate"[..]);
        let error = DatabaseRuntimes::default().certified_cut(&evidence).unwrap_err();
        assert_eq!(error.code, rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED);
    }
}
