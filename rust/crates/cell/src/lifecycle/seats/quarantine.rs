//! Accepting a quarantined database's bounded history on the node that holds it (Pass C §3.4, T40): the held
//! batch's bound is verified against the keepers' recovery, and its exact successor is installed by a direct roll
//! that continues the held batch, before the quarantine clears.

use logkeeper_contract::{Admit, BatchSeal, Lsn, Predecessor, Refusal, SegmentGenesis, SegmentRef};
use rtdb_log::{log_error, segment_continuity::SegmentContinuation as _, write_error};
use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, Result};

use super::Seats;
use crate::decide::{self, Place};
use crate::records::QuarantineEvidenceRecord;

/// The code of a quarantine whose head Logkeeper cannot continue from the verified bound with an exact successor.
pub const QUARANTINE_OUTSIDE_BOUND: &str = "rtdb.multi/quarantine-head-outside-bound";

/// The code of quarantine evidence that does not decode, or names another database.
pub const QUARANTINE_EVIDENCE: &str = "rtdb.multi/quarantine-evidence";

impl Seats {
    /// The position through which the keepers' recovered seal reseals the held batch `seal` of `db`'s
    /// quarantined segment: the held batch's own last position, or the evidence is refused.
    pub async fn verify_quarantine_bound(&self, db: Db, evidence: &QuarantineEvidenceRecord, seal: &[u8]) -> Result<u64> {
        let (segment, held) = self.quarantined(db, evidence, seal)?;
        let verified = self.own.segments.recovery_bound(&segment, &held).await.map_err(log_error)?;
        if verified.through != held.last || !verified.seal.reseals(&held) {
            return Err(corrupt());
        }
        Ok(verified.through.0)
    }

    /// Installs the exact successor of the held batch `seal` of `db`'s quarantined segment, verified through
    /// `verified_through`. A head still naming the quarantined segment is fenced, the fence must admit the bound,
    /// and the head is sealed onward by a direct roll; a head an earlier attempt already sealed onward is accepted
    /// only if its segment continues the held batch. The successor's capability is dropped: the database still
    /// has no writer, and the wake after the quarantine clears seals it onward.
    pub async fn install_quarantine_successor(
        &self,
        db: Db,
        evidence: &QuarantineEvidenceRecord,
        seal: &[u8],
        verified_through: u64,
    ) -> Result<()> {
        let (segment, held) = self.quarantined(db, evidence, seal)?;
        let through = Lsn(verified_through);
        let head = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?.head;
        if let Place::Ended { .. } = decide::place(&head, self.me) {
            return Err(super::ended(db));
        }
        let continues = |next: &SegmentRef| matches!(&next.genesis.predecessor, Predecessor::Segment { .. })
            && next.genesis.continuation_of(&segment.genesis, Some(&held), Some(self.own.verifier.as_ref())).is_ok();
        if head.value.segment().is_some_and(|hot| hot.id == segment.id) {
            let fence = self.own.maintenance.fence(&segment).await.map_err(write_error)?;
            if fence.admits(&segment, through, &held.chain, Admit::Fenced, self.own.verifier.as_ref()).is_err() {
                return Err(outside_bound(db, through));
            }
            let sealed = self.seal_hot(db, head.version, None).await?.map_err(log_error)?;
            sealed.head().value.segment().filter(continues).ok_or_else(|| outside_bound(db, through))?;
        } else {
            // A prior acceptance may have sealed the exact successor before its standing was cleared.
            head.value.segment().filter(continues).ok_or_else(|| outside_bound(db, through))?;
        }
        Ok(())
    }

    /// The quarantined segment and its held batch `seal`, which must be the one `evidence` records for `db`.
    fn quarantined(&self, db: Db, evidence: &QuarantineEvidenceRecord, seal: &[u8]) -> Result<(SegmentRef, BatchSeal)> {
        if evidence.database != db {
            return Err(corrupt());
        }
        if evidence.held.as_deref() != Some(seal) {
            return Err(crate::records::quarantined(db));
        }
        let segment = SegmentRef::new(SegmentGenesis::decode(&evidence.genesis).ok_or_else(corrupt)?);
        let held = BatchSeal::decode(seal).ok_or_else(corrupt)?;
        if segment.db() != &self.log(db).db {
            return Err(corrupt());
        }
        Ok((segment, held))
    }
}

fn corrupt() -> Anomaly {
    Anomaly::fault(QUARANTINE_EVIDENCE, "The quarantine evidence is malformed")
}

fn outside_bound(db: Db, through: Lsn) -> Anomaly {
    Anomaly::fault(
        QUARANTINE_OUTSIDE_BOUND,
        format!("Logkeeper cannot install an exact successor of {db} at the verified bound {}", through.0),
    )
    .with_context("through", through.0.into())
}
