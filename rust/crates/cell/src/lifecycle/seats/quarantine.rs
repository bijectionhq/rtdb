//! Accepting a quarantined database's bounded history on the node that holds it (Pass C §3.4, T40): the held
//! batch's bound is verified against the keepers' recovery, and its exact successor is installed by a direct roll
//! that continues the held batch, before the quarantine clears.

use logkeeper_contract::{BatchSeal, WriteError, Lsn, Refusal, SegmentGenesis, SegmentRef};
use rtdb_log::{log_error, write_error};
use rtdb_cell_records::standing::quarantined;
use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, Result};

use super::Seats;
use crate::decide::{self, Place};
use crate::lifecycle::{incident::continues_held, quarantine_bound::reaches_acknowledged};
use rtdb_cell_records::records::QuarantineEvidenceRecord;

impl Seats {
    /// The position through which the keepers' recovered seal reseals the held batch `seal` of `db`'s
    /// quarantined segment: the held batch's own last position, or the evidence is refused. A head that already
    /// continues the held batch carries the keepers' certificate of that end, and its keepers may have dropped the
    /// segment since, so they are not asked again.
    pub async fn verify_quarantine_bound(&self, db: Db, evidence: &QuarantineEvidenceRecord, seal: &[u8]) -> Result<u64> {
        let (segment, held) = self.quarantined(db, evidence, seal)?;
        let observed = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?;
        if continues_held(&observed.head.value, &segment.genesis, &held, self.own.verifier.as_ref()) {
            return Ok(held.last.0);
        }
        let verified = self.own.segments.recovery_bound(&segment, &held).await.map_err(log_error)?;
        if verified != held {
            return Err(corrupt());
        }
        Ok(verified.last.0)
    }

    /// Installs the exact successor of the held batch `seal` of `db`'s quarantined segment, at the verified head revision.
    /// A head still naming the quarantined segment is fenced, the fence must admit the bound,
    /// and the head is sealed onward by a direct roll. A head already sealed onward, by an earlier attempt, by the
    /// writer that replaced the reporting one or by a park, is accepted only if its own certificate continues the held
    /// batch. The installed successor's capability is dropped: the database still has no writer, and the wake after the
    /// quarantine clears seals it onward.
    pub async fn install_quarantine_successor(
        &self,
        db: Db,
        evidence: &QuarantineEvidenceRecord,
        seal: &[u8],
        expected_version: u64,
    ) -> Result<u64> {
        let (segment, held) = self.quarantined(db, evidence, seal)?;
        let through = held.last;
        let head = self.observe(db).await?.ok_or_else(|| log_error(Refusal::NotFound))?.head;
        if head.version.0 != expected_version {
            return Err(log_error(Refusal::HeadMoved { current: Box::new(head) }));
        }
        if let Place::Ended { .. } = decide::place(&head, self.me, &self.pool) {
            return Err(super::ended(db));
        }
        let installed = if head.value.segment().as_ref() == Some(&segment) {
            let log = self.log(db);
            log.keep_open_votes(&head.value).await;
            let sealed = log.recover_hot_at(head.version, held).await.map_err(|error| match error {
                WriteError::Definite(Refusal::InvalidFence) => outside_bound(db, through),
                other => write_error(other),
            })?;
            if expected_version.checked_add(1) != Some(sealed.head().version.0) {
                return Err(outside_bound(db, through));
            }
            sealed.head().clone()
        } else {
            // A lost reply, or a successor of the reporting writer. A later one lacks the direct predecessor.
            head
        };
        if !continues_held(&installed.value, &segment.genesis, &held, self.own.verifier.as_ref()) {
            return Err(outside_bound(db, through));
        }
        Ok(installed.version.0)
    }

    /// The quarantined segment and its held batch `seal`, which must be the one `evidence` records for `db` and
    /// must end at or after everything the withdrawn writer may have acknowledged (`reaches_acknowledged`, over the
    /// predecessor end of the sent batch, which bounds those acknowledgements whenever the writer reported a held seal).
    fn quarantined(&self, db: Db, evidence: &QuarantineEvidenceRecord, seal: &[u8]) -> Result<(SegmentRef, BatchSeal)> {
        if evidence.database != db {
            return Err(corrupt());
        }
        if evidence.held.as_deref() != Some(seal) {
            return Err(quarantined(db));
        }
        let segment = SegmentRef::new(SegmentGenesis::decode(&evidence.genesis).ok_or_else(corrupt)?);
        let held = BatchSeal::decode(seal).ok_or_else(corrupt)?;
        if segment.db() != &self.log(db).db {
            return Err(corrupt());
        }
        let sent = BatchSeal::decode(&evidence.sent).ok_or_else(corrupt)?;
        if !reaches_acknowledged(held.last.0, sent.previous_last.0) {
            return Err(outside_bound(db, held.last));
        }
        Ok((segment, held))
    }
}

fn corrupt() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::QUARANTINE_EVIDENCE, "The quarantine evidence is malformed")
}

fn outside_bound(db: Db, through: Lsn) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::QUARANTINE_OUTSIDE_BOUND, format!("Logkeeper cannot install an exact successor of {db} at the verified bound {}", through.0))
    .with_context("through", through.0.into())
}
