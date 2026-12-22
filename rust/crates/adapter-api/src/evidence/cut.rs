//! Where an answer that is not a commit comes from: which database, which cut and which writer.
//!
//! These are further checks of [`ReplyVerifier`], so they start from the cell, the database and the writer authority the
//! caller already holds. All are synchronous and ask no node.
//!
//! What they show. A writer the cell certified for this database signed that its log was committed at or past the answer's
//! cut. For an answer that is not rows, the pool signer also signed the whole answer, what was asked and that cut.
//!
//! What stays trusted. That the contents are the database's true contents at the cut and that nothing was left out, that the
//! cut is the newest one, and the cut's time, are the serving node's word. No RTDB root commits to a table's current rows in
//! a form a short proof could open, so a signature over the rows would only repeat that node's word. For rows,
//! `ReadRequest.require_audit_proof` shows that each returned row was committed, and not that a row is missing.

pub mod judge;

use rtdb_history::certificate::{CertifiedSegment, Invalid};
use rtdb_trust::capability::PoolSignerSlot;
use rtdb_value::error::Result;

use super::answer::{self, Origin};
use super::certificate::{AppliedOpening, exact_frame_at, required};
use super::reply::ReplyVerifier;
use crate::data::v1 as proto;
pub use judge::CutStanding;
use judge::{SignedTip, reaches};

/// What a writer's signature shows of an answer's cut.
#[derive(Clone, Debug)]
#[must_use]
pub struct SignedThrough {
    /// The segment and its certified writer. Keep it and name [`CertifiedSegment::id`] in the next request's
    /// `SignedCutRequest.held_segment`: that reply omits the genesis and its check needs one signature.
    pub segment: CertifiedSegment,
    pub standing: CutStanding,
    /// How far the writer signed that its log was committed. Absent while the segment holds no batch.
    pub committed: Option<u64>,
}

impl SignedThrough {
    /// Refuses an answer whose cut no signature shows committed.
    pub fn committed(self) -> Result<Self> {
        match self.standing {
            CutStanding::Committed => Ok(self),
            CutStanding::Opened => Err(Invalid::Downgrade.anomaly()),
        }
    }
}

impl ReplyVerifier<'_> {
    /// Verifies that a certified writer of this database signed a history that reaches `cut`.
    /// `held` is a segment an earlier check returned; it serves a reply that omits the genesis.
    pub fn signed_cut(&self, signed: &proto::SignedCut, cut: &proto::Cut, held: Option<&CertifiedSegment>) -> Result<SignedThrough> {
        if cut.database_id.as_ref() != self.database { return Err(Invalid::Identity.anomaly()); }
        let segment = match held.filter(|held| held.id().as_slice() == signed.segment_id.as_ref()) {
            Some(held) => held.clone(),
            None => CertifiedSegment::decode(&signed.segment_id, &signed.genesis, self.writers).map_err(Invalid::anomaly)?,
        };
        if segment.cell() != self.cell || segment.database() != self.database { return Err(Invalid::Identity.anomaly()); }
        let tip = match signed.seal.is_empty() {
            true => None,
            false => {
                let (last, commit) = segment.signed_tip(&signed.seal).map_err(Invalid::anomaly)?;
                Some(SignedTip { last, commit })
            }
        };
        let standing = reaches(tip, segment.opened_after(), cut.position).ok_or_else(|| Invalid::Downgrade.anomaly())?;
        Ok(SignedThrough { segment, standing, committed: tip.map(|tip| tip.commit) })
    }

    /// Verifies the signed cut of a page whose request set `ReadRequest.signed_cut`. A page without one is refused.
    pub fn read_page(&self, page: &proto::ReadPage, held: Option<&CertifiedSegment>) -> Result<SignedThrough> {
        self.signed_cut(present(&page.signed_cut)?, required(&page.cut)?, held)
    }

    /// Verifies the pending status of `erasure`: the pool signer of `pool` stated it, at a cut a certified writer signed.
    pub fn pending_erase(
        &self, reply: &proto::EraseStatusReply, erasure: &[u8], pool: &str, slot: &PoolSignerSlot,
    ) -> Result<SignedThrough> {
        let Some(proto::erase_status_reply::Outcome::Pending(pending)) = &reply.outcome else { return Err(Invalid::Malformed.anomaly()) };
        if reply.database_id.as_ref() != self.database || required(&pending.erased)?.database_id.as_ref() != self.database {
            return Err(Invalid::Identity.anomaly());
        }
        answer::verify_pending(pending, &self.database, erasure, self.origin(pool), slot)?;
        self.answer_cut(&pending.evidence)
    }

    /// Verifies the pin register answered to `request`, as [`Self::pending_erase`] does an erase's status.
    pub fn pin_register(
        &self, reply: &proto::ReadPinRegisterReply, request: &proto::ReadPinRegisterRequest, pool: &str, slot: &PoolSignerSlot,
    ) -> Result<SignedThrough> {
        let Some(proto::read_pin_register_reply::Outcome::Register(register)) = &reply.outcome else {
            return Err(Invalid::Malformed.anomaly());
        };
        if reply.database_id.as_ref() != self.database || request.database_id.as_ref() != self.database {
            return Err(Invalid::Identity.anomaly());
        }
        answer::verify_register(required(&reply.evidence)?, register, &self.database, &request.accounts, self.origin(pool), slot)?;
        self.answer_cut(&reply.evidence)
    }

    /// Verifies the generations answered to `request`. The reply carries the frame at its cut, so the certified writer signed
    /// the cut itself and its time. `None` at position zero, which no writer signs.
    pub fn global_generations(
        &self, reply: &proto::ReadGlobalGenerationsReply, request: &proto::ReadGlobalGenerationsRequest, pool: &str, slot: &PoolSignerSlot,
    ) -> Result<Option<AppliedOpening>> {
        use proto::read_cut_evidence::Anchor;
        let malformed = || Invalid::Malformed.anomaly();
        let cut = required(&reply.cut)?;
        let incarnation = crate::typed::fences::incarnation(&reply.incarnation).map_err(|_| malformed())?;
        if cut.database_id.as_ref() != self.database || request.database_id.as_ref() != self.database
            || incarnation.database.0 != self.database
        {
            return Err(Invalid::Identity.anomaly());
        }
        if request.at.is_some_and(|at| at != cut.position) || incarnation.marker.0 > cut.position
            || !reply.entries.iter().map(|entry| entry.record.as_ref()).eq(request.records.iter().map(Some))
            || reply.entries.iter().any(|entry| entry.generation.is_some_and(|generation| generation > cut.position))
        {
            return Err(malformed());
        }
        answer::verify_generations(reply, request, self.origin(pool), slot)?;
        let evidence = required(&reply.evidence)?;
        match &evidence.anchor {
            Some(Anchor::Genesis(_)) if cut.position == 0 => Ok(None),
            Some(Anchor::Record(record)) => {
                let (frame, opened) = exact_frame_at(present(&evidence.sealed)?, required(&evidence.frame)?, cut, self.database)?;
                self.admit_writer(&frame)?;
                if record.frame_digest.as_ref() != opened.header_digest { return Err(malformed()); }
                Ok(Some(opened))
            }
            _ => Err(malformed()),
        }
    }

    fn origin<'a>(&'a self, pool: &'a str) -> Origin<'a> { Origin { cell: self.cell, pool } }

    fn answer_cut(&self, evidence: &Option<proto::AnswerEvidence>) -> Result<SignedThrough> {
        let evidence = required(evidence)?;
        self.signed_cut(present(&evidence.signed_cut)?, required(&evidence.cut)?, None)
    }
}

/// Evidence the caller asked for. Its absence is an answer without it, not a malformed one.
fn present<T>(field: &Option<T>) -> Result<&T> {
    field.as_ref().ok_or_else(|| Invalid::Downgrade.anomaly())
}
