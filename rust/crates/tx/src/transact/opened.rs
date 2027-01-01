//! What an opening of a recorded decision reads, taken from the record before it is sealed.
//!
//! An opening refuses a record whose request or submit frame does not decode, whose frame states another answer than its
//! receipt, or whose owner sections disagree with its batch. Such a record would be acknowledged and its database could
//! never open again. [`ResolvedTransact::check_opens`] asks the same questions of the decision itself, and a
//! [`crate::replay::RecordedDecision`] is made only of one that passes. The request and frame decoded for it are the ones
//! the acknowledged decision is folded with, so an append decodes them once.

#[path = "opened_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod opened_step;

use std::sync::{Arc, OnceLock};

use rtdb_submit::submit::{batch_digest, Evidence};
use rtdb_value::error::Result;

use super::{Recorded, ResolvedTransact};
use crate::{adapter::SubmitFrame, errors::invalid_record};

/// The submit frame and the request a record carries, each decoded at most once.
#[derive(Debug, Default)]
pub(super) struct Opened {
    frame: OnceLock<Arc<SubmitFrame>>,
    request: OnceLock<Arc<Recorded>>,
    /// The length of the request the decision was made of. A record read from a log has none.
    requested: Option<usize>,
    /// What the erases of a decision leave counted wrong. A record read from a log does not tell it again.
    left: Option<Arc<super::left_counts::LeftCounts>>,
    /// Author-side commitments for the authored adapter request (reset on `Clone`).
    /// Lets `BeforeAppend` checks and `acknowledges_only` verify directly against the live
    /// `GuardedWrite` without cloning `submit.ops` or protobuf-decoding the bytes just encoded.
    author_commitments: Option<rtdb_submit::submit::Commitments>,
}

impl Clone for Opened {
    fn clone(&self) -> Self {
        // Clones may mutate `request` or `adapter_frame` (e.g. tampering tests), so reset cached decodes.
        Self {
            frame: OnceLock::new(),
            request: OnceLock::new(),
            requested: self.requested,
            left: self.left.clone(),
            author_commitments: None,
        }
    }
}

impl Opened {
    pub(super) fn requested(canonical: &super::CanonicalRequest) -> Self {
        Self::requested_len(canonical.as_bytes().len())
    }

    pub(super) fn requested_len(bytes: usize) -> Self {
        Self { requested: Some(bytes), ..Self::default() }
    }

    pub(super) fn preopened(bytes: usize, frame: SubmitFrame, request: Recorded) -> Self {
        let frame_slot = OnceLock::new();
        let _ = frame_slot.set(Arc::new(frame));
        let request_slot = OnceLock::new();
        let _ = request_slot.set(Arc::new(request));
        Self { frame: frame_slot, request: request_slot, requested: Some(bytes), left: None, author_commitments: None }
    }

    pub(super) fn preopened_author(
        bytes: usize, frame: SubmitFrame, commitments: Option<rtdb_submit::submit::Commitments>,
    ) -> Self {
        let frame_slot = OnceLock::new();
        let _ = frame_slot.set(Arc::new(frame));
        Self { frame: frame_slot, request: OnceLock::new(), requested: Some(bytes), left: None, author_commitments: commitments }
    }

    pub(super) fn author_has_premises(&self) -> bool {
        self.author_commitments.as_ref().is_some_and(|c| c.premises.is_some())
    }

    pub(super) fn author_commitments(&self) -> Option<&rtdb_submit::submit::Commitments> {
        self.author_commitments.as_ref()
    }

    pub(super) fn leaving(self, left: super::left_counts::LeftCounts) -> Self {
        Self { left: opened_step::keep_counts(left.is_empty()).then(|| Arc::new(left)), ..self }
    }

    /// The record took another submit frame.
    pub(super) fn reframe(&mut self) { self.frame = OnceLock::new(); }
}

fn once<T>(slot: &OnceLock<Arc<T>>, read: impl FnOnce() -> Result<T>) -> Result<&T> {
    if opened_step::decode_needed(slot.get()) {
        let _ = slot.set(Arc::new(read()?));
    }
    slot.get().map(Arc::as_ref).ok_or_else(invalid_record)
}

/// Whether a write is one that an expiry sweep makes.
fn has_sweep_form(write: &rtdb_submit::submit::Write) -> bool {
    use rtdb_submit::submit::Write;
    opened_step::sweep_write(
        matches!(write, Write::Delete { .. }),
        matches!(write, Write::EndExpiries { .. }),
        matches!(write, Write::FoldExpired { .. }),
    )
}

impl ResolvedTransact {
    /// The submit frame the record carries, `None` for one without.
    pub fn submit_frame(&self) -> Result<Option<&SubmitFrame>> {
        opened_step::frame_result(self.adapter_frame.as_deref().map(|bytes| {
            once(&self.opened.frame, || SubmitFrame::decode(bytes))
        }))
    }

    /// The canonical length of the request this decision was made of, `None` for a record read from a log.
    pub fn requested_bytes(&self) -> Option<usize> { self.opened.requested }

    /// What the erases of this decision leave counted wrong. An operator hears of it once the record has landed.
    pub fn left_counts(&self) -> Option<Arc<super::left_counts::LeftCounts>> { self.opened.left.clone() }

    /// What the record keeps of its request.
    pub(crate) fn decoded_request(&self) -> Result<&Recorded> {
        once(&self.opened.request, || {
            opened_step::request_body(self.request.as_ref()).map_err(|()| invalid_record())?.decode()
        })
    }

    /// Whether the record is one of RTDB's own expiry sweeps, read from the record alone: its sole submission is a sweep page
    /// under the principal that no client can submit as. [`check_sweep`](super::adapter_resolve) holds such a record to
    /// the removal of rows that had expired at its time. Its request is opened only where every write has a sweep's form.
    pub(super) fn is_expiry_sweep(&self) -> Result<bool> {
        use rtdb_submit::submit::{BatchOutcome, Submit};

        let Some(BatchOutcome::Writes { writes, .. }) = self.submit_frame()?.map(SubmitFrame::outcome) else { return Ok(false) };
        if !writes.iter().all(has_sweep_form) { return Ok(false); }
        Ok(self.decoded_request()?.submission().and_then(|submission| submission.maintenance()).and_then(Submit::sweep_entries).is_some())
    }

    /// The checks an opening makes of the record, on the decision it will record. `encode_tx_entry` makes the ones on the
    /// owner sections.
    pub(crate) fn check_opens(&self) -> Result<()> {
        self.validate_admission()?;
        self.check_carried()?;
        let restored = match (self.submit_frame()?, &self.adapter_frame) {
            (Some(frame), Some(bytes)) => {
                frame.check_metadata_digest(self.metadata.submit_digest()?)?;
                Some(frame.evidence(batch_digest(bytes)))
            }
            _ => None,
        };
        if restored.is_some() { self.decoded_request()?; }
        if self.receipt.adapter != restored {
            return Err(invalid_record());
        }
        Ok(())
    }
}

