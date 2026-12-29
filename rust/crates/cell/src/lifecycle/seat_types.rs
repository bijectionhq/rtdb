//! Leaf vocabulary types shared across `lifecycle::acts`, `lifecycle::seats`, `lifecycle::pool_heads`,
//! and `lifecycle::equivocation`.

use logkeeper_contract::{HeadVersion, KeyDigest};
use logkeeper_proto::{Cause, Head};
use rtdb_cell_registers::records::QuarantineEvidenceRecord;
use rtdb_fold_persisted::durable_roots::ColdImage as RootImage;
use rtdb_log::log_error;
use rtdb_store::register::Db;
use rtdb_value::error::Anomaly;
use rtdb_writer::{EquivocationReport, WriterHandle, recovery::Way};

use super::seats::seats_step;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The pinned Open head a handoff left after fencing its segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Handed {
    pub version: u64,
    pub last_writer: KeyDigest,
}

/// What a look before the seal read: the database that holds the replayed prefix, the way down from the head, and that head.
pub(super) struct Looked {
    pub(super) database: WriterHandle,
    pub(super) way: Way,
    pub(super) head: Head,
    /// The root that a parked head stands on, read back.
    pub(super) parked: Option<RootImage>,
}

/// The look of a seat that was refused because the old writer is not silent, for the next try over the same head. It lives as
/// long as the attempts of one wake.
#[derive(Default)]
pub struct KeptLook(pub(super) Option<Looked>);

impl KeptLook {
    pub(super) fn take_at(&mut self, version: HeadVersion) -> Option<Looked> {
        self.0.take().filter(|looked| looked.way.is_of(version))
    }
}

/// What a writer's roll did (SPEC r4 §3.3; storage's `SeatStatus::needs_reseal`).
pub enum Rolled {
    /// Nothing was due, or nothing is held here.
    Kept,
    /// The writer rolled in place, keeping its seat and every append in flight.
    InPlace,
    /// The writer was torn down and a fresh writer of the same tenure seated above its fenced segment. Carries what
    /// [`Reopening`] returned: it is held until the fresh writer serves, so a session waits through the whole gap.
    Reseated(Box<dyn Send>),
    /// The writer is gone and no writer is held: the head stays `Open{me}` for the next wake to seal onward.
    Released,
}

/// What a fenced roll holds while it tears the writer down and seats a fresh one: the agent's reopen of the
/// database's serving attachment, so a session reads on across the roll. A roll in place reopens nothing.
pub type Reopening = Box<dyn FnOnce() -> Box<dyn Send> + Send>;

/// A roll that reopens nothing: one inside a park, whose writer ends anyway.
pub fn no_reopening() -> Reopening { Box::new(|| Box::new(())) }

fn head_moved(db: Db, detail: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::HEAD_MOVED, format!("{db}'s head moved: {detail}"))
}

fn not_held(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_history::attachment::errors::DATABASE_NOT_HELD, format!("{db}: this node does not write it"))
}

fn log_refusal_tag(refusal: &Cause) -> seats_step::LogRefusalTag {
    match refusal {
        Cause::HeadMoved { .. } => seats_step::LogRefusalTag::HeadMoved,
        Cause::Ended { .. } => seats_step::LogRefusalTag::Ended,
        Cause::NotSilent { .. } => seats_step::LogRefusalTag::NotSilent,
        Cause::NotWriter | Cause::Fenced => seats_step::LogRefusalTag::NotWriterOrFenced,
        _ => seats_step::LogRefusalTag::Other,
    }
}

/// The anomaly a definite refusal of a `Open` seal answers. A moved or ended head is read again by the act. A writer
/// the keepers still hear (S1) answers [`WRITER_NOT_SILENT`](rtdb_cell_registers::errors::WRITER_NOT_SILENT), with
/// Logkeeper's wait before a fence can land as its `retry_after`: the wake decides from where the head is whether that
/// writer is another node's or a process of this node's own ([`crate::decide::wake_refused`]).
pub fn seat_refused(db: Db, refusal: Cause) -> Anomaly {
    seat_refused_with_rate(db, refusal, rtdb_domain::lapse::DEFAULT_MAX_RATE_PPM)
}

/// Rate-parameterized counterpart of [`seat_refused`], sizing the `NotSilent`
/// `retry_after` wait with the pool's actual `ClockBounds::max_rate_ppm` (never
/// shorter than Logkeeper's baseline [`logkeeper_proto::fence_retry_after`]).
pub fn seat_refused_with_rate(db: Db, refusal: Cause, max_rate_ppm: u32) -> Anomaly {
    match (seats_step::seat_refusal_class(log_refusal_tag(&refusal)), refusal) {
        (seats_step::SeatRefusalClass::HeadMoved, Cause::HeadMoved { current }) => {
            head_moved(db, format!("found version {}", current.version.0))
        }
        (seats_step::SeatRefusalClass::EndedHeadMoved, Cause::Ended { .. }) => head_moved(db, "it ended"),
        (seats_step::SeatRefusalClass::NotSilent, Cause::NotSilent { remaining_ms }) => {
            Anomaly::from_code(rtdb_cell_registers::errors::WRITER_NOT_SILENT,
                format!("{db}: the keepers heard its segment's writer within q; a fence lands in {remaining_ms} ms at the earliest"))
                .with_retry_after(logkeeper_proto::fence_retry_after_with_rate(remaining_ms, max_rate_ppm))
        }
        (seats_step::SeatRefusalClass::NotHeld, _) => not_held(db),
        (_, refusal) => log_error(refusal),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes@))]
fn evidence_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut copy = Vec::with_capacity(bytes.len());
    copy.extend_from_slice(bytes);
    copy
}

/// Preserve the distinction between an absent held seal and a present empty one.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0@ == genesis@,
    out.2@ == sent@,
    match (held, out.1) {
        (None, None) => true,
        (Some(original), Some(copy)) => copy@ == original@,
        _ => false,
    },
))]
fn evidence_parts(
    genesis: &[u8], held: Option<&[u8]>, sent: &[u8],
) -> (Vec<u8>, Option<Vec<u8>>, Vec<u8>) {
    let genesis = evidence_bytes(genesis);
    let held = match held {
        Some(seal) => Some(evidence_bytes(seal)),
        None => None,
    };
    (genesis, held, evidence_bytes(sent))
}

/// The create-only record of `report`, whose digest the quarantine mark names.
pub(super) fn equivocation_evidence(database: Db, report: &EquivocationReport) -> QuarantineEvidenceRecord {
    let (genesis, held, sent) = evidence_parts(&report.genesis, report.held.as_deref(), &report.sent);
    QuarantineEvidenceRecord { database, genesis, held, sent }
}
