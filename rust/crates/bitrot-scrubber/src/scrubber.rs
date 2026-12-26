//! Integrity checks against an independently authenticated, immutable inventory.

use std::{
    cmp::Reverse,
    collections::{btree_map::Entry, BTreeMap, BTreeSet},
};

use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Opaque identifier of one immutable object version in the caller's inventory.
pub type SegmentId = u64;

/// Each call may transfer at most one segment, including on failure.
pub trait ScrubMedia {
    type Error;

    /// Read the complete object afresh. Reject trailing data, never truncate it.
    fn read_segment(
        &mut self,
        segment_id: SegmentId,
        byte_len: u64,
    ) -> Result<Vec<u8>, Self::Error>;

    /// Atomically restore the physical copy, preserving its identity and locks.
    fn write_repaired_segment(
        &mut self,
        segment_id: SegmentId,
        bytes: &[u8],
    ) -> Result<(), Self::Error>;
}

/// Return at most one segment from a replica or parity reconstruction. The
/// scrubber independently checks the bytes even if the source verified them.
pub trait RepairSource {
    type Error;

    fn fetch_verified_replacement(
        &mut self,
        segment_id: SegmentId,
        expected_sha256: [u8; 32],
        byte_len: u64,
    ) -> Result<Vec<u8>, Self::Error>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum ScrubError {
    #[error("segment {0} is already registered")]
    DuplicateSegment(SegmentId),
    #[error("a nonempty segment and its full repair must fit a u64 byte budget")]
    InvalidLength,
    #[error("inventory byte count exceeds u64")]
    InventoryTooLarge,
    #[error("cannot certify an empty inventory")]
    EmptyInventory,
    #[error("coverage incomplete with {unchecked} unchecked and {unrecoverable_count} lost")]
    IncompleteCoverage {
        unchecked: u64,
        unrecoverable_count: u64,
    },
    #[error("certificate predates the last scrub tick")]
    ClockRegressed,
    #[error("invalid scrub certificate for the trusted key and inventory")]
    InvalidCertificate,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LossReason {
    ReplacementUnavailable,
    ReplacementMismatch,
    WriteFailed,
    ReadBackFailed,
    ReadBackMismatch,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScrubEvent {
    ClockRegressed,
    SegmentReadFailed {
        segment_id: SegmentId,
    },
    CorruptSegmentDetected {
        segment_id: SegmentId,
    },
    CorruptionHealed {
        segment_id: SegmentId,
    },
    UnrecoverableMediaLoss {
        segment_id: SegmentId,
        reason: LossReason,
    },
}

/// Per-tick counts. A successful repair contributes one verified segment.
#[derive(Debug, Default, Eq, PartialEq)]
#[must_use]
pub struct ScrubTickReport {
    /// Each attempted transfer costs its full declared length, even on error.
    pub bytes_charged: u64,
    pub segments_verified: u64,
    pub bytes_verified: u64,
    pub corruptions_healed: u64,
    pub unrecoverable_count: u64,
    /// Full budget needed for the oldest segment deferred for lack of space.
    pub deferred_budget: Option<u64>,
    pub events: Vec<ScrubEvent>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Health {
    Unchecked,
    Verified { at_us: u64 },
    Lost,
}

struct Segment {
    expected_sha256: [u8; 32],
    byte_len: u64,
    health: Health,
}

// The initial read, replacement fetch, write and independent read-back must
// all fit before we start. Clean reads consume just one of these transfers.
const MAX_TRANSFERS: u64 = 4;

impl Segment {
    fn matches(&self, bytes: &[u8]) -> bool {
        if bytes.len() as u64 != self.byte_len {
            return false;
        }
        let digest: [u8; 32] = Sha256::digest(bytes).into();
        digest == self.expected_sha256
    }

    fn scrub(
        &self,
        segment_id: SegmentId,
        media: &mut (impl ScrubMedia + ?Sized),
        repair_src: &mut (impl RepairSource + ?Sized),
        report: &mut ScrubTickReport,
    ) -> Result<(), LossReason> {
        report.bytes_charged += self.byte_len;
        let problem = match media.read_segment(segment_id, self.byte_len) {
            Ok(bytes) if self.matches(&bytes) => return Ok(()),
            Ok(_) => ScrubEvent::CorruptSegmentDetected { segment_id },
            Err(_) => ScrubEvent::SegmentReadFailed { segment_id },
        };
        report.events.push(problem);

        report.bytes_charged += self.byte_len;
        let replacement = repair_src
            .fetch_verified_replacement(segment_id, self.expected_sha256, self.byte_len)
            .map_err(|_| LossReason::ReplacementUnavailable)?;
        if !self.matches(&replacement) {
            return Err(LossReason::ReplacementMismatch);
        }

        report.bytes_charged += self.byte_len;
        media
            .write_repaired_segment(segment_id, &replacement)
            .map_err(|_| LossReason::WriteFailed)?;
        drop(replacement);

        report.bytes_charged += self.byte_len;
        let restored = media
            .read_segment(segment_id, self.byte_len)
            .map_err(|_| LossReason::ReadBackFailed)?;
        if !self.matches(&restored) {
            return Err(LossReason::ReadBackMismatch);
        }
        report.corruptions_healed += 1;
        report
            .events
            .push(ScrubEvent::CorruptionHealed { segment_id });
        Ok(())
    }
}

/// Logical ticks distinguish attempts even when the caller's clock ties.
/// Zero sorts never-attempted objects before every attempted object.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Due {
    last_tick: u64,
    priority: Reverse<u8>,
    segment_id: SegmentId,
}

#[derive(Default)]
pub struct BitrotScrubber {
    segments: BTreeMap<SegmentId, Segment>,
    schedule: BTreeSet<Due>,
    total_bytes: u64,
    last_tick_at_us: u64,
    corruptions_healed: u64,
}

impl BitrotScrubber {
    pub fn new() -> Self {
        Self::default()
    }

    /// The digest must come from trusted custody, independent of both ports.
    /// Higher priority wins ties, then the smaller segment ID.
    pub fn register_segment(
        &mut self,
        segment_id: SegmentId,
        expected_sha256: [u8; 32],
        byte_len: u64,
        priority: u8,
    ) -> Result<(), ScrubError> {
        let Entry::Vacant(slot) = self.segments.entry(segment_id) else {
            return Err(ScrubError::DuplicateSegment(segment_id));
        };
        if byte_len == 0 || byte_len > u64::MAX / MAX_TRANSFERS {
            return Err(ScrubError::InvalidLength);
        }
        self.total_bytes = self
            .total_bytes
            .checked_add(byte_len)
            .ok_or(ScrubError::InventoryTooLarge)?;
        slot.insert(Segment {
            expected_sha256,
            byte_len,
            health: Health::Unchecked,
        });
        self.schedule.insert(Due {
            last_tick: 0,
            priority: Reverse(priority),
            segment_id,
        });
        Ok(())
    }

    /// Attempt each eligible segment at most once, oldest attempt first.
    /// Admission requires four times the segment length to allow immediate
    /// repair. A failed attempt rotates like a success but revokes coverage.
    pub fn run_paced_tick(
        &mut self,
        media: &mut (impl ScrubMedia + ?Sized),
        repair_src: &mut (impl RepairSource + ?Sized),
        byte_budget: u64,
        now_us: u64,
    ) -> ScrubTickReport {
        let mut report = ScrubTickReport::default();
        if now_us < self.last_tick_at_us {
            report.events.push(ScrubEvent::ClockRegressed);
            return report;
        }
        self.last_tick_at_us = now_us;
        let mut attempted = Vec::new();
        for &due in &self.schedule {
            let segment_id = due.segment_id;
            let Some(segment) = self.segments.get_mut(&segment_id) else {
                continue;
            };
            let required = segment.byte_len * MAX_TRANSFERS;
            if required > byte_budget - report.bytes_charged {
                report.deferred_budget.get_or_insert(required);
                // Don't let an oversized object block every other segment.
                // Otherwise leave the next eligible object first for next tick.
                if required > byte_budget {
                    continue;
                }
                break;
            }

            attempted.push(due);
            segment.health = Health::Lost;
            match segment.scrub(segment_id, media, repair_src, &mut report) {
                Ok(()) => {
                    segment.health = Health::Verified { at_us: now_us };
                    report.segments_verified += 1;
                    report.bytes_verified += segment.byte_len;
                },
                Err(reason) => {
                    report.unrecoverable_count += 1;
                    report
                        .events
                        .push(ScrubEvent::UnrecoverableMediaLoss { segment_id, reason });
                },
            }
        }

        let tick = self
            .schedule
            .last()
            .map_or(1, |due| due.last_tick.saturating_add(1));
        for due in attempted {
            self.schedule.remove(&due);
            self.schedule.insert(Due {
                last_tick: tick,
                ..due
            });
        }
        self.corruptions_healed = self
            .corruptions_healed
            .saturating_add(report.corruptions_healed);
        report
    }

    /// Stable across registration order, scheduling priorities and repairs.
    pub fn inventory_sha256(&self) -> [u8; 32] {
        let mut hash = Sha256::new_with_prefix(b"rtdb.scrub.inventory.v1\0");
        for (id, segment) in &self.segments {
            hash.update(id.to_be_bytes());
            hash.update(segment.byte_len.to_be_bytes());
            hash.update(segment.expected_sha256);
        }
        hash.finalize().into()
    }

    /// Sign current coverage, counting each object exactly once and counting
    /// successful repairs over the lifetime of this scrubber.
    pub fn issue_scrub_certificate(
        &self,
        signer: &SigningKey,
        now_us: u64,
    ) -> Result<SignedScrubCertificate, ScrubError> {
        if self.segments.is_empty() {
            return Err(ScrubError::EmptyInventory);
        }
        if now_us < self.last_tick_at_us {
            return Err(ScrubError::ClockRegressed);
        }
        let mut oldest_verified_at_us = now_us;
        let mut unchecked = 0;
        let mut unrecoverable_count = 0;
        for segment in self.segments.values() {
            match segment.health {
                Health::Unchecked => unchecked += 1,
                Health::Lost => unrecoverable_count += 1,
                Health::Verified { at_us } => {
                    oldest_verified_at_us = oldest_verified_at_us.min(at_us);
                },
            }
        }
        if unchecked != 0 || unrecoverable_count != 0 {
            return Err(ScrubError::IncompleteCoverage {
                unchecked,
                unrecoverable_count,
            });
        }
        let mut certificate = SignedScrubCertificate {
            inventory_sha256: self.inventory_sha256(),
            issued_at_us: now_us,
            segments_verified: self.segments.len() as u64,
            bytes_verified: self.total_bytes,
            corruptions_healed: self.corruptions_healed,
            unrecoverable_count,
            oldest_verified_at_us,
            signature: Vec::new(),
        };
        certificate.signature = signer.sign(&certificate.digest()).to_bytes().to_vec();
        Ok(certificate)
    }
}

/// Portable evidence of the latest successful read of every registered object.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignedScrubCertificate {
    pub inventory_sha256: [u8; 32],
    pub issued_at_us: u64,
    pub segments_verified: u64,
    pub bytes_verified: u64,
    pub corruptions_healed: u64,
    pub unrecoverable_count: u64,
    pub oldest_verified_at_us: u64,
    pub signature: Vec<u8>,
}

impl SignedScrubCertificate {
    fn digest(&self) -> [u8; 32] {
        let mut hash = Sha256::new_with_prefix(b"rtdb.scrub.certificate.v1\0");
        hash.update(self.inventory_sha256);
        hash.update(self.issued_at_us.to_be_bytes());
        hash.update(self.segments_verified.to_be_bytes());
        hash.update(self.bytes_verified.to_be_bytes());
        hash.update(self.corruptions_healed.to_be_bytes());
        hash.update(self.unrecoverable_count.to_be_bytes());
        hash.update(self.oldest_verified_at_us.to_be_bytes());
        hash.finalize().into()
    }

    /// Pin both the key and inventory independently. The caller decides how
    /// recent the oldest successful verification must be.
    pub fn verify(
        &self,
        trusted_key: &VerifyingKey,
        expected_inventory_sha256: [u8; 32],
    ) -> Result<(), ScrubError> {
        if self.inventory_sha256 != expected_inventory_sha256
            || self.segments_verified == 0
            || self.bytes_verified < self.segments_verified
            || self.unrecoverable_count != 0
            || self.oldest_verified_at_us > self.issued_at_us
        {
            return Err(ScrubError::InvalidCertificate);
        }
        let signature =
            Signature::from_slice(&self.signature).map_err(|_| ScrubError::InvalidCertificate)?;
        trusted_key
            .verify_strict(&self.digest(), &signature)
            .map_err(|_| ScrubError::InvalidCertificate)
    }
}
