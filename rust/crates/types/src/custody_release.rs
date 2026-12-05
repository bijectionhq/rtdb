use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{EntityId, TableRef}, timestamp::Timestamp, position::WireBasis as Basis};

pub type CustodyGroupId = [u8; 16];

const MAX_RELEASE_MICROS: i64 = 120_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustodyCarrierAuthority {
    pub database_id: [u8; 16],
    pub source_history: [u8; 32],
    pub installation: [u8; 16],
    pub registry: [u8; 32],
    pub original_writer: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustodyResponsePart {
    pub transport_history: [u8; 16],
    pub producer: [u8; 16],
    pub consumer: [u8; 16],
    pub response: [u8; 16],
    pub ordinal: NonZeroU64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustodyReleaseRegistration {
    pub authority: CustodyCarrierAuthority,
    pub group: CustodyGroupId,
    pub original: [u8; 32],
    pub occurrence: [u8; 32],
    pub carrier_receipt_sha256: [u8; 32],
    pub part: CustodyResponsePart,
    pub expires_at: Timestamp,
}

impl CustodyReleaseRegistration {
    pub fn attempt(self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"rtdb/v1/custody-response-attempt\0");
        hash.update(self.authority.database_id);
        hash.update(self.authority.source_history);
        hash.update(self.group);
        hash.update(self.original);
        hash.update(self.occurrence);
        hash.update(self.part.transport_history);
        hash.update(self.part.producer);
        hash.update(self.part.consumer);
        hash.update(self.part.response);
        hash.update(self.part.ordinal.get().to_be_bytes());
        hash.finalize().into()
    }

    pub fn require_live_time(self, now: Timestamp) -> Result<()> {
        let remaining = self.expires_at.0.saturating_sub(now.0);
        if !(1..=MAX_RELEASE_MICROS).contains(&remaining) {
            return Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb/custody-release-cutoff",
                "The response release cutoff is outside its live window",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CustodyReleasePhase {
    Private,
    Promoted,
    Cancelled,
    Disposed { evidence_sha256: [u8; 32] },
}

impl CustodyReleasePhase {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Cancelled | Self::Disposed { .. })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustodyRelease {
    pub registration: CustodyReleaseRegistration,
    pub phase: CustodyReleasePhase,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustodyResponseAdmission {
    pub registrations: Vec<CustodyReleaseRegistration>,
    pub frame_sha256: [u8; 32],
    pub read_proofs_sha256: Option<[u8; 32]>,
    pub selected_basis: Basis,
    /// The classic engine's key generation the read was served under. A Multi read has none: its admission is bound by
    /// its contributors' custody groups and its read cut, `selected_basis`, alone.
    pub key_generation: Option<u64>,
}

impl CustodyResponseAdmission {
    pub fn part_key(&self) -> Result<[u8; 32]> {
        let first = self.registrations.first().ok_or_else(release_conflict)?;
        let part = first.part;
        let mut hash = Sha256::new();
        hash.update(b"rtdb/v1/custody-response-admission\0");
        hash.update(first.authority.database_id);
        hash.update(part.transport_history);
        hash.update(part.producer);
        hash.update(part.consumer);
        hash.update(part.response);
        hash.update(part.ordinal.get().to_be_bytes());
        Ok(hash.finalize().into())
    }
}

pub fn release_conflict() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/custody-release",
        "Response release differs from its original registration or durable phase",
    )
}

#[cfg(test)]
#[test]
fn response_registration_expires_at_its_exclusive_cutoff() {
    let registration = CustodyReleaseRegistration {
        authority: CustodyCarrierAuthority {
            database_id: [1; 16], source_history: [2; 32], installation: [3; 16],
            registry: [4; 32], original_writer: [5; 32],
        },
        group: [6; 16],
        original: [7; 32],
        occurrence: [8; 32],
        carrier_receipt_sha256: [9; 32],
        part: CustodyResponsePart {
            transport_history: [10; 16], producer: [11; 16], consumer: [12; 16], response: [13; 16],
            ordinal: NonZeroU64::MIN,
        },
        expires_at: Timestamp(120_000_001),
    };
    assert!(registration.require_live_time(Timestamp(1)).is_ok());
    assert!(registration.require_live_time(Timestamp(0)).is_err());
    assert!(registration.require_live_time(registration.expires_at).is_err());
}

pub fn erased_under_view() -> Anomaly {
    rtdb_value::error::Anomaly::new(
        rtdb_value::error::AnomalyCategory::NotFound,
        "rtdb/erased-under-view",
        "The view requires an erased key generation",
    )
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustodyWriterFence {
    pub table: TableRef,
    pub id: EntityId,
    pub valid_at: Timestamp,
    pub written: Basis,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustedCustodyRelease {
    pub release: CustodyRelease,
    pub writer: CustodyWriterFence,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustedCustodyAdmission {
    pub admission: CustodyResponseAdmission,
    pub writer: CustodyWriterFence,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum TrustedCustodyCommand {
    Phase(TrustedCustodyRelease),
    Admit(TrustedCustodyAdmission),
}
