use std::collections::BTreeSet;

use async_trait::async_trait;
use rtdb_fold_persisted::custody_release::{CustodyCarrierAuthority, CustodyGroupId, CustodyReleaseRegistration, CustodyResponsePart};
use {
    rtdb_value::{id::{EntityId, TableRef}, time::Interval, error::Result, timestamp::Timestamp, position::WireBasis as Basis},
    rtdb_fold_persisted::dependent_custody::{DependentCustodyReceipt, NativeDependentRead, NativeDependentSourceGeneration},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use super::{
    CarrierObservation, ClosureSurvivorAttestation, ClosureSurvivorRequest,
    EpochDerivativePage, EpochDerivativePageRequest, FactDerivativePage, FactDerivativePageRequest,
    PredecessorEpochDerivativePageRequest, PredecessorEpochInventory, PredecessorEpochInventoryRequest,
    RetiredEpochDerivativePageRequest, release_unavailable,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OriginalReceipt {
    pub key: Vec<u8>,
    pub basis: Basis,
    pub system_time: Timestamp,
}

impl OriginalReceipt {
    pub fn commitment(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        hash.update(b"rtdb/v1/custody-carrier-receipt\0");
        hash.update((self.key.len() as u64).to_be_bytes());
        hash.update(&self.key);
        hash.update(self.basis.to_bytes());
        hash.update(self.system_time.0.to_be_bytes());
        hash.finalize().into()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OriginalWriterPoint {
    pub table: TableRef,
    pub id: EntityId,
    pub valid_at: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OriginalCarrierReceipt {
    pub registration: CustodyReleaseRegistration,
    pub receipt: OriginalReceipt,
    pub observation: CarrierObservation,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InheritedFamily {
    pub generation: [u8; 32],
    pub receipt: DependentCustodyReceipt,
    pub reader: DependentCustodyReceipt,
    pub expires_at: Timestamp,
}

impl InheritedFamily {
    pub fn require_live(&self, now: Timestamp) -> Result<()> {
        if [
            self.generation,
            self.receipt.key,
            self.receipt.evidence_sha256,
            self.reader.key,
            self.reader.evidence_sha256,
        ]
        .contains(&[0; 32])
            || !(1..=120_000_000).contains(&self.expires_at.0.saturating_sub(now.0))
        {
            return Err(release_unavailable());
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InheritedContributor {
    pub occurrence: [u8; 32],
    pub placement: [u8; 16],
    pub branch: String,
    pub table: TableRef,
    pub id: EntityId,
    pub valid: Interval,
    pub ordinal: u64,
    pub receipt: OriginalReceipt,
    pub carrier_sha256: [u8; 32],
    pub link_sha256: Option<[u8; 32]>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InheritedFamilyPoint {
    pub authority: CustodyCarrierAuthority,
    pub read: NativeDependentRead,
    pub enrollment: DependentCustodyReceipt,
    pub original_writer: Basis,
    pub source_generation: NativeDependentSourceGeneration,
    pub contributors: Vec<InheritedContributor>,
}

pub fn same_original_installation(
    current: CustodyCarrierAuthority,
    historical: CustodyCarrierAuthority,
) -> bool {
    CustodyCarrierAuthority {
        original_writer: current.original_writer,
        ..historical
    } == current
}

/// The installed original provider reads its independent frontier and exact output registry.
#[async_trait]
pub trait OriginalCarrierObservations: Send + Sync {
    async fn confirmed_writer(
        &self,
        authority: CustodyCarrierAuthority,
        cancellation: &CancellationToken,
    ) -> Result<OriginalReceipt>;
    /// Reads the live original response part after the exact frame and complete contributors are registered.
    async fn registered_response(
        &self,
        authority: CustodyCarrierAuthority,
        part: CustodyResponsePart,
        cancellation: &CancellationToken,
    ) -> Result<RegisteredCustodyResponse>;

    async fn registered_carrier(
        &self,
        registration: CustodyReleaseRegistration,
        cancellation: &CancellationToken,
    ) -> Result<OriginalCarrierReceipt>;

    /// Certify the complete frozen enrollment and its admitted survivors at
    /// the specified Original cut, independently of physical key destruction.
    async fn closure_survivors(
        &self,
        _request: &ClosureSurvivorRequest,
        _cancellation: &CancellationToken,
    ) -> Result<Option<ClosureSurvivorAttestation>> {
        Ok(None)
    }

    /// Reads the complete sealed enrollment record and the separately ordered key terminals.
    /// The Original adapter authenticates the fixed roster and its calculated R, every
    /// publication's wrapping key, the serving exclusion, survivor coverage for
    /// a rebuilt generation, and custody's hold-aware destruction certificate.
    /// These receipts must survive a writer restart.
    async fn fact_close_derivative_retirement_page(
        &self,
        _request: &FactDerivativePageRequest,
        _cancellation: &CancellationToken,
    ) -> Result<Option<FactDerivativePage>> {
        Ok(None)
    }

    /// Reads a bounded page from one route's independently authenticated
    /// pre-close enrollment inventory and its ordered key terminals.
    async fn epoch_close_derivative_retirement_page(
        &self,
        _request: &EpochDerivativePageRequest,
        _cancellation: &CancellationToken,
    ) -> Result<Option<EpochDerivativePage>> {
        Ok(None)
    }

    /// Authenticate the exact retired capture and the presenter's descent
    /// from it before reading a page of the Original's frozen inventory.
    async fn retired_epoch_close_derivative_retirement_page(
        &self,
        _request: &RetiredEpochDerivativePageRequest,
        _cancellation: &CancellationToken,
    ) -> Result<Option<EpochDerivativePage>> {
        Ok(None)
    }

    async fn predecessor_epoch_inventory(
        &self,
        _request: &PredecessorEpochInventoryRequest,
        _cancellation: &CancellationToken,
    ) -> Result<Option<PredecessorEpochInventory>> {
        Ok(None)
    }

    async fn predecessor_epoch_derivative_page(
        &self,
        _request: &PredecessorEpochDerivativePageRequest,
        _cancellation: &CancellationToken,
    ) -> Result<Option<EpochDerivativePage>> {
        Ok(None)
    }

    async fn inherited_family(
        &self,
        _point: &InheritedFamilyPoint,
        _family: &InheritedFamily,
        _cancellation: &CancellationToken,
    ) -> Result<(InheritedFamilyPoint, InheritedFamily)> {
        Err(release_unavailable())
    }

    async fn inherited_disposed_carrier(
        &self,
        authority: CustodyCarrierAuthority,
        registration: CustodyReleaseRegistration,
        cancellation: &CancellationToken,
    ) -> Result<OriginalCarrierReceipt> {
        if registration.authority != authority {
            return Err(release_unavailable());
        }
        self.registered_carrier(registration, cancellation).await
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegisteredCustodyResponse {
    pub authority: CustodyCarrierAuthority,
    pub part: CustodyResponsePart,
    pub expires_at: Timestamp,
    pub frame_sha256: [u8; 32],
    pub read_proofs_sha256: Option<[u8; 32]>,
    pub contributors: BTreeSet<(CustodyGroupId, [u8; 32])>,
}

impl RegisteredCustodyResponse {
    pub fn require_frame(
        &self,
        registration: CustodyReleaseRegistration,
        contributors: &BTreeSet<(CustodyGroupId, [u8; 32])>,
        frame_sha256: [u8; 32],
    ) -> Result<()> {
        if self.authority != registration.authority
            || self.part != registration.part
            || self.expires_at != registration.expires_at
            || self.frame_sha256 != frame_sha256
            || self.contributors != *contributors
        {
            return Err(release_unavailable());
        }
        Ok(())
    }
}

pub fn custody_frame_commitment(frame: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/custody-response-frame\0");
    hash.update(frame);
    hash.finalize().into()
}

pub fn original_writer_commitment(installation: [u8; 16], request_key: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/custody-original-writer\0");
    hash.update(installation);
    hash.update(request_key);
    hash.finalize().into()
}
