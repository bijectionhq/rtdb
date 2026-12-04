use rtdb_types::{
    EntityId, Interval, TableRef, Timestamp,
    rtdb_v1::{DependentCustodyReceipt, NativeDependentRead, NativeDependentSourceGeneration},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::*;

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

pub struct AttachedCustodyCarrierLog<'a> {
    attachment: &'a dyn ServingDriver,
    authority: CustodyCarrierAuthority,
    writer: OriginalWriterPoint,
    original: &'a dyn OriginalCarrierObservations,
    lifetime: Option<&'a CancellationToken>,
}

impl<'a> AttachedCustodyCarrierLog<'a> {
    pub(crate) fn new(
        attachment: &'a dyn ServingDriver,
        authority: CustodyCarrierAuthority,
        writer: OriginalWriterPoint,
        original: &'a dyn OriginalCarrierObservations,
    ) -> Result<Self> {
        if authority.database_id != attachment.database_id()
            || authority.source_history == [0; 32]
            || authority.installation == [0; 16]
            || authority.registry == [0; 32]
            || authority.original_writer == [0; 32]
        {
            return Err(release_unavailable());
        }
        Ok(Self {
            attachment,
            authority,
            writer,
            original,
            lifetime: None,
        })
    }

    pub(super) fn with_lifetime(mut self, lifetime: &'a CancellationToken) -> Result<Self> {
        if lifetime.is_cancelled() {
            return Err(release_unavailable());
        }
        self.lifetime = Some(lifetime);
        Ok(self)
    }

    pub(super) fn attachment(&self) -> &dyn ServingDriver {
        self.attachment
    }

    fn custody(&self) -> Result<&dyn Custody> {
        self.attachment.custody().ok_or_else(release_unavailable)
    }

    fn confirm_receipt(&self, expected: &OriginalReceipt, receipt: &Receipt) -> Result<()> {
        if expected.basis.database_id() != self.authority.database_id
            || receipt.key != expected.key
            || receipt.basis != expected.basis
            || receipt.system_time != expected.system_time
            || matches!(receipt.outcome, Outcome::Refused { .. })
        {
            return Err(release_unavailable());
        }
        Ok(())
    }

    pub(super) async fn confirm_carrier_observation(
        &self,
        registration: CustodyReleaseRegistration,
        observed: OriginalCarrierReceipt,
        cancellation: &CancellationToken,
    ) -> Result<CarrierObservation> {
        if observed.registration != registration
            || observed.receipt.commitment() != registration.carrier_receipt_sha256
        {
            return Err(release_unavailable());
        }
        let custody = self.custody()?;
        let receipt = custody
            .original_custody_receipt(&observed.receipt.key, observed.receipt.basis, cancellation)
            .await?;
        self.confirm_receipt(&observed.receipt, &receipt)?;
        let head = custody.current_custody(cancellation).await?;
        head.meta.check_custody_carrier_receipt(
            registration,
            observed.receipt.basis,
            &observed.receipt.key,
        )?;
        Ok(observed.observation)
    }
}

pub fn original_writer_commitment(installation: [u8; 16], request_key: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/v1/custody-original-writer\0");
    hash.update(installation);
    hash.update(request_key);
    hash.finalize().into()
}

#[async_trait]
impl CustodyCarrierLog for AttachedCustodyCarrierLog<'_> {
    fn authority(&self, attachment: &dyn ServingDriver) -> Result<CustodyCarrierAuthority> {
        if self.lifetime.is_some_and(CancellationToken::is_cancelled)
            || !std::ptr::addr_eq(attachment, self.attachment)
        {
            return Err(release_unavailable());
        }
        Ok(self.authority)
    }

    async fn writer_fence(&self, cancellation: &CancellationToken) -> Result<CustodyWriterFence> {
        let observed = self
            .original
            .confirmed_writer(self.authority, cancellation)
            .await?;
        if original_writer_commitment(self.authority.installation, &observed.key)
            != self.authority.original_writer
        {
            return Err(release_unavailable());
        }
        let receipt = self.custody()?.original_writer_receipt(&observed.key, observed.basis, cancellation).await?;
        self.confirm_receipt(&observed, &receipt)?;
        if receipt.outcome != Outcome::Then { return Err(release_unavailable()); }
        Ok(CustodyWriterFence {
            table: self.writer.table.clone(),
            id: self.writer.id.clone(),
            valid_at: self.writer.valid_at,
            written: observed.basis,
        })
    }

    async fn observe(
        &self,
        registration: CustodyReleaseRegistration,
        cancellation: &CancellationToken,
    ) -> Result<CarrierObservation> {
        if registration.authority != self.authority {
            return Err(release_unavailable());
        }
        let observed = self
            .original
            .registered_carrier(registration, cancellation)
            .await?;
        self.confirm_carrier_observation(registration, observed, cancellation)
            .await
    }
}
