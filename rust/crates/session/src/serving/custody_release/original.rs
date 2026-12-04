use super::*;
use rtdb_cell::transaction::OrderedReceipt;
use rtdb_cell::custody_retirement::{
    CarrierObservation, OriginalCarrierObservations, OriginalCarrierReceipt, OriginalReceipt, OriginalWriterPoint,
    original_writer_commitment,
};

pub(super) struct AttachedCustodyCarrierLog<'a> {
    attachment: &'a dyn ServingDriver,
    authority: CustodyCarrierAuthority,
    writer: OriginalWriterPoint,
    original: &'a dyn OriginalCarrierObservations,
    lifetime: Option<&'a CancellationToken>,
}

impl<'a> AttachedCustodyCarrierLog<'a> {
    pub(super) fn new(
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

    fn confirm_receipt(&self, expected: &OriginalReceipt, receipt: &OrderedReceipt) -> Result<()> {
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
        head.check_custody_carrier_receipt(
            registration,
            observed.receipt.basis,
            &observed.receipt.key,
        )?;
        Ok(observed.observation)
    }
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
