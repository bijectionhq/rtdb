use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub(super) struct ReceiptFingerprint(Option<[u8; 32]>);

impl ReceiptFingerprint {
    pub(super) fn project_retained(self, digest: [u8; 32]) -> Self {
        Self(self.0.map(|_| digest))
    }
}

impl From<[u8; 32]> for ReceiptFingerprint {
    fn from(digest: [u8; 32]) -> Self {
        Self(Some(digest))
    }
}

impl PartialEq<[u8; 32]> for ReceiptFingerprint {
    fn eq(&self, digest: &[u8; 32]) -> bool {
        self.0.as_ref() == Some(digest)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredReceipt {
    pub(super) receipt: Receipt,
    pub(super) fingerprint: ReceiptFingerprint,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) receipt_namespace: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) installed: Option<InstalledReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) workload: Option<WorkloadFamily>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) workload_digest: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) timed_store: Option<TimedStoreEvidence>,
}

impl StoredReceipt {
    pub(super) fn require_comparable_body(&self) -> Result<()> {
        if self.fingerprint.0.is_none() {
            return Err(crate::bounded_retry::retry_unverifiable(self.receipt.basis.position()));
        }
        Ok(())
    }

    pub(super) fn matches_workload_digest(&self, digest: [u8; 32]) -> bool {
        // Older workload receipts used the signed action digest as their fingerprint.
        self.fingerprint.0.is_some_and(|fingerprint| {
            self.workload_digest.unwrap_or(fingerprint) == digest
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstalledReceipt {
    pub source: SourcePosition,
    pub replica: ReplicaPosition,
    pub term: Term,
}

/// Receipts by namespace and key. The per-namespace maps are persistent, so a
/// writer can capture the whole state for a checkpoint in constant time.
pub(crate) type Receipts = BTreeMap<Option<[u8; 32]>, NamespaceReceipts>;
type NamespaceReceipts = imbl::OrdMap<Vec<u8>, StoredReceipt>;

impl TransactState {
    pub fn has_receipts(&self) -> bool {
        !self.receipts.is_empty()
    }

    pub fn install_receipt_position(
        &mut self,
        namespace: Option<[u8; 32]>,
        receipt: &Receipt,
        position: InstalledReceipt,
    ) -> Result<()> {
        let stored = self
            .receipts
            .get_mut(&namespace)
            .and_then(|receipts| receipts.get_mut(&receipt.key))
            .ok_or_else(invalid_record)?;
        if stored.receipt != *receipt || stored.installed.is_some() {
            return Err(invalid_record());
        }
        stored.installed = Some(position);
        Ok(())
    }

    pub fn installed_receipt(
        &self,
        namespace: Option<[u8; 32]>,
        key: &[u8],
        basis: Basis,
    ) -> Option<InstalledReceipt> {
        let receipt = self.receipts.get(&namespace)?.get(key)?;
        (receipt.receipt.basis == basis)
            .then_some(receipt.installed)
            .flatten()
    }

    pub fn validate_installed_receipts(
        &self,
        source: Option<SourcePosition>,
        replica: Option<ReplicaPosition>,
        term: Term,
    ) -> Result<()> {
        for position in self
            .receipts
            .values()
            .flat_map(|receipts| receipts.values())
            .filter_map(|receipt| receipt.installed)
        {
            if source.is_none_or(|source| position.source > source)
                || replica.is_none_or(|replica| position.replica > replica)
                || position.term > term
                || position.source.0 < 0
                || position.replica.0 < 0
            {
                return Err(invalid_record());
            }
        }
        Ok(())
    }

    pub fn normalize_portable_receipts(&mut self) {
        for receipts in self.receipts.values_mut() {
            *receipts = receipts
                .iter()
                .filter_map(|(key, stored)| {
                    let mut stored = stored.clone();
                    if let Some(offer) = stored
                        .receipt
                        .decision_clock
                        .filter(|offer| !offer.is_appointment())
                        && stored.receipt_namespace.is_none()
                        && stored.installed.is_none()
                        && stored.workload.is_none()
                    {
                        if offer.booked() {
                            return None;
                        }
                        stored.receipt.decision_clock = None;
                    }
                    Some((key.clone(), stored))
                })
                .collect();
        }
        self.receipts.retain(|_, receipts| !receipts.is_empty());
    }

    pub(super) fn store_receipt(&mut self, stored: StoredReceipt) -> Option<StoredReceipt> {
        let key = stored.receipt.key.clone();
        if let Some(address) = stored
            .receipt
            .decision_clock
            .and_then(FundedReceipt::appointment_address)
        {
            self.appointment_addresses.insert(address);
        }
        if stored.receipt.erasure == Some(Erasure::Pending) {
            self.pending_erasure = Some(TxKey {
                namespace: stored.receipt_namespace,
                key: key.clone(),
            });
        }
        self.receipts
            .entry(stored.receipt_namespace)
            .or_default()
            .insert(key, stored)
    }

    pub fn tx_status(&self, key: &[u8]) -> Result<Receipt> {
        self.tx_status_with_namespace(key, None)
    }

    pub fn tx_status_scoped(&self, key: &[u8], authority: ScopedTransact<'_>) -> Result<Receipt> {
        self.tx_status_with_namespace(key, Some(authority.receipt_namespace))
    }

    /// Compare a retry to an already applied admission without resolving it or recording a new write.
    pub fn recover_exact(
        &self,
        key: &[u8],
        namespace: Option<[u8; 32]>,
        fingerprint: [u8; 32],
    ) -> Result<Receipt> {
        let stored = self.lookup_receipt(key, namespace)?;
        stored.require_comparable_body()?;
        if stored.fingerprint != fingerprint {
            return Err(conflicting_key());
        }
        Ok(replay(&stored.receipt))
    }

    pub(super) fn tx_status_with_namespace(
        &self,
        key: &[u8],
        namespace: Option<[u8; 32]>,
    ) -> Result<Receipt> {
        let stored = self.lookup_receipt(key, namespace)?;
        Ok(replay(&stored.receipt))
    }

    pub(super) fn lookup_receipt(
        &self,
        key: &[u8],
        namespace: Option<[u8; 32]>,
    ) -> Result<&StoredReceipt> {
        self.find_receipt(key, namespace)?
            .ok_or_else(unknown_receipt)
    }

    /// The committed receipt under `key` in this history.
    /// A key whose transaction is still pending yields a pending error.
    pub(super) fn find_receipt(
        &self,
        key: &[u8],
        namespace: Option<[u8; 32]>,
    ) -> Result<Option<&StoredReceipt>> {
        validate_key(key)?;
        if self.pending.as_ref().is_some_and(|pending| {
            pending.tx.receipt_namespace == namespace && pending.tx.receipt.key == key
        }) {
            return Err(pending_error());
        }
        let Some(stored) = self
            .receipts
            .get(&namespace)
            .and_then(|receipts| receipts.get(key))
        else {
            return Ok(None);
        };
        if stored
            .receipt
            .decision_clock
            .is_some_and(|offer| offer.booked())
        {
            return Err(pending_error());
        }
        Ok(Some(stored))
    }
}

pub(super) fn unknown_receipt() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::NotFound,
        "rtdb/unknown-transaction",
        "No transaction outcome is recorded for this key in the selected history",
    )
}

pub(super) fn conflicting_key() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Conflict,
        "rtdb/idempotency-key",
        "The key belongs to a different transaction",
    )
}

pub(super) fn replay(receipt: &Receipt) -> Receipt {
    Receipt {
        replayed: true,
        ..receipt.clone()
    }
}

pub(super) fn validate_key(key: &[u8]) -> Result<()> {
    if !(16..=64).contains(&key.len()) {
        return Err(Anomaly::incorrect(
            "rtdb/invalid-idempotency-key",
            "An idempotency key must contain 16 to 64 bytes",
        ));
    }
    Ok(())
}
