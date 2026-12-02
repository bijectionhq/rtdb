use super::*;

pub(super) const RECORD_VERSION: u8 = 6;
const FUNDED_RECORD_VERSION: u8 = 7;
pub(super) const APPOINTMENT_RECORD_VERSION: u8 = 8;
pub(super) const MANAGED_APPOINTMENT_RECORD_VERSION: u8 = 9;
const PRUNED_STORE_CHECKPOINT_VERSION: u8 = 10;
const FENCED_STORE_CHECKPOINT_VERSION: u8 = 11;
const STORE_WRITER_GENERATION_CHECKPOINT_VERSION: u8 = 13;
const STORE_RECORD_VERSION: u8 = 14;
pub(super) const TIMED_STORE_RECORD_VERSION: u8 = 15;
const STORE_READING_CHECKPOINT_VERSION: u8 = 14;

enum CheckpointEncoding {
    Json,
    Cbor,
}

type CheckpointFields = (u8, BranchIndex, Vec<StoredReceipt>);

impl TransactionRecord {
    pub fn encode(&self) -> Result<Bytes> {
        if matches!(self, Self::Tx(tx) if tx.request.is_none()) {
            return Err(Anomaly::fault(
                "rtdb/transaction-encoding",
                "An admitted transaction needs its canonical request",
            ));
        }
        let encoded = if let Self::Tx(tx) = self
            && let Some(timing) = tx.timed_store
        {
            tx.validate_admission()?;
            encoding::encode_versioned(TIMED_STORE_RECORD_VERSION, &(self, timing))
        } else {
            encoding::encode_versioned(self.version(), self)
        };
        encoded
            .map(Bytes::from)
            .map_err(|error| Anomaly::fault("rtdb/transaction-encoding", error.to_string()))
    }

    /// Decodes a record after its version byte, refusing a version this encoder does not write.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (&version, record) = bytes
            .split_first()
            .ok_or_else(unknown_transaction_version)?;
        let decode_error =
            |error: bincode::Error| Anomaly::fault("rtdb/transaction-decoding", error.to_string());
        let mut record: Self = match version {
            RECORD_VERSION..=MANAGED_APPOINTMENT_RECORD_VERSION | STORE_RECORD_VERSION => {
                encoding::decode(record).map_err(decode_error)?
            }
            TIMED_STORE_RECORD_VERSION => {
                let (mut record, timing): (Self, TimedStoreEvidence) =
                    encoding::decode(record).map_err(decode_error)?;
                let Self::Tx(tx) = &mut record else {
                    return Err(invalid_record());
                };
                tx.timed_store = Some(timing);
                record
            }
            _ => return Err(unknown_transaction_version()),
        };
        if matches!(version, STORE_RECORD_VERSION | TIMED_STORE_RECORD_VERSION) {
            let Self::Tx(tx) = &mut record else {
                return Err(invalid_record());
            };
            tx.receipt.store_reading = Some(tx.admitted_at);
        }
        if version != record.version() {
            return Err(unknown_transaction_version());
        }
        if let Self::Tx(tx) = &record {
            tx.validate_admission()?;
        }
        Ok(record)
    }

    fn version(&self) -> u8 {
        match self {
            Self::Tx(tx) if tx.timed_store.is_some() => TIMED_STORE_RECORD_VERSION,
            Self::Tx(tx) if tx.receipt.store_reading.is_some() => STORE_RECORD_VERSION,
            Self::Tx(tx) => tx.receipt.record_version(tx.receipt_namespace),
            _ => RECORD_VERSION,
        }
    }

    pub fn is_timed_store_record(bytes: &[u8]) -> bool {
        bytes.first() == Some(&TIMED_STORE_RECORD_VERSION)
    }

    pub fn timed_journal_cutoff(bytes: &[u8]) -> Result<Option<TimedJournalCutoff>> {
        match bytes.first().copied() {
            Some(RECORD_VERSION | STORE_RECORD_VERSION) => return Ok(None),
            Some(
                FUNDED_RECORD_VERSION..=MANAGED_APPOINTMENT_RECORD_VERSION
                | TIMED_STORE_RECORD_VERSION,
            ) => (),
            _ => return Err(unknown_transaction_version()),
        }
        let Self::Tx(tx) = Self::decode(bytes)? else {
            return Err(invalid_record());
        };
        match tx.timed_store {
            Some(timing) => timing.cutoff().map(Some),
            None => Ok(tx.funded_guard()?.map(|(_, _, cutoff)| cutoff)),
        }
    }

    pub fn funded_journal_cutoff(bytes: &[u8]) -> Result<Option<TimedJournalCutoff>> {
        Self::timed_journal_cutoff(bytes)
    }
}

fn unknown_transaction_version() -> Anomaly {
    Anomaly::unsupported(
        "rtdb/transaction-version",
        "Unknown resolved transaction version",
    )
}

impl Receipt {
    fn record_version(&self, namespace: Option<[u8; 32]>) -> u8 {
        match self.decision_clock {
            Some(offer) if offer.is_appointment() && namespace.is_some() => {
                MANAGED_APPOINTMENT_RECORD_VERSION
            }
            Some(offer) if offer.is_appointment() => APPOINTMENT_RECORD_VERSION,
            Some(_) => FUNDED_RECORD_VERSION,
            None => RECORD_VERSION,
        }
    }
}

// The binary record keeps the existing receipt layout. Store records carry
// their raw reading in admitted_at and identify it with a Store record version.
pub(super) mod record_receipt {
    use super::*;

    type Fields = (
        Vec<u8>,
        Basis,
        Timestamp,
        Outcome,
        bool,
        Option<Erasure>,
        Option<FundedReceipt>,
    );

    pub(in crate::transact) fn serialize<S: Serializer>(
        receipt: &Receipt,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        (
            &receipt.key,
            receipt.basis,
            receipt.system_time,
            &receipt.outcome,
            receipt.replayed,
            receipt.erasure,
            receipt.decision_clock,
        )
            .serialize(serializer)
    }

    pub(in crate::transact) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Receipt, D::Error> {
        let (key, basis, system_time, outcome, replayed, erasure, decision_clock) =
            Fields::deserialize(deserializer)?;
        Ok(Receipt {
            key,
            basis,
            system_time,
            outcome,
            replayed,
            erasure,
            decision_clock,
            store_reading: None,
        })
    }
}

impl ResolvedTransact {
    pub(super) fn validate_admission(&self) -> Result<()> {
        if self
            .request
            .as_ref()
            .is_some_and(address_close::scan::is_scan)
        {
            return address_close::scan::validate_journal_admission(self);
        }
        // The leading fields of `Transact`, in its declaration order.
        #[derive(Deserialize)]
        struct AdmissionFields {
            key: Vec<u8>,
            _require: Vec<String>,
            window: Window,
        }

        if self.workload_digest.is_some() && (self.workload.is_none() || self.request.is_none()) {
            return Err(invalid_record());
        }
        if let Some(reading) = self.receipt.store_reading {
            let canonical = self.request.as_ref().ok_or_else(invalid_record)?;
            let request = canonical.decode().map_err(|_| invalid_record())?;
            if request.store_append().is_none()
                || reading != self.admitted_at
                || self.before.is_some()
                || self.receipt.decision_clock.is_some()
            {
                return Err(invalid_record());
            }
        }
        if let Some(timing) = self.timed_store {
            let canonical = self.request.as_ref().ok_or_else(invalid_record)?;
            let request = canonical.decode().map_err(|_| invalid_record())?;
            timing
                .check_request(&request)
                .map_err(|_| invalid_record())?;
            timing.check_receipt(&self.receipt)?;
            if self.before.is_some()
                || self.receipt_namespace.is_some()
                || self.workload.is_some()
                || self.effects.is_empty()
                || request.key != self.receipt.key
                || timing.fingerprint(canonical) != self.fingerprint
                || self.admitted_at > self.receipt.system_time
                || request
                    .store_append()
                    .and_then(|append| append.window.not_before)
                    .is_none_or(|start| self.admitted_at < start)
            {
                return Err(invalid_record());
            }
            return Ok(());
        }
        if let Some(funding) = self.receipt.decision_clock {
            let request = self.request.as_ref().ok_or_else(invalid_record)?;
            let request = request.decode().map_err(|_| invalid_record())?;
            if funding.is_appointment() {
                return funding.check_appointment_admission(self, &request);
            }
            request
                .check_funded_shape(self.receipt_namespace.is_some())
                .map_err(|_| invalid_record())?;
            funding.check_admission(
                &request,
                &self.receipt,
                self.receipt.basis.position(),
                self.receipt_namespace,
            )?;
            if request.key != self.receipt.key
                || request.logical_sha256()? != self.fingerprint
                || self.before.is_some()
                || self.workload.is_some()
                || self.receipt.erasure.is_some()
                || (funding.booked()
                    && (!self.effects.is_empty() || self.receipt.outcome != Outcome::Then))
                || (!funding.booked()
                    && !matches!(self.receipt.outcome, Outcome::Refused { .. })
                    && !funding.acceptance_is_valid())
            {
                return Err(invalid_record());
            }
            return Ok(());
        }
        // A record without funding replays from its stored effects and digest.
        if let Some(request) = &self.request {
            let fields: AdmissionFields =
                encoding::decode_prefix(request.payload()).map_err(|_| invalid_record())?;
            let window_matches = if self.workload.is_some() {
                self.receipt_namespace.is_some()
                    && fields
                        .window
                        .before
                        .is_none_or(|before| self.before.is_some_and(|cutoff| cutoff <= before))
            } else {
                fields.window.before == self.before
            };
            if fields.key != self.receipt.key
                || !window_matches
                || self.admitted_at > self.receipt.system_time
            {
                return Err(invalid_record());
            }
        }
        Ok(())
    }
}

impl TransactState {
    pub fn verify_repaired_checkpoint(&self, selected: &Self) -> Result<()> {
        if self.pending.is_some()
            || selected.pending.is_some()
            || self.receipts.len() != selected.receipts.len()
        {
            return Err(invalid_record());
        }
        for (scope, receipts) in &selected.receipts {
            let actual = self
                .receipts
                .get(scope)
                .filter(|actual| actual.len() == receipts.len())
                .ok_or_else(invalid_record)?;
            for (key, expected) in receipts {
                let actual = actual.get(key).ok_or_else(invalid_record)?;
                if actual.fingerprint != expected.fingerprint
                    || actual.receipt != expected.receipt
                    || actual.timed_store != expected.timed_store
                    || actual.workload != expected.workload
                    || actual.workload_digest != expected.workload_digest
                    || expected
                        .installed
                        .is_some_and(|position| actual.installed != Some(position))
                {
                    return Err(invalid_record());
                }
            }
        }
        struct HashWriter(Sha256);
        impl std::io::Write for HashWriter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.update(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let index_digest = |index: &BranchIndex| -> Result<[u8; 32]> {
            let mut writer = HashWriter(Sha256::new());
            serde_json::to_writer(&mut writer, index).map_err(|error| {
                Anomaly::fault("rtdb/transaction-checkpoint", error.to_string())
            })?;
            Ok(writer.0.finalize().into())
        };
        if index_digest(&self.index)? != index_digest(&selected.index)? {
            return Err(invalid_record());
        }
        Ok(())
    }

    /// A checkpoint can replace the settled prefix once the mode installs its manifest.
    pub fn encode_checkpoint(&self) -> Result<Bytes> {
        if self.pending.is_some() {
            return Err(pending_error());
        }
        self.encode_checkpoint_index(&self.index, CheckpointEncoding::Json)
    }

    /// Seeds a write pipeline at the checkpoint cut using the persistent index in memory.
    pub fn pipeline_seed(&self) -> Result<Self> {
        if self.pending.is_some() {
            return Err(pending_error());
        }
        let (version, receipts) = self.checkpoint_receipts(&self.index);
        let receipts = receipts
            .into_iter()
            .map(std::borrow::Cow::into_owned)
            .collect();
        Self::from_checkpoint(
            version,
            self.index.checkpoint_clone(),
            receipts,
            self.index.head(),
        )
    }

    /// Export the selected cut while retaining its branch ancestry and prior receipts.
    pub fn encode_checkpoint_at(&self, basis: Basis) -> Result<Bytes> {
        if self.pending.is_some() {
            return Err(pending_error());
        }
        let index = self.index.checkpoint_at(basis)?;
        if self.pending_erasure.is_some() {
            return Err(erasure_pending());
        }
        self.encode_checkpoint_index(&index, CheckpointEncoding::Json)
    }

    pub fn require_authenticated_portable_checkpoint(&self) -> Result<()> {
        if self.pending.is_some() {
            return Err(pending_error());
        }
        if self.pending_erasure.is_some() {
            return Err(erasure_pending());
        }
        let unsupported_receipt =
            self.receipts
                .values()
                .flat_map(|scope| scope.values())
                .any(|stored| {
                    stored
                        .receipt_namespace
                        .is_some_and(|namespace| namespace != store_writer::receipt_namespace())
                        || stored.receipt.decision_clock.is_some()
                        || stored.installed.is_some()
                        || stored.workload.is_some()
                });
        if unsupported_receipt
            || self.index.has_custody_groups()
            || self.index.inherited_custody().is_some()
            || self.index.retained_images().any(|(_, table, _, image)| {
                image.custody_group.is_some()
                    || image.custody_payload.is_some()
                    || BranchIndex::unowned_checkpoint_image(table, image)
            })
        {
            return Err(Anomaly::unsupported(
                "rtdb/backup-custody",
                "The checkpoint needs an independent custody transfer",
            ));
        }
        Ok(())
    }

    pub fn encode_authenticated_portable_checkpoint(&self) -> Result<Bytes> {
        let mut cut = self.clone();
        cut.normalize_portable_receipts();
        cut.require_authenticated_portable_checkpoint()?;
        cut.encode_binary_checkpoint()
    }

    pub fn encode_native_checkpoint_at(&self, basis: Basis) -> Result<Bytes> {
        if self.pending.is_some() {
            return Err(pending_error());
        }
        if self.pending_erasure.is_some() {
            return Err(erasure_pending());
        }
        self.require_native_checkpoint_receipts()?;
        self.encode_checkpoint_index(
            &self.index.native_checkpoint_at(basis)?,
            CheckpointEncoding::Json,
        )
    }

    fn encode_checkpoint_index(
        &self,
        index: &BranchIndex,
        encoding: CheckpointEncoding,
    ) -> Result<Bytes> {
        let (version, receipts) = self.checkpoint_receipts(index);
        let fields = (version, index, receipts);
        let bytes = match encoding {
            CheckpointEncoding::Json => serde_json::to_vec(&fields).map_err(|error| {
                Anomaly::fault("rtdb/transaction-checkpoint", error.to_string())
            })?,
            CheckpointEncoding::Cbor => {
                let mut bytes = Vec::new();
                ciborium::into_writer(&fields, &mut bytes).map_err(|error| {
                    Anomaly::fault("rtdb/transaction-checkpoint", error.to_string())
                })?;
                bytes
            }
        };
        Ok(Bytes::from(bytes))
    }

    pub(super) fn checkpoint_receipts(
        &self,
        index: &BranchIndex,
    ) -> (u8, Vec<std::borrow::Cow<'_, StoredReceipt>>) {
        use std::borrow::Cow;
        let cut = index.head().basis;
        let receipts = self
            .receipts
            .values()
            .flat_map(|namespace| namespace.values())
            .filter_map(|stored| {
                if stored.receipt.basis <= cut {
                    return Some(Cow::Borrowed(stored));
                }
                stored
                    .receipt
                    .decision_clock?
                    .appointment_checkpoint(stored, cut)
                    .map(Cow::Owned)
            })
            .collect::<Vec<_>>();
        let version =
            Self::checkpoint_version(index, receipts.iter().map(|receipt| receipt.as_ref()));
        (version, receipts)
    }

    fn checkpoint_version<'a>(
        index: &BranchIndex,
        receipts: impl Iterator<Item = &'a StoredReceipt>,
    ) -> u8 {
        if index.last_store_reading().is_some() {
            return STORE_READING_CHECKPOINT_VERSION;
        }
        if index.has_store_writer_generations() {
            return STORE_WRITER_GENERATION_CHECKPOINT_VERSION;
        }
        let floor_version = if index.has_store_writer_fence() {
            FENCED_STORE_CHECKPOINT_VERSION
        } else if index.store_history_floor() > 0 {
            PRUNED_STORE_CHECKPOINT_VERSION
        } else {
            RECORD_VERSION
        };
        receipts
            .map(|stored| stored.receipt.record_version(stored.receipt_namespace))
            .fold(floor_version, u8::max)
    }

    /// The checkpoint of [`Self::encode_checkpoint`] in CBOR instead of JSON:
    /// the same fields, with byte arrays and integers in binary.
    pub fn encode_binary_checkpoint(&self) -> Result<Bytes> {
        self.encode_binary_checkpoint_with_index(&self.index)
    }

    /// Encodes the index supplied by a checkpoint writer, with the receipts at the same cut.
    pub fn encode_binary_checkpoint_with_index(&self, index: &BranchIndex) -> Result<Bytes> {
        if self.pending.is_some() {
            return Err(pending_error());
        }
        self.encode_checkpoint_index(index, CheckpointEncoding::Cbor)
    }

    pub fn decode_binary_checkpoint(bytes: &[u8], expected: BranchCut) -> Result<Self> {
        Self::decode_binary_checkpoint_with_index(bytes, expected, Ok)
    }

    /// Reassembles any external row images before validating and returning the checkpoint state.
    pub fn decode_binary_checkpoint_with_index(
        bytes: &[u8],
        expected: BranchCut,
        assemble: impl FnOnce(BranchIndex) -> Result<BranchIndex>,
    ) -> Result<Self> {
        Self::decode_checkpoint_index(bytes, expected, CheckpointEncoding::Cbor, assemble)
    }

    pub fn decode_checkpoint(bytes: &[u8], expected: BranchCut) -> Result<Self> {
        Self::decode_checkpoint_index(bytes, expected, CheckpointEncoding::Json, Ok)
    }

    fn decode_checkpoint_index(
        bytes: &[u8],
        expected: BranchCut,
        encoding: CheckpointEncoding,
        assemble: impl FnOnce(BranchIndex) -> Result<BranchIndex>,
    ) -> Result<Self> {
        let (version, index, receipts): CheckpointFields = match encoding {
            CheckpointEncoding::Json => serde_json::from_slice(bytes).map_err(|error| {
                Anomaly::fault("rtdb/transaction-checkpoint", error.to_string())
            })?,
            CheckpointEncoding::Cbor => checkpoint_pages::decode_cbor(bytes)?,
        };
        Self::from_checkpoint(version, assemble(index)?, receipts, expected)
    }

    pub(super) fn from_checkpoint(
        version: u8,
        index: BranchIndex,
        receipts: Vec<StoredReceipt>,
        expected: BranchCut,
    ) -> Result<Self> {
        let invalid = || {
            Anomaly::fault(
                "rtdb/transaction-checkpoint",
                "Checkpoint does not match the expected cut",
            )
        };
        if version != Self::checkpoint_version(&index, receipts.iter())
            || index.store_history_floor() > expected.basis.position()
            || index.head() != expected
            || index.exact(expected.basis)? != expected
        {
            return Err(invalid());
        }
        let mut state = Self {
            index,
            receipts: BTreeMap::new(),
            appointment_addresses: BTreeSet::new(),
            pending: None,
            pending_erasure: None,
        };
        for stored in receipts {
            let receipt = &stored.receipt;
            validate_key(&receipt.key).map_err(|_| invalid())?;
            if receipt.replayed
                || state.index.exact(receipt.basis)?.system_time != receipt.system_time
                || receipt.basis.position() >= state.index.store_history_floor()
                    && state.index.store_reading_at(receipt.basis.position())
                        != receipt.store_reading
                || stored.workload_digest.is_some() && stored.workload.is_none()
            {
                return Err(invalid());
            }
            if let Outcome::StoreWriterClosed {
                epoch,
                final_cut,
                previous,
            } = receipt.outcome
            {
                let incarnation = receipt.basis.incarnation();
                let key = match state
                    .index
                    .store_writer_handoff_at(receipt.basis.position())
                {
                    Some(handoff) => {
                        let request = Transact::handoff_store_writer(incarnation, handoff);
                        let digest: [u8; 32] =
                            Sha256::digest(request.canonical_request()?.as_bytes()).into();
                        if stored.fingerprint != digest {
                            return Err(invalid());
                        }
                        request.key
                    }
                    None => {
                        Transact::set_store_writer(
                            incarnation,
                            StoreWriterFence {
                                epoch,
                                writer: None,
                            },
                        )
                        .key
                    }
                };
                if epoch == 0
                    || stored.receipt_namespace != Some(store_writer::receipt_namespace())
                    || receipt.key != key
                    || final_cut.basis.incarnation() != receipt.basis.incarnation()
                    || !store_writer::close_cut::retains_ordered_predecessor(
                        final_cut.basis.position(),
                        final_cut.system_time.0,
                        receipt.basis.position(),
                        receipt.system_time.0,
                        state
                            .index
                            .before(receipt.basis)?
                            .filter(|cut| cut.basis.incarnation() == final_cut.basis.incarnation())
                            .map(|cut| (cut.basis.position(), cut.system_time.0)),
                    )
                    || !state
                        .index
                        .store_writer_closed_at(receipt.basis.position(), epoch)
                    || state
                        .index
                        .store_writer_claim_at(final_cut.basis.position())
                        != previous
                {
                    return Err(invalid());
                }
            }
            if let Some(timing) = stored.timed_store {
                if stored.receipt_namespace.is_some()
                    || stored.workload.is_some()
                    || stored.installed.is_some()
                {
                    return Err(invalid());
                }
                timing.check_receipt(receipt).map_err(|_| invalid())?;
            }
            if receipt.erasure == Some(Erasure::Pending) && state.pending_erasure.is_some() {
                return Err(invalid());
            }
            if let Some(offer) = receipt.decision_clock
                && let Some(address) = offer.appointment_address()
                && (stored
                    .receipt_namespace
                    .is_some_and(|namespace| !offer.belongs_to(namespace))
                    || stored.workload.is_some()
                    || receipt.erasure.is_some()
                    || !offer.appointment_valid(BranchCut {
                        basis: receipt.basis,
                        system_time: receipt.system_time,
                    })
                    || stored.receipt_namespace.is_some()
                        && !offer.managed_appointment_time_valid(BranchCut {
                            basis: receipt.basis,
                            system_time: receipt.system_time,
                        })
                    || state.appointment_addresses.contains(&address))
            {
                return Err(invalid());
            }
            if state.store_receipt(stored).is_some() {
                return Err(invalid());
            }
        }
        Ok(state)
    }
}
