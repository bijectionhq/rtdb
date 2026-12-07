use super::*;

pub(super) const RECORD_VERSION: u8 = 6;
const FUNDED_RECORD_VERSION: u8 = 7;
pub(super) const APPOINTMENT_RECORD_VERSION: u8 = 8;
pub(super) const MANAGED_APPOINTMENT_RECORD_VERSION: u8 = 9;
const STORE_RECORD_VERSION: u8 = 14;
pub(super) const TIMED_STORE_RECORD_VERSION: u8 = 15;
/// A record carrying an adapter submission's submit frame beside the transaction.
pub(super) const ADAPTER_RECORD_VERSION: u8 = 18;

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
        } else if let Self::Tx(tx) = self
            && let Some(frame) = &tx.adapter_frame
        {
            encoding::encode_versioned(ADAPTER_RECORD_VERSION, &(self, frame))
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
            ADAPTER_RECORD_VERSION => {
                let (mut record, frame): (Self, Vec<u8>) = encoding::decode(record).map_err(decode_error)?;
                let Self::Tx(tx) = &mut record else {
                    return Err(invalid_record());
                };
                let evidence = crate::adapter::SubmitFrame::decode(&frame)?.evidence(crate::adapter_request::batch_digest(&frame));
                tx.receipt.adapter = Some(evidence);
                tx.adapter_frame = Some(frame);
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
            Self::Tx(tx) if tx.adapter_frame.is_some() => ADAPTER_RECORD_VERSION,
            Self::Tx(tx) if tx.receipt.store_reading.is_some() => STORE_RECORD_VERSION,
            Self::Tx(tx) => tx.receipt.record_version(tx.receipt_namespace),
            _ => RECORD_VERSION,
        }
    }

    pub fn is_adapter_record(bytes: &[u8]) -> bool {
        bytes.first() == Some(&ADAPTER_RECORD_VERSION)
    }

    pub fn is_timed_store_record(bytes: &[u8]) -> bool {
        bytes.first() == Some(&TIMED_STORE_RECORD_VERSION)
    }

    pub fn timed_log_cutoff(bytes: &[u8]) -> Result<Option<TimedLogCutoff>> {
        match bytes.first().copied() {
            Some(RECORD_VERSION | STORE_RECORD_VERSION | ADAPTER_RECORD_VERSION) => return Ok(None),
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

    pub fn funded_log_cutoff(bytes: &[u8]) -> Result<Option<TimedLogCutoff>> {
        Self::timed_log_cutoff(bytes)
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
            adapter: None,
        })
    }
}

impl ResolvedTransact {
    pub(super) fn validate_admission(&self) -> Result<()> {
        if self.receipt_namespace == Some(crate::request::receipt_namespace()) {
            return super::decide::source::validate_admission(self);
        }
        if self.request.as_ref().is_some_and(super::decide::erasure::is_admission) {
            return super::decide::erasure::validate_admission(self);
        }
        if self
            .request
            .as_ref()
            .is_some_and(address_close::scan::is_scan)
        {
            return address_close::scan::validate_log_admission(self);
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
            if self.before != Some(timing.before)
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
                || self.before != self.funded_before()?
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
            let time_matches = match &self.adapter_frame {
                Some(bytes) => {
                    let frame = crate::adapter::SubmitFrame::decode(bytes)?;
                    frame.observed() == self.admitted_at && frame.head().time == Some(self.receipt.system_time)
                }
                None => self.admitted_at <= self.receipt.system_time,
            };
            if fields.key != self.receipt.key || !window_matches || !time_matches {
                return Err(invalid_record());
            }
        }
        Ok(())
    }
}
