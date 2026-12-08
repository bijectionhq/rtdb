use super::*;

/// 10: a record carries its metadata (definitions, scoped hold, source step) as its own field ahead of its effects, and
/// `Effect` has no metadata variant, so every effect after `Erase` takes an earlier tag than in version 9.
/// 9: the metadata effects only control frames carried (the history window, fork and history pins, the witness and the
/// SHARD-v1 placement records) are gone from `Effect::Meta`, so the source effects take earlier tags than in version 8.
/// 8: a record's canonical request carries each branch as typed catalog and row effects ([`Effects`]) where version 7
/// carried one list of operations.
pub(super) const RECORD_VERSION: u8 = 10;
/// A record carrying an adapter submission's submit frame beside the transaction; 22 for the same reasons as 10.
pub(super) const ADAPTER_RECORD_VERSION: u8 = 22;

impl TransactionRecord {
    pub fn encode(&self) -> Result<Bytes> {
        if matches!(self, Self::Tx(tx) if tx.request.is_none()) {
            return Err(Anomaly::fault(
                "rtdb/transaction-encoding",
                "An admitted transaction needs its canonical request",
            ));
        }
        let encoded = if let Self::Tx(tx) = self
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
        let record: Self = match version {
            RECORD_VERSION => {
                encoding::decode(record).map_err(decode_error)?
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
            Self::Tx(tx) if tx.adapter_frame.is_some() => ADAPTER_RECORD_VERSION,
            _ => RECORD_VERSION,
        }
    }
}

fn unknown_transaction_version() -> Anomaly {
    Anomaly::unsupported(
        "rtdb/transaction-version",
        "Unknown resolved transaction version",
    )
}

// The binary record keeps the existing receipt layout.
pub(super) mod record_receipt {
    use super::*;

    type Fields = (
        Vec<u8>,
        Basis,
        Timestamp,
        Outcome,
        bool,
        Option<Timestamp>,
        Option<Timestamp>,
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
            receipt.not_after,
        )
            .serialize(serializer)
    }

    pub(in crate::transact) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Receipt, D::Error> {
        let (key, basis, system_time, outcome, replayed, erasure, not_after) =
            Fields::deserialize(deserializer)?;
        Ok(Receipt {
            key,
            basis,
            system_time,
            outcome,
            replayed,
            erasure,
            adapter: None,
            not_after,
        })
    }
}

impl ResolvedTransact {
    pub(super) fn validate_admission(&self) -> Result<()> {
        if self.receipt_namespace == Some(crate::request::receipt_namespace()) {
            return super::decide::source::validate_admission(self);
        }
        // The leading fields of `GuardedWrite`, in its declaration order.
        #[derive(Deserialize)]
        struct AdmissionFields {
            key: Vec<u8>,
            _require: Vec<String>,
        }

        if let Some(request) = &self.request {
            let fields: AdmissionFields =
                encoding::decode_prefix(request.payload()).map_err(|_| invalid_record())?;
            let time_matches = match &self.adapter_frame {
                Some(bytes) => {
                    let frame = crate::adapter::SubmitFrame::decode(bytes)?;
                    frame.observed() == self.admitted_at && frame.head().time == Some(self.receipt.system_time)
                }
                None => self.admitted_at <= self.receipt.system_time,
            };
            if fields.key != self.receipt.key || !time_matches {
                return Err(invalid_record());
            }
        }
        Ok(())
    }
}
