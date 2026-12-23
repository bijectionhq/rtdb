use minicbor::{Decoder, Encoder, data::Type};
use rtdb_crypto::signed::SigningDomain;
use rtdb_trust::capability::Attestable;
use rtdb_value::id::TableRef;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RowDueStatement {
    pub cell: String,
    pub pool: String,
    pub database: [u8; 16],
    pub writer_epoch: u64,
    pub table: TableRef,
    pub row_key: Vec<u8>,
    pub purpose: String,
    pub at_micros: i64,
    pub fired_at_micros: i64,
    pub event_id: [u8; 16],
    pub edit_generation: [u8; 16],
    pub certificate: Option<[u8; 32]>,
}

impl Attestable for RowDueStatement {
    const DOMAIN: SigningDomain = SigningDomain::RowDue;
    const MAX_PAYLOAD_BYTES: usize = 64 * 1024;

    #[allow(clippy::expect_used, reason = "Writing to a Vec cannot fail.")]
    fn encode_cbor(&self) -> Vec<u8> {
        let mut buffer = Encoder::new(Vec::new());
        buffer.array(13).and_then(|b| {
            b.str(&self.cell)?.str(&self.pool)?.bytes(&self.database)?.u64(self.writer_epoch)?
                .str(&self.table.schema)?.str(&self.table.table)?.bytes(&self.row_key)?.str(&self.purpose)?
                .i64(self.at_micros)?.i64(self.fired_at_micros)?.bytes(&self.event_id)?.bytes(&self.edit_generation)?;
            match &self.certificate {
                Some(certificate) => b.bytes(certificate),
                None => b.null(),
            }
        }).expect("Vec write");
        buffer.into_writer()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Decoder::new(bytes);
        if decoder.array().ok()? != Some(13) {
            return None;
        }
        let cell = decoder.str().ok()?.to_owned();
        let pool = decoder.str().ok()?.to_owned();
        let database = decoder.bytes().ok()?.try_into().ok()?;
        let writer_epoch = decoder.u64().ok()?;
        let table = TableRef::new(decoder.str().ok()?, decoder.str().ok()?);
        let row_key = decoder.bytes().ok()?.to_vec();
        let purpose = decoder.str().ok()?.to_owned();
        let at_micros = decoder.i64().ok()?;
        let fired_at_micros = decoder.i64().ok()?;
        let event_id = decoder.bytes().ok()?.try_into().ok()?;
        let edit_generation = decoder.bytes().ok()?.try_into().ok()?;
        let certificate = if decoder.datatype().ok()? == Type::Null {
            decoder.null().ok()?;
            None
        } else {
            Some(decoder.bytes().ok()?.try_into().ok()?)
        };
        if decoder.position() != bytes.len() {
            return None;
        }
        Some(Self {
            cell, pool, database, writer_epoch, table, row_key, purpose, at_micros, fired_at_micros,
            event_id, edit_generation, certificate,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_crypto::signed::Signed;
    use rtdb_trust::capability::{Attestation, DUE_TICKET_MICROS, PoolSigner};
    use rtdb_value::timestamp::Timestamp;

    #[test]
    fn row_due_attestation_binds_the_statement_expiry_and_activation() {
        let statement = RowDueStatement {
            cell: "cell".into(), pool: "pool".into(), database: [1; 16], writer_epoch: 7,
            table: TableRef::new("public", "seats"), row_key: b"seat".to_vec(),
            purpose: "expire".into(), at_micros: 100_000, fired_at_micros: 110_000,
            event_id: [2; 16], edit_generation: [3; 16], certificate: Some([4; 32]),
        };
        let signer = PoolSigner::new(1, &[5; 32]);
        let ticket = signer.attest(statement.clone(), Timestamp(1)).unwrap();
        let slot = signer.slot();
        assert_eq!(Attestation::verify_at(&ticket, &slot, Timestamp(2)).unwrap().statement, statement);
        assert!(Attestation::verify_at(&ticket, &slot, Timestamp(1 + DUE_TICKET_MICROS)).is_err());
        assert!(Attestation::verify_at(&ticket, &PoolSigner::new(2, &[5; 32]).slot(), Timestamp(2)).is_err());
        assert!(Attestation::verify_at(&ticket, &PoolSigner::new(1, &[6; 32]).slot(), Timestamp(2)).is_err());

        let legacy = br#"{"claims":{"writer_epoch":7},"root_version":1}"#;
        let legacy = Signed::<Attestation<RowDueStatement>>::from_bytes(legacy).unwrap();
        assert!(Attestation::verify_at(&legacy, &slot, Timestamp(2)).is_err());
    }
}
