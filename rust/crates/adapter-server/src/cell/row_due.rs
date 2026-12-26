#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ticket_step;

use rtdb_crypto::cbor::{Reader, Writer};
use rtdb_crypto::signed::SigningDomain;
use rtdb_trust::capability::Attestable;
use rtdb_value::id::TableRef;
use ticket_step::{Firing, read_firing, ticket_width, write_firing};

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

    fn encode_cbor(&self) -> Vec<u8> {
        let (width, times, ids, certificate) = write_firing(Firing {
            at_micros: self.at_micros, fired_at_micros: self.fired_at_micros,
            event_id: self.event_id, edit_generation: self.edit_generation, certificate: self.certificate,
        });
        let mut buffer = Writer::new();
        buffer.array(width).str(&self.cell).str(&self.pool).bytes(&self.database).u64(self.writer_epoch)
            .str(&self.table.schema).str(&self.table.table).bytes(&self.row_key).str(&self.purpose)
            .i64(times.0).i64(times.1).bytes(&ids.0).bytes(&ids.1);
        match &certificate {
            Some(certificate) => buffer.bytes(certificate),
            None => buffer.null(),
        };
        buffer.finish()
    }

    fn decode_cbor(bytes: &[u8]) -> Option<Self> {
        let mut decoder = Reader::new(bytes);
        if !ticket_width(decoder.array()?) {
            return None;
        }
        let cell = decoder.str()?.to_owned();
        let pool = decoder.str()?.to_owned();
        let database = decoder.bytes()?.try_into().ok()?;
        let writer_epoch = decoder.u64()?;
        let table = TableRef::new(decoder.str()?, decoder.str()?);
        let row_key = decoder.bytes()?.to_vec();
        let purpose = decoder.str()?.to_owned();
        let times = (decoder.i64()?, decoder.i64()?);
        let ids = (decoder.bytes()?.try_into().ok()?, decoder.bytes()?.try_into().ok()?);
        let certificate = if decoder.absent()? {
            None
        } else {
            Some(decoder.bytes()?.try_into().ok()?)
        };
        let Firing { at_micros, fired_at_micros, event_id, edit_generation, certificate } =
            read_firing(times, ids, certificate, decoder.finished())?;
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
    fn a_firing_has_exactly_thirteen_items_and_consumes_the_entire_statement() {
        for certificate in [None, Some([0; 32]), Some([5; 32])] {
            let statement = RowDueStatement {
                cell: "c".into(), pool: "p".into(), database: [1; 16], writer_epoch: u64::MAX,
                table: TableRef::new("s", "t"), row_key: vec![0, 255], purpose: "expire".into(),
                at_micros: i64::MIN, fired_at_micros: i64::MAX,
                event_id: [2; 16], edit_generation: [3; 16], certificate,
            };
            let mut bytes = statement.encode_cbor();
            assert_eq!(bytes[0], 0x8d);
            assert_eq!(RowDueStatement::decode_cbor(&bytes), Some(statement));
            assert!(RowDueStatement::decode_cbor(&bytes[..bytes.len() - 1]).is_none());
            bytes.push(0xf6);
            assert!(RowDueStatement::decode_cbor(&bytes).is_none());
            bytes.truncate(bytes.len() - 1);
            for wrong in [0x8c, 0x8e] {
                bytes[0] = wrong;
                assert!(RowDueStatement::decode_cbor(&bytes).is_none());
            }
        }
    }

    #[test]
    fn a_short_certificate_is_not_an_absent_certificate() {
        let mut bytes = Writer::new();
        bytes.array(13).str("c").str("p").bytes(&[1; 16]).u64(1)
            .str("s").str("t").bytes(&[2]).str("expire")
            .i64(3).i64(4).bytes(&[5; 16]).bytes(&[6; 16]).bytes(&[7; 31]);
        assert!(RowDueStatement::decode_cbor(&bytes.finish()).is_none());
    }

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
