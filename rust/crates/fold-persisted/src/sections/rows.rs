#[path = "rows_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rows_step;

use prost::Message;
use rtdb_format_keys::table_keys::ObjectId;
use rtdb_storage_encoding::schema::{Schema, SchemaId};
use rtdb_value::error::{Anomaly, Result};

use crate::{
    proto,
    schemas::{TX_BATCH_ID, TX_BATCH_NAME},
};

/// The outcome contract and its ordered references to persisted objects.
#[derive(Clone, Debug, PartialEq)]
pub struct TxBatch {
    pub record: rtdb_tx_contract::proto::TransactionRecord,
    pub objects: Vec<ObjectId>,
}

impl Schema for TxBatch {
    const NAME: &'static str = TX_BATCH_NAME;
    const ID: SchemaId = TX_BATCH_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::TxBatch {
            record: Some(self.record.clone()),
            objects: self.objects.iter().map(ToString::to_string).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let batch = proto::TxBatch::decode(bytes).map_err(|error| invalid(error.to_string()))?;
        if batch.encode_to_vec() != bytes {
            return Err(invalid("A transaction batch must use the canonical record encoding"));
        }
        batch.try_into()
    }
}

impl TryFrom<proto::TxBatch> for TxBatch {
    type Error = Anomaly;

    fn try_from(tx: proto::TxBatch) -> Result<Self> {
        let (record, names) = rows_step::batch_fields(tx.record, tx.objects)
            .map_err(|rows_step::MissingRecord| invalid("A transaction batch section requires its record"))?;
        let objects = names.iter().map(|key| key.parse()).collect::<Result<_>>()?;
        Ok(Self { record, objects })
    }
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SECTION, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format_keys::table_keys::ObjectKind;
    use uuid::Uuid;

    #[test]
    fn an_empty_record_keeps_its_ordered_references_and_both_group_tags_are_refused() {
        let object = |seq| ObjectId {
            database: Uuid::from_u128(7), kind: ObjectKind::File, epoch: 1, seq, digest: [0xab; 32],
        };
        let batch = TxBatch { record: Default::default(), objects: vec![object(8), object(2), object(8)] };
        assert_eq!(TxBatch::try_decode(&batch.encode().unwrap()).unwrap(), batch);
        for tag in [0x0b, 0x0c] {
            assert!(TxBatch::try_decode(&[0x1a, 1, tag]).is_err());
        }
    }

    #[test]
    fn tx_batch_section_round_trips_and_refuses_absent_record_or_malformed_object() {
        let record = rtdb_tx_contract::proto::TransactionRecord {
            fingerprint: Some(vec![7]), admitted_at: Some(15), ..Default::default()
        };
        let batch = TxBatch {
            record: record.clone(),
            objects: vec![ObjectId {
                database: Uuid::from_u128(7),
                kind: ObjectKind::File,
                epoch: u64::MAX,
                seq: 42,
                digest: [0xab; 32],
            }],
        };
        assert_eq!(TxBatch::try_decode(&batch.encode().unwrap()).unwrap(), batch);
        assert!(TxBatch::try_decode(&proto::TxBatch { record: None, objects: vec![] }.encode_to_vec()).is_err());
        assert!(TxBatch::try_decode(&proto::TxBatch {
            record: Some(record),
            objects: vec!["not-an-object-id".into()],
        }.encode_to_vec()).is_err());
    }

    #[test]
    fn rejects_a_truncated_field_an_unknown_field_and_duplicate_fingerprints() {
        for bytes in [&[0x1a, 3, 0x0a, 5, 1][..], &[0x1a, 2, 0x40, 0], &[0x1a, 4, 0x0a, 0, 0x0a, 0]] {
            assert!(TxBatch::try_decode(bytes).is_err());
        }
    }

    #[test]
    fn former_publication_batch_ids_are_refused_before_decoding() -> Result<()> {
        use rtdb_storage_encoding::schema::Framed;

        let batch = TxBatch { record: Default::default(), objects: Vec::new() };
        let current = Framed::encode(&batch)?;
        assert_eq!(current.decode::<TxBatch>()?, batch);
        for id in [
            SchemaId([
                0xf0, 0xdd, 0xab, 0xf9, 0xa9, 0x35, 0xdb, 0xfb, 0xcb, 0x04, 0x11, 0xc0, 0x6e, 0x69, 0xd9, 0xe4,
                0x2b, 0xcc, 0xcc, 0xa2, 0xa1, 0xca, 0x0b, 0xb6, 0xe4, 0xd7, 0x2c, 0x3c, 0x64, 0x69, 0x88, 0xc9,
            ]), // ed9563dc40
            SchemaId([
                0xa7, 0x14, 0x6d, 0x1c, 0xeb, 0xd8, 0xed, 0x77, 0x29, 0xdf, 0x92, 0x1b, 0x14, 0x00, 0x4d, 0x78,
                0x56, 0x70, 0x09, 0x36, 0xee, 0x2e, 0xc2, 0x6e, 0x46, 0xea, 0x16, 0xb1, 0xa2, 0xfa, 0x27, 0x23,
            ]), // c4023278d4
            SchemaId([
                0xa8, 0xa8, 0x2a, 0x91, 0xfc, 0xe5, 0xc4, 0xe6, 0xd8, 0x35, 0xc7, 0x15, 0x91, 0x91, 0xf4, 0xac,
                0x28, 0x11, 0x3e, 0xe5, 0x4f, 0xd7, 0x1b, 0xd1, 0x0f, 0xaa, 0x2e, 0x04, 0xb7, 0xf9, 0xb1, 0x7c,
            ]), // 52a515ed3f
            SchemaId([
                0x17, 0xbd, 0x17, 0x40, 0xc9, 0xb7, 0x8d, 0x40, 0x86, 0x5a, 0xa0, 0xa9, 0x4c, 0x08, 0x31, 0xec,
                0xea, 0x91, 0x41, 0x7d, 0xdb, 0xd8, 0xb1, 0xb6, 0xb9, 0x27, 0xb7, 0x9c, 0x7a, 0x1d, 0xc9, 0x2a,
            ]), // 91d5aea321
            SchemaId([
                0xc9, 0x93, 0x39, 0x26, 0xbb, 0x85, 0xfa, 0x3f, 0x54, 0x5c, 0xbb, 0xd3, 0x13, 0x2c, 0x2d, 0x85,
                0xb8, 0x90, 0xdf, 0x5e, 0xeb, 0xc1, 0xb2, 0x60, 0xc8, 0x2c, 0xaf, 0xa2, 0x53, 0xa3, 0x5d, 0xeb,
            ]), // 192fcf9e17
            SchemaId([
                0xb9, 0x2e, 0x7e, 0x24, 0x2c, 0x48, 0xcb, 0x59, 0xd7, 0x76, 0xce, 0x40, 0xe0, 0x49, 0x55, 0x42,
                0xb4, 0x03, 0x4f, 0x18, 0xda, 0x33, 0x40, 0xe0, 0x84, 0x96, 0x67, 0xb4, 0x23, 0x0d, 0xaa, 0xbb,
            ]), // CU1 adoption before lineage attachment
        ] {
            let frame = Framed::from_parts(TxBatch::NAME.to_owned(), id, current.bytes().to_vec());
            assert_eq!(frame.decode::<TxBatch>().unwrap_err().code, rtdb_value::errors::BEHIND_SCHEMA);
        }
        Ok(())
    }
}
