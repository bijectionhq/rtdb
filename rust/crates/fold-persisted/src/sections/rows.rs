use prost::Message;
use rtdb_columnar::object_keys::ObjectId;
use rtdb_format::schema::{Schema, SchemaId};
use rtdb_value::error::{Anomaly, Result};

use crate::{
    proto,
    schemas::{TX_BATCH_ID, TX_BATCH_NAME},
};

/// One resolved transaction batch and its referenced object keys.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TxBatch {
    pub payload: Vec<u8>,
    pub objects: Vec<ObjectId>,
}

impl Schema for TxBatch {
    const NAME: &'static str = TX_BATCH_NAME;
    const ID: SchemaId = TX_BATCH_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::TxBatch {
            payload: Some(self.payload.clone()),
            objects: self.objects.iter().map(ToString::to_string).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::TxBatch::decode(bytes).map_err(|error| invalid(error.to_string()))?.try_into()
    }
}

impl TryFrom<proto::TxBatch> for TxBatch {
    type Error = Anomaly;

    fn try_from(tx: proto::TxBatch) -> Result<Self> {
        let payload = tx.payload.ok_or_else(|| invalid("A transaction batch section requires its payload"))?;
        let objects = tx.objects.iter().map(|key| key.parse()).collect::<Result<_>>()?;
        Ok(Self { payload, objects })
    }
}

fn invalid(message: impl Into<String>) -> Anomaly {
    Anomaly::fault("rtdb.fold-persisted/invalid-section", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_columnar::object_keys::ObjectKind;
    use uuid::Uuid;

    #[test]
    fn tx_batch_section_round_trips_and_refuses_absent_payload_or_malformed_object() {
        let batch = TxBatch {
            payload: vec![2, 4, 8],
            objects: vec![ObjectId {
                database: Uuid::from_u128(7),
                kind: ObjectKind::File,
                epoch: u64::MAX,
                seq: 42,
                digest: [0xab; 32],
            }],
        };
        assert_eq!(TxBatch::try_decode(&batch.encode().unwrap()).unwrap(), batch);
        assert!(TxBatch::try_decode(&proto::TxBatch { payload: None, objects: vec![] }.encode_to_vec()).is_err());
        assert!(TxBatch::try_decode(&proto::TxBatch {
            payload: Some(vec![1]),
            objects: vec!["not-an-object-id".into()],
        }.encode_to_vec()).is_err());
    }
}
