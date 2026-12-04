use rtdb_types::{
    Result, TableRef, Timestamp,
    kernel::Op,
};

use crate::log::proto;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DropTableBatch {
    tables: Vec<TableRef>,
    as_of: Timestamp,
}

impl DropTableBatch {
    pub fn new(tables: Vec<TableRef>, as_of: Timestamp) -> Result<Self> {
        if tables.is_empty()
            || tables
                .iter()
                .any(|name| name.schema.is_empty() || name.table.is_empty())
            || tables.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(super::invalid(
                "Table drops must name distinct, ordered tables",
            ));
        }
        Ok(Self { tables, as_of })
    }

    pub fn tables(&self) -> &[TableRef] {
        &self.tables
    }
    pub fn as_of(&self) -> Timestamp {
        self.as_of
    }

    pub fn encoded_len_bound(&self) -> Option<usize> {
        const FIELD_OVERHEAD: usize = 1 + 10;

        self.tables.iter().try_fold(FIELD_OVERHEAD, |len, table| {
            len.checked_add(3 * FIELD_OVERHEAD)?
                .checked_add(table.schema.len())?
                .checked_add(table.table.len())
        })
    }

    pub fn history_ops<V>(&self) -> Vec<Op<V>> {
        self.tables
            .iter()
            .map(|table| Op::DropTable {
                table: table.clone(),
            })
            .collect()
    }
}

impl From<DropTableBatch> for proto::DropTableBatch {
    fn from(batch: DropTableBatch) -> Self {
        let tables = batch
            .tables
            .into_iter()
            .map(|table| proto::DroppedTable {
                schema: Some(table.schema),
                table: Some(table.table),
            })
            .collect();
        Self {
            tables,
            as_of_micros: Some(batch.as_of.0),
        }
    }
}

impl TryFrom<proto::DropTableBatch> for DropTableBatch {
    type Error = rtdb_types::Anomaly;

    fn try_from(wire: proto::DropTableBatch) -> Result<Self> {
        let missing = || super::invalid("A table drop is missing a required field");
        let tables = wire
            .tables
            .into_iter()
            .map(|table| {
                Ok(TableRef::new(
                    table.schema.ok_or_else(missing)?,
                    table.table.ok_or_else(missing)?,
                ))
            })
            .collect::<Result<_>>()?;
        Self::new(tables, Timestamp(wire.as_of_micros.ok_or_else(missing)?))
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_types::{Term, TermSequence, kernel::Header};

    use super::*;
    use crate::envelope::chained::{ChainedBody, ChainedReplicaFrame, encode_header};

    #[test]
    fn envelope_chained_drop_tables_binds_the_table_identities_and_effective_time() {
        use prost::Message;

        let tables = vec![TableRef::new("public", "x"), TableRef::new("sales", "x")];
        let drop = DropTableBatch::new(tables.clone(), Timestamp(0)).unwrap();
        let frame = ChainedReplicaFrame {
            header: Header {
                prev: [3; 32],
                replay_from: None,
            },
            term: Term(2),
            sequence: TermSequence(1),
            body: ChainedBody::DropTables(drop.clone()),
        };
        let bytes = frame.clone().encode().unwrap();
        assert_eq!(ChainedReplicaFrame::decode(bytes.into()).unwrap(), frame);
        assert_eq!(
            drop.history_ops::<()>(),
            tables
                .iter()
                .cloned()
                .map(|table| Op::DropTable { table })
                .collect::<Vec<_>>()
        );
        let bound = drop.encoded_len_bound().unwrap();
        let mut wire = proto::DropTableBatch::from(drop);
        assert!(wire.encoded_len() <= bound);
        assert_eq!(wire.as_of_micros, Some(0));
        wire.as_of_micros = None;
        assert!(DropTableBatch::try_from(wire).is_err());
        assert!(DropTableBatch::new(tables.into_iter().rev().collect(), Timestamp(0)).is_err());
        assert!(DropTableBatch::new(vec![TableRef::new("public", "x"); 2], Timestamp(0)).is_err());
    }

    #[test]
    fn a_chained_frame_carrying_the_retired_database_control_record_is_refused() {
        use prost::Message;

        let mut encoded = Vec::new();
        encode_header(Header { prev: [3; 32], replay_from: None }, &mut encoded).unwrap();
        encoded.push(0);
        proto::SequencedKernelRecord { term_id: Some(2), term_seq: Some(1), record: None }.encode(&mut encoded).unwrap();
        // Field 4, length-delimited: the retired `control` record that carried ATTACH and DETACH DATABASE.
        encoded.extend([0x22, 0]);
        let refused = ChainedReplicaFrame::decode(Bytes::from(encoded)).unwrap_err();
        assert!(refused.message.as_deref().is_some_and(|message| message.contains("missing its body")), "{refused:?}");
    }
}
