use rtdb_types::{
    Result, SourcePosition, TableRef, Timestamp,
    kernel::{Incarnation, Op, Pos},
};

use crate::log::proto;

#[derive(Clone, Debug, PartialEq)]
pub enum ControlOp {
    Attach {
        database: proto::AttachDatabase,
        incarnation: Incarnation,
        log: String,
    },
    Detach(proto::DetachDatabase),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ControlBatch {
    outcome: proto::ResolvedTx,
    operation: ControlOp,
}

impl ControlBatch {
    pub fn new(outcome: proto::ResolvedTx, operation: ControlOp) -> Result<Self> {
        if outcome.committed != Some(true)
            || outcome.tx_id.is_none_or(|position| position <= 0)
            || outcome.system_time_micros.is_none()
            || outcome.src_msg_id.is_none_or(|position| position < 0)
            || outcome.error.is_some()
            || outcome.db_op.is_some()
            || outcome.external_source_token.is_some()
            || outcome.placed_attempt.is_some()
            || outcome.acceptance_stage.is_some()
            || outcome.placed_slot_terminal.is_some()
            || outcome.placed_direct_admission.is_some()
            || outcome.search_delta.is_some()
            || outcome.table_data.keys().any(|name| {
                !matches!(
                    name.as_str(),
                    "xt/txs"
                        | "xt/idempotency_receipts"
                        | "xt/bounded_retry_receipts"
                        | "xt/rtdb_replay_keys"
                )
            })
        {
            return Err(super::invalid("Invalid committed database control outcome"));
        }
        let name = match &operation {
            ControlOp::Attach { database, log, .. } => {
                if database.config.is_none() {
                    return Err(super::invalid("Database attachment has no configuration"));
                }
                if log.is_empty() {
                    return Err(super::invalid("Database attachment has no log identity"));
                }
                database.db_name.as_deref()
            }
            ControlOp::Detach(database) => database.db_name.as_deref(),
        };
        if name.unwrap_or_default().is_empty() {
            return Err(super::invalid("Database control has no name"));
        }
        Ok(Self { outcome, operation })
    }

    pub fn operation(&self) -> &ControlOp {
        &self.operation
    }

    pub fn outcome_position(&self) -> Pos {
        Pos(self.outcome.tx_id.expect("validated replica position") as u64)
    }

    pub fn source_position(&self) -> SourcePosition {
        SourcePosition(self.outcome.src_msg_id.expect("validated source position"))
    }

    pub fn system_time(&self) -> Timestamp {
        Timestamp(
            self.outcome
                .system_time_micros
                .expect("validated system time"),
        )
    }

    pub fn history_op<V>(&self) -> Op<V> {
        match &self.operation {
            ControlOp::Attach {
                database,
                incarnation,
                log,
            } => Op::Attach {
                name: database.db_name.clone().expect("checked attach name"),
                incarnation: *incarnation,
                log: log.clone(),
            },
            ControlOp::Detach(database) => Op::Detach {
                name: database.db_name.clone().expect("checked detach name"),
            },
        }
    }

    pub fn into_legacy_effect(self) -> proto::ResolvedTx {
        use proto::resolved_tx::DbOp;
        let Self {
            mut outcome,
            operation,
        } = self;
        outcome.db_op = Some(match operation {
            ControlOp::Attach { database, .. } => DbOp::AttachDatabase(database),
            ControlOp::Detach(database) => DbOp::DetachDatabase(database),
        });
        outcome
    }
}

impl From<ControlBatch> for proto::DefaultControlBatch {
    fn from(batch: ControlBatch) -> Self {
        use proto::default_control_batch::Operation;
        let operation = match batch.operation {
            ControlOp::Attach {
                database,
                incarnation,
                log,
            } => Operation::Attach(proto::AttachControl {
                database: Some(database),
                incarnation: Some(incarnation.0.to_vec()),
                log: Some(log),
            }),
            ControlOp::Detach(database) => Operation::Detach(database),
        };
        Self {
            outcome: Some(batch.outcome),
            operation: Some(operation),
        }
    }
}

impl TryFrom<proto::DefaultControlBatch> for ControlBatch {
    type Error = rtdb_types::Anomaly;

    fn try_from(wire: proto::DefaultControlBatch) -> Result<Self> {
        use proto::default_control_batch::Operation;
        let missing = || super::invalid("Database control is missing a required field");
        let operation = match wire.operation.ok_or_else(missing)? {
            Operation::Attach(attach) => ControlOp::Attach {
                database: attach.database.ok_or_else(missing)?,
                incarnation: Incarnation(
                    attach
                        .incarnation
                        .ok_or_else(missing)?
                        .try_into()
                        .map_err(|_| super::invalid("Invalid database incarnation width"))?,
                ),
                log: attach.log.ok_or_else(missing)?,
            },
            Operation::Detach(database) => ControlOp::Detach(database),
        };
        Self::new(wire.outcome.ok_or_else(missing)?, operation)
    }
}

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
    use crate::envelope::{
        ReplicaBody, ReplicaEnvelope,
        chained::{ChainedBody, ChainedReplicaFrame, encode_header},
    };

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
    fn envelope_chained_db_op_binds_the_effect_and_outcome_in_one_frame() {
        let header = Header {
            prev: [3; 32],
            replay_from: None,
        };
        let outcome = proto::ResolvedTx {
            committed: Some(true),
            tx_id: Some(8),
            src_msg_id: Some(2),
            system_time_micros: Some(100),
            ..Default::default()
        };
        let attachment = proto::AttachDatabase {
            db_name: Some("inventory".into()),
            config: Some(Default::default()),
        };
        let detachment = proto::DetachDatabase {
            db_name: attachment.db_name.clone(),
        };
        for (operation, legacy, expected) in [
            (
                ControlOp::Attach {
                    database: attachment.clone(),
                    incarnation: Incarnation([7; 32]),
                    log: "inventory-epoch-7".into(),
                },
                proto::resolved_tx::DbOp::AttachDatabase(attachment),
                Op::<()>::Attach {
                    name: "inventory".into(),
                    incarnation: Incarnation([7; 32]),
                    log: "inventory-epoch-7".into(),
                },
            ),
            (
                ControlOp::Detach(detachment.clone()),
                proto::resolved_tx::DbOp::DetachDatabase(detachment),
                Op::Detach {
                    name: "inventory".into(),
                },
            ),
        ] {
            let batch = ControlBatch::new(outcome.clone(), operation.clone()).unwrap();
            let frame = ChainedReplicaFrame {
                header,
                term: Term(4),
                sequence: TermSequence(2),
                body: ChainedBody::Control(batch),
            };
            let encoded = frame.clone().encode().unwrap();
            let decoded = ChainedReplicaFrame::decode(Bytes::from(encoded)).unwrap();
            assert_eq!(decoded, frame);
            let ChainedBody::Control(decoded) = decoded.body else {
                panic!("expected database control record");
            };
            assert_eq!(decoded.operation(), &operation);
            assert_eq!(decoded.outcome_position(), Pos(outcome.tx_id.unwrap() as u64));
            assert_eq!(decoded.history_op(), expected);
            let observed = decoded.into_legacy_effect();
            assert_eq!(observed.db_op, Some(legacy));
            assert_eq!(observed.tx_id, outcome.tx_id);
            assert_eq!(observed.src_msg_id, outcome.src_msg_id);
        }
    }

    #[test]
    fn envelope_chained_db_op_refuses_an_attachment_without_its_configuration() {
        let outcome = proto::ResolvedTx {
            committed: Some(true),
            tx_id: Some(8),
            src_msg_id: Some(2),
            system_time_micros: Some(100),
            ..Default::default()
        };
        let database = proto::AttachDatabase {
            db_name: Some("inventory".into()),
            config: None,
        };
        let incarnation = Incarnation([7; 32]);
        let log = "inventory-epoch-7".to_owned();
        assert!(ControlBatch::new(outcome.clone(), ControlOp::Attach {
            database: database.clone(), incarnation, log: log.clone(),
        }).is_err());
        let wire = proto::DefaultControlBatch {
            outcome: Some(outcome),
            operation: Some(proto::default_control_batch::Operation::Attach(proto::AttachControl {
                database: Some(database),
                incarnation: Some(incarnation.0.to_vec()),
                log: Some(log),
            })),
        };
        assert!(ControlBatch::try_from(wire).is_err());
    }

    #[test]
    fn envelope_chained_db_op_requires_a_positive_replica_position_and_source_position() {
        let operation = ControlOp::Detach(proto::DetachDatabase {
            db_name: Some("inventory".into()),
        });
        for (tx_id, src_msg_id) in [
            (None, Some(2)),
            (Some(0), Some(2)),
            (Some(-1), Some(2)),
            (Some(8), None),
            (Some(8), Some(-1)),
        ] {
            let outcome = proto::ResolvedTx {
                committed: Some(true),
                tx_id,
                src_msg_id,
                system_time_micros: Some(100),
                ..Default::default()
            };
            assert!(ControlBatch::new(outcome, operation.clone()).is_err());
        }
    }

    #[test]
    fn envelope_chained_db_op_accepts_receipt_effects_only() {
        let operation = ControlOp::Detach(proto::DetachDatabase {
            db_name: Some("inventory".into()),
        });
        let mut outcome = proto::ResolvedTx {
            committed: Some(true),
            tx_id: Some(8),
            src_msg_id: Some(8),
            system_time_micros: Some(100),
            ..Default::default()
        };
        let receipt = Bytes::from_static(b"receipt payload");
        for table in [
            "xt/txs",
            "xt/idempotency_receipts",
            "xt/bounded_retry_receipts",
            "xt/rtdb_replay_keys",
        ] {
            outcome.table_data.insert(table.into(), receipt.clone());
        }
        assert!(ControlBatch::new(outcome.clone(), operation.clone()).is_ok());
        for table in ["public/inventory", "xt/placed_attempt_outcomes"] {
            let mut mixed = outcome.clone();
            mixed.table_data.insert(table.into(), receipt.clone());
            assert!(ControlBatch::new(mixed, operation.clone()).is_err());
        }
        outcome.search_delta = Some(Bytes::from_static(b"search delta"));
        assert!(ControlBatch::new(outcome, operation).is_err());
    }

    #[test]
    fn envelope_chained_db_op_refuses_an_outcome_with_a_second_effect() {
        let detach = proto::DetachDatabase {
            db_name: Some("inventory".into()),
        };
        let outcome = proto::ResolvedTx {
            committed: Some(true),
            tx_id: Some(8),
            src_msg_id: Some(8),
            system_time_micros: Some(100),
            db_op: Some(proto::resolved_tx::DbOp::DetachDatabase(detach.clone())),
            ..Default::default()
        };
        assert!(ControlBatch::new(outcome.clone(), ControlOp::Detach(detach)).is_err());
        let ordinary = ReplicaEnvelope {
            term: Term(4),
            term_sequence: Some(TermSequence(2)),
            message: ReplicaBody::ResolvedTx(outcome),
        };
        let header = Header {
            prev: [3; 32],
            replay_from: None,
        };
        let mut encoded = Vec::new();
        encode_header(header, &mut encoded).unwrap();
        encoded.extend(ordinary.encode());
        assert!(ChainedReplicaFrame::decode(Bytes::from(encoded)).is_err());
        assert!(
            ChainedReplicaFrame {
                header,
                term: ordinary.term,
                sequence: ordinary.term_sequence.unwrap(),
                body: ChainedBody::Replica(ordinary.message),
            }
            .encode()
            .is_err()
        );
    }
}
