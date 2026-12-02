use rtdb_types::{
    Result, Timestamp,
    kernel::{Coord, Intake, Src},
};

use crate::log::proto;

#[derive(Clone, Debug, PartialEq)]
pub struct ExternalBatch {
    source: String,
    coordinate: Coord,
    outcome: proto::ResolvedTx,
}

impl ExternalBatch {
    pub fn new(source: String, coordinate: Coord, outcome: proto::ResolvedTx) -> Result<Self> {
        if source.is_empty()
            || outcome.tx_id.is_none()
            || outcome.system_time_micros.is_none()
            || outcome.committed.is_none()
            || outcome.src_msg_id.is_none()
            || outcome
                .external_source_token
                .as_ref()
                .is_none_or(Vec::is_empty)
            || outcome.db_op.is_some()
            || outcome.placed_attempt.is_some()
            || outcome.acceptance_stage.is_some()
            || outcome.placed_slot_terminal.is_some()
            || outcome.placed_direct_admission.is_some()
        {
            return Err(invalid());
        }
        Ok(Self {
            source,
            coordinate,
            outcome,
        })
    }

    pub fn intake(&self) -> Intake {
        Intake {
            src: Src::External(self.source.clone()),
            coord: self.coordinate,
        }
    }

    pub fn into_parts(self) -> (Intake, proto::ResolvedTx) {
        let intake = Intake {
            src: Src::External(self.source),
            coord: self.coordinate,
        };
        (intake, self.outcome)
    }
}

impl From<ExternalBatch> for proto::ExternalIntakeBatch {
    fn from(batch: ExternalBatch) -> Self {
        Self {
            source: Some(batch.source),
            ordered_time: Some(batch.coordinate.t.0),
            ordinal: Some(batch.coordinate.ord),
            outcome: Some(batch.outcome),
        }
    }
}

impl TryFrom<proto::ExternalIntakeBatch> for ExternalBatch {
    type Error = rtdb_types::Anomaly;

    fn try_from(wire: proto::ExternalIntakeBatch) -> Result<Self> {
        let source = wire.source.ok_or_else(invalid)?;
        let t = Timestamp(wire.ordered_time.ok_or_else(invalid)?);
        let ord = wire.ordinal.ok_or_else(invalid)?;
        Self::new(source, Coord { t, ord }, wire.outcome.ok_or_else(invalid)?)
    }
}

fn invalid() -> rtdb_types::Anomaly {
    super::invalid(
        "External intake batch is missing its source, coordinate, or original resume token",
    )
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_types::{Term, TermSequence, kernel::Header};

    use crate::envelope::{
        ReplicaBody,
        chained::{ChainedBody, ChainedReplicaFrame},
    };

    use super::*;

    fn outcome() -> proto::ResolvedTx {
        proto::ResolvedTx {
            tx_id: Some(12),
            system_time_micros: Some(120),
            committed: Some(true),
            src_msg_id: Some(-1),
            external_source_token: Some(b"opaque".to_vec()),
            ..Default::default()
        }
    }

    fn frame(body: ChainedBody) -> ChainedReplicaFrame {
        ChainedReplicaFrame {
            header: Header {
                prev: [7; 32],
                replay_from: None,
            },
            term: Term(2),
            sequence: TermSequence(3),
            body,
        }
    }

    #[test]
    fn envelope_chained_external_intake_preserves_the_original_resume_token_and_coordinate() {
        let coordinate = Coord {
            t: Timestamp(i64::MIN + 21),
            ord: u64::MAX,
        };
        let batch = ExternalBatch::new("pg-slot".into(), coordinate, outcome()).unwrap();
        let body = frame(ChainedBody::External(batch));
        let encoded = body.clone().encode().unwrap();
        let decoded = ChainedReplicaFrame::decode(Bytes::from(encoded)).unwrap();
        assert_eq!(decoded, body);
        let ChainedBody::External(decoded) = decoded.body else {
            panic!("expected a sequenced external intake batch");
        };
        let (intake, original) = decoded.into_parts();
        assert_eq!(
            intake,
            Intake {
                src: Src::External("pg-slot".into()),
                coord: coordinate
            }
        );
        assert_eq!(original, outcome());
    }

    #[test]
    fn envelope_chained_external_intake_refuses_a_detached_or_missing_token() {
        let coordinate = Coord {
            t: Timestamp(10),
            ord: 0,
        };
        let original = outcome();
        assert!(
            frame(ChainedBody::Replica(ReplicaBody::ResolvedTx(
                original.clone()
            )))
            .encode()
            .is_err()
        );
        let mut missing = original;
        missing.external_source_token = None;
        assert!(ExternalBatch::new("pg-slot".into(), coordinate, missing).is_err());
        let missing_coord = proto::ExternalIntakeBatch {
            source: Some("pg-slot".into()),
            outcome: Some(outcome()),
            ordered_time: Some(10),
            ordinal: None,
        };
        assert!(ExternalBatch::try_from(missing_coord).is_err());
    }
}
