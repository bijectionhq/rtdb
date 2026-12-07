use prost::Message;
use {rtdb_value::{error::Result, timestamp::Timestamp, coord::Version}, rtdb_budget::kernel::{Coord, Intake, Src}};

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
            || outcome.tx_id.is_none_or(|position| position <= 0)
            || outcome.system_time_micros.is_none()
            || outcome.committed.is_none()
            || outcome.src_msg_id.is_none()
            || outcome
                .external_source_token
                .as_ref()
                .is_none_or(Vec::is_empty)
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

    pub fn outcome_position(&self) -> Version {
        Version(self.outcome.tx_id.expect("validated replica position") as u64)
    }

    pub fn system_time(&self) -> Timestamp {
        Timestamp(
            self.outcome
                .system_time_micros
                .expect("validated system time"),
        )
    }

    pub fn intake(&self) -> Intake {
        Intake {
            src: Src::External(self.source.clone()),
            coord: self.coordinate,
        }
    }

    pub fn resume(&self) -> ExternalResume {
        ExternalResume {
            source: self.source.clone(),
            coordinate: self.coordinate,
            token: self
                .outcome
                .external_source_token
                .clone()
                .expect("validated resume token"),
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
    type Error = rtdb_value::error::Anomaly;

    fn try_from(wire: proto::ExternalIntakeBatch) -> Result<Self> {
        let source = wire.source.ok_or_else(invalid)?;
        let t = Timestamp(wire.ordered_time.ok_or_else(invalid)?);
        let ord = wire.ordinal.ok_or_else(invalid)?;
        Self::new(source, Coord { t, ord }, wire.outcome.ok_or_else(invalid)?)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExternalResume {
    source: String,
    coordinate: Coord,
    token: Vec<u8>,
}

impl ExternalResume {
    pub fn new(source: String, coordinate: Coord, token: Vec<u8>) -> Result<Self> {
        if source.is_empty() || token.is_empty() {
            return Err(invalid());
        }
        Ok(Self {
            source,
            coordinate,
            token,
        })
    }

    pub fn source(&self) -> &str {
        &self.source
    }

    pub fn coordinate(&self) -> Coord {
        self.coordinate
    }

    pub fn token(&self) -> &[u8] {
        &self.token
    }
}

#[derive(Debug, Default, Eq, PartialEq)]
pub struct ExternalResumeCheckpoint(Vec<ExternalResume>);

impl ExternalResumeCheckpoint {
    pub fn new(entries: Vec<ExternalResume>) -> Result<Self> {
        if entries
            .windows(2)
            .any(|pair| pair[0].source() >= pair[1].source())
        {
            return Err(super::invalid(
                "External resume checkpoint sources must be strictly ordered",
            ));
        }
        Ok(Self(entries))
    }

    pub fn into_entries(self) -> Vec<ExternalResume> {
        self.0
    }

    pub fn encode(self) -> Vec<u8> {
        proto::ExternalResumeCheckpoint {
            entries: self
                .0
                .into_iter()
                .map(|resume| proto::ExternalResumeEntry {
                    source: Some(resume.source),
                    ordered_time: Some(resume.coordinate.t.0),
                    ordinal: Some(resume.coordinate.ord),
                    token: Some(resume.token),
                })
                .collect(),
        }
        .encode_to_vec()
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::ExternalResumeCheckpoint::decode(bytes)
            .map_err(|_| super::invalid("Invalid external resume checkpoint"))?;
        let entries = wire
            .entries
            .into_iter()
            .map(|entry| {
                let source = entry.source.ok_or_else(invalid)?;
                let t = Timestamp(entry.ordered_time.ok_or_else(invalid)?);
                let ord = entry.ordinal.ok_or_else(invalid)?;
                ExternalResume::new(source, Coord { t, ord }, entry.token.ok_or_else(invalid)?)
            })
            .collect::<Result<Vec<_>>>()?;
        Self::new(entries)
    }
}

fn invalid() -> rtdb_value::error::Anomaly {
    super::invalid(
        "External intake batch is missing its source, coordinate, or original resume token",
    )
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use {crate::term::{Term, TermSequence}, rtdb_budget::kernel::Header};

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
        assert_eq!(decoded.outcome_position(), Version(12));
        assert_eq!(decoded.system_time(), Timestamp(120));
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

    #[test]
    fn envelope_chained_external_intake_requires_a_positive_replica_outcome_position() {
        let coordinate = Coord {
            t: Timestamp(10),
            ord: 0,
        };
        for tx_id in [None, Some(-1), Some(0)] {
            let invalid = proto::ResolvedTx { tx_id, ..outcome() };
            assert!(ExternalBatch::new("pg-slot".into(), coordinate, invalid).is_err());
        }
        let original = ExternalBatch::new("pg-slot".into(), coordinate, outcome()).unwrap();
        let mut wire = proto::ExternalIntakeBatch::from(original);
        wire.outcome.as_mut().unwrap().tx_id = Some(0);
        assert!(ExternalBatch::try_from(wire).is_err());
    }

    #[test]
    fn external_resume_checkpoint_preserves_exact_source_tokens_and_coordinate_extremes() {
        let rows = vec![
            ExternalResume::new(
                "pg-a".into(),
                Coord {
                    t: Timestamp(i64::MIN),
                    ord: u64::MAX,
                },
                vec![255, 0, 7],
            )
            .unwrap(),
            ExternalResume::new(
                "pg-b".into(),
                Coord {
                    t: Timestamp(0),
                    ord: 0,
                },
                vec![0],
            )
            .unwrap(),
        ];
        let bytes = ExternalResumeCheckpoint::new(rows.clone())
            .unwrap()
            .encode();
        let restored = ExternalResumeCheckpoint::decode(&bytes).unwrap();
        assert_eq!(restored.into_entries(), rows);
        assert_eq!(ExternalResumeCheckpoint::new(rows).unwrap().encode(), bytes);
    }

    #[test]
    fn external_resume_checkpoint_rejects_duplicate_out_of_order_and_incomplete_entries() {
        let entry = |source: &str| proto::ExternalResumeEntry {
            source: Some(source.into()),
            ordered_time: Some(0),
            ordinal: Some(0),
            token: Some(vec![1]),
        };
        for entries in [
            vec![entry("pg-a"), entry("pg-a")],
            vec![entry("pg-b"), entry("pg-a")],
            vec![proto::ExternalResumeEntry {
                ordinal: None,
                ..entry("pg-a")
            }],
            vec![proto::ExternalResumeEntry {
                token: Some(Vec::new()),
                ..entry("pg-a")
            }],
        ] {
            let invalid = proto::ExternalResumeCheckpoint { entries }.encode_to_vec();
            assert!(ExternalResumeCheckpoint::decode(&invalid).is_err());
        }
    }
}
