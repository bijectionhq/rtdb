use rtdb_fold::kafka::TermRecord;
use rtdb_format::envelope::{
    barrier::Barrier,
    chained::{ChainedBody, ChainedReplicaFrame},
};
use rtdb_storage::log::{LogMetadata, StoredLogRecord};
use rtdb_types::{
    Anomaly, Result,
    kernel::{Digest, Pos},
};

pub(super) enum KafkaFrame {
    Entry(ChainedReplicaFrame),
    Barrier(Barrier),
}

pub(super) struct KafkaReplayFrame {
    pub at: Pos,
    pub metadata: LogMetadata,
    pub stored: Digest,
    pub frame: KafkaFrame,
}

impl KafkaReplayFrame {
    pub(super) fn decode(record: StoredLogRecord) -> Result<Self> {
        let metadata = record.record.metadata;
        let at = Pos::from_zero_based_offset(metadata.offset.0).ok_or_else(|| {
            Anomaly::fault(
                "rtdb/journal-regressed",
                "The Kafka replica record has no position",
            )
        })?;
        let frame = match Barrier::decode(&record.record.payload)? {
            Some(barrier) => KafkaFrame::Barrier(barrier),
            None => KafkaFrame::Entry(ChainedReplicaFrame::decode(record.record.payload)?),
        };
        Ok(Self {
            at,
            metadata,
            stored: record.digest,
            frame,
        })
    }

    pub(super) fn term_record(&self) -> TermRecord {
        match &self.frame {
            KafkaFrame::Barrier(barrier) => TermRecord::Barrier {
                term: barrier.term(),
            },
            KafkaFrame::Entry(frame) if matches!(frame.body, ChainedBody::Claim(_)) => {
                TermRecord::Claim { term: frame.term }
            }
            KafkaFrame::Entry(frame) => TermRecord::Sequenced {
                term: frame.term,
                sequence: frame.sequence,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rtdb_format::envelope::ReplicaBody;
    use rtdb_storage::log::{LogOffset, LogRecord};
    use rtdb_types::{Term, TermSequence, Timestamp, kernel::Header};

    use super::*;

    fn record(offset: i64, envelope: Bytes) -> StoredLogRecord {
        StoredLogRecord {
            record: LogRecord::new(
                LogMetadata {
                    offset: LogOffset(offset),
                    timestamp: Timestamp(11),
                },
                envelope,
            ),
            digest: [0x12; 32],
        }
    }

    #[test]
    fn fold_kafka_replay_keeps_barriers_and_claims_distinct() {
        let term = Term(5);
        let header = Header {
            prev: [0x34; 32],
            replay_from: Some(Pos(2)),
        };
        let claim = ChainedReplicaFrame {
            header,
            term,
            sequence: TermSequence(0),
            body: ChainedBody::Claim([0x56; 16]),
        }
        .encode()
        .unwrap();
        let data = ChainedReplicaFrame {
            header,
            term,
            sequence: TermSequence(1),
            body: ChainedBody::Replica(ReplicaBody::NoOp(Default::default())),
        }
        .encode()
        .unwrap();
        let barrier = Barrier::new(term, [2; 16]).unwrap().encode();
        for (offset, payload, term_record) in [
            (5, Bytes::from(claim), TermRecord::Claim { term }),
            (
                6,
                Bytes::copy_from_slice(&barrier),
                TermRecord::Barrier { term },
            ),
            (
                7,
                Bytes::from(data),
                TermRecord::Sequenced {
                    term,
                    sequence: TermSequence(1),
                },
            ),
        ] {
            let frame = KafkaReplayFrame::decode(record(offset, payload)).unwrap();
            assert_eq!(frame.at, Pos(offset as u64 + 1));
            assert_eq!(frame.metadata.offset, LogOffset(offset));
            assert_eq!(frame.metadata.timestamp, Timestamp(11));
            assert_eq!(frame.stored, [0x12; 32]);
            assert_eq!(frame.term_record(), term_record);
        }
        let sentinel = KafkaReplayFrame::decode(record(-1, Bytes::copy_from_slice(&barrier)));
        assert_eq!(sentinel.err().unwrap().code, "rtdb/journal-regressed");
    }
}
