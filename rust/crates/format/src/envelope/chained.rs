use std::{collections::BTreeSet, num::NonZeroU64};

use bytes::{BufMut, Bytes};
use prost::Message;
use rtdb_types::{Result, Term, TermSequence};

use super::{ReplicaBody, ReplicaEnvelope, ReplicaFrame, decoder::replica_coordinates};
use crate::{RTDB_EXTENSION_LOG_HEADER, log::proto};

pub use super::control::{ControlBatch, ControlOp};

const PREFIX: [u8; 3] = [RTDB_EXTENSION_LOG_HEADER, 0, 1];
const KERNEL_TAG: u8 = 0;
const DIGEST_LENGTH: usize = 32;
const HEADER_LENGTH: usize = PREFIX.len() + DIGEST_LENGTH + size_of::<u64>();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReplayHeader {
    pub prev: [u8; DIGEST_LENGTH],
    pub replay_from: Option<NonZeroU64>,
}

impl ReplayHeader {
    pub const ENCODED_LEN: usize = HEADER_LENGTH;

    pub fn encode(self, output: &mut impl BufMut) {
        output.put_slice(&PREFIX);
        output.put_slice(&self.prev);
        output.put_u64(self.replay_from.map_or(0, NonZeroU64::get));
    }

    /// Reads the chain header without decoding or copying the replica body.
    pub fn decode(frame: &[u8]) -> Result<(Self, &[u8])> {
        let fields = frame
            .strip_prefix(&PREFIX)
            .ok_or_else(|| super::invalid("Invalid chained replica frame version"))?;
        let (prev, fields) = fields.split_first_chunk::<DIGEST_LENGTH>().ok_or_else(|| {
            super::invalid("Chained replica frame is missing its predecessor digest")
        })?;
        let (replay_from, body) = fields
            .split_first_chunk::<{ size_of::<u64>() }>()
            .ok_or_else(|| {
                super::invalid("Chained replica frame is missing its announce pointer")
            })?;
        if body.is_empty() {
            return Err(super::invalid("Chained replica frame is missing its body"));
        }
        Ok((
            Self {
                prev: *prev,
                replay_from: NonZeroU64::new(u64::from_be_bytes(*replay_from)),
            },
            body,
        ))
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum ChainedBody {
    Replica(ReplicaBody),
    Announce(CheckpointAnnounce),
    Control(ControlBatch),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChainedReplicaFrame {
    pub header: ReplayHeader,
    pub term: Term,
    pub sequence: TermSequence,
    pub body: ChainedBody,
}

impl ChainedReplicaFrame {
    pub fn encode(self) -> Result<Vec<u8>> {
        let Self {
            header,
            term,
            sequence,
            body,
        } = self;
        let (_, sequence) = replica_coordinates(Some(term.0), Some(sequence.0))?;
        let sequence =
            sequence.ok_or_else(|| super::invalid("Chained replica frame is unsequenced"))?;
        use proto::sequenced_kernel_record::Record;
        let record = match body {
            ChainedBody::Replica(body) => {
                require_ordinary_body(&body)?;
                let length = ReplicaEnvelope::encoded_body_len(term, Some(sequence), &body);
                let mut output = Vec::with_capacity(HEADER_LENGTH + length);
                header.encode(&mut output);
                ReplicaEnvelope::encode_body(term, Some(sequence), &body, &mut output);
                return Ok(output);
            }
            ChainedBody::Announce(announce) => Record::Announce(announce.into()),
            ChainedBody::Control(control) => Record::Control(control.into()),
        };
        require_writer_sequence(Some(sequence))?;
        let record = proto::SequencedKernelRecord {
            term_id: Some(term.0),
            term_seq: Some(sequence.0),
            record: Some(record),
        };
        let mut output = Vec::with_capacity(HEADER_LENGTH + 1 + record.encoded_len());
        header.encode(&mut output);
        output.push(KERNEL_TAG);
        record
            .encode(&mut output)
            .map_err(|error| super::invalid(error.to_string()))?;
        Ok(output)
    }

    pub fn decode(bytes: Bytes) -> Result<Self> {
        use proto::sequenced_kernel_record::Record;
        let (header, _) = ReplayHeader::decode(&bytes)?;
        let payload = bytes.slice(HEADER_LENGTH..);
        if payload[0] == KERNEL_TAG {
            let frame = proto::SequencedKernelRecord::decode(payload.slice(1..))
                .map_err(|error| super::invalid(error.to_string()))?;
            let (term, sequence) = replica_coordinates(frame.term_id, frame.term_seq)?;
            let sequence = require_writer_sequence(sequence)?;
            let body = match frame.record {
                Some(Record::Announce(announce)) => ChainedBody::Announce(announce.try_into()?),
                Some(Record::Control(control)) => ChainedBody::Control(control.try_into()?),
                None => return Err(super::invalid("Chained kernel frame is missing its body")),
            };
            return Ok(Self {
                header,
                term,
                sequence,
                body,
            });
        }
        let ReplicaFrame {
            term,
            term_sequence,
            message,
        } = ReplicaFrame::decode_bytes(payload)?;
        let sequence =
            term_sequence.ok_or_else(|| super::invalid("Chained replica frame is unsequenced"))?;
        let body =
            message.ok_or_else(|| super::invalid("Chained replica frame has an unknown body"))?;
        require_ordinary_body(&body)?;
        Ok(Self {
            header,
            term,
            sequence,
            body: ChainedBody::Replica(body),
        })
    }
}

fn require_ordinary_body(body: &ReplicaBody) -> Result<()> {
    if matches!(body, ReplicaBody::ResolvedTx(tx) if tx.db_op.is_some()) {
        return Err(super::invalid(
            "Chained database operation requires a control batch",
        ));
    }
    Ok(())
}

fn require_writer_sequence(sequence: Option<TermSequence>) -> Result<TermSequence> {
    sequence
        .filter(|sequence| sequence.0 > 0)
        .ok_or_else(|| super::invalid("Chained kernel frame requires a writer sequence"))
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CheckpointAnnounce {
    pub through: u64,
    pub root: [u8; DIGEST_LENGTH],
    pub codec: u64,
    pub keys: BTreeSet<([u8; DIGEST_LENGTH], u64)>,
    pub chain: [u8; DIGEST_LENGTH],
    pub fold: [u8; DIGEST_LENGTH],
}

impl From<CheckpointAnnounce> for proto::CheckpointAnnounce {
    fn from(announce: CheckpointAnnounce) -> Self {
        Self {
            through: Some(announce.through),
            root: Some(announce.root.to_vec()),
            codec: Some(announce.codec),
            keys: announce
                .keys
                .into_iter()
                .map(|(domain, generation)| proto::CheckpointKeyGeneration {
                    domain: Some(domain.to_vec()),
                    generation: Some(generation),
                })
                .collect(),
            chain: Some(announce.chain.to_vec()),
            fold: Some(announce.fold.to_vec()),
        }
    }
}

impl TryFrom<proto::CheckpointAnnounce> for CheckpointAnnounce {
    type Error = rtdb_types::Anomaly;

    fn try_from(wire: proto::CheckpointAnnounce) -> Result<Self> {
        let missing = || super::invalid("Checkpoint announcement is missing a required field");
        let digest = |bytes: Option<Vec<u8>>| {
            bytes
                .ok_or_else(missing)?
                .try_into()
                .map_err(|_| super::invalid("Checkpoint announcement has an invalid digest"))
        };
        let mut keys = BTreeSet::new();
        for key in wire.keys {
            let domain = digest(key.domain)?;
            let generation = key.generation.ok_or_else(missing)?;
            let key = (domain, generation);
            if keys.last().is_some_and(|last| last >= &key) {
                return Err(super::invalid(
                    "Checkpoint announcement keys are not in strict order",
                ));
            }
            keys.insert(key);
        }
        Ok(Self {
            through: wire.through.ok_or_else(missing)?,
            root: digest(wire.root)?,
            codec: wire.codec.ok_or_else(missing)?,
            keys,
            chain: digest(wire.chain)?,
            fold: digest(wire.fold)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envelope::ReplicaEnvelope;

    #[test]
    fn envelope_chained_announcement_binds_the_empty_cut_and_all_three_digests() {
        let announce = CheckpointAnnounce {
            through: 0,
            root: [1; DIGEST_LENGTH],
            codec: u64::MAX,
            keys: BTreeSet::from([([1; DIGEST_LENGTH], 2), ([1; DIGEST_LENGTH], 3)]),
            chain: [4; DIGEST_LENGTH],
            fold: [5; DIGEST_LENGTH],
        };
        let wire = proto::CheckpointAnnounce::from(announce.clone());
        let decoded = proto::CheckpointAnnounce::decode(wire.encode_to_vec().as_slice()).unwrap();
        assert_eq!(CheckpointAnnounce::try_from(decoded).unwrap(), announce);
        let frame = ChainedReplicaFrame {
            header: ReplayHeader {
                prev: [7; DIGEST_LENGTH],
                replay_from: NonZeroU64::new(1),
            },
            term: Term(2),
            sequence: TermSequence(3),
            body: ChainedBody::Announce(announce),
        };
        let encoded = frame.clone().encode().unwrap();
        assert_eq!(
            ChainedReplicaFrame::decode(Bytes::from(encoded)).unwrap(),
            frame
        );
        assert!(
            ChainedReplicaFrame {
                sequence: TermSequence(0),
                ..frame
            }
            .encode()
            .is_err()
        );
        let mut duplicate = wire.clone();
        duplicate.keys.push(wire.keys[1].clone());
        assert!(CheckpointAnnounce::try_from(duplicate).is_err());
        assert!(
            CheckpointAnnounce::try_from(proto::CheckpointAnnounce {
                through: None,
                ..wire.clone()
            })
            .is_err()
        );
        assert!(
            CheckpointAnnounce::try_from(proto::CheckpointAnnounce {
                chain: Some(vec![0; 31]),
                ..wire
            })
            .is_err()
        );
    }

    #[test]
    fn envelope_chained_header_round_trips_and_old_decoders_refuse_it() {
        let envelope = ReplicaEnvelope {
            term: Term(2),
            term_sequence: Some(TermSequence(3)),
            message: ReplicaBody::NoOp(Default::default()),
        };
        let payload = envelope.encode();
        for replay_from in [None, NonZeroU64::new(u64::MAX)] {
            let header = ReplayHeader {
                prev: [0xa5; DIGEST_LENGTH],
                replay_from,
            };
            let frame = ChainedReplicaFrame {
                header,
                term: envelope.term,
                sequence: envelope.term_sequence.unwrap(),
                body: ChainedBody::Replica(envelope.message.clone()),
            };
            let stored = frame.clone().encode().unwrap();
            let (decoded_header, decoded_body) = ReplayHeader::decode(&stored).unwrap();
            assert_eq!(decoded_header, header);
            assert_eq!(decoded_body, payload);
            assert!(ReplicaEnvelope::decode(&stored).is_err());
            let decoded = ChainedReplicaFrame::decode(Bytes::from(stored)).unwrap();
            assert_eq!(decoded, frame);
        }
    }

    #[test]
    fn envelope_chained_header_refuses_every_truncated_prefix() {
        let mut frame = Vec::new();
        ReplayHeader {
            prev: [0; DIGEST_LENGTH],
            replay_from: None,
        }
        .encode(&mut frame);
        for bytes in 0..=ReplayHeader::ENCODED_LEN {
            assert!(ReplayHeader::decode(&frame[..bytes]).is_err());
        }
        let mut unsequenced = frame.clone();
        unsequenced.extend(
            ReplicaEnvelope {
                term: Term(2),
                term_sequence: None,
                message: ReplicaBody::NoOp(Default::default()),
            }
            .encode(),
        );
        assert!(ChainedReplicaFrame::decode(Bytes::from(unsequenced)).is_err());
        frame.push(crate::PROTOBUF_LOG_HEADER);
        assert!(ChainedReplicaFrame::decode(Bytes::from(frame)).is_err());
    }
}
