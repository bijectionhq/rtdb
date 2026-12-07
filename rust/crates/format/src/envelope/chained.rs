use bytes::{BufMut, Bytes};
use prost::Message;
use {rtdb_value::{error::Result, coord::{Lsn, Version}}, crate::term::{Term, TermSequence}, rtdb_budget::kernel::{RootPublish, Header, Removed}};

use super::{ReplicaBody, ReplicaEnvelope, ReplicaFrame, decoder::replica_coordinates};
use crate::{RTDB_EXTENSION_LOG_HEADER, log::proto};

const PREFIX: [u8; 3] = [RTDB_EXTENSION_LOG_HEADER, 0, 1];
const KERNEL_TAG: u8 = 0;
const DIGEST_LENGTH: usize = 32;
const HEADER_LENGTH: usize = PREFIX.len() + DIGEST_LENGTH + size_of::<u64>();

/// Bounds the complete chained frame before allocating its protobuf table list.
pub fn sketch_drop_encoded_len_bound(tables: usize) -> Option<usize> {
    const VARINT_FIELD: usize = 1 + 10;
    const DROPPED_SKETCHES: usize = (1 + 5) + (1 + size_of::<i64>());
    const RECORD_HEADER: usize = HEADER_LENGTH + 1 + 3 * VARINT_FIELD;
    tables
        .checked_mul(VARINT_FIELD + DROPPED_SKETCHES)?
        .checked_add(RECORD_HEADER)
}

pub(super) fn encode_header(header: Header, output: &mut impl BufMut) -> Result<()> {
    if header.replay_from == Some(Version(0)) {
        return Err(super::invalid(
            "Chained replica publish pointer names the empty prefix",
        ));
    }
    output.put_slice(&PREFIX);
    output.put_slice(&header.prev);
    output.put_u64(header.replay_from.map_or(0, |position| position.0));
    Ok(())
}

/// Reads the chain header without decoding or copying the replica body.
pub fn decode_header(frame: &[u8]) -> Result<(Header, &[u8])> {
    let fields = frame
        .strip_prefix(&PREFIX)
        .ok_or_else(|| super::invalid("Invalid chained replica frame version"))?;
    let (prev, fields) = fields
        .split_first_chunk::<DIGEST_LENGTH>()
        .ok_or_else(|| super::invalid("Chained replica frame is missing its predecessor digest"))?;
    let (replay_from, body) = fields
        .split_first_chunk::<{ size_of::<u64>() }>()
        .ok_or_else(|| super::invalid("Chained replica frame is missing its publish pointer"))?;
    if body.is_empty() {
        return Err(super::invalid("Chained replica frame is missing its body"));
    }
    let pointer = u64::from_be_bytes(*replay_from);
    Ok((
        Header {
            prev: *prev,
            replay_from: (pointer != 0).then_some(Version(pointer)),
        },
        body,
    ))
}

#[derive(Clone, Debug, PartialEq)]
pub enum ChainedBody {
    Replica(ReplicaBody),
    RootPublish(RootPublish),
    Claim([u8; 16]),
    Publication(crate::PublishRecord),
    Removed(Removed),
    External(super::intake::ExternalBatch),
    /// The lowest writer format every record from here on may need; a reader that supports less stops at it.
    FormatFloor {
        version: u32,
    },
    /// Each table's column sketches are dropped here: from this position every replica's catalog holds none of the
    /// sketches it held before, so the writer's next root names no sketch page it cannot read. Never empty.
    SketchesDropped(Vec<crate::catalog::entry::DroppedSketches>),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChainedReplicaFrame {
    pub header: Header,
    pub term: Term,
    pub sequence: TermSequence,
    pub body: ChainedBody,
}

impl ChainedReplicaFrame {
    pub fn matches_replica_selector(&self, selector: super::seal_header::SealCoordinate) -> bool {
        selector.matches_replica(self.term, Some(self.sequence))
    }

    pub fn ordinary_encoded_len(
        term: Term,
        sequence: TermSequence,
        body: &ReplicaBody,
    ) -> Result<usize> {
        HEADER_LENGTH
            .checked_add(ReplicaEnvelope::encoded_body_len(
                term,
                Some(sequence),
                body,
            ))
            .ok_or_else(|| super::invalid("Chained replica frame length overflows"))
    }

    pub fn encode_ordinary(
        header: Header,
        term: Term,
        sequence: TermSequence,
        body: &ReplicaBody,
        output: &mut impl BufMut,
    ) -> Result<()> {
        let (_, sequence) = replica_coordinates(Some(term.0), Some(sequence.0))?;
        let sequence = require_writer_sequence(sequence)?;
        encode_ordinary_body(header, term, sequence, body, output)
    }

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
                require_writer_sequence(Some(sequence))?;
                let length = Self::ordinary_encoded_len(term, sequence, &body)?;
                let mut output = Vec::with_capacity(length);
                encode_ordinary_body(header, term, sequence, &body, &mut output)?;
                return Ok(output);
            }
            ChainedBody::RootPublish(root_publish) => {
                require_writer_sequence(Some(sequence))?;
                Record::RootPublish(root_publish.try_into()?)
            }
            ChainedBody::Claim(nonce) => {
                require_claim_sequence(term, Some(sequence))?;
                Record::ClaimNonce(nonce.to_vec())
            }
            ChainedBody::Publication(publication) => {
                require_writer_sequence(Some(sequence))?;
                Record::Publication((&publication).into())
            }
            ChainedBody::Removed(removed) => {
                require_writer_sequence(Some(sequence))?;
                Record::Removed(removed.into())
            }
            ChainedBody::External(batch) => {
                require_writer_sequence(Some(sequence))?;
                Record::ExternalIntake(batch.into())
            }
            ChainedBody::FormatFloor { version } => {
                require_writer_sequence(Some(sequence))?;
                Record::FormatFloor(proto::FormatFloor {
                    version: Some(version),
                })
            }
            ChainedBody::SketchesDropped(tables) => {
                require_writer_sequence(Some(sequence))?;
                if tables.is_empty() {
                    return Err(super::invalid("A chained sketch drop names no table"));
                }
                Record::SketchesDropped(proto::SketchesDropped {
                    tables: tables.into_iter().map(|table| proto::DroppedSketches {
                        oid: Some(table.oid),
                        through_micros: Some(table.through),
                    }).collect(),
                })
            }
        };
        let record = proto::SequencedKernelRecord {
            term_id: Some(term.0),
            term_seq: Some(sequence.0),
            record: Some(record),
        };
        let mut output = Vec::with_capacity(HEADER_LENGTH + 1 + record.encoded_len());
        encode_header(header, &mut output)?;
        output.push(KERNEL_TAG);
        record
            .encode(&mut output)
            .map_err(|error| super::invalid(error.to_string()))?;
        Ok(output)
    }

    pub fn decode(bytes: Bytes) -> Result<Self> {
        use proto::sequenced_kernel_record::Record;
        let (header, _) = decode_header(&bytes)?;
        let payload = bytes.slice(HEADER_LENGTH..);
        if payload[0] == KERNEL_TAG {
            let frame = proto::SequencedKernelRecord::decode(payload.slice(1..))
                .map_err(|error| super::invalid(error.to_string()))?;
            let (term, sequence) = replica_coordinates(frame.term_id, frame.term_seq)?;
            let (sequence, body) =
                match frame.record {
                    Some(Record::RootPublish(root_publish)) => (
                        require_writer_sequence(sequence)?,
                        ChainedBody::RootPublish(root_publish.try_into()?),
                    ),
                    Some(Record::ClaimNonce(nonce)) => (
                        require_claim_sequence(term, sequence)?,
                        ChainedBody::Claim(nonce.try_into().map_err(|_| {
                            super::invalid("Chained claim has an invalid nonce width")
                        })?),
                    ),
                    Some(Record::Publication(publication)) => (
                        require_writer_sequence(sequence)?,
                        ChainedBody::Publication(publication.try_into()?),
                    ),
                    Some(Record::Removed(removed)) => (
                        require_writer_sequence(sequence)?,
                        ChainedBody::Removed(removed.try_into()?),
                    ),
                    Some(Record::ExternalIntake(batch)) => (
                        require_writer_sequence(sequence)?,
                        ChainedBody::External(batch.try_into()?),
                    ),
                    Some(Record::FormatFloor(floor)) => (
                        require_writer_sequence(sequence)?,
                        ChainedBody::FormatFloor {
                            version: floor.version.ok_or_else(|| {
                                super::invalid("Chained format floor is missing its version")
                            })?,
                        },
                    ),
                    Some(Record::SketchesDropped(dropped)) => (
                        require_writer_sequence(sequence)?,
                        ChainedBody::SketchesDropped(decode_sketch_drops(dropped)?),
                    ),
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
        let sequence = require_writer_sequence(term_sequence)?;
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

fn decode_sketch_drops(dropped: proto::SketchesDropped) -> Result<Vec<crate::catalog::entry::DroppedSketches>> {
    if dropped.tables.is_empty() {
        return Err(super::invalid("A chained sketch drop names no table"));
    }
    dropped.tables.into_iter().map(|table| Ok(crate::catalog::entry::DroppedSketches {
        oid: table.oid.ok_or_else(|| super::invalid("A chained sketch drop is missing a table's oid"))?,
        through: table.through_micros.ok_or_else(|| super::invalid("A chained sketch drop is missing a table's erase time"))?,
    })).collect()
}

fn encode_ordinary_body(
    header: Header,
    term: Term,
    sequence: TermSequence,
    body: &ReplicaBody,
    output: &mut impl BufMut,
) -> Result<()> {
    require_ordinary_body(body)?;
    encode_header(header, output)?;
    ReplicaEnvelope::encode_body(term, Some(sequence), body, output);
    Ok(())
}

fn require_ordinary_body(body: &ReplicaBody) -> Result<()> {
    if matches!(body, ReplicaBody::ResolvedTx(tx) if tx.external_source_token.is_some()) {
        return Err(super::invalid(
            "Chained external outcome requires an intake batch",
        ));
    }
    Ok(())
}

fn require_writer_sequence(sequence: Option<TermSequence>) -> Result<TermSequence> {
    sequence
        .filter(|sequence| sequence.0 > 0)
        .ok_or_else(|| super::invalid("Chained kernel frame requires a writer sequence"))
}

impl TryFrom<RootPublish> for proto::CheckpointPublish {
    type Error = rtdb_value::error::Anomaly;

    fn try_from(root_publish: RootPublish) -> Result<Self> {
        // A root whose frontier is the version of its covered position, every root of a database of one stream, leaves
        // the field out and keeps the bytes it had before frontiers (SHARD-v1 §8, §11 F6).
        let frontier = (root_publish.frontier != Version(root_publish.through.0)).then_some(root_publish.frontier.0);
        Ok(Self {
            frontier,
            through: Some(root_publish.through.0),
            root: Some(root_publish.root.to_vec()),
            codec: Some(root_publish.codec),
            chain: Some(root_publish.chain.to_vec()),
            fold: Some(root_publish.fold.to_vec()),
            t_through: Some(root_publish.t_through.0),
            reader_lease_floor: Some(root_publish.reader_lease_floor.0),
            writer_history_floor: Some(root_publish.writer_history_floor),
        })
    }
}

impl TryFrom<proto::CheckpointPublish> for RootPublish {
    type Error = rtdb_value::error::Anomaly;

    fn try_from(wire: proto::CheckpointPublish) -> Result<Self> {
        let missing = || super::invalid("Checkpoint publication is missing a required field");
        let digest = |bytes: Option<Vec<u8>>| {
            bytes
                .ok_or_else(missing)?
                .try_into()
                .map_err(|_| super::invalid("Checkpoint publication has an invalid digest"))
        };
        let through = wire.through.ok_or_else(missing)?;
        let writer_history_floor = wire.writer_history_floor.ok_or_else(missing)?;
        if writer_history_floor > through {
            return Err(super::invalid("Checkpoint writer history floor exceeds its covered position"));
        }
        // Only a frontier that differs from the covered position is written, so one equal to it is not canonical.
        if wire.frontier == Some(through) {
            return Err(super::invalid("Checkpoint publication repeats its covered position as its frontier"));
        }
        Ok(Self {
            frontier: Version(wire.frontier.unwrap_or(through)),
            through: Lsn(through),
            root: digest(wire.root)?,
            codec: wire.codec.ok_or_else(missing)?,
            chain: digest(wire.chain)?,
            fold: digest(wire.fold)?,
            t_through: rtdb_value::timestamp::Timestamp(wire.t_through.ok_or_else(missing)?),
            reader_lease_floor: rtdb_value::timestamp::Timestamp(wire.reader_lease_floor.ok_or_else(missing)?),
            writer_history_floor,
        })
    }
}

fn require_claim_sequence(term: Term, sequence: Option<TermSequence>) -> Result<TermSequence> {
    sequence
        .filter(|sequence| term.0 > 0 && sequence.0 == 0)
        .ok_or_else(|| super::invalid("Chained claim requires a positive term and sequence zero"))
}

#[cfg(test)]
mod tests {
    use rtdb_budget::kernel::DatabaseId;

    use super::*;
    use crate::envelope::ReplicaEnvelope;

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

    #[test]
    fn a_chained_frame_carrying_the_retired_table_drop_record_is_refused() {
        let mut encoded = Vec::new();
        encode_header(Header { prev: [3; 32], replay_from: None }, &mut encoded).unwrap();
        encoded.push(KERNEL_TAG);
        proto::SequencedKernelRecord { term_id: Some(2), term_seq: Some(1), record: None }
            .encode(&mut encoded).unwrap();
        encoded.extend([0x52, 0x16, 0x0a, 0x0b, 0x0a, 0x06]);
        encoded.extend(b"public");
        encoded.extend([0x12, 0x01, b'x', 0x11]);
        encoded.extend(0_i64.to_le_bytes());
        let refused = ChainedReplicaFrame::decode(Bytes::from(encoded)).unwrap_err();
        assert!(refused.message.as_deref().is_some_and(|message| message.contains("missing its body")), "{refused:?}");
    }

    #[test]
    fn envelope_chained_publication_requires_a_writer_sequence() {
        let output = rtdb_budget::kernel::ObjectRef {
            name: rtdb_budget::kernel::ObjectName {
                database_id: DatabaseId([5; 32]),
                seq: 3,
            },
            digest: [6; 32],
        };
        let publication = crate::PublishRecord::new(
            &rtdb_budget::kernel::Publication {
                table_oid: 7,
                base: rtdb_value::coord::Lsn(12),
                inputs: vec![],
                tail: Some((Version(12), Version(14))),
                outputs: vec![output],
                drop_markers_below: None,
                absorbs_erase: None, horizon: None,
            },
            vec![proto::publication::File {
                data: Some(proto::publication::PhysicalObject { sealed: None,
                    name: Some(output.name.into()),
                    sha256: Some(output.digest.to_vec()),
                    length: Some(32),
                    version: None,
                }),
                trie_key: Some(
                    rtdb_columnar::object_keys::TrieKey::l0(rtdb_value::coord::Version(14))
                        .unwrap()
                        .to_string(),
                ),
                ..Default::default()
            }],
        )
        .unwrap();
        let frame = ChainedReplicaFrame {
            header: Header {
                prev: [7; DIGEST_LENGTH],
                replay_from: Some(Version(9)),
            },
            term: Term(2),
            sequence: TermSequence(1),
            body: ChainedBody::Publication(publication.clone()),
        };
        let encoded = frame.clone().encode().unwrap();
        assert_eq!(
            ChainedReplicaFrame::decode(Bytes::from(encoded)).unwrap(),
            frame
        );
        let mut encoded = Vec::new();
        encode_header(frame.header, &mut encoded).unwrap();
        encoded.push(KERNEL_TAG);
        proto::SequencedKernelRecord {
            term_id: Some(frame.term.0),
            term_seq: Some(0),
            record: Some(proto::sequenced_kernel_record::Record::Publication(
                (&publication).into(),
            )),
        }
        .encode(&mut encoded)
        .unwrap();
        assert!(ChainedReplicaFrame::decode(Bytes::from(encoded)).is_err());
        assert!(
            ChainedReplicaFrame {
                sequence: TermSequence(0),
                ..frame
            }
            .encode()
            .is_err()
        );
    }

    #[test]
    fn envelope_chained_sketch_drop_round_trips_and_names_a_table() {
        let frame = ChainedReplicaFrame {
            header: Header { prev: [7; DIGEST_LENGTH], replay_from: Some(Version(9)) },
            term: Term(2),
            sequence: TermSequence(1),
            body: ChainedBody::SketchesDropped(vec![
                crate::catalog::entry::DroppedSketches { oid: 3, through: 0 },
                crate::catalog::entry::DroppedSketches { oid: 9, through: i64::MAX },
            ]),
        };
        let encoded = frame.clone().encode().unwrap();
        assert_eq!(ChainedReplicaFrame::decode(Bytes::from(encoded)).unwrap(), frame);
        assert!(ChainedReplicaFrame { body: ChainedBody::SketchesDropped(vec![]), ..frame.clone() }.encode().is_err());
        let mut encoded = Vec::new();
        encode_header(frame.header, &mut encoded).unwrap();
        encoded.push(KERNEL_TAG);
        proto::SequencedKernelRecord {
            term_id: Some(frame.term.0),
            term_seq: Some(frame.sequence.0),
            record: Some(proto::sequenced_kernel_record::Record::SketchesDropped(proto::SketchesDropped { tables: vec![] })),
        }
        .encode(&mut encoded)
        .unwrap();
        assert!(ChainedReplicaFrame::decode(Bytes::from(encoded)).is_err(), "an empty drop is refused on read");
    }

    #[test]
    fn envelope_chained_sketch_drop_bounds_the_complete_table_list() {
        let tables: Vec<_> = (u32::MAX - 1499..=u32::MAX)
            .map(|oid| crate::catalog::entry::DroppedSketches { oid, through: i64::MIN })
            .collect();
        let bound = sketch_drop_encoded_len_bound(tables.len()).unwrap();
        let frame = ChainedReplicaFrame {
            header: Header { prev: [7; DIGEST_LENGTH], replay_from: Some(Version(u64::MAX)) },
            term: Term(i64::MAX),
            sequence: TermSequence(i64::MAX),
            body: ChainedBody::SketchesDropped(tables),
        };
        let encoded = frame.encode().unwrap();
        assert!(encoded.capacity() <= bound);
        assert!(sketch_drop_encoded_len_bound(usize::MAX).is_none());
    }

    #[test]
    fn envelope_chained_publication_binds_the_empty_cut_and_all_three_digests() {
        let root_publish = RootPublish {
            frontier: Version(0),
            through: Lsn(0),
            root: [1; DIGEST_LENGTH],
            codec: u64::MAX,
            chain: [4; DIGEST_LENGTH],
            fold: [5; DIGEST_LENGTH],
            t_through: rtdb_value::timestamp::Timestamp(-3),
            reader_lease_floor: rtdb_value::timestamp::Timestamp::MIN,
            writer_history_floor: 0,
        };
        let wire = proto::CheckpointPublish::try_from(root_publish.clone()).unwrap();
        let decoded = proto::CheckpointPublish::decode(wire.encode_to_vec().as_slice()).unwrap();
        assert_eq!(RootPublish::try_from(decoded).unwrap(), root_publish);
        let frame = ChainedReplicaFrame {
            header: Header {
                prev: [7; DIGEST_LENGTH],
                replay_from: Some(Version(1)),
            },
            term: Term(2),
            sequence: TermSequence(3),
            body: ChainedBody::RootPublish(root_publish),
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
        assert!(
            RootPublish::try_from(proto::CheckpointPublish {
                through: None,
                ..wire.clone()
            })
            .is_err()
        );
        assert!(
            RootPublish::try_from(proto::CheckpointPublish {
                t_through: None,
                ..wire.clone()
            })
            .is_err()
        );
        let before_writer_history = proto::CheckpointPublish { writer_history_floor: None, ..wire.clone() };
        assert!(RootPublish::try_from(before_writer_history).is_err());
        let past_through = proto::CheckpointPublish { writer_history_floor: Some(1), ..wire.clone() };
        assert!(RootPublish::try_from(past_through).is_err());
        assert_eq!(wire.frontier, None);
        let repeated = proto::CheckpointPublish { frontier: Some(0), ..wire.clone() };
        assert!(RootPublish::try_from(repeated).is_err());
        let format_114 = proto::CheckpointPublish { reader_lease_floor: None, ..wire.clone() };
        assert!(RootPublish::try_from(proto::CheckpointPublish::decode(format_114.encode_to_vec().as_slice()).unwrap()).is_err());
        assert!(
            RootPublish::try_from(proto::CheckpointPublish {
                chain: Some(vec![0; 31]),
                ..wire
            })
            .is_err()
        );
    }

    #[test]
    fn a_root_of_one_stream_leaves_its_frontier_out_and_a_split_stream_s_root_carries_it() {
        let aligned = RootPublish {
            frontier: Version(9),
            through: Lsn(9),
            root: [1; DIGEST_LENGTH],
            codec: 2,
            chain: [3; DIGEST_LENGTH],
            fold: [4; DIGEST_LENGTH],
            t_through: rtdb_value::timestamp::Timestamp(5),
            reader_lease_floor: rtdb_value::timestamp::Timestamp(1),
            writer_history_floor: 0,
        };
        let wire = proto::CheckpointPublish::try_from(aligned.clone()).unwrap();
        assert_eq!(wire.frontier, None);
        let before_frontiers = proto::CheckpointPublish {
            through: Some(9),
            root: Some(vec![1; DIGEST_LENGTH]),
            codec: Some(2),
            chain: Some(vec![3; DIGEST_LENGTH]),
            fold: Some(vec![4; DIGEST_LENGTH]),
            t_through: Some(5),
            reader_lease_floor: Some(1),
            writer_history_floor: Some(0),
            frontier: None,
        };
        assert_eq!(wire.encode_to_vec(), before_frontiers.encode_to_vec());

        let split = RootPublish { frontier: Version(40), ..aligned };
        let wire = proto::CheckpointPublish::try_from(split.clone()).unwrap();
        assert_eq!(wire.frontier, Some(40));
        let decoded = proto::CheckpointPublish::decode(wire.encode_to_vec().as_slice()).unwrap();
        assert_eq!(RootPublish::try_from(decoded).unwrap(), split);
    }

    #[test]
    fn envelope_chained_header_round_trips_and_old_decoders_refuse_it() {
        let envelope = ReplicaEnvelope {
            term: Term(2),
            term_sequence: Some(TermSequence(3)),
            message: ReplicaBody::NoOp(Default::default()),
        };
        let payload = envelope.encode();
        for replay_from in [None, Some(Version(u64::MAX))] {
            let header = Header {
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
            let length = ChainedReplicaFrame::ordinary_encoded_len(
                frame.term,
                frame.sequence,
                &envelope.message,
            )
            .unwrap();
            let mut out = vec![0x6a];
            ChainedReplicaFrame::encode_ordinary(
                header,
                frame.term,
                frame.sequence,
                &envelope.message,
                &mut out,
            )
            .unwrap();
            assert_eq!(length, out.len() - 1);
            assert_eq!(out[1..], stored);
            assert!(
                ChainedReplicaFrame::encode_ordinary(
                    header,
                    frame.term,
                    TermSequence(0),
                    &envelope.message,
                    &mut out
                )
                .is_err()
            );
            assert_eq!(out[1..], stored);
            let (decoded_header, decoded_body) = decode_header(&stored).unwrap();
            assert_eq!(decoded_header, header);
            assert_eq!(decoded_body, payload);
            assert!(ReplicaEnvelope::decode(&stored).is_err());
            let decoded = ChainedReplicaFrame::decode(Bytes::from(stored)).unwrap();
            assert_eq!(decoded, frame);
        }
    }

    #[test]
    fn envelope_chained_format_floor_round_trips_as_a_writer_record() {
        let floor = ChainedReplicaFrame {
            header: Header {
                prev: [3; DIGEST_LENGTH],
                replay_from: None,
            },
            term: Term(2),
            sequence: TermSequence(1),
            body: ChainedBody::FormatFloor { version: 7 },
        };
        let encoded = floor.clone().encode().unwrap();
        assert_eq!(
            ChainedReplicaFrame::decode(Bytes::from(encoded)).unwrap(),
            floor
        );
        assert!(
            ChainedReplicaFrame {
                sequence: TermSequence(0),
                ..floor
            }
            .encode()
            .is_err(),
            "sequence zero is the claim's"
        );
    }

    #[test]
    fn envelope_chained_format_floor_requires_an_explicit_version() {
        use proto::sequenced_kernel_record::Record;

        let mut encoded = Vec::new();
        encode_header(
            Header {
                prev: [3; DIGEST_LENGTH],
                replay_from: None,
            },
            &mut encoded,
        )
        .unwrap();
        encoded.push(KERNEL_TAG);
        proto::SequencedKernelRecord {
            term_id: Some(2),
            term_seq: Some(1),
            record: Some(Record::FormatFloor(proto::FormatFloor { version: None })),
        }
        .encode(&mut encoded)
        .unwrap();
        assert!(ChainedReplicaFrame::decode(Bytes::from(encoded)).is_err());
    }

    #[test]
    fn envelope_chained_claim_has_its_own_sequence_zero_frame() {
        let header = Header {
            prev: [7; DIGEST_LENGTH],
            replay_from: Some(Version(2)),
        };
        let claim = ChainedReplicaFrame {
            header,
            term: Term(2),
            sequence: TermSequence(0),
            body: ChainedBody::Claim([4; 16]),
        };
        let encoded = claim.clone().encode().unwrap();
        assert_eq!(
            ChainedReplicaFrame::decode(Bytes::from(encoded)).unwrap(),
            claim
        );
        assert!(
            ChainedReplicaFrame {
                sequence: TermSequence(1),
                ..claim.clone()
            }
            .encode()
            .is_err()
        );
        assert!(
            ChainedReplicaFrame {
                term: Term(0),
                ..claim.clone()
            }
            .encode()
            .is_err()
        );
        assert!(
            ChainedReplicaFrame {
                body: ChainedBody::Replica(ReplicaBody::NoOp(Default::default())),
                ..claim
            }
            .encode()
            .is_err()
        );
    }

    #[test]
    fn envelope_chained_header_refuses_every_truncated_prefix() {
        let mut frame = Vec::new();
        let header = Header {
            prev: [0; DIGEST_LENGTH],
            replay_from: None,
        };
        assert!(
            encode_header(
                Header {
                    replay_from: Some(Version(0)),
                    ..header
                },
                &mut frame
            )
            .is_err()
        );
        encode_header(header, &mut frame).unwrap();
        for bytes in 0..=HEADER_LENGTH {
            assert!(decode_header(&frame[..bytes]).is_err());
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
