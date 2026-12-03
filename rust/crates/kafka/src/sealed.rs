use std::sync::Arc;

use bytes::Bytes;
use rtdb_columnar::{MemoryBudget, MemoryReservation};
use rtdb_crypt::{
    Context, KeyService, SealedRecord, ServiceGeneration, erased_under_view, open,
    seal_with_service, sealed_service_record_size_bound, stored_frame_digest,
};
use rtdb_format::envelope::{
    ReplicaFrame, ReplicaPeek,
    barrier::Barrier,
    chained::ChainedReplicaFrame,
    lineage::LineageBootstrap,
    seal_header::{SealCoordinate, SealHeader},
};
use rtdb_storage::log::{AuthenticatedFrame, LogMetadata, LogRecord, StoredLogRecord};
use rtdb_types::{Anomaly, Result, Term, TermSequence, kernel::Incarnation};
use zeroize::Zeroizing;

const CLEAR_LENGTH_BYTES: usize = size_of::<u32>();

pub struct KafkaGenerationAuthority {
    pub keys: Arc<dyn KeyService>,
    pub generation: ServiceGeneration,
    /// The broker topic ID recorded by the journal attachment.
    pub original_topic: [u8; 16],
}

pub(crate) struct GenerationSeal {
    authority: KafkaGenerationAuthority,
    stream: [u8; 32],
    replica: bool,
    memory: Arc<MemoryBudget>,
    overhead: usize,
}

impl GenerationSeal {
    pub(crate) fn overhead_for(keys: &dyn KeyService) -> Result<usize> {
        let header = SealHeader::MAX_ENCODED_LEN
            .checked_add(CLEAR_LENGTH_BYTES)
            .ok_or_else(too_large)?;
        let encrypted = sealed_service_record_size_bound(keys, SealHeader::MAX_ENCODED_LEN)
            .ok_or_else(too_large)?;
        header.checked_add(encrypted).ok_or_else(too_large)
    }

    pub(crate) fn new(
        authority: KafkaGenerationAuthority,
        replica: bool,
        memory: Arc<MemoryBudget>,
    ) -> Result<Self> {
        let overhead = Self::overhead_for(authority.keys.as_ref())?;
        let mut identity = b"rtdb/kafka-generation-stream/v1/".to_vec();
        identity.extend_from_slice(&authority.original_topic);
        identity.push(u8::from(replica));
        Ok(Self {
            authority,
            stream: stored_frame_digest(&identity),
            replica,
            memory,
            overhead,
        })
    }

    pub(crate) fn overhead(&self) -> usize {
        self.overhead
    }

    pub(crate) fn payload_len(&self, stored: &[u8]) -> Result<usize> {
        sealed_payload_len(self.stream, stored)
    }

    pub(crate) async fn seal(&self, bytes: Bytes, barrier: bool) -> Result<Bytes> {
        let coordinate = self.coordinate(&bytes, barrier)?;
        let header = SealHeader {
            stream: self.stream,
            coordinate,
        };
        let sealed = seal_kafka_frame(
            self.authority.keys.as_ref(),
            self.authority.generation,
            header,
            &bytes,
            &self.memory,
        )
        .await?;
        Ok(sealed.bytes)
    }

    pub(crate) async fn open(
        &self,
        metadata: LogMetadata,
        stored: &[u8],
    ) -> Result<StoredLogRecord> {
        let opened = open_kafka_frame(
            self.authority.keys.as_ref(),
            self.authority.generation.domain,
            self.stream,
            stored,
            &self.memory,
        )
        .await?;
        if self.replica == matches!(opened.header.coordinate, SealCoordinate::Source { .. }) {
            return Err(invalid_role());
        }
        opened.admit_record(metadata).await
    }

    fn coordinate(&self, bytes: &Bytes, barrier: bool) -> Result<SealCoordinate> {
        if !self.replica {
            return if barrier {
                Err(invalid_role())
            } else {
                Ok(SealCoordinate::Source {
                    admission: uuid::Uuid::new_v4().into_bytes(),
                })
            };
        }
        if let Some(record) = Barrier::decode(bytes)? {
            return if barrier {
                Ok(SealCoordinate::Barrier {
                    term: record.term().0.cast_unsigned(),
                    nonce: record.nonce(),
                })
            } else {
                Err(invalid_role())
            };
        }
        if barrier {
            return Err(invalid_role());
        }
        if LineageBootstrap::decode(bytes)?.is_some() {
            return Ok(SealCoordinate::Lineage);
        }
        if let Some(peek) = ReplicaPeek::read(bytes) {
            return replica_coordinate(peek.term, peek.term_sequence);
        }
        let _decode = self
            .memory
            .reserve(bytes.len().saturating_mul(4).saturating_add(4096))?;
        if rtdb_format::envelope::chained::decode_header(bytes).is_ok() {
            let frame = ChainedReplicaFrame::decode(bytes.clone())?;
            return replica_coordinate(frame.term, Some(frame.sequence));
        }
        let frame = ReplicaFrame::decode_bytes(bytes.clone())?;
        replica_coordinate(frame.term, frame.term_sequence)
    }
}

fn replica_coordinate(term: Term, sequence: Option<TermSequence>) -> Result<SealCoordinate> {
    let term = u64::try_from(term.0).map_err(|_| invalid_role())?;
    let sequence = sequence
        .and_then(|seq| u64::try_from(seq.0).ok())
        .ok_or_else(invalid_role)?;
    Ok(SealCoordinate::Replica { term, sequence })
}

fn invalid_role() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.kafka/sealed-role",
        "The Kafka payload does not match the journal role",
    )
}

pub(crate) struct SealedKafkaFrame {
    bytes: Bytes,
    digest: [u8; 32],
}

impl SealedKafkaFrame {
    pub(crate) fn bytes(&self) -> &Bytes {
        &self.bytes
    }

    pub(crate) fn digest(&self) -> [u8; 32] {
        self.digest
    }
}

pub(crate) async fn seal_kafka_frame(
    keys: &dyn KeyService,
    generation: ServiceGeneration,
    header: SealHeader,
    payload: &[u8],
    memory: &Arc<MemoryBudget>,
) -> Result<SealedKafkaFrame> {
    let prepared = PreparedSeal::new(header, payload, memory, |length| {
        sealed_service_record_size_bound(keys, length)
    })?;
    let sealed = seal_with_service(
        keys,
        generation,
        context(header.coordinate),
        &prepared.input,
    )
    .await?;
    prepared.finish(sealed)
}

struct PreparedSeal {
    input: Zeroizing<Vec<u8>>,
    header_len: usize,
    payload_len: u32,
    allocation: Arc<MemoryReservation>,
    _scratch: Arc<MemoryReservation>,
}

impl PreparedSeal {
    fn new(
        header: SealHeader,
        payload: &[u8],
        memory: &Arc<MemoryBudget>,
        size_bound: impl FnOnce(usize) -> Option<usize>,
    ) -> Result<Self> {
        if payload.is_empty() {
            return Err(Anomaly::incorrect(
                "rtdb.kafka/empty-sealed-frame",
                "A sealed journal frame needs a payload",
            ));
        }
        let payload_len = u32::try_from(payload.len()).map_err(|_| too_large())?;
        let input_len = SealHeader::MAX_ENCODED_LEN
            .checked_add(payload.len())
            .ok_or_else(too_large)?;
        let sealed_bound = size_bound(input_len).ok_or_else(too_large)?;
        let scratch = sealed_bound
            .checked_mul(2)
            .and_then(|ciphertext_and_envelope| ciphertext_and_envelope.checked_add(input_len))
            .ok_or_else(too_large)?;
        let scratch = memory.reserve(scratch)?;
        let allocation = memory.reserve(
            SealHeader::MAX_ENCODED_LEN
                .checked_add(CLEAR_LENGTH_BYTES)
                .ok_or_else(too_large)?
                .checked_add(sealed_bound)
                .ok_or_else(too_large)?,
        )?;
        let mut input = Zeroizing::new(Vec::with_capacity(input_len));
        header.encode(&mut *input);
        let header_len = input.len();
        input.extend_from_slice(payload);
        Ok(Self {
            input,
            header_len,
            payload_len,
            allocation,
            _scratch: scratch,
        })
    }

    fn finish(self, sealed: SealedRecord) -> Result<SealedKafkaFrame> {
        let stored_len = self
            .header_len
            .checked_add(CLEAR_LENGTH_BYTES)
            .ok_or_else(too_large)?
            .checked_add(sealed.as_bytes().len())
            .ok_or_else(too_large)?;
        let mut bytes = Vec::with_capacity(stored_len);
        bytes.extend_from_slice(&self.input[..self.header_len]);
        bytes.extend_from_slice(&self.payload_len.to_be_bytes());
        bytes.extend_from_slice(sealed.as_bytes());
        let digest = stored_frame_digest(&bytes);
        Ok(SealedKafkaFrame {
            bytes: Bytes::from_owner(StoredBytes {
                bytes,
                _allocation: self.allocation,
            }),
            digest,
        })
    }
}

struct StoredBytes {
    bytes: Vec<u8>,
    _allocation: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for StoredBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

pub(crate) struct OpenedKafkaFrame<'a> {
    pub header: SealHeader,
    pub generation: ServiceGeneration,
    pub stored_digest: [u8; 32],
    keys: &'a dyn KeyService,
    payload: ClearPayload,
}

impl OpenedKafkaFrame<'_> {
    pub(crate) async fn admit(self) -> Result<Bytes> {
        if self.keys.destroyed(self.generation).await? {
            return Err(erased_under_view());
        }
        Ok(Bytes::from_owner(self.payload))
    }

    pub(crate) async fn admit_record(self, metadata: LogMetadata) -> Result<StoredLogRecord> {
        let authenticated = Some(AuthenticatedFrame {
            header: self.header,
            generation: self.generation.generation,
        });
        let digest = self.stored_digest;
        let payload = self.admit().await?;
        Ok(StoredLogRecord {
            record: LogRecord::new(metadata, payload),
            digest,
            authenticated,
        })
    }
}

struct ClearPayload {
    bytes: Zeroizing<Vec<u8>>,
    start: usize,
    _allocation: Arc<MemoryReservation>,
}

impl AsRef<[u8]> for ClearPayload {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[self.start..]
    }
}

pub(crate) async fn open_kafka_frame<'a>(
    keys: &'a dyn KeyService,
    domain: Incarnation,
    stream: [u8; 32],
    stored: &[u8],
    memory: &Arc<MemoryBudget>,
) -> Result<OpenedKafkaFrame<'a>> {
    let (header, payload_len, encrypted) = stored_parts(stream, stored)?;
    let allocation = memory.reserve(encrypted.len())?;
    let clear = open(keys, domain, context(header.coordinate), encrypted).await?;
    let payload = header.authenticated_payload(&clear.bytes)?;
    if payload.len() != payload_len {
        return Err(invalid_length());
    }
    let payload_start = clear.bytes.len() - payload.len();
    Ok(OpenedKafkaFrame {
        header,
        generation: clear.generation,
        stored_digest: stored_frame_digest(stored),
        keys,
        payload: ClearPayload {
            bytes: clear.bytes,
            start: payload_start,
            _allocation: allocation,
        },
    })
}

/// Supplies a bounded prepared delivery size before the broker frame is decrypted.
pub(crate) fn sealed_payload_len(stream: [u8; 32], stored: &[u8]) -> Result<usize> {
    stored_parts(stream, stored).map(|(_, length, _)| length)
}

fn stored_parts(stream: [u8; 32], stored: &[u8]) -> Result<(SealHeader, usize, &[u8])> {
    let (header, fields) = SealHeader::decode(stream, stored)?;
    let (length, encrypted) = fields
        .split_first_chunk::<CLEAR_LENGTH_BYTES>()
        .ok_or_else(invalid_length)?;
    let length = u32::from_be_bytes(*length) as usize;
    if length == 0 || length >= encrypted.len() {
        return Err(invalid_length());
    }
    Ok((header, length, encrypted))
}

fn invalid_length() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.kafka/sealed-length",
        "The Kafka seal has an invalid clear payload length",
    )
}

fn context(coordinate: SealCoordinate) -> Context {
    match coordinate {
        SealCoordinate::Source { admission } => Context::SourceAdmission { id: admission },
        SealCoordinate::Replica { term, sequence } => Context::Kafka { term, sequence },
        SealCoordinate::Barrier { term, .. } => Context::Kafka { term, sequence: 0 },
        SealCoordinate::Lineage => Context::Kafka {
            term: 0,
            sequence: 0,
        },
    }
}

fn too_large() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.kafka/sealed-frame-size",
        "Sealed journal frame has no representable provider allocation bound",
    )
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, ops::RangeInclusive};

    use rtdb_crypt::{LocalKeyService, open_in_generation};
    use rtdb_storage::{
        log::LogOffset,
        reclaim::kernel::{
            EdgeSet, Edges, Name, Position, SourcePosition, SourceWatermarks, Src, State,
            erase::CondemnedKey, grant, install, release_allocation,
        },
    };
    use rtdb_types::Timestamp;

    use super::*;

    #[derive(Default)]
    struct EmptyDatabase(BTreeMap<Src, SourcePosition>);

    impl SourceWatermarks for EmptyDatabase {
        fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> {
            None
        }
    }

    impl Edges for EmptyDatabase {
        fn catalog(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }

        fn replica(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }

        fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }

        fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
            Some(&self.0)
        }
    }

    fn condemn(generation: ServiceGeneration) -> CondemnedKey {
        let producer = Incarnation([99; 32]);
        let name = Name::Key(generation);
        let initial = install(&State::new(generation.domain), 1).unwrap();
        let allocated = initial
            .allocate_key(
                initial.require_installed(1).unwrap(),
                producer,
                generation.domain,
                generation.generation,
            )
            .unwrap();
        let released = release_allocation(&allocated, producer, &name).unwrap();
        let (committed, grants) = grant(
            released.require_installed(1).unwrap(),
            &EmptyDatabase::default(),
            &[name],
        );
        CondemnedKey::from_committed(&committed, grants.into_iter().next().unwrap()).unwrap()
    }

    #[tokio::test]
    async fn seal_service_binds_source_and_replica_frames_to_the_full_generation() {
        let keys = LocalKeyService::default();
        let generation = ServiceGeneration {
            domain: Incarnation([3; 32]),
            generation: 1,
        };
        let mut foreign = generation;
        foreign.domain.0[0] ^= 0x80;
        keys.create(generation).await.unwrap();
        keys.create(foreign).await.unwrap();
        let memory = MemoryBudget::new(1 << 20);
        for coordinate in [
            SealCoordinate::Source { admission: [4; 16] },
            SealCoordinate::Replica {
                term: 1,
                sequence: 3,
            },
            SealCoordinate::Barrier {
                term: 1,
                nonce: [5; 16],
            },
            SealCoordinate::Lineage,
        ] {
            let header = SealHeader {
                stream: [2; 32],
                coordinate,
            };
            let frame = seal_kafka_frame(&keys, generation, header, b"record", &memory)
                .await
                .unwrap();
            assert_eq!(frame.digest(), stored_frame_digest(frame.bytes()));
            let (decoded, length, envelope) = stored_parts(header.stream, frame.bytes()).unwrap();
            assert_eq!(decoded, header);
            assert_eq!(length, b"record".len());
            let plaintext = open_in_generation(&keys, generation, context(coordinate), envelope)
                .await
                .unwrap();
            assert_eq!(plaintext.generation, generation);
            assert_eq!(
                decoded.authenticated_payload(&plaintext.bytes).unwrap(),
                b"record"
            );
            assert!(
                open_in_generation(&keys, foreign, context(coordinate), envelope)
                    .await
                    .is_err()
            );
        }
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn seal_generation_journals_bind_the_original_topic_and_the_frame_role() {
        use rtdb_format::envelope::{ReplicaBody, ReplicaEnvelope};

        let keys: Arc<dyn KeyService> = Arc::new(LocalKeyService::default());
        let generation = ServiceGeneration {
            domain: Incarnation([3; 32]),
            generation: 1,
        };
        keys.create(generation).await.unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let open = |topic, replica| {
            GenerationSeal::new(
                KafkaGenerationAuthority {
                    keys: Arc::clone(&keys),
                    generation,
                    original_topic: [topic; 16],
                },
                replica,
                Arc::clone(&memory),
            )
            .unwrap()
        };
        let source = open(6, false);
        let replica = open(6, true);
        let different_source = open(7, false);
        let metadata = LogMetadata {
            offset: LogOffset(0),
            timestamp: Timestamp(42),
        };
        let sealed = source
            .seal(Bytes::from_static(b"source"), false)
            .await
            .unwrap();
        assert_eq!(source.payload_len(&sealed).unwrap(), 6);
        assert_eq!(
            source
                .open(metadata, &sealed)
                .await
                .unwrap()
                .record
                .payload
                .as_ref(),
            b"source"
        );
        assert!(replica.open(metadata, &sealed).await.is_err());
        assert!(different_source.open(metadata, &sealed).await.is_err());

        let record = ReplicaEnvelope {
            term: Term(2),
            term_sequence: Some(TermSequence(0)),
            message: ReplicaBody::NoOp(Default::default()),
        }
        .encode();
        let sealed = replica.seal(record.into(), false).await.unwrap();
        let observed = replica.open(metadata, &sealed).await.unwrap();
        assert_eq!(observed.digest, stored_frame_digest(&sealed));
        assert_eq!(
            observed.authenticated.unwrap().header.coordinate,
            SealCoordinate::Replica {
                term: 2,
                sequence: 0
            }
        );

        let barrier = Bytes::copy_from_slice(&Barrier::new(Term(2), [4; 16]).unwrap().encode());
        assert!(replica.seal(barrier.clone(), false).await.is_err());
        assert!(source.seal(barrier.clone(), true).await.is_err());
        let sealed = replica.seal(barrier, true).await.unwrap();
        let observed = replica.open(metadata, &sealed).await.unwrap();
        assert_eq!(
            observed.authenticated.unwrap().header.coordinate,
            SealCoordinate::Barrier {
                term: 2,
                nonce: [4; 16]
            }
        );
    }

    #[tokio::test]
    async fn seal_checks_the_prepared_delivery_size_against_the_authenticated_payload() {
        let keys = LocalKeyService::default();
        let generation = ServiceGeneration {
            domain: Incarnation([3; 32]),
            generation: 1,
        };
        keys.create(generation).await.unwrap();
        let memory = MemoryBudget::new(1 << 20);
        let header = SealHeader {
            stream: [2; 32],
            coordinate: SealCoordinate::Source { admission: [4; 16] },
        };
        let frame = seal_kafka_frame(&keys, generation, header, b"source", &memory)
            .await
            .unwrap();
        assert_eq!(sealed_payload_len(header.stream, frame.bytes()).unwrap(), 6);
        let (_, fields) = SealHeader::decode(header.stream, frame.bytes()).unwrap();
        let length_start = frame.bytes().len() - fields.len();
        let mut substituted = frame.bytes().to_vec();
        substituted[length_start..length_start + CLEAR_LENGTH_BYTES]
            .copy_from_slice(&7_u32.to_be_bytes());
        assert_eq!(sealed_payload_len(header.stream, &substituted).unwrap(), 7);
        let refused = open_kafka_frame(
            &keys,
            generation.domain,
            header.stream,
            &substituted,
            &memory,
        )
        .await
        .err()
        .unwrap();
        assert_eq!(refused.code, "rtdb.kafka/sealed-length");
    }

    #[tokio::test]
    async fn seal_binds_kafka_replay_to_its_stream_and_authenticated_role() {
        let keys = LocalKeyService::default();
        let memory = MemoryBudget::new(1 << 20);
        let generation = ServiceGeneration {
            domain: Incarnation([17; 32]),
            generation: 2,
        };
        keys.create(generation).await.unwrap();
        let claim = SealHeader {
            stream: [1; 32],
            coordinate: SealCoordinate::Replica {
                term: 2,
                sequence: 0,
            },
        };
        let sealed = seal_kafka_frame(&keys, generation, claim, b"claim", &memory)
            .await
            .unwrap();
        let opened = open_kafka_frame(
            &keys,
            generation.domain,
            claim.stream,
            sealed.bytes(),
            &memory,
        )
        .await
        .unwrap();
        assert_eq!(opened.header, claim);
        assert_eq!(opened.stored_digest, sealed.digest());
        let metadata = LogMetadata {
            offset: LogOffset(4),
            timestamp: Timestamp(19),
        };
        let delivery = opened.admit_record(metadata).await.unwrap();
        assert_eq!(delivery.record.metadata, metadata);
        assert_eq!(delivery.record.payload.as_ref(), b"claim");
        assert_eq!(delivery.digest, sealed.digest());
        assert_eq!(
            delivery.authenticated,
            Some(AuthenticatedFrame {
                header: claim,
                generation: generation.generation,
            }),
        );

        let (_, ciphertext) = SealHeader::decode(claim.stream, sealed.bytes()).unwrap();
        for changed in [
            SealHeader {
                stream: [7; 32],
                ..claim
            },
            SealHeader {
                coordinate: SealCoordinate::Barrier {
                    term: 2,
                    nonce: [4; 16],
                },
                ..claim
            },
        ] {
            let mut transplanted = Vec::new();
            changed.encode(&mut transplanted);
            transplanted.extend_from_slice(ciphertext);
            assert!(
                open_kafka_frame(
                    &keys,
                    generation.domain,
                    changed.stream,
                    &transplanted,
                    &memory
                )
                .await
                .is_err()
            );
        }
    }

    #[tokio::test]
    async fn seal_refuses_releasing_plaintext_after_generation_destruction() {
        let keys = LocalKeyService::default();
        let memory = MemoryBudget::new(1 << 20);
        let generation = ServiceGeneration {
            domain: Incarnation([17; 32]),
            generation: 2,
        };
        keys.create(generation).await.unwrap();
        let header = SealHeader {
            stream: [1; 32],
            coordinate: SealCoordinate::Source { admission: [3; 16] },
        };
        let sealed = seal_kafka_frame(&keys, generation, header, b"source", &memory)
            .await
            .unwrap();
        let opened = open_kafka_frame(
            &keys,
            generation.domain,
            header.stream,
            sealed.bytes(),
            &memory,
        )
        .await
        .unwrap();
        keys.destroy(&condemn(generation)).await.unwrap();
        let error = opened.admit().await.unwrap_err();
        assert_eq!(error.code, "rtdb/erased-under-view");
    }

    #[tokio::test]
    async fn seal_holds_memory_charges_until_the_last_stored_and_clear_clone_drops() {
        let keys = LocalKeyService::default();
        let generation = ServiceGeneration {
            domain: Incarnation([17; 32]),
            generation: 2,
        };
        keys.create(generation).await.unwrap();
        let header = SealHeader {
            stream: [2; 32],
            coordinate: SealCoordinate::Lineage,
        };
        let too_small = MemoryBudget::new(1);
        assert!(
            seal_kafka_frame(&keys, generation, header, b"payload", &too_small)
                .await
                .is_err()
        );
        assert_eq!(too_small.used_bytes(), 0);

        let memory = MemoryBudget::new(1 << 20);
        let sealed = seal_kafka_frame(&keys, generation, header, b"payload", &memory)
            .await
            .unwrap();
        let before_open = memory.used_bytes();
        assert!(before_open >= sealed.bytes().len());
        let stored = sealed.bytes().clone();
        drop(sealed);
        assert_eq!(memory.used_bytes(), before_open);
        assert!(
            open_kafka_frame(&keys, generation.domain, header.stream, &stored, &too_small)
                .await
                .is_err()
        );
        assert_eq!(too_small.used_bytes(), 0);
        let opened = open_kafka_frame(&keys, generation.domain, header.stream, &stored, &memory)
            .await
            .unwrap();
        let clear = opened.admit().await.unwrap();
        assert_eq!(clear.as_ref(), b"payload");
        let clone = clear.clone();
        drop(clear);
        assert!(memory.used_bytes() > before_open);
        drop(stored);
        assert!(memory.used_bytes() > 0);
        drop(clone);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[tokio::test]
    async fn seal_separates_lineage_from_a_term_zero_barrier() {
        let keys = LocalKeyService::default();
        let memory = MemoryBudget::new(1 << 20);
        let generation = ServiceGeneration {
            domain: Incarnation([17; 32]),
            generation: 2,
        };
        keys.create(generation).await.unwrap();
        let lineage = SealHeader {
            stream: [2; 32],
            coordinate: SealCoordinate::Lineage,
        };
        let sealed = seal_kafka_frame(&keys, generation, lineage, b"lineage", &memory)
            .await
            .unwrap();
        let (_, ciphertext) = SealHeader::decode(lineage.stream, sealed.bytes()).unwrap();
        let barrier = SealHeader {
            coordinate: SealCoordinate::Barrier {
                term: 0,
                nonce: [1; 16],
            },
            ..lineage
        };
        let mut transplanted = Vec::new();
        barrier.encode(&mut transplanted);
        transplanted.extend_from_slice(ciphertext);
        assert!(
            open_kafka_frame(
                &keys,
                generation.domain,
                lineage.stream,
                &transplanted,
                &memory
            )
            .await
            .is_err()
        );
        let opened = open_kafka_frame(
            &keys,
            generation.domain,
            lineage.stream,
            sealed.bytes(),
            &memory,
        )
        .await
        .unwrap();
        assert_eq!(opened.admit().await.unwrap().as_ref(), b"lineage");
    }
}
