use bytes::Bytes;
use rtdb_crypt::{Context, Generation, Kms, open, seal_record, stored_frame_digest};
use rtdb_format::envelope::seal_header::{SealCoordinate, SealHeader};
use rtdb_storage::log::{AuthenticatedFrame, LogMetadata, LogRecord, StoredLogRecord};
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;
use zeroize::Zeroizing;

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
    kms: &dyn Kms,
    generation: Generation,
    header: SealHeader,
    payload: &[u8],
) -> Result<SealedKafkaFrame> {
    if payload.is_empty() {
        return Err(Anomaly::incorrect(
            "rtdb.kafka/empty-sealed-frame",
            "A sealed journal frame needs a payload",
        ));
    }
    let input_len = SealHeader::MAX_ENCODED_LEN
        .checked_add(payload.len())
        .ok_or_else(too_large)?;
    let mut input = Zeroizing::new(Vec::with_capacity(input_len));
    header.encode(&mut *input);
    let header_len = input.len();
    input.extend_from_slice(payload);
    let sealed = seal_record(kms, generation, context(header.coordinate), &input).await?;
    let stored_len = header_len
        .checked_add(sealed.as_bytes().len())
        .ok_or_else(too_large)?;
    let mut bytes = Vec::with_capacity(stored_len);
    bytes.extend_from_slice(&input[..header_len]);
    bytes.extend_from_slice(sealed.as_bytes());
    let digest = stored_frame_digest(&bytes);
    Ok(SealedKafkaFrame {
        bytes: Bytes::from(bytes),
        digest,
    })
}

pub(crate) struct OpenedKafkaFrame<'a> {
    pub header: SealHeader,
    pub generation: Generation,
    pub stored_digest: [u8; 32],
    kms: &'a dyn Kms,
    payload: ClearPayload,
}

impl OpenedKafkaFrame<'_> {
    pub(crate) async fn admit(self) -> Result<Bytes> {
        self.kms.check_readable(self.generation).await?;
        Ok(Bytes::from_owner(self.payload))
    }

    pub(crate) async fn admit_record(self, metadata: LogMetadata) -> Result<StoredLogRecord> {
        let authenticated = Some(AuthenticatedFrame {
            header: self.header,
            generation: self.generation.number,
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
}

impl AsRef<[u8]> for ClearPayload {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[self.start..]
    }
}

pub(crate) async fn open_kafka_frame<'a>(
    kms: &'a dyn Kms,
    database: Uuid,
    stream: [u8; 32],
    stored: &[u8],
) -> Result<OpenedKafkaFrame<'a>> {
    let (header, encrypted) = SealHeader::decode(stream, stored)?;
    let clear = open(kms, database, context(header.coordinate), encrypted).await?;
    let payload = header.authenticated_payload(&clear.bytes)?;
    let payload_start = clear.bytes.len() - payload.len();
    Ok(OpenedKafkaFrame {
        header,
        generation: clear.generation,
        stored_digest: stored_frame_digest(stored),
        kms,
        payload: ClearPayload {
            bytes: clear.bytes,
            start: payload_start,
        },
    })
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
        "Sealed journal frame size exceeds the allocation range",
    )
}

#[cfg(test)]
mod tests {
    use rtdb_crypt::LocalKms;
    use rtdb_storage::log::LogOffset;
    use rtdb_types::Timestamp;

    use super::*;

    #[tokio::test]
    async fn seal_binds_kafka_replay_to_its_stream_and_authenticated_role() {
        let kms = LocalKms::new(|| 0);
        let generation = Generation {
            database: Uuid::from_u128(17),
            number: 2,
        };
        kms.create(generation).await.unwrap();
        let claim = SealHeader {
            stream: [1; 32],
            coordinate: SealCoordinate::Replica {
                term: 2,
                sequence: 0,
            },
        };
        let sealed = seal_kafka_frame(&kms, generation, claim, b"claim")
            .await
            .unwrap();
        let opened = open_kafka_frame(&kms, generation.database, claim.stream, sealed.bytes())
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
                generation: generation.number,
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
                open_kafka_frame(&kms, generation.database, changed.stream, &transplanted)
                    .await
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn seal_refuses_releasing_plaintext_after_the_generation_deadline() {
        use std::sync::{
            Arc,
            atomic::{AtomicI64, Ordering},
        };

        let clock = Arc::new(AtomicI64::new(0));
        let now = Arc::clone(&clock);
        let kms = LocalKms::new(move || now.load(Ordering::Acquire));
        let generation = Generation {
            database: Uuid::from_u128(17),
            number: 2,
        };
        kms.create(generation).await.unwrap();
        let header = SealHeader {
            stream: [1; 32],
            coordinate: SealCoordinate::Source { admission: [3; 16] },
        };
        let sealed = seal_kafka_frame(&kms, generation, header, b"source")
            .await
            .unwrap();
        let opened = open_kafka_frame(&kms, generation.database, header.stream, sealed.bytes())
            .await
            .unwrap();
        kms.retire(generation, 1).await.unwrap();
        clock.store(1, Ordering::Release);
        assert!(opened.admit().await.is_err());
    }

    #[tokio::test]
    async fn seal_separates_lineage_from_a_term_zero_barrier() {
        let kms = LocalKms::new(|| 0);
        let generation = Generation {
            database: Uuid::from_u128(17),
            number: 2,
        };
        kms.create(generation).await.unwrap();
        let lineage = SealHeader {
            stream: [2; 32],
            coordinate: SealCoordinate::Lineage,
        };
        let sealed = seal_kafka_frame(&kms, generation, lineage, b"lineage")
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
            open_kafka_frame(&kms, generation.database, lineage.stream, &transplanted)
                .await
                .is_err()
        );
        let opened = open_kafka_frame(&kms, generation.database, lineage.stream, sealed.bytes())
            .await
            .unwrap();
        assert_eq!(opened.admit().await.unwrap().as_ref(), b"lineage");
    }
}
