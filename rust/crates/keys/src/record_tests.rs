use super::{
    BucketKeyService, Context, KeyService, StorageDomain, open, seal_record,
    sealed_record_size_bound, stored_frame_digest,
};
use {rtdb_budget::kernel::DatabaseId, crate::names::KeyName as ServiceGeneration};
use sha2::{Digest, Sha256};

#[tokio::test]
async fn generation_envelopes_authenticate_the_record_kind_and_coordinate() {
    let kms = BucketKeyService::memory(StorageDomain::new("record-tests").unwrap())
        .await
        .unwrap();
    let generation = ServiceGeneration {
        domain: DatabaseId([17; 32]),
        generation: 2,
    };
    kms.create(generation).await.unwrap();
    let contexts = [
        Context::LogRecord { lsn: 1 },
        Context::Manifest { epoch: 0, seq: 1 },
        Context::KeyTable { epoch: 0, seq: 1 },
        Context::KeyTable { epoch: 1, seq: 1 },
        Context::KeyTable { epoch: 0, seq: 2 },
        Context::Source { position: 1 },
        Context::Source { position: 2 },
        Context::Kafka {
            term: 0,
            sequence: 1,
        },
        Context::Kafka {
            term: 1,
            sequence: 1,
        },
        Context::Kafka {
            term: 0,
            sequence: 2,
        },
        Context::Crash {
            object_digest: [1; 32],
        },
        Context::Crash {
            object_digest: [2; 32],
        },
        Context::PortableBackup {
            header_digest: [1; 32],
        },
        Context::SourceAdmission { id: [1; 16] },
        Context::SourceAdmission { id: [2; 16] },
    ];

    assert_eq!(sealed_record_size_bound(&kms, usize::MAX), None);
    for (index, context) in contexts.iter().copied().enumerate() {
        let frame = seal_record(&kms, generation, context, b"row")
            .await
            .unwrap();
        let frame = frame.as_bytes();
        assert_eq!(
            sealed_record_size_bound(&kms, b"row".len()),
            Some(frame.len())
        );
        let clear = open(&kms, generation.domain, context, frame)
            .await
            .unwrap();
        assert_eq!(clear.generation, generation);
        assert_eq!(&*clear.bytes, b"row");
        let expected_digest: [u8; 32] = Sha256::digest(frame).into();
        assert_eq!(stored_frame_digest(frame), expected_digest);
        for &other in contexts.iter().take(index) {
            assert!(open(&kms, generation.domain, other, frame).await.is_err());
        }
    }
}
