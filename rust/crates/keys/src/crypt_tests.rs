use super::*;
use {rtdb_value::coord::SpaceId, crate::names::KeyName as ServiceGeneration};

const DOMAIN: SpaceId = SpaceId([17; 32]);

fn generation(generation: u64) -> ServiceGeneration {
    ServiceGeneration {
        space: DOMAIN,
        generation,
    }
}

async fn memory() -> BucketKeyService {
    BucketKeyService::memory(StorageDomain::new("crypt-tests").unwrap())
        .await
        .unwrap()
}

#[tokio::test]
async fn envelopes_authenticate_domain_purpose_position_and_bytes() {
    let keys = memory().await;
    let generation = generation(1);
    keys.create(generation).await.unwrap();
    let other_domain = SpaceId([18; 32]);
    keys.create(ServiceGeneration {
        space: other_domain,
        ..generation
    })
    .await
    .unwrap();
    let context = Context::LogRecord { lsn: 7 };
    let bytes = seal(&keys, generation, context, b"secret").await.unwrap();

    assert_ne!(
        bytes,
        seal(&keys, generation, context, b"secret").await.unwrap()
    );
    assert_eq!(
        &*open(&keys, generation.space, context, &bytes)
            .await
            .unwrap()
            .bytes,
        b"secret"
    );
    for context in [
        Context::LogRecord { lsn: 6 },
        Context::File { epoch: 0, seq: 7 },
    ] {
        assert!(
            open(&keys, generation.space, context, &bytes)
                .await
                .is_err()
        );
    }
    assert!(open(&keys, other_domain, context, &bytes).await.is_err());

    for i in 0..bytes.len() {
        let mut corrupt = bytes.clone();
        corrupt[i] ^= 1;
        assert!(
            open(&keys, generation.space, context, &corrupt)
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn backup_envelopes_have_their_own_purpose() {
    let keys = memory().await;
    let generation = generation(1);
    keys.create(generation).await.unwrap();

    let binding = [7; 32];
    let context = Context::PortableBackup { header_digest: binding };
    let envelope = seal(&keys, generation, context, b"checkpoint").await.unwrap();
    assert!(open(&keys, generation.space, context, &envelope).await.is_ok());
    assert!(open(&keys, generation.space, Context::Crash { object_digest: binding }, &envelope).await.is_err());
}
