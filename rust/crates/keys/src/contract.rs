//! Reusable behavioural contract suite for [`KeyService`] implementations and decorators
//! (Pass O §3.2, N10(b), N23).

use {rtdb_storage_encoding::coord::SpaceId, crate::names::KeyName as ServiceGeneration};

use crate::{GenerationState, KeyFailure, KeyService, random_key};

/// Exercises generation creation (including idempotency), three-way state, wrap/unwrap round-trip,
/// AAD context binding, and unknown generation refusal over any [`KeyService`].
pub async fn exercise(service: &dyn KeyService, domain: SpaceId) {
    let gen1 = ServiceGeneration::token(domain, 1);
    let missing = ServiceGeneration::token(domain, 99);

    assert_eq!(service.state(gen1).await.unwrap(), GenerationState::Absent);
    assert!(matches!(
        service.unwrap(missing, b"invalid", b"ctx").await,
        Err(KeyFailure::Unknown)
    ));

    service.create(gen1).await.unwrap();
    service.create(gen1).await.unwrap();
    assert_eq!(service.state(gen1).await.unwrap(), GenerationState::Live);

    let key = random_key(service.entropy()).unwrap();
    let wrapped = service.wrap(gen1, &key, b"ctx-a").await.unwrap();
    let opened = service.unwrap(gen1, &wrapped, b"ctx-a").await.unwrap();
    assert_eq!(&*opened, &*key);
    assert!(service.unwrap(gen1, &wrapped, b"ctx-b").await.is_err());
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_effects::deterministic::{
        DeterministicEffects, FaultPlan, ProcessIdentity, Seed,
    };
    use rtdb_storage_encoding::coord::DatabaseId;

    use super::*;
    use crate::{BucketKeyService, FaultyKeyService, memory::LocalKeyService};
    use rtdb_domain::storage_domain::StorageDomain;

    #[test]
    fn local_key_service_and_undecorated_faulty_pass_contract_suite() {
        let det = DeterministicEffects::new(Seed(30), FaultPlan::empty()).unwrap();
        let consultation = det.consultation();
        det.block_on(async move {
            let service = Arc::new(LocalKeyService::new(rtdb_effects::system::entropy()));
            exercise(service.as_ref(), SpaceId([1; 32])).await;

            let faulty = FaultyKeyService::new(
                service as Arc<dyn KeyService>,
                consultation,
                ProcessIdentity::new("n1"),
            );
            exercise(&faulty, SpaceId([2; 32])).await;
        });
        assert!(!det.trace().is_empty());
    }

    #[tokio::test]
    async fn file_backed_bucket_key_service_passes_contract_suite() {
        let directory = tempfile::tempdir().unwrap();
        let domain = StorageDomain::new("key-service-contract").unwrap();
        let service = BucketKeyService::files(domain, directory.path(), Default::default(), &rtdb_effects::system::effects())
            .await
            .unwrap();
        exercise(&service, SpaceId::catalog(DatabaseId([1; 16]))).await;
        directory.close().unwrap();
    }

    #[test]
    fn faulty_file_backed_bucket_key_service_passes_contract_suite() {
        let directory = tempfile::tempdir().unwrap();
        let det = DeterministicEffects::new(Seed(30), FaultPlan::empty()).unwrap();
        det.block_on(async {
            let domain = StorageDomain::new("key-service-contract").unwrap();
            let service = BucketKeyService::files(domain, directory.path(), Default::default(), &rtdb_effects::system::effects())
                .await
                .unwrap();
            let faulty = FaultyKeyService::new(
                Arc::new(service),
                det.consultation(),
                ProcessIdentity::new("n1"),
            );
            exercise(&faulty, SpaceId::catalog(DatabaseId([1; 16]))).await;
        });
        assert!(!det.trace().is_empty());
        directory.close().unwrap();
    }

    #[tokio::test]
    async fn memory_backed_bucket_key_service_passes_contract_suite() {
        let domain = StorageDomain::new("key-service-contract").unwrap();
        let service = BucketKeyService::memory(domain, &rtdb_effects::system::effects()).await.unwrap();
        exercise(&service, SpaceId::catalog(DatabaseId([1; 16]))).await;
    }
}
