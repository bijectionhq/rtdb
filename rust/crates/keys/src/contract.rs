//! Reusable behavioural contract suite for [`KeyService`] implementations and decorators
//! (Pass O §3.2, N10(b), N23).

use rtdb_budget::kernel::KeyName as ServiceGeneration;
use rtdb_value::coord::DatabaseId;

use crate::{GenerationState, KeyFailure, KeyService, random_key};

/// Exercises generation creation (including idempotency), three-way state, wrap/unwrap round-trip,
/// AAD context binding, and unknown generation refusal over any [`KeyService`].
pub async fn exercise(service: &dyn KeyService, domain: DatabaseId) {
    let gen1 = ServiceGeneration {
        domain,
        generation: 1,
    };
    let missing = ServiceGeneration {
        domain,
        generation: 99,
    };

    assert_eq!(service.state(gen1).await.unwrap(), GenerationState::Absent);
    assert!(matches!(
        service.unwrap(missing, b"invalid", b"ctx").await,
        Err(KeyFailure::Unknown)
    ));

    service.create(gen1).await.unwrap();
    service.create(gen1).await.unwrap();
    assert_eq!(service.state(gen1).await.unwrap(), GenerationState::Live);

    let key = random_key().unwrap();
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

    use super::*;
    use crate::{FaultyKeyService, memory::LocalKeyService};

    #[test]
    fn local_key_service_and_undecorated_faulty_pass_contract_suite() {
        let det = DeterministicEffects::new(Seed(30), FaultPlan::empty()).unwrap();
        let consultation = det.consultation();
        det.block_on(async move {
            let service = Arc::new(LocalKeyService::new());
            exercise(service.as_ref(), DatabaseId([1; 32])).await;

            let faulty = FaultyKeyService::new(
                service as Arc<dyn KeyService>,
                consultation,
                ProcessIdentity::new("n1"),
            );
            exercise(&faulty, DatabaseId([2; 32])).await;
        });
        assert!(!det.trace().is_empty());
    }
}
