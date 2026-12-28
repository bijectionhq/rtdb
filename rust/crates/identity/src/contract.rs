//! Reusable behavioural contract suite for [`IdentityPort`] implementations and decorators
//! (Pass O §3.2, N10(b), N23).

use std::time::SystemTime;

use crate::{IdentityPort, NodeKey};
use rtdb_identity_records::NodeSubject;

/// Exercises initial certificate issuance, verification against `now`, and renewal over the same
/// key over any [`IdentityPort`].
pub async fn exercise(entropy: &dyn bijection_effects::Entropy, port: &dyn IdentityPort, expected: &NodeSubject, now: SystemTime) {
    let key = NodeKey::generate(entropy).expect("generate node key");
    let first = port.obtain(&key).await.expect("obtain certificate");
    let verified = port.verify(first.chain(), now).expect("verify obtained chain");
    assert_eq!(&verified.subject(), expected);

    let renewed = port.renew(&key).await.expect("renew certificate");
    let verified_renewed = port
        .verify(renewed.chain(), now)
        .expect("verify renewed chain");
    assert_eq!(&verified_renewed.subject(), expected);
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use rtdb_effects::deterministic::{
        CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed,
        TraceOutcome,
    };
    use rtdb_value::{
        error::Anomaly,
    };
    use rtdb_domain::{
        names::{DomainName, NodeId},
    };

    use super::*;
    use crate::{UrnSubjectCodec, faulty::Faulty, local::LocalAuthority};
    use rtdb_identity_records::PoolAddress;

    fn test_subject() -> NodeSubject {
        NodeSubject::member(
            NodeId::try_from(uuid::Uuid::from_bytes([7; 16])).unwrap(),
            PoolAddress::new("cell-a", "pool-a").unwrap(),
        ).with_domain(DomainName::try_from("blue".to_owned()).unwrap()).unwrap()
    }

    #[test]
    fn local_authority_and_undecorated_faulty_pass_contract_suite() {
        let det = DeterministicEffects::new(Seed(40), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let consultation = det.consultation();
        let subject = test_subject();
        det.block_on(async move {
            let ca = LocalAuthority::new(effects.entropy().as_ref(),
                Arc::clone(effects.wall()),
                Duration::from_secs(3600),
                UrnSubjectCodec::logkeeper(),
            )
            .unwrap();
            let now = effects.wall().now().to_system_time().unwrap();
            let port = ca.caller(subject.clone());
            exercise(effects.entropy().as_ref(), &port, &subject, now).await;

            let faulty = Faulty::new(port, consultation, ProcessIdentity::new("n1"));
            exercise(effects.entropy().as_ref(), &faulty, &subject, now).await;
        });
        assert!(!det.trace().is_empty());
    }

    #[test]
    fn faulty_identity_port_injects_ca_outage_and_records_trace() {
        let plan = FaultPlan::empty().with_call_rule(CallRule {
            process: Some(ProcessIdentity::new("n1")),
            domain: "identity".into(),
            operation: Some("renew".into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: CallFault::Refuse(Anomaly::from_code(rtdb_value::error::Code::new("rtdb.identity/ca-unreachable", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable)), "injected CA outage")),
        });
        let det = DeterministicEffects::new(Seed(41), plan).unwrap();
        let effects = det.effects();
        let consultation = det.consultation();
        let subject = test_subject();
        det.block_on(async move {
            let ca = LocalAuthority::new(effects.entropy().as_ref(),
                Arc::clone(effects.wall()),
                Duration::from_secs(3600),
                UrnSubjectCodec::logkeeper(),
            )
            .unwrap();
            let faulty = Faulty::new(
                ca.caller(subject),
                consultation,
                ProcessIdentity::new("n1"),
            );
            let key = NodeKey::generate(effects.entropy().as_ref()).unwrap();
            let _ = faulty.obtain(&key).await.unwrap();
            let err = faulty.renew(&key).await.unwrap_err();
            assert_eq!(err.code.name, "rtdb.identity/ca-unreachable");
        });
        assert!(det.trace().iter().any(|e| {
            e.domain == "identity"
                && e.operation == "renew"
                && e.outcome == TraceOutcome::Refuse("rtdb.identity/ca-unreachable".into())
        }));
    }
}
