//! Reusable behavioural contract suite for [`SourceKind`] implementations and decorators
//! (Pass O §3.2, N10(b), N23).

use std::sync::Arc;

use rtdb_effects::Monotonic;
use rtdb_outbound::OutboundConnector;
use rtdb_source_state::{OwnedBinding, UpstreamLease};

use crate::{LeaseReleaseOutcome, ProbeOutcome, SourceKind, TypedCredential};

/// Exercises settings validation, probe, reader open/next/close, and lease release over any
/// [`SourceKind`].
pub async fn exercise(
    kind: &dyn SourceKind,
    binding: &OwnedBinding,
    credential: &TypedCredential,
    connector: &OutboundConnector,
    clock: &Arc<dyn Monotonic>,
    lease: &UpstreamLease,
) {
    kind.validate_settings(&binding.settings).expect("settings valid");
    let _ = kind.build_decoder(binding).expect("decoder builds");
    let outcome = kind
        .probe(binding, None, credential, connector, clock)
        .await
        .expect("probe succeeds");
    assert!(matches!(outcome, ProbeOutcome::Quiet | ProbeOutcome::Pending));

    let mut reader = kind
        .open([1; 16], binding, None, credential, connector, clock)
        .await
        .expect("open reader");
    let _ = reader.next().await.expect("next event");
    reader.close().await;

    let released = kind
        .release(lease, credential, connector)
        .await
        .expect("release succeeds");
    assert!(matches!(
        released,
        LeaseReleaseOutcome::Released | LeaseReleaseOutcome::AlreadyGone
    ));
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rtdb_effects::deterministic::{
        CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed,
        TraceOutcome,
    };
    use rtdb_outbound::{EgressPolicy, NonZeroTimeout, TransportSecurity};
    use rtdb_source_state::{
        CredentialRef, DecodeEnvironment, MapperSpec, OwnedBindingState, RefusalPolicy,
        SourceKindId,
    };
    use rtdb_value::error::Anomaly;

    use super::*;
    use crate::{
        PgCredential,
        faulty::FaultyKind,
        memory::MemorySourceKind,
    };

    fn sample_binding() -> OwnedBinding {
        OwnedBinding {
            owner: [1; 16],
            kind: SourceKindId::Postgres,
            settings: vec![],
            credential: CredentialRef::new("pg-1").unwrap(),
            bound_at: 1,
            decode_env: DecodeEnvironment::default(),
            mapper: MapperSpec::mirror(vec![]),
            refusal_policy: RefusalPolicy::Halt,
            lease: None,
            frontier: None,
            upstream: None,
            state: OwnedBindingState::Running,
        }
    }

    fn sample_credential() -> TypedCredential {
        TypedCredential::Postgres(PgCredential {
            host: "127.0.0.1".into(),
            port: 5432,
            database: "app".into(),
            user: "rtdb".into(),
            password: None,
            transport: TransportSecurity::Plaintext,
            connect_timeout: NonZeroTimeout::new(Duration::from_secs(5)).unwrap(),
            statement_timeout: NonZeroTimeout::new(Duration::from_secs(5)).unwrap(),
        })
    }

    #[test]
    fn memory_source_kind_and_undecorated_faulty_pass_contract_suite() {
        let det = DeterministicEffects::new(Seed(60), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        let consultation = det.consultation();
        let binding = sample_binding();
        let cred = sample_credential();
        let connector = OutboundConnector::new(Arc::new(EgressPolicy::default()),
            Arc::new(rtdb_net::MemoryNetwork::new(Arc::clone(effects.monotonic()))));
        let lease = UpstreamLease::postgres_slot([1; 16], 1);

        det.block_on(async move {
            let mem = Arc::new(MemorySourceKind::new(SourceKindId::Postgres, false));
            exercise(mem.as_ref(), &binding, &cred, &connector, effects.monotonic(), &lease).await;

            let faulty = FaultyKind::new(mem, consultation, ProcessIdentity::new("n1"));
            exercise(&faulty, &binding, &cred, &connector, effects.monotonic(), &lease).await;
        });
        assert!(!det.trace().is_empty());
    }

    #[test]
    fn faulty_source_kind_injects_probe_outage_and_records_trace() {
        let plan = FaultPlan::empty().with_call_rule(CallRule {
            process: Some(ProcessIdentity::new("n1")),
            domain: "source".into(),
            operation: Some("probe".into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: CallFault::Refuse(Anomaly::from_code(rtdb_value::error::Code::new("rtdb.test/source-probe-outage", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable)), "injected source outage")),
        });
        let det = DeterministicEffects::new(Seed(61), plan).unwrap();
        let effects = det.effects();
        let consultation = det.consultation();
        let binding = sample_binding();
        let cred = sample_credential();
        let connector = OutboundConnector::new(Arc::new(EgressPolicy::default()),
            Arc::new(rtdb_net::MemoryNetwork::new(Arc::clone(effects.monotonic()))));

        det.block_on(async move {
            let mem = Arc::new(MemorySourceKind::new(SourceKindId::Postgres, false));
            let faulty = FaultyKind::new(mem, consultation, ProcessIdentity::new("n1"));
            assert!(
                faulty
                    .probe(&binding, None, &cred, &connector, effects.monotonic())
                    .await
                    .is_err()
            );
        });
        assert!(det.trace().iter().any(|e| {
            e.domain == "source"
                && e.operation == "probe"
                && e.outcome == TraceOutcome::Refuse("rtdb.test/source-probe-outage".into())
        }));
    }
}
