//! Reusable behavioural contract suites for [`Objects`] and [`LogTier`] over
//! [`KeeperBoundary`] implementations and decorators (Pass O §3.2, N10(b), N23).

use bytes::Bytes;
use logkeeper::{Condition, Objects, RegisterError, Tag};
use logkeeper_proto::TaggedObject;

#[path = "contract_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod contract_step;
use contract_step::Found;

/// One register, the versions that the suite wrote to it, and the one that it has to hold.
struct Exercised<'a> {
    store: &'a dyn Objects,
    key: &'a str,
    written: Vec<(Bytes, Tag)>,
    held: Option<usize>,
}

#[allow(clippy::indexing_slicing, reason = "Every version that the suite names is one that it wrote before.")]
impl Exercised<'_> {
    /// Put `body` over the version `named`, or create the object if none is named.
    async fn put(&mut self, body: &'static [u8], named: Option<usize>) {
        let condition = named.map_or(Condition::Absent, |version| Condition::Matches(self.written[version].1.clone()));
        let body = Bytes::from_static(body);
        let answer = self.store.put_if(self.key, body.clone(), condition).await;
        let next = self.written.len();
        if contract_step::lands(self.held, named) {
            self.written.push((body, answer.unwrap()));
        } else {
            assert_eq!(answer, Err(RegisterError::Lost));
        }
        self.held = contract_step::held_after(self.held, named, next);
    }

    async fn read(&self) {
        let expected = self.held.map(|version| self.written[version].clone());
        assert_eq!(self.store.get(self.key).await.unwrap(), expected);
    }

    /// Read as a caller that has seen the version `seen`.
    async fn read_since(&self, seen: Option<usize>) {
        let expected = match contract_step::read_since(self.held, seen) {
            Found::Missing => TaggedObject::Missing,
            Found::Unchanged => TaggedObject::Unchanged,
            Found::Changed(version) => {
                let (body, tag) = self.written[version].clone();
                TaggedObject::Changed(body, tag)
            }
        };
        let seen = seen.map(|version| &self.written[version].1);
        assert_eq!(self.store.get_if_changed(self.key, seen).await.unwrap(), expected);
    }
}

/// Exercises absent read, create-only put, CAS conflict, CAS update, and conditional readback over any
/// [`Objects`].
pub async fn exercise_registers(store: &dyn Objects, key: &str) {
    let mut register = Exercised { store, key, written: Vec::new(), held: None };
    register.read().await;
    register.read_since(None).await;

    register.put(b"v1", None).await;
    register.put(b"dup", None).await;
    register.read().await;
    register.read_since(Some(0)).await;

    register.put(b"v2", Some(0)).await;
    register.put(b"stale", Some(0)).await;
    register.read().await;
    register.read_since(Some(1)).await;
    register.read_since(Some(0)).await;
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU32, sync::Arc, time::Duration};

    use logkeeper::{LogConfig, MemoryRegisters};
    use logkeeper_contract::{CellId, Clock, NodeId, Refusal, Scope};
    use logkeeper_testkit::MemorySegmentKeys;
    use bijection_effects::Skew;
    use rtdb_effects::{deterministic::CallFault, deterministic::CallRule, deterministic::DeterministicEffects, deterministic::FaultPlan, deterministic::Occurrence, deterministic::ProcessIdentity, deterministic::Seed, deterministic::TraceOutcome};
    use rtdb_value::error::Anomaly;

    use super::*;
    use crate::{
        keeper::{
            LogTier,
            faulty::{ArcKeeperPort, Faulty, FaultyRegisters},
        },
        memory::{KeeperMedia, in_process},
    };
    const KEEPER_PARTITION: rtdb_value::error::Code = rtdb_value::error::Code::new("rtdb.test/keeper-partition", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable));

    #[test]
    fn memory_registers_and_undecorated_faulty_pass_contract_suite() {
        let det = DeterministicEffects::new(Seed(50), FaultPlan::empty()).unwrap();
        let consultation = det.consultation();
        det.block_on(async move {
            let mem = MemoryRegisters::new();
            exercise_registers(&mem, "plain/head").await;

            let faulty = FaultyRegisters::new(mem, consultation, ProcessIdentity::new("n1"));
            exercise_registers(&faulty, "decorated/head").await;
        });
        assert!(!det.trace().is_empty());
    }

    #[test]
    fn in_process_keeper_set_supports_lifecycle_skew_and_faulty_keeper_port() {
        let plan = FaultPlan::empty().with_call_rule(CallRule {
            process: Some(ProcessIdentity::new("n1")),
            domain: "keeper".into(),
            operation: Some("witness".into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: CallFault::Refuse(Anomaly::from_code(KEEPER_PARTITION, "injected partition on first keeper witness")),
        });
        let det = DeterministicEffects::new(Seed(51), plan).unwrap();
        let effects = det.effects();
        let consultation = det.consultation();

        det.block_on(async move {
            let cell = CellId::new("cell").unwrap();
            let pool = logkeeper_testkit::test_pool("pool");
            let scope = Scope {
                cell: cell.clone(),
                pool: pool.clone(),
            };
            let (keepers, ports) =
                in_process(cell.clone(), 6, 3, 1_000, &effects).unwrap();
            let crate::keeper::KeeperBoundary::Standard { port, placement } = ports.boundary([1; 32], NodeId(1), pool.clone()) else {
                panic!("expected an in-process keeper port");
            };
            let faulty_port = Arc::new(Faulty::new(
                ArcKeeperPort(port),
                consultation,
                ProcessIdentity::new("n1"),
            ));
            let tier = LogTier::new(
                crate::keeper::KeeperBoundary::standard(faulty_port, placement),
                Arc::new(MemoryRegisters::new()),
                cell.clone(),
                pool.clone(),
                1_000,
                LogConfig::new(Duration::from_millis(1_000)),
                keepers.verifier(),
                Arc::new(MemorySegmentKeys::new()),
                Arc::new(logkeeper_contract::NoRoots),
                crate::keeper::node_ports(&rtdb_effects::system::effects()),
            )
            .unwrap();
            let log = tier.log().unwrap();
            // Even with one keeper witness refused, quorum succeeds.
            let signed = log.witness(&scope).await.unwrap();
            let interval = signed.check(&cell, keepers.verifier().now()).unwrap();
            assert!(interval.lo <= interval.hi);

            // Stop two zones -> witness loses quorum.
            let members = keepers.members();
            let first_zone = &members[0].zone;
            for m in members.iter().filter(|m| &m.zone != first_zone) {
                assert!(keepers.stop(m.keeper));
            }
            assert_eq!(log.witness(&scope).await, Err(Refusal::Unreachable));

            // Restart with Retained media and explicit constant Skew.
            let skew = Skew {
                offset_micros: 250,
                rate_ppm: NonZeroU32::new(1_000_000).unwrap(),
            };
            for m in members.iter().filter(|m| &m.zone != first_zone) {
                keepers.start(m.keeper, KeeperMedia::Retained, skew).unwrap();
            }
            let signed_after = log.witness(&scope).await.unwrap();
            assert!(signed_after.check(&cell, keepers.verifier().now()).is_ok());
        });

        assert!(det.trace().iter().any(|e| {
            e.domain == "keeper"
                && e.operation == "witness"
                && e.outcome == TraceOutcome::Refuse("rtdb.test/keeper-partition".into())
        }));
    }
}
