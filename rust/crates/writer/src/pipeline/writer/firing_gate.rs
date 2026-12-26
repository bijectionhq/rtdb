//! The firing gate: the all-or-nothing re-authorization of every source a reaction arm consumes.
//!
//! The gate is a Passive Object. It assigns one authority observation to the recorded sources of a sealed prefix
//! and folds the resulting classes. The writer builds its inputs against the ordered predecessor and calls it
//! once per attempt, after the exact-retry dedupe and the structural lane check and before arm judgment.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod class_step;
use class_step::{SourceFact, arm_class};
pub use class_step::SourceClass;

use rtdb_fold_persisted::history::RetirementObservation;
use rtdb_format::event::EventAdmission;
use rtdb_value::{
    error::{Anomaly, Result},
    time::EventPosition,
};

/// A writer's own order, decided from its committed entry and never from timing: its sources are always Live.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwnerOrder {
    ExpirySweep,
    BoundReclaim,
    BoundSeed,
    IndexStageExpiry,
    FamilyEraseResolution,
    /// Held copies written ahead of their erase, or the removal of copies that no erase kept.
    HeldCopies,
}

/// What the ordered predecessor says about one source event, in classification order (G3).
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SourceEvidence {
    /// An ordered mask fact covers the event: erasure is a data fact, so the source retires.
    Masked,
    /// The event was committed by one of the writer's own orders.
    Owner(OwnerOrder),
    /// The event's committed admission and the labels it wrote.
    Recorded { event: EventPosition, admission: EventAdmission, labels: Vec<Vec<u8>> },
    /// A retained, unmasked client event with no admission: legacy bytes, which retire.
    Absent,
    /// Custody answered Busy or Unavailable for the admission read.
    CustodyBusy,
}

/// One source of a gated arm: the edit that consumes it, the reaction and firing of that edit, its cursor and its key
/// hash (keyed lanes only).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GatedSource<C> {
    pub edit: usize,
    pub enrollment: [u8; 16],
    pub firing: [u8; 16],
    pub cursor: C,
    pub hash: Option<u32>,
    pub evidence: SourceEvidence,
}

/// One recorded source handed to the authority, with the reaction coordinates of the firing that consumes it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordedSource<'a> {
    pub event: EventPosition,
    pub enrollment: [u8; 16],
    pub firing: [u8; 16],
    pub admission: &'a EventAdmission,
    pub labels: &'a [Vec<u8>],
}

/// The gated decision whose sources the authority decides.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FiringTarget<'a> {
    /// The deciding writer's database.
    pub database: [u8; 16],
    /// The gated Submit's own recorded admission: the observation must not predate it.
    pub submit_admission: &'a EventAdmission,
    /// The digest of the submitted arm the firing would publish.
    pub effect: [u8; 32],
}

/// The authority's answer for a whole firing: one observation and one class per recorded source, in order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Observed {
    Decided { observation: RetirementObservation, classes: Vec<SourceClass> },
    /// The grant roots are unavailable, or the observation predates the Submit's own admission: transient.
    Withhold,
    /// The node's configured policy differs from the recorded revision: the definite drift refusal.
    Drift(Anomaly),
}

/// The writer's narrow port to the cell's grant-root observation. One call takes one observation for every recorded
/// source of a gated decision (L5); an anomalous source or evidence is an error.
#[async_trait::async_trait]
pub trait FiringAuthority: Send + Sync {
    async fn decide(&self, target: FiringTarget<'_>, sources: &[RecordedSource<'_>]) -> Result<Observed>;

    /// Refuses, to retry, a write whose Permit was given under earlier grant roots than this node observes now. The
    /// versions decide, so the time that the write waited for its turn does not matter (Lean `RTDB.Trust.RootStaleness`).
    fn require_current(&self, admission: &EventAdmission) -> Result<()>;

    /// The retryable refusal every transient Withhold answers: the grant roots are not yet observed.
    fn withheld(&self) -> Anomaly;
}

/// The gate's verdict on one gated arm.
#[derive(Debug)]
pub enum GateVerdict<C> {
    /// Every source is Live: the arm proceeds to judgment exactly as an ungated arm.
    Live,
    /// A transient wait: nothing is recorded or retired.
    Withhold(Anomaly),
    /// The definite configuration drift refusal: nothing is recorded or retired.
    Drift(Anomaly),
    /// The recorded `ReactionSourcesRetired` refusal, retiring exactly these sources of keyed edits.
    Retire { observation: RetirementObservation, retired: Vec<GatedSource<C>> },
}

/// Decides one gated arm from its classified sources (G5): anomaly dominates drift and Withhold, which dominate
/// Retire, and only an all-Live prefix judges the arm. The authority is consulted at most once.
///
/// `sources` are all that the arm consumes. The caller passes none only for a range that signed history shows to hold
/// none, or that the arm gives up as lost. Such an arm still needs the authority's observation, as one over the writer's own orders alone does.
pub async fn gate<C: Clone + Send + Sync>(
    sources: Vec<GatedSource<C>>, target: FiringTarget<'_>, authority: &dyn FiringAuthority,
) -> Result<GateVerdict<C>> {
    if sources.iter().any(|source| source.evidence == SourceEvidence::CustodyBusy) {
        return Ok(GateVerdict::Withhold(authority.withheld()));
    }
    let recorded = sources.iter().filter_map(|source| match &source.evidence {
        SourceEvidence::Recorded { event, admission, labels } => Some(RecordedSource {
            event: *event, enrollment: source.enrollment, firing: source.firing, admission, labels,
        }),
        SourceEvidence::Masked | SourceEvidence::Absent | SourceEvidence::Owner(_) | SourceEvidence::CustodyBusy => None,
    }).collect::<Vec<_>>();
    let differs = || Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT, "The firing authority decided a different set of sources");
    let (observation, classes) = match authority.decide(target, &recorded).await? {
        Observed::Decided { observation, classes } if class_step::complete(classes.len(), recorded.len()) => (observation, classes),
        Observed::Decided { .. } => return Err(differs()),
        Observed::Withhold => return Ok(GateVerdict::Withhold(authority.withheld())),
        Observed::Drift(refusal) => return Ok(GateVerdict::Drift(refusal)),
    };
    drop(recorded);
    let mut at = 0;
    let classes = sources.iter().map(|source| {
        let fact = match &source.evidence {
            SourceEvidence::Masked | SourceEvidence::Absent => SourceFact::MaskedOrAbsent,
            SourceEvidence::Owner(_) => SourceFact::Owner,
            SourceEvidence::Recorded { .. } => SourceFact::Recorded,
            SourceEvidence::CustodyBusy => SourceFact::Busy,
        };
        class_step::assigned_class(fact, &classes, &mut at).ok_or_else(differs)
    }).collect::<Result<Vec<_>>>()?;
    Ok(match arm_class(&classes) {
        SourceClass::Withhold => GateVerdict::Withhold(authority.withheld()),
        SourceClass::Live => GateVerdict::Live,
        SourceClass::Retire => GateVerdict::Retire {
            observation,
            retired: sources.into_iter().zip(classes)
                .filter_map(|(source, class)| class_step::retired_source(source, class)).collect(),
        },
    })
}

/// A test double of the cell's authority: one observation that classes every recorded source alike.
#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    use rtdb_domain::{admission::AuthorityPosition, names::CellName};
    use rtdb_value::error::{Kind, UnavailableKind};

    use super::*;

    pub struct Answering(pub SourceClass);

    #[async_trait::async_trait]
    impl FiringAuthority for Answering {
        async fn decide(&self, _: FiringTarget<'_>, sources: &[RecordedSource<'_>]) -> Result<Observed> {
            Ok(Observed::Decided {
                observation: RetirementObservation {
                    realm: CellName::try_from("cell".to_owned())?,
                    current: AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 12)?,
                    policy: None,
                },
                classes: vec![self.0; sources.len()],
            })
        }

        fn require_current(&self, _: &EventAdmission) -> Result<()> { Ok(()) }

        fn withheld(&self) -> Anomaly {
            Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "The grant roots are not observed")
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rtdb_domain::{admission::AuthorityPosition, names::CellName};
    use rtdb_value::{error::{Kind, UnavailableKind}, position::TxId};

    use super::*;

    struct Authority {
        answer: Mutex<Option<Result<Observed>>>,
        calls: Mutex<Vec<usize>>,
    }

    impl Authority {
        fn answering(answer: Result<Observed>) -> Self {
            Self { answer: Mutex::new(Some(answer)), calls: Mutex::new(Vec::new()) }
        }

        fn calls(&self) -> Vec<usize> { self.calls.lock().unwrap().clone() }
    }

    #[async_trait::async_trait]
    impl FiringAuthority for Authority {
        async fn decide(&self, _: FiringTarget<'_>, sources: &[RecordedSource<'_>]) -> Result<Observed> {
            self.calls.lock().unwrap().push(sources.len());
            self.answer.lock().unwrap().take().expect("the authority is consulted at most once")
        }

        fn require_current(&self, _: &EventAdmission) -> Result<()> { Ok(()) }

        fn withheld(&self) -> Anomaly {
            Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "grant roots")
        }
    }

    fn observation() -> RetirementObservation {
        RetirementObservation {
            realm: CellName::try_from("cell".to_owned()).unwrap(),
            current: AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 9).unwrap(),
            policy: None,
        }
    }

    fn admission() -> EventAdmission { EventAdmission::from_encoded(b"admission").unwrap() }

    fn source(cursor: u32, evidence: SourceEvidence) -> GatedSource<u32> {
        GatedSource { edit: 0, enrollment: [1; 16], firing: [2; 16], cursor, hash: Some(cursor), evidence }
    }

    fn recorded(transaction: i64) -> SourceEvidence {
        SourceEvidence::Recorded {
            event: EventPosition { transaction: TxId(transaction), ordinal: 0 }, admission: admission(), labels: Vec::new(),
        }
    }

    fn decided(classes: Vec<SourceClass>) -> Result<Observed> { Ok(Observed::Decided { observation: observation(), classes }) }

    fn run(sources: Vec<GatedSource<u32>>, authority: &Authority) -> Result<GateVerdict<u32>> {
        let submit = admission();
        futures::executor::block_on(gate(sources, FiringTarget { database: [4; 16], submit_admission: &submit, effect: [3; 32] }, authority))
    }

    fn retired(verdict: GateVerdict<u32>) -> Vec<u32> {
        match verdict {
            GateVerdict::Retire { observation: recorded, retired } => {
                assert_eq!(recorded, observation(), "the retirement records the one observation");
                retired.into_iter().map(|source| source.cursor).collect()
            }
            other => panic!("expected a retirement, got {other:?}"),
        }
    }

    #[test]
    fn an_all_live_prefix_judges_the_arm_and_owner_orders_are_never_retired() {
        let authority = Authority::answering(decided(vec![SourceClass::Live]));
        let sources = vec![source(1, recorded(1)), source(2, SourceEvidence::Owner(OwnerOrder::ExpirySweep)),
            source(3, SourceEvidence::Owner(OwnerOrder::FamilyEraseResolution))];
        assert!(matches!(run(sources, &authority).unwrap(), GateVerdict::Live));
        assert_eq!(authority.calls(), [1], "one observation decides every recorded source");
    }

    #[test]
    fn only_a_recorded_source_takes_the_next_decision() {
        let authority = Authority::answering(decided(vec![SourceClass::Live, SourceClass::Retire]));
        let sources = vec![
            source(1, SourceEvidence::Masked), source(2, recorded(1)),
            source(3, SourceEvidence::Owner(OwnerOrder::HeldCopies)),
            source(4, SourceEvidence::Absent), source(5, recorded(2)),
        ];
        assert_eq!(retired(run(sources, &authority).unwrap()), [1, 4, 5]);
        assert_eq!(authority.calls(), [2]);
        let mut at = 0;
        assert_eq!(class_step::assigned_class(SourceFact::Recorded, &[], &mut at), None);
        assert_eq!(at, 0);
    }

    #[test]
    fn exactly_the_refused_masked_and_absent_sources_retire() {
        let authority = Authority::answering(decided(vec![SourceClass::Retire, SourceClass::Live]));
        let sources = vec![source(1, recorded(1)), source(2, recorded(2)), source(3, SourceEvidence::Masked),
            source(4, SourceEvidence::Absent), source(5, SourceEvidence::Owner(OwnerOrder::IndexStageExpiry))];
        assert_eq!(retired(run(sources, &authority).unwrap()), [1, 3, 4]);
    }

    #[test]
    fn a_withhold_dominates_every_retirement() {
        let authority = Authority::answering(decided(vec![SourceClass::Retire, SourceClass::Withhold]));
        let verdict = run(vec![source(1, recorded(1)), source(2, recorded(2)), source(3, SourceEvidence::Absent)], &authority);
        assert!(matches!(verdict.unwrap(), GateVerdict::Withhold(refusal) if refusal.kind == Kind::Unavailable(UnavailableKind::Unavailable)));
        let busy = Authority::answering(decided(vec![]));
        let verdict = run(vec![source(1, SourceEvidence::Masked), source(2, SourceEvidence::CustodyBusy)], &busy).unwrap();
        assert!(matches!(verdict, GateVerdict::Withhold(_)));
        assert!(busy.calls().is_empty(), "a busy custody read withholds before any observation");
        let unavailable = Authority::answering(Ok(Observed::Withhold));
        assert!(matches!(run(vec![source(1, SourceEvidence::Absent)], &unavailable).unwrap(), GateVerdict::Withhold(_)));
    }

    #[test]
    fn drift_and_anomalies_retire_nothing() {
        let drift = Anomaly::from_code(Kind::Forbidden(rtdb_value::error::ForbiddenKind::ConfigurationDrift).code(), "drift");
        let drifted = Authority::answering(Ok(Observed::Drift(drift.clone())));
        assert!(matches!(run(vec![source(1, SourceEvidence::Absent)], &drifted).unwrap(), GateVerdict::Drift(refusal) if refusal == drift));
        let anomalous = Authority::answering(Err(Anomaly::from_code(Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied).code(), "foreign")));
        assert!(run(vec![source(1, recorded(1)), source(2, SourceEvidence::Absent)], &anomalous).is_err());
        let surplus = Authority::answering(decided(vec![SourceClass::Live, SourceClass::Retire]));
        assert!(run(vec![source(1, recorded(1)), source(2, SourceEvidence::Masked)], &surplus).is_err());
        let short = Authority::answering(decided(vec![]));
        assert!(run(vec![source(1, recorded(1))], &short).is_err(), "every recorded source needs its own class");
    }

    #[test]
    fn a_range_without_a_source_still_needs_the_one_observation() {
        let authority = Authority::answering(decided(vec![]));
        assert!(matches!(run(Vec::new(), &authority).unwrap(), GateVerdict::Live));
        assert_eq!(authority.calls(), [0]);
        assert!(matches!(run(Vec::new(), &Authority::answering(Ok(Observed::Withhold))).unwrap(), GateVerdict::Withhold(_)));
        let drift = Anomaly::from_code(Kind::Forbidden(rtdb_value::error::ForbiddenKind::ConfigurationDrift).code(), "drift");
        assert!(matches!(run(Vec::new(), &Authority::answering(Ok(Observed::Drift(drift)))).unwrap(), GateVerdict::Drift(_)));
    }

    #[test]
    fn the_retirement_refusal_is_the_recorded_re_evaluate_conflict() {
        assert_eq!(rtdb_tx::transact::firing_sources_retired().kind, Kind::Conflict(rtdb_value::error::ConflictKind::ReactionSourcesRetired));
    }
}
