//! The firing gate: the all-or-nothing re-authorization of every source a reaction arm consumes.
//!
//! The gate is a Passive Object. Its rule is the pure [`gate`] over the classified sources of one sealed prefix and
//! one authority observation; the writer's own task builds its inputs against the ordered predecessor and calls it
//! once per attempt, after the exact-retry dedupe and the structural lane check and before arm judgment.

use rtdb_fold_persisted::history::RetirementObservation;
use rtdb_format::event::EventAdmission;
use rtdb_value::{
    error::{Anomaly, ConflictKind, Kind, Result},
    time::EventPosition,
};

/// A writer's own order, decided from its committed entry and never from timing: its sources are always Live.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwnerOrder {
    ExpirySweep,
    IndexStageExpiry,
    FamilyEraseResolution,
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

/// One source of a gated arm: the edit that consumes it, its cursor and its key hash (keyed lanes only).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GatedSource<C> {
    pub edit: usize,
    pub cursor: C,
    pub hash: Option<u32>,
    pub evidence: SourceEvidence,
}

/// One recorded source handed to the authority, with the reaction coordinates of the firing that consumes it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordedSource<'a> {
    pub event: EventPosition,
    pub admission: &'a EventAdmission,
    pub labels: &'a [Vec<u8>],
}

/// The firing whose sources the authority decides.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FiringTarget<'a> {
    /// The gated Submit's own recorded admission: the observation must not predate it.
    pub submit_admission: &'a EventAdmission,
    pub enrollment: [u8; 16],
    pub firing: [u8; 16],
    /// The digest of the submitted arm the firing would publish.
    pub effect: [u8; 32],
}

/// The authority's class of one recorded source under its one observation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SourceClass {
    Live,
    Retire,
    Withhold,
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
pub trait FiringAuthority: Send + Sync {
    fn decide(&self, target: FiringTarget<'_>, sources: &[RecordedSource<'_>]) -> Result<Observed>;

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
pub fn gate<C: Clone>(
    sources: Vec<GatedSource<C>>, target: FiringTarget<'_>, authority: &dyn FiringAuthority,
) -> Result<GateVerdict<C>> {
    if sources.is_empty() {
        return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT,
            "The firing cursor does not bind an unconsumed reaction prefix"));
    }
    if sources.iter().any(|source| source.evidence == SourceEvidence::CustodyBusy) {
        return Ok(GateVerdict::Withhold(authority.withheld()));
    }
    let recorded = sources.iter().filter_map(|source| match &source.evidence {
        SourceEvidence::Recorded { event, admission, labels } => Some(RecordedSource { event: *event, admission, labels }),
        _ => None,
    }).collect::<Vec<_>>();
    let (observation, classes) = match authority.decide(target, &recorded)? {
        Observed::Decided { observation, classes } if classes.len() == recorded.len() => (observation, classes),
        Observed::Decided { .. } => return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_EDIT,
            "The firing authority decided a different set of sources")),
        Observed::Withhold => return Ok(GateVerdict::Withhold(authority.withheld())),
        Observed::Drift(refusal) => return Ok(GateVerdict::Drift(refusal)),
    };
    let mut decided = classes.into_iter();
    let mut retired = Vec::new();
    let mut withheld = false;
    for source in sources {
        let class = match &source.evidence {
            SourceEvidence::Masked | SourceEvidence::Absent => SourceClass::Retire,
            SourceEvidence::Owner(_) => SourceClass::Live,
            SourceEvidence::Recorded { .. } => decided.next().expect("one class per recorded source"),
            SourceEvidence::CustodyBusy => SourceClass::Withhold,
        };
        match class {
            SourceClass::Live => {}
            SourceClass::Withhold => withheld = true,
            SourceClass::Retire => retired.push(source),
        }
    }
    Ok(if withheld {
        GateVerdict::Withhold(authority.withheld())
    } else if retired.is_empty() {
        GateVerdict::Live
    } else {
        GateVerdict::Retire { observation, retired }
    })
}

/// The recorded, definite refusal of a firing some of whose sources retired: the client re-evaluates.
pub fn sources_retired() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::ReactionSourcesRetired).code(),
        "A source of the reaction firing is no longer authorized; re-evaluate the remaining sources")
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use rtdb_domain::{admission::AuthorityPosition, names::CellName};
    use rtdb_value::{error::UnavailableKind, position::TxId};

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

    impl FiringAuthority for Authority {
        fn decide(&self, _: FiringTarget<'_>, sources: &[RecordedSource<'_>]) -> Result<Observed> {
            self.calls.lock().unwrap().push(sources.len());
            self.answer.lock().unwrap().take().expect("the authority is consulted at most once")
        }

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
        GatedSource { edit: 0, cursor, hash: Some(cursor), evidence }
    }

    fn recorded(transaction: i64) -> SourceEvidence {
        SourceEvidence::Recorded {
            event: EventPosition { transaction: TxId(transaction), ordinal: 0 }, admission: admission(), labels: Vec::new(),
        }
    }

    fn decided(classes: Vec<SourceClass>) -> Result<Observed> { Ok(Observed::Decided { observation: observation(), classes }) }

    fn run(sources: Vec<GatedSource<u32>>, authority: &Authority) -> Result<GateVerdict<u32>> {
        let submit = admission();
        gate(sources, FiringTarget { submit_admission: &submit, enrollment: [1; 16], firing: [2; 16], effect: [3; 32] }, authority)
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
        let short = Authority::answering(decided(vec![]));
        assert!(run(vec![source(1, recorded(1))], &short).is_err(), "every recorded source needs its own class");
        assert!(run(Vec::new(), &Authority::answering(decided(vec![]))).is_err(), "an empty prefix is refused");
    }

    #[test]
    fn the_retirement_refusal_is_the_recorded_re_evaluate_conflict() {
        assert_eq!(sources_retired().kind, Kind::Conflict(ConflictKind::ReactionSourcesRetired));
    }
}
