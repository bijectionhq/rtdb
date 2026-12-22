//! Stateless disposal verdict recomputed from fresh evidence (Pass D §2, §3.5, N7, N7a, N7b, X13-g'').

use std::future::Future;

use rtdb_value::{coord::SpaceId, error::Result, timestamp::Timestamp};
use uuid::Uuid;

use crate::{
    evidence::{CheckedEnding, Coverage, EndingKind, LineageEvidence, Witness},
    kernel_step,
};

/// Why an ended database's disposal cannot advance yet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AwaitReason {
    /// Generation-range certification coverage is unknown for an ending that cannot skip coverage.
    UncertifiedCoverage,
    /// A declared-loss database's successor has neither registered a root nor ended.
    SuccessorUnrooted { successor: Uuid },
    /// A dropped database's terminal retention hold has not expired on a keeper-witnessed lower bound.
    RetentionHeld { until: Timestamp },
    /// Fork staging writers are still active for this database.
    ForkStagingActive,
    /// Live fork children or open fork edges still reference this database.
    LineageHoldsRemain,
    /// The family's fence slot still holds an instance this database issued.
    HoldInstanceStands,
}

/// What the order of a drop answers about legal holds. A missing, unreadable or undecided answer counts as a hold.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum OrderedHolds {
    #[default]
    Unknown,
    /// The order carried this decision, stored with the drop.
    Clear { decision: String },
}

/// Whether a legal hold can have been acknowledged after the decision in [`OrderedHolds`] was read.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum LaterHolds {
    /// It can, or nothing is known. This is the answer for every database that is not proven to be an original: a hold on the
    /// installation is still acknowledged while the drop of one of its branches is under way, and the order does not show it.
    /// A decision that the owner of the holds read later ends this wait. It enters here, as a variant that carries it.
    #[default]
    Possible,
    /// The database is an original, and its order names the writer that was frozen before its holds were read. A hold is
    /// committed by that writer, so none came later. The premise is about the owner of the holds, and nothing here checks it:
    /// Bijection freezes the writer first, in `begin_rtdb_disposal`. RTDB's part is `drop_selected`, which refuses the drop if
    /// another writer took over. Bijection's deletion fence does not carry this: it expires, and an abort lifts it.
    ClosedBeforeOrder,
}

/// What was observed of a drop whose generation range is not certified whole.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UnreadEvidence {
    /// The stored incident names at least the uncovered range and every living reader observed now.
    pub recorded: bool,
    pub holds: OrderedHolds,
    pub later_holds: LaterHolds,
    /// No erase of this database can complete any more.
    pub mark_closed: bool,
    pub readers: kernel_step::FamilyReaders,
    pub accounted: bool,
}

impl UnreadEvidence {
    /// Nothing is known, so an uncovered range keeps the database.
    pub fn unknown() -> Self {
        Self {
            recorded: false, holds: OrderedHolds::Unknown, later_holds: LaterHolds::Possible, mark_closed: false,
            readers: kernel_step::FamilyReaders::Unknown, accounted: false,
        }
    }

    fn facts(&self) -> kernel_step::UnreadFacts {
        kernel_step::UnreadFacts {
            recorded: self.recorded,
            no_hold: self.mark_closed && matches!(self.holds, OrderedHolds::Clear { .. }),
            hold_current: matches!(self.later_holds, LaterHolds::ClosedBeforeOrder),
            readers: self.readers,
            accounted: self.accounted,
        }
    }
}

/// Authority to record that one dropped database is destroyed with an uncovered range. Only [`disposal_verdict`] makes one.
///
/// ```compile_fail
/// let admission = rtdb_reclaim::UnreadAdmission(uuid::Uuid::nil());
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct UnreadAdmission(Uuid);

impl UnreadAdmission {
    pub fn database(&self) -> Uuid {
        self.0
    }
}

/// Authority to close the masking mark of one ended database, after which no erase of it can be published. Only
/// [`owed_verdict`] makes one.
///
/// ```compile_fail
/// let admission = rtdb_reclaim::MarkCloseAdmission(uuid::Uuid::nil());
/// ```
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MarkCloseAdmission(Uuid);

impl MarkCloseAdmission {
    pub fn database(&self) -> Uuid {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwedVerdict {
    Close(MarkCloseAdmission),
    /// The erase can never be published. The living relatives are flagged before the mark closes.
    Record,
    Wait,
}

/// Judges what the log of `database` still owes its relatives, before its masking mark closes.
pub fn owed_verdict(database: Uuid, facts: &kernel_step::OwedFacts) -> OwedVerdict {
    match kernel_step::owed_step(facts) {
        kernel_step::OwedStep::Close => OwedVerdict::Close(MarkCloseAdmission(database)),
        kernel_step::OwedStep::Record => OwedVerdict::Record,
        kernel_step::OwedStep::Wait => OwedVerdict::Wait,
    }
}

/// What the `Disposer`'s single `Retire` arm writes for any checked ending variant.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FinalRetirementPlan {
    pub database: Uuid,
    pub include_root_objects: bool,
    pub parent_for_tombstone: Option<Option<Uuid>>,
}

/// Authority to destroy one disposed database's entire generation series.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CondemnedSeries(SpaceId);

impl CondemnedSeries {
    fn from_gone(database: Uuid) -> Self {
        Self(SpaceId::catalog(database.into()))
    }

    pub fn space(&self) -> SpaceId {
        self.0
    }
}

/// Stateless verdict recomputed on every `Disposer::run(db)` pass (Pass D §3.5, N7b).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DisposalVerdict {
    Await(AwaitReason),
    /// Everything but the durable incident is proven. The next verdict, with the incident stored, may retire.
    RecordUnread(UnreadAdmission),
    Retire(FinalRetirementPlan),
    Sweep,
    Gone(CondemnedSeries),
}

/// The ending preserved in a durable final retirement or disposal tombstone.
/// An unsealed fork records its verified inherited cut as its end.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecordedEnding {
    Terminal { end: u64 },
    UnsealedFork { end: u64 },
    Unborn,
    DeclaredLoss,
}

/// Durable admission state, read in tombstone-first order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum DisposalAdmission {
    Pending(CheckedEnding),
    Retired(RecordedEnding),
    Tombstoned(RecordedEnding),
}

/// Projection supplied by the storage-owning disposal driver.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DisposalObservation {
    pub admission: DisposalAdmission,
    pub witness: Option<Witness>,
    pub lineage_destroyed: bool,
    pub successor_rooted_or_ended: bool,
    pub coverage: Coverage,
    pub has_root_objects: bool,
    pub has_root_register: bool,
    pub has_fork_staging_writers: bool,
    pub lineage: LineageEvidence,
    /// True only after complete object, claim, progress and ledger listings all returned empty.
    pub inventory_empty: bool,
    pub issued_instance: bool,
    pub unread: UnreadEvidence,
}

/// Trusted read port of the disposal driver.
/// Implementations must read the admission records, protections and owned prefixes from the same storage domain.
pub trait DisposalRead {
    fn observe_disposal(&self, database: Uuid) -> impl Future<Output = Result<DisposalObservation>> + Send;
}

/// Fresh disposal evidence bound to a database by its storage driver.
///
/// ```compile_fail
/// let evidence = rtdb_reclaim::DisposalEvidence {
///     database: uuid::Uuid::nil(),
///     observation: todo!(),
/// };
/// ```
pub struct DisposalEvidence {
    database: Uuid,
    observation: DisposalObservation,
}

impl DisposalEvidence {
    pub async fn read(database: Uuid, reader: &impl DisposalRead) -> Result<Self> {
        let observation = reader.observe_disposal(database).await?;
        Ok(Self { database, observation })
    }
}

/// A recorded loss has already cleared the successor gate, so its original successor is no longer needed.
fn ending_step(admission: &DisposalAdmission) -> kernel_step::EndingStep<Option<Uuid>> {
    match admission {
        DisposalAdmission::Pending(ending) => match ending.kind() {
            EndingKind::Dropped { .. } => kernel_step::EndingStep::Dropped,
            EndingKind::Lost { successor } => kernel_step::EndingStep::Lost(Some(successor)),
            EndingKind::Unborn => kernel_step::EndingStep::Unborn,
            EndingKind::UnsealedFork { inherited_cut } => kernel_step::EndingStep::UnsealedFork {
                end_position: ending.end_position(), inherited_cut,
            },
        },
        DisposalAdmission::Retired(ending) | DisposalAdmission::Tombstoned(ending) => match ending {
            RecordedEnding::Terminal { .. } => kernel_step::EndingStep::Dropped,
            RecordedEnding::UnsealedFork { end } => kernel_step::EndingStep::UnsealedFork {
                end_position: *end, inherited_cut: *end,
            },
            RecordedEnding::Unborn => kernel_step::EndingStep::Unborn,
            RecordedEnding::DeclaredLoss => kernel_step::EndingStep::Lost(None),
        },
    }
}

/// Returns the active terminal retention (RH) hold deadline if and only if `ending` is
/// [`EndingKind::Dropped`] with `retain_until: Some(until)` and the hold has not been released by
/// an existing tombstone, whole-database lineage destruction, or a keeper-witnessed lower bound
/// reaching `until` (Pass D law 7).
pub fn retention_hold_active(
    ending: &CheckedEnding,
    tombstone_present: bool,
    lineage_destroyed: bool,
    witness: Option<Witness>,
) -> Option<Timestamp> {
    let dropped_until = match ending.kind() {
        EndingKind::Dropped { retain_until } => retain_until.map(|until| until.0),
        EndingKind::Lost { .. } | EndingKind::Unborn | EndingKind::UnsealedFork { .. } => None,
    };
    let witness_lower = witness.map(|witness| witness.lower.0);
    kernel_step::retention_hold_step(dropped_until, tombstone_present, lineage_destroyed, witness_lower).map(Timestamp)
}

/// Computes the next disposal step from fresh evidence alone.
///
/// Key destruction happens ONLY on [`DisposalVerdict::Gone`], which is the sole constructor of
/// [`CondemnedSeries`] (Pass D §2, §3.5, X13-g'').
pub fn disposal_verdict(evidence: &DisposalEvidence) -> DisposalVerdict {
    let db = evidence.database;
    let observed = &evidence.observation;
    let tombstone_present = matches!(observed.admission, DisposalAdmission::Tombstoned(_));
    let held = match observed.admission {
        DisposalAdmission::Pending(ending) => {
            let active = retention_hold_active(&ending, tombstone_present, observed.lineage_destroyed, observed.witness);
            if rtdb_effects::buggify!("reclaim.disposal.recheck_retention_hold", 150_000) {
                debug_assert_eq!(
                    active,
                    retention_hold_active(&ending, tombstone_present, observed.lineage_destroyed, observed.witness)
                );
            }
            active
        }
        DisposalAdmission::Retired(_) | DisposalAdmission::Tombstoned(_) => None,
    };
    let facts = kernel_step::DisposalFacts {
        ending: ending_step(&observed.admission),
        held,
        successor_rooted_or_ended: observed.successor_rooted_or_ended,
        coverage_known: observed.coverage == Coverage::Known,
        has_root_objects: observed.has_root_objects,
        has_root_register: observed.has_root_register,
        has_final_retirement: matches!(observed.admission, DisposalAdmission::Retired(_)),
        tombstone_present,
        has_fork_staging_writers: observed.has_fork_staging_writers,
        lineage_holds: observed.lineage.has_lineage_holds(),
        inventory_empty: observed.inventory_empty,
        issued_instance: observed.issued_instance,
        unread: observed.unread.facts(),
    };
    match kernel_step::disposal_step(facts) {
        kernel_step::Disposal::AwaitHeld(until) => DisposalVerdict::Await(AwaitReason::RetentionHeld { until }),
        kernel_step::Disposal::AwaitSuccessor(Some(successor)) => {
            DisposalVerdict::Await(AwaitReason::SuccessorUnrooted { successor })
        }
        kernel_step::Disposal::AwaitSuccessor(None) => unreachable!("a recorded loss has already retired"),
        kernel_step::Disposal::AwaitCoverage => DisposalVerdict::Await(AwaitReason::UncertifiedCoverage),
        kernel_step::Disposal::AwaitForkStaging => DisposalVerdict::Await(AwaitReason::ForkStagingActive),
        kernel_step::Disposal::AwaitLineage => DisposalVerdict::Await(AwaitReason::LineageHoldsRemain),
        kernel_step::Disposal::AwaitHoldInstance => DisposalVerdict::Await(AwaitReason::HoldInstanceStands),
        kernel_step::Disposal::RecordUnread => DisposalVerdict::RecordUnread(UnreadAdmission(db)),
        kernel_step::Disposal::Retire { include_root_objects, tombstone_names_parent } => {
            DisposalVerdict::Retire(FinalRetirementPlan {
                database: db,
                include_root_objects,
                parent_for_tombstone: tombstone_names_parent.then_some(observed.lineage.parent),
            })
        }
        kernel_step::Disposal::Sweep => DisposalVerdict::Sweep,
        kernel_step::Disposal::Gone => DisposalVerdict::Gone(CondemnedSeries::from_gone(db)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_mark_closes_over_an_owed_erase_only_once_it_is_impossible_and_on_record() {
        use kernel_step::{FamilyReaders, OwedFacts};
        let owed = OwedFacts {
            readers: FamilyReaders::Living, masked: true, published: false, opened_clear: false, impossible: false, recorded: false,
        };
        let closes = |facts| matches!(owed_verdict(DB, &facts), OwedVerdict::Close(admission) if admission.database() == DB);
        assert_eq!(owed_verdict(DB, &owed), OwedVerdict::Wait, "an outage never closes the mark");
        assert_eq!(owed_verdict(DB, &OwedFacts { recorded: true, ..owed }), OwedVerdict::Wait, "nor does an older record");
        assert_eq!(owed_verdict(DB, &OwedFacts { impossible: true, ..owed }), OwedVerdict::Record);
        assert!(closes(OwedFacts { impossible: true, recorded: true, ..owed }));
        assert!(closes(OwedFacts { published: true, ..owed }));
        assert!(closes(OwedFacts { opened_clear: true, ..owed }));
        assert!(closes(OwedFacts { masked: false, ..owed }));
        assert!(closes(OwedFacts { readers: FamilyReaders::Nobody, ..owed }));
        let unknown = OwedFacts { readers: FamilyReaders::Unknown, impossible: true, recorded: true, ..owed };
        assert_eq!(owed_verdict(DB, &unknown), OwedVerdict::Wait, "nobody knows whom to flag");
    }
    use std::{future::ready, pin::pin, task::{Context, Poll, Waker}};

    const DB: Uuid = Uuid::from_u128(1);
    const SUCCESSOR: Uuid = Uuid::from_u128(2);
    const PARENT: Uuid = Uuid::from_u128(3);

    struct Store(DisposalObservation);

    impl DisposalRead for Store {
        fn observe_disposal(&self, database: Uuid) -> impl Future<Output = Result<DisposalObservation>> + Send {
            assert_eq!(database, DB);
            ready(Ok(self.0.clone()))
        }
    }

    fn verdict(store: &Store) -> DisposalVerdict {
        let Poll::Ready(evidence) = pin!(DisposalEvidence::read(DB, store))
            .poll(&mut Context::from_waker(Waker::noop())) else {
            panic!("the in-memory reader is immediately ready");
        };
        disposal_verdict(&evidence.unwrap())
    }

    fn store(ending: CheckedEnding) -> Store {
        Store(DisposalObservation {
            admission: DisposalAdmission::Pending(ending),
            witness: None,
            lineage_destroyed: false,
            successor_rooted_or_ended: false,
            coverage: Coverage::Unknown,
            has_root_objects: false,
            has_root_register: false,
            has_fork_staging_writers: false,
            lineage: LineageEvidence { parent: Some(PARENT), ..LineageEvidence::default() },
            inventory_empty: true,
            issued_instance: false,
            unread: UnreadEvidence::unknown(),
        })
    }

    #[test]
    fn an_order_without_a_hold_decision_keeps_an_uncovered_drop() {
        let mut store = store(CheckedEnding::dropped(DB, 7, None));
        store.0.unread = UnreadEvidence {
            recorded: false, holds: OrderedHolds::Clear { decision: "none stands".into() },
            later_holds: LaterHolds::ClosedBeforeOrder, mark_closed: true,
            readers: kernel_step::FamilyReaders::Living, accounted: true,
        };
        let DisposalVerdict::RecordUnread(admission) = verdict(&store) else { panic!("the incident must be asked for first") };
        assert_eq!(admission.database(), DB);
        store.0.unread.recorded = true;
        assert!(matches!(verdict(&store), DisposalVerdict::Retire(_)));
        store.0.unread.holds = OrderedHolds::Unknown;
        assert_eq!(verdict(&store), DisposalVerdict::Await(AwaitReason::UncertifiedCoverage));
        store.0.unread.holds = OrderedHolds::Clear { decision: "none stands".into() };
        store.0.unread.later_holds = LaterHolds::Possible;
        assert_eq!(verdict(&store), DisposalVerdict::Await(AwaitReason::UncertifiedCoverage), "a branch can be held after its order");
        store.0.unread.later_holds = LaterHolds::ClosedBeforeOrder;
        store.0.unread.mark_closed = false;
        assert_eq!(verdict(&store), DisposalVerdict::Await(AwaitReason::UncertifiedCoverage));
    }

    #[test]
    fn only_a_fork_end_at_the_inherited_cut_skips_coverage() {
        assert!(CheckedEnding::unsealed_fork(DB, 8, 7).is_none());
        assert!(CheckedEnding::unsealed_fork(DB, 6, 7).is_none());
        let fork = CheckedEnding::unsealed_fork(DB, 7, 7).unwrap();
        let mut fork_store = store(fork);
        assert!(matches!(verdict(&fork_store), DisposalVerdict::Retire(_)));
        let ending = RecordedEnding::UnsealedFork { end: 7 };
        fork_store.0.admission = DisposalAdmission::Retired(ending);
        assert!(matches!(verdict(&fork_store), DisposalVerdict::Retire(_)));
        fork_store.0.admission = DisposalAdmission::Tombstoned(ending);
        assert!(matches!(verdict(&fork_store), DisposalVerdict::Gone(_)));
        assert_eq!(verdict(&store(CheckedEnding::dropped(DB, 7, None))),
            DisposalVerdict::Await(AwaitReason::UncertifiedCoverage));
    }

    #[test]
    fn a_loss_needs_a_successor_and_certification_before_retiring() {
        assert!(CheckedEnding::lost(DB, 5, None).is_none());
        let mut store = store(CheckedEnding::lost(DB, 5, Some(SUCCESSOR)).unwrap());
        assert_eq!(verdict(&store), DisposalVerdict::Await(AwaitReason::SuccessorUnrooted { successor: SUCCESSOR }));
        store.0.successor_rooted_or_ended = true;
        assert_eq!(verdict(&store), DisposalVerdict::Await(AwaitReason::UncertifiedCoverage));
        store.0.coverage = Coverage::Known;
        store.0.lineage.has_open_edges = true;
        assert_eq!(verdict(&store), DisposalVerdict::Retire(FinalRetirementPlan {
            database: DB, include_root_objects: true, parent_for_tombstone: None,
        }));
        store.0.admission = DisposalAdmission::Retired(RecordedEnding::DeclaredLoss);
        assert_eq!(verdict(&store), DisposalVerdict::Await(AwaitReason::LineageHoldsRemain));
        store.0.lineage.has_open_edges = false;
        store.0.successor_rooted_or_ended = false;
        store.0.coverage = Coverage::Unknown;
        assert_eq!(verdict(&store), DisposalVerdict::Await(AwaitReason::UncertifiedCoverage));
        store.0.coverage = Coverage::Known;
        assert_eq!(verdict(&store), DisposalVerdict::Retire(FinalRetirementPlan {
            database: DB, include_root_objects: false, parent_for_tombstone: Some(Some(PARENT)),
        }));
    }

    #[test]
    fn only_the_keeper_lower_bound_or_destruction_releases_an_unadmitted_hold() {
        let mut store = store(CheckedEnding::dropped(DB, 5, Some(Timestamp(100))));
        store.0.coverage = Coverage::Known;
        store.0.witness = Some(Witness { lower: Timestamp(99), upper: Timestamp(105) });
        assert_eq!(verdict(&store), DisposalVerdict::Await(AwaitReason::RetentionHeld { until: Timestamp(100) }));
        store.0.lineage_destroyed = true;
        assert!(matches!(verdict(&store), DisposalVerdict::Retire(_)));
        store.0.lineage_destroyed = false;
        store.0.witness = Some(Witness { lower: Timestamp(100), upper: Timestamp(105) });
        assert!(matches!(verdict(&store), DisposalVerdict::Retire(_)));
    }

    #[test]
    fn a_series_grant_requires_admission_and_a_complete_observed_sweep() {
        let mut store = store(CheckedEnding::dropped(DB, 5, None));
        store.0.coverage = Coverage::Known;
        assert!(matches!(verdict(&store), DisposalVerdict::Retire(_)));
        store.0.admission = DisposalAdmission::Retired(RecordedEnding::Terminal { end: 5 });
        assert!(matches!(verdict(&store), DisposalVerdict::Retire(_)));
        store.0.admission = DisposalAdmission::Tombstoned(RecordedEnding::Terminal { end: 5 });
        store.0.inventory_empty = false;
        assert_eq!(verdict(&store), DisposalVerdict::Sweep);
        store.0.inventory_empty = true;
        store.0.has_root_objects = true;
        assert_eq!(verdict(&store), DisposalVerdict::Sweep);
        store.0.has_root_objects = false;
        store.0.has_fork_staging_writers = true;
        assert_eq!(verdict(&store), DisposalVerdict::Await(AwaitReason::ForkStagingActive));
        store.0.has_fork_staging_writers = false;
        let DisposalVerdict::Gone(grant) = verdict(&store) else { panic!("swept database must be gone") };
        assert_eq!(grant.space(), SpaceId::catalog(DB.into()));
    }
}
