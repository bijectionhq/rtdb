//! Stateless disposal verdict recomputed from fresh evidence (Pass D §2, §3.5, N7, N7a, N7b, X13-g'').

#[path = "disposal_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disposal_w50_step;

#[path = "disposal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod disposal_step;
use disposal_step as step;

use std::future::Future;

use rtdb_value::{error::Result, timestamp::Timestamp};
use uuid::Uuid;

use crate::{
    admission::UnreadAdmission,
    condemned::CondemnedSeries,
    evidence::{BIRTH_POSITION, CheckedEnding, Coverage, EndingKind, LineageEvidence, Witness},
    kernel_step::{self, EndedBranch, StatementDigest, LaterHolds},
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
    /// Live fork children or open fork edges still reference this database.
    LineageHoldsRemain,
    /// The family's fence slot still holds an instance this database issued.
    HoldInstanceStands,
}

/// What the order of a drop states for its family. A missing or unreadable statement, and one about the target alone, count as a
/// hold.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum OrderedHolds {
    #[default]
    Unknown,
    /// The order carried this statement, stored with the drop. `listed` is the database that the owner's records name, and
    /// `None` counts as another one than the dropped. `ended` is the branch whose recorded end it names, and
    /// `writer_epoch` the writer it was ordered against. `ruling` names the owner's statement, and is `None` for the end of a branch.
    Clear { decision: String, listed: Option<u128>, ended: Option<EndedBranch>, writer_epoch: Option<u64>, ruling: Option<StatementDigest> },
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
        let ((mark_closed, later_holds), (recorded, readers, accounted)) = step::unknown_evidence();
        Self { recorded, holds: OrderedHolds::Unknown, later_holds, mark_closed, readers, accounted }
    }

    fn facts(&self) -> kernel_step::UnreadFacts {
        kernel_step::UnreadFacts {
            recorded: self.recorded,
            no_hold: self.mark_closed && matches!(self.holds, OrderedHolds::Clear { .. }),
            hold_current: !matches!(self.later_holds, LaterHolds::Possible),
            readers: self.readers,
            accounted: self.accounted,
        }
    }
}

/// What the `Disposer`'s single `Retire` arm writes for any checked ending variant.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FinalRetirementPlan {
    pub database: Uuid,
    pub include_root_objects: bool,
    pub parent_for_tombstone: Option<Option<Uuid>>,
}

/// Stateless verdict recomputed on every `Disposer::run(db)` pass (Pass D §3.5, N7b).
/// `Gone` carries an authority that serves once, so a verdict is not copied either.
#[derive(Debug, Eq, PartialEq)]
pub enum DisposalVerdict {
    Await(AwaitReason),
    /// Everything but the durable incident is proven. The next verdict, with the incident stored, may retire.
    RecordUnread(UnreadAdmission),
    Retire(FinalRetirementPlan),
    Sweep,
    Gone(CondemnedSeries),
}

/// The ending preserved in a durable final retirement or disposal tombstone.
/// The end is a position of the database's own log, so an unsealed fork ends where that log was born.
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
        let read = reader.observe_disposal(database).await;
        let (id, observation) = step::bind_read(database.as_u128(), read)?;
        Ok(Self { database: Uuid::from_u128(id), observation })
    }
}

/// A recorded loss has already cleared the successor gate, so its original successor is no longer needed.
fn ending_step(admission: &DisposalAdmission) -> kernel_step::EndingStep<Option<Uuid>> {
    match admission {
        DisposalAdmission::Pending(ending) => match ending.kind() {
            EndingKind::Dropped { .. } => kernel_step::EndingStep::Dropped,
            EndingKind::Lost { successor } => kernel_step::EndingStep::Lost(Some(successor)),
            EndingKind::Unborn => kernel_step::EndingStep::Unborn,
            EndingKind::UnsealedFork => kernel_step::EndingStep::UnsealedFork {
                end_position: ending.end_position(), inherited_cut: BIRTH_POSITION,
            },
        },
        DisposalAdmission::Retired(ending) | DisposalAdmission::Tombstoned(ending) => match ending {
            RecordedEnding::Terminal { .. } => kernel_step::EndingStep::Dropped,
            RecordedEnding::UnsealedFork { end } => kernel_step::EndingStep::UnsealedFork {
                end_position: *end, inherited_cut: BIRTH_POSITION,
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
        EndingKind::Lost { .. } | EndingKind::Unborn | EndingKind::UnsealedFork => None,
    };
    let witness_lower = witness.map(|witness| witness.lower.0);
    kernel_step::retention_hold_step(dropped_until, tombstone_present, lineage_destroyed, witness_lower).map(Timestamp)
}

fn pending_hold(observed: &DisposalObservation, tombstone_present: bool) -> Option<Timestamp> {
    match observed.admission {
        DisposalAdmission::Pending(ending) => {
            let active = retention_hold_active(&ending, tombstone_present, observed.lineage_destroyed, observed.witness);
            if rtdb_buggify::buggify!("reclaim.disposal.recheck_retention_hold", 150_000) {
                debug_assert_eq!(
                    active,
                    retention_hold_active(&ending, tombstone_present, observed.lineage_destroyed, observed.witness)
                );
            }
            active
        }
        DisposalAdmission::Retired(_) | DisposalAdmission::Tombstoned(_) => None,
    }
}

/// Computes the next disposal step from fresh evidence alone.
///
/// Key destruction happens ONLY on [`DisposalVerdict::Gone`], whose [`CondemnedSeries`] only the kernel step's own
/// answer forms (Pass D §2, §3.5, X13-g'').
pub fn disposal_verdict(evidence: &DisposalEvidence) -> DisposalVerdict {
    let db = evidence.database;
    let observed = &evidence.observation;
    let tombstone_present = matches!(observed.admission, DisposalAdmission::Tombstoned(_));
    let held = pending_hold(observed, tombstone_present);
    let facts = kernel_step::DisposalFacts {
        ending: ending_step(&observed.admission),
        held,
        successor_rooted_or_ended: observed.successor_rooted_or_ended,
        coverage_known: observed.coverage == Coverage::Known,
        has_root_objects: observed.has_root_objects,
        has_root_register: observed.has_root_register,
        has_final_retirement: matches!(observed.admission, DisposalAdmission::Retired(_)),
        tombstone_present,
        lineage_holds: observed.lineage.has_lineage_holds(),
        inventory_empty: observed.inventory_empty,
        issued_instance: observed.issued_instance,
        unread: observed.unread.facts(),
    };
    let step = match CondemnedSeries::decide(db.into(), facts) {
        Ok(condemned) => return DisposalVerdict::Gone(condemned),
        Err(step) => step,
    };
    let step = match UnreadAdmission::decide(db, step) {
        Ok(admission) => return DisposalVerdict::RecordUnread(admission),
        Err(step) => step,
    };
    remaining_verdict(db, observed.lineage.parent, step)
}

fn remaining_verdict(
    db: Uuid, parent: Option<Uuid>, step: kernel_step::Disposal<Timestamp, Option<Uuid>>,
) -> DisposalVerdict {
    match step {
        kernel_step::Disposal::AwaitHeld(until) => DisposalVerdict::Await(AwaitReason::RetentionHeld { until }),
        kernel_step::Disposal::AwaitSuccessor(Some(successor)) => {
            DisposalVerdict::Await(AwaitReason::SuccessorUnrooted { successor })
        }
        kernel_step::Disposal::AwaitCoverage
        // A recorded loss has retired, and the authorities above take an admitted incident and a condemned series.
        // Without one of them nothing is certified, so the database stays.
        | kernel_step::Disposal::AwaitSuccessor(None)
        | kernel_step::Disposal::RecordUnread
        | kernel_step::Disposal::Gone => DisposalVerdict::Await(AwaitReason::UncertifiedCoverage),
        kernel_step::Disposal::AwaitLineage => DisposalVerdict::Await(AwaitReason::LineageHoldsRemain),
        kernel_step::Disposal::AwaitHoldInstance => DisposalVerdict::Await(AwaitReason::HoldInstanceStands),
        kernel_step::Disposal::Retire { include_root_objects, tombstone_names_parent } => {
            DisposalVerdict::Retire(FinalRetirementPlan {
                database: db,
                include_root_objects,
                parent_for_tombstone: disposal_w50_step::tombstone_parent(tombstone_names_parent, parent),
            })
        }
        kernel_step::Disposal::Sweep => DisposalVerdict::Sweep,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admission::{OwedVerdict, owed_verdict};

    #[test]
    fn a_mark_closes_over_an_owed_erase_only_once_it_is_impossible_and_on_record() {
        use kernel_step::{FamilyReaders, OwedFacts};
        let owed = OwedFacts {
            readers: FamilyReaders::Living, masked: true, published: false, opened_clear: false, impossible: false, recorded: false,
        };
        let closes = |facts| matches!(owed_verdict(DB, &facts), OwedVerdict::Close(admission) if admission.database() == DB);
        assert_eq!(owed_verdict(DB, &owed), OwedVerdict::Wait, "no refusal closes the mark over a whole log");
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
    use rtdb_storage_encoding::coord::SpaceId;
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
            lineage: LineageEvidence { parent: Some(PARENT), ..LineageEvidence::default() },
            inventory_empty: true,
            issued_instance: false,
            unread: UnreadEvidence::unknown(),
        })
    }

    #[test]
    fn an_order_without_a_statement_keeps_an_uncovered_drop() {
        let mut store = store(CheckedEnding::dropped(DB, 7, None));
        store.0.unread = UnreadEvidence {
            recorded: false, holds: OrderedHolds::Clear { decision: "none stands".into(), listed: Some(1), ended: None, writer_epoch: Some(1), ruling: None },
            later_holds: LaterHolds::ClosedBeforeOrder, mark_closed: true,
            readers: kernel_step::FamilyReaders::Living, accounted: true,
        };
        let DisposalVerdict::RecordUnread(admission) = verdict(&store) else { panic!("the incident must be asked for first") };
        assert_eq!(admission.database(), DB);
        store.0.unread.recorded = true;
        assert!(matches!(verdict(&store), DisposalVerdict::Retire(_)));
        store.0.unread.holds = OrderedHolds::Unknown;
        assert_eq!(verdict(&store), DisposalVerdict::Await(AwaitReason::UncertifiedCoverage));
        store.0.unread.holds = OrderedHolds::Clear { decision: "none stands".into(), listed: Some(1), ended: None, writer_epoch: Some(1), ruling: None };
        store.0.unread.later_holds = LaterHolds::Possible;
        assert_eq!(verdict(&store), DisposalVerdict::Await(AwaitReason::UncertifiedCoverage), "a branch can be held after its order");
        store.0.unread.later_holds = LaterHolds::ClosedBeforeOrder;
        store.0.unread.mark_closed = false;
        assert_eq!(verdict(&store), DisposalVerdict::Await(AwaitReason::UncertifiedCoverage));
    }

    #[test]
    fn only_a_child_without_a_record_of_its_own_skips_coverage() {
        assert!(CheckedEnding::unsealed_fork(DB, 1).is_none());
        let fork = CheckedEnding::unsealed_fork(DB, 0).unwrap();
        let mut fork_store = store(fork);
        assert!(matches!(verdict(&fork_store), DisposalVerdict::Retire(_)));
        let ending = RecordedEnding::UnsealedFork { end: 0 };
        fork_store.0.admission = DisposalAdmission::Retired(ending);
        assert!(matches!(verdict(&fork_store), DisposalVerdict::Retire(_)));
        fork_store.0.admission = DisposalAdmission::Tombstoned(ending);
        assert!(matches!(verdict(&fork_store), DisposalVerdict::Gone(_)));
        fork_store.0.admission = DisposalAdmission::Retired(RecordedEnding::UnsealedFork { end: 7 });
        assert_eq!(verdict(&fork_store), DisposalVerdict::Await(AwaitReason::UncertifiedCoverage));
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
        let DisposalVerdict::Gone(grant) = verdict(&store) else { panic!("swept database must be gone") };
        assert_eq!(grant.space(), SpaceId::catalog(DB.into()));
    }
}
