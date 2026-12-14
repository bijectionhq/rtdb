//! Stateless disposal verdict recomputed from fresh evidence (Pass D §2, §3.5, N7, N7a, N7b, X13-g'').

use std::future::Future;

use rtdb_blob::key::ObjectKey;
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
    Tombstoned { ending: RecordedEnding, key: ObjectKey, has_final_retirement: bool },
}

/// Inventory of database-owned prefixes, including upload claims and retirement records.
/// Each list must come from the same database and be complete for the corresponding prefixes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DisposalInventory {
    pub objects_and_claims: Vec<ObjectKey>,
    pub progress: Vec<ObjectKey>,
    pub ledger: Vec<ObjectKey>,
}

/// Projection supplied by the storage-owning disposal driver.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DisposalObservation {
    pub admission: DisposalAdmission,
    pub witness: Option<Witness>,
    pub lineage_destroyed: bool,
    pub successor_rooted_or_ended: bool,
    pub coverage: Coverage,
    pub newest_root: Option<u64>,
    pub has_root_register: bool,
    pub has_fork_staging_writers: bool,
    pub lineage: LineageEvidence,
    pub inventory: DisposalInventory,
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
        DisposalAdmission::Retired(ending) | DisposalAdmission::Tombstoned { ending, .. } => match ending {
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
    let tombstone_present = matches!(observed.admission, DisposalAdmission::Tombstoned { .. });
    let held = match observed.admission {
        DisposalAdmission::Pending(ending) => {
            retention_hold_active(&ending, tombstone_present, observed.lineage_destroyed, observed.witness)
        }
        DisposalAdmission::Retired(_) | DisposalAdmission::Tombstoned { .. } => None,
    };
    let facts = kernel_step::DisposalFacts {
        ending: ending_step(&observed.admission),
        held,
        successor_rooted_or_ended: observed.successor_rooted_or_ended,
        coverage_known: observed.coverage == Coverage::Known,
        has_root_objects: observed.newest_root.is_some(),
        has_root_register: observed.has_root_register,
        has_final_retirement: match observed.admission {
            DisposalAdmission::Pending(_) => false,
            DisposalAdmission::Retired(_) => true,
            DisposalAdmission::Tombstoned { has_final_retirement, .. } => has_final_retirement,
        },
        tombstone_present,
        has_fork_staging_writers: observed.has_fork_staging_writers,
        lineage_holds: observed.lineage.has_lineage_holds(),
        remaining_objects: !observed.inventory.objects_and_claims.is_empty(),
        progress_swept: tombstone_present && observed.inventory.progress.is_empty(),
        ledger_swept: tombstone_present && observed.inventory.ledger.is_empty(),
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
        kernel_step::Disposal::Retire { include_root_objects, tombstone_names_parent } => {
            DisposalVerdict::Retire(FinalRetirementPlan {
                database: db,
                include_root_objects,
                parent_for_tombstone: tombstone_names_parent.then_some(observed.lineage.parent),
            })
        }
        kernel_step::Disposal::Sweep => match observed.admission {
            DisposalAdmission::Retired(_) => {
                if !facts.coverage_known && !kernel_step::skips_coverage_step(&facts.ending) {
                    DisposalVerdict::Await(AwaitReason::UncertifiedCoverage)
                } else {
                    DisposalVerdict::Retire(FinalRetirementPlan {
                        database: db,
                        include_root_objects: false,
                        parent_for_tombstone: Some(observed.lineage.parent),
                    })
                }
            }
            DisposalAdmission::Pending(_) | DisposalAdmission::Tombstoned { .. } => DisposalVerdict::Sweep,
        },
        // Key destruction happens only on Gone, the sole constructor of the condemned series.
        kernel_step::Disposal::Gone => DisposalVerdict::Gone(CondemnedSeries::from_gone(db)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
            newest_root: None,
            has_root_register: false,
            has_fork_staging_writers: false,
            lineage: LineageEvidence { parent: Some(PARENT), ..LineageEvidence::default() },
            inventory: DisposalInventory { objects_and_claims: vec![], progress: vec![], ledger: vec![] },
        })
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
        fork_store.0.admission = DisposalAdmission::Tombstoned {
            ending,
            key: ObjectKey::new("collection/tombstone/observed").unwrap(),
            has_final_retirement: false,
        };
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
        store.0.admission = DisposalAdmission::Tombstoned {
            ending: RecordedEnding::Terminal { end: 5 },
            key: ObjectKey::new("collection/tombstone/observed").unwrap(),
            has_final_retirement: false,
        };
        store.0.inventory = DisposalInventory {
            objects_and_claims: vec![ObjectKey::new("collection/claims/observed").unwrap()],
            progress: vec![ObjectKey::new("progress/observed").unwrap()],
            ledger: vec![ObjectKey::new("ledger/observed").unwrap()],
        };
        assert_eq!(verdict(&store), DisposalVerdict::Sweep);
        store.0.inventory.objects_and_claims.clear();
        assert_eq!(verdict(&store), DisposalVerdict::Sweep);
        store.0.inventory.progress.clear();
        assert_eq!(verdict(&store), DisposalVerdict::Sweep);
        store.0.inventory.ledger.clear();
        store.0.has_fork_staging_writers = true;
        assert_eq!(verdict(&store), DisposalVerdict::Await(AwaitReason::ForkStagingActive));
        store.0.has_fork_staging_writers = false;
        let DisposalVerdict::Gone(grant) = verdict(&store) else { panic!("swept database must be gone") };
        assert_eq!(grant.space(), SpaceId::catalog(DB.into()));
    }
}
