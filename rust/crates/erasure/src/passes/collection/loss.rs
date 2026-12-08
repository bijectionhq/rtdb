//! Declared-loss release gate driven by [`rtdb_reclaim::disposal::disposal_verdict`].
//!
//! [`AwaitReason::SuccessorUnrooted`] in `rtdb-reclaim` is the single source of truth for an
//! unrooted declared-loss successor; this module maps it once into [`LossReleaseRefusal`].

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_reclaim::{
    AwaitReason, CheckedEnding, DisposalEvidence, DisposalVerdict, LineageEvidence,
    TombstoneEvidence, disposal_verdict,
};
use rtdb_unit_store::{ObjectStore, collection::CollectionRecords};
use rtdb_value::error::{Anomaly, AnomalyCategory};
use uuid::Uuid;

/// Typed refusal returned when releasing a declared-loss database cannot advance yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LossReleaseRefusal {
    /// The pure reclaim kernel verdict requires waiting before retiring the lost database
    /// (for example [`AwaitReason::SuccessorUnrooted`]).
    Await(AwaitReason),
    /// A storage, log, or erasure-resolution anomaly prevented the release.
    Anomaly(Anomaly),
}

impl From<Anomaly> for LossReleaseRefusal {
    fn from(error: Anomaly) -> Self {
        Self::Anomaly(error)
    }
}

impl LossReleaseRefusal {
    pub fn into_anomaly(self, lost: Uuid) -> Anomaly {
        match self {
            Self::Await(reason) => await_anomaly(lost, reason),
            Self::Anomaly(error) => error,
        }
    }
}

/// Maps a pure kernel [`AwaitReason`] from a loss-release verdict once to [`LossReleaseRefusal`].
pub(crate) fn map_await(reason: AwaitReason) -> LossReleaseRefusal {
    LossReleaseRefusal::Await(reason)
}

fn await_anomaly(lost: Uuid, reason: AwaitReason) -> Anomaly {
    match reason {
        AwaitReason::SuccessorUnrooted { successor } => Anomaly::new(
            AnomalyCategory::Busy,
            "rtdb.reclaim/successor-unrooted",
            format!("{lost} keeps its roots until its successor {successor} registers one of its own"),
        ),
        other => Anomaly::new(
            AnomalyCategory::Busy,
            "rtdb.reclaim/disposal-await",
            format!("{lost} awaits disposal precondition: {other:?}"),
        ),
    }
}

/// Passive: the second witness of a release, read from storage and decided by
/// [`rtdb_reclaim::disposal_verdict`]: the successor the lost `End` names has a registered
/// root of its own. Only [`SuccessorRooted::read`] builds one.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SuccessorRooted {
    lost: Uuid,
}

impl SuccessorRooted {
    pub(crate) fn lost(self) -> Uuid {
        self.lost
    }

    /// Reads whether `lost`'s successor has a registered root and delegates to
    /// [`disposal_verdict`], returning [`LossReleaseRefusal::Await`]`(`[`AwaitReason::SuccessorUnrooted`]`)`
    /// while the successor remains unrooted.
    pub(crate) async fn read(
        store: &UnitStore,
        domain: &str,
        lost: rtdb_log::lost_end::LostEnd,
    ) -> std::result::Result<Self, LossReleaseRefusal> {
        let successor_rooted_or_ended = CollectionRecords::new(store).has_registered_root(lost.successor()).await?;
        let ending = CheckedEnding::lost(lost.db(), lost.end(), Some(lost.successor()))
            .ok_or_else(|| Anomaly::fault("rtdb.reclaim/lost-ending", "LostEnd must name a successor"))?;
        let coverage = super::coverage::StoredGenerations::read(store, domain, lost.db()).await?.through_loss(lost.durable(), lost.end());
        let evidence = DisposalEvidence {
            ending,
            witness: None,
            lineage_destroyed: false,
            successor_rooted_or_ended,
            predicates_resolved: true,
            coverage,
            has_root_objects: true,
            has_root_register: true,
            has_final_retirement: false,
            tombstone: TombstoneEvidence::default(),
            has_fork_staging_writers: false,
            lineage: LineageEvidence::default(),
            remaining_objects: true,
            condemned_until: None,
            progress_swept: false,
            ledger_swept: false,
        };
        match disposal_verdict(&evidence) {
            DisposalVerdict::Await(reason @ AwaitReason::SuccessorUnrooted { .. }) => {
                return Err(map_await(reason));
            }
            DisposalVerdict::Await(reason) => return Err(map_await(reason)),
            DisposalVerdict::Retire(_) | DisposalVerdict::Sweep | DisposalVerdict::Gone(_) => {}
        }
        Ok(Self { lost: lost.db() })
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use logkeeper_contract::{EndCause, Head, Lsn, PoolId, RootBasis};
    use rtdb_log::lost_end::LostEnd;

    use super::*;

    fn lost_witness(db: Uuid, successor: Uuid, end: Lsn) -> LostEnd {
        let named = rtdb_log::log_address::successor_ref(PoolId::new("pool").unwrap(), successor);
        let head = Head::End {
            end,
            root: Some(Bytes::new()),
            chain: [0; 32],
            basis: RootBasis::Empty,
            cause: EndCause::Lost { successor: Some(named) },
            last_masking: Lsn(0),
        };
        LostEnd::checked(db, &head).unwrap()
    }

    #[tokio::test]
    async fn unrooted_successor_maps_kernel_await_reason_to_typed_refusal() {
        let store = rtdb_unit_store::memory::units();
        let lost_db = Uuid::from_u128(10);
        let successor = Uuid::from_u128(20);
        let witness = lost_witness(lost_db, successor, Lsn(0));

        let refused = SuccessorRooted::read(&store, "test", witness).await.unwrap_err();
        assert_eq!(refused, LossReleaseRefusal::Await(AwaitReason::SuccessorUnrooted { successor }));

        CollectionRecords::new(&store)
            .write_root_register(successor, 1, [(1, [9; 32])], None)
            .await
            .unwrap();

        let rooted = SuccessorRooted::read(&store, "test", witness).await.unwrap();
        assert_eq!(rooted.lost(), lost_db);
    }

    #[tokio::test]
    async fn checked_loss_evidence_certifies_the_range_above_its_durable_point_as_dead() {
        let store = rtdb_unit_store::memory::units();
        let lost_db = Uuid::from_u128(12);
        let successor = Uuid::from_u128(22);
        let named = rtdb_log::log_address::successor_ref(PoolId::new("pool").unwrap(), successor);
        let head = Head::End {
            end: Lsn(5),
            root: Some(Bytes::new()),
            chain: [0; 32],
            basis: RootBasis::Lost {
                durable: logkeeper_contract::DurablePoint::Empty,
                evidence: logkeeper_contract::LossEvidence { keepers: Vec::new(), statement: Bytes::new() },
            },
            cause: EndCause::Lost { successor: Some(named) },
            last_masking: Lsn(0),
        };
        let witness = LostEnd::checked(lost_db, &head).unwrap();
        assert_eq!(witness.durable(), Some(0));
        CollectionRecords::new(&store)
            .write_root_register(successor, 1, [(1, [9; 32])], None)
            .await
            .unwrap();

        // Generations 1 to 5 were never durable; the checked loss evidence certifies them dead.
        let rooted = SuccessorRooted::read(&store, "test", witness).await.unwrap();
        assert_eq!(rooted.lost(), lost_db);
    }

    /// The same loss shape without loss evidence in its head certifies nothing past its root and waits.
    #[tokio::test]
    async fn uncertified_loss_range_refuses_with_uncertified_coverage() {
        let store = rtdb_unit_store::memory::units();
        let lost_db = Uuid::from_u128(11);
        let successor = Uuid::from_u128(21);
        let witness = lost_witness(lost_db, successor, Lsn(5));

        CollectionRecords::new(&store)
            .write_root_register(successor, 1, [(1, [9; 32])], None)
            .await
            .unwrap();

        let refused = SuccessorRooted::read(&store, "test", witness).await.unwrap_err();
        assert_eq!(refused, LossReleaseRefusal::Await(AwaitReason::UncertifiedCoverage));
    }
}
