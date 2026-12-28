#[path = "scan_admission_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scan_admission_step;

use std::collections::BTreeSet;
use std::sync::Arc;

pub use rtdb_budget::traffic_lane::{
    LaneConcurrencyGate, LaneConcurrencyLimits, LaneConcurrencySnapshot, LanePermit, TrafficLane,
};
use bijection_effects::Tick;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_plan::{Scan, access::{IdentityParameters, TableKeys}};
use rtdb_storage_encoding::id::Iid;
use rtdb_value::{error::{Anomaly, Result}, value::Value};

use crate::{CatalogSnapshot, QueryContext};

/// Default total concurrent scan budget per host when no tighter limit is configured.
pub const DEFAULT_MAX_CONCURRENT_SCANS: usize = 64;

/// Passive lane-isolated scan concurrency budget protecting [`TrafficLane::Interactive`] headroom
/// from [`TrafficLane::Bulk`] and [`TrafficLane::Background`] saturation, while fast-rejecting
/// expired deadlines before acquiring any scan permit.
#[derive(Clone, Debug)]
pub struct ScanAdmissionBudget {
    gate: Arc<LaneConcurrencyGate>,
}

impl Default for ScanAdmissionBudget {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_MAX_CONCURRENT_SCANS)
    }
}

impl ScanAdmissionBudget {
    pub fn new(limits: LaneConcurrencyLimits) -> Self {
        Self {
            gate: LaneConcurrencyGate::new(limits),
        }
    }

    pub fn with_capacity(total: usize) -> Self {
        Self::new(LaneConcurrencyLimits::from_total(total))
    }

    pub fn snapshot(&self) -> LaneConcurrencySnapshot {
        self.gate.snapshot()
    }

    /// Rejects expired deadlines immediately before touching scan concurrency, then acquires a
    /// [`LanePermit`] for `lane`.
    pub fn admit(&self, lane: TrafficLane, deadline: Option<Tick>, now: Tick) -> Result<LanePermit> {
        check_deadline(deadline, now)?;
        self.gate.try_acquire(lane)
    }
}

fn check_deadline(deadline: Option<Tick>, now: Tick) -> Result<()> {
    scan_admission_step::deadline_result(deadline.map(|cutoff| now < cutoff)).map_err(|()| {
        Anomaly::from_code(crate::errors::DEADLINE_EXCEEDED, "The request deadline expired before scan admission")
    })
}

/// The IIDs the scan's `_id` predicate selects, under the key of the database the catalog captured for it.
pub(crate) struct ScanParameters<'a>(pub(crate) rtdb_eval::Parameters<'a>);

impl IdentityParameters for ScanParameters<'_> {
    fn known(&self, index: usize) -> Option<&Value> { self.0.known(index) }
    fn arrow_cell(&self, index: usize) -> Option<rtdb_columnar::ArrowCell<'_>> { self.0.arrow_cell(index) }
}

pub(crate) struct ScanAdmission;

impl ScanAdmission {
    pub(crate) fn admit_scan(context: &QueryContext) -> Result<Option<LanePermit>> {
        let now = context.monotonic_now();
        let deadline = context.deadline();
        match context.scan_admission() {
            Some(budget) => scan_admission_step::metered(budget.admit(context.traffic_lane(), deadline, now)),
            None => scan_admission_step::unmetered(check_deadline(deadline, now)),
        }
    }

    pub(crate) fn require_table(catalog: &CatalogSnapshot, scan: &Scan) -> Result<()> {
        if !catalog.permits_table(&scan.table.name) {
            return Err(Anomaly::from_code(crate::errors::SCAN_SCOPE, "The relation is outside the admitted scan scope"));
        }
        // Check the captured inventory before a share, label or empty predicate can omit an owner.
        let database = catalog.database(&scan.table.name.database)?;
        if database.partitions().is_empty() {
            return Err(Anomaly::from_code(crate::errors::NO_PARTITION, "A stored scan requires a captured partition"));
        }
        if database.basis().is_none() {
            return Err(Anomaly::from_code(rtdb_fold_core::errors::INVALID_TEMPORAL_BASIS,
                "The captured partition has no addressable temporal basis"));
        }
        for partition in database.partitions() {
            partition.require_pinned(&scan.table.name.table)?;
        }
        Ok(())
    }

    pub(crate) fn inferred_iids(
        scan: &Scan, first: Option<&Snapshot>, parameters: rtdb_eval::Parameters<'_>,
    ) -> Option<BTreeSet<Iid>> {
        let rows = scan_admission_step::known_rows(first?.row_iids(&scan.table.name.table))?;
        TableKeys::for_scan(scan, &ScanParameters(parameters), &rows).into_iids()
    }

    pub(crate) fn normalize(
        mut scan: Scan,
        catalog: &CatalogSnapshot,
        first: Option<&Snapshot>,
        parameters: rtdb_eval::Parameters<'_>,
    ) -> Result<Scan> {
        Self::require_table(catalog, &scan)?;
        let points = scan_admission_step::has_points(scan.access.points());
        let source = scan_admission_step::inference_source(points, first);
        if let Some(iids) = Self::inferred_iids(&scan, source, parameters) {
            scan.access.restrict(iids);
        }
        // Parameter binding can reveal a point lookup after claim selection.
        if scan.access.points().is_some()
            && scan.access.claim().is_some_and(|claim| claim.kind == rtdb_format::spatial_index_spec::SPATIAL_KIND)
        {
            scan.access.set_claim(None);
        }
        Ok(scan)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::time::{Duration, Instant as StdInstant};

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_fold_persisted::read::over_bare_snapshot;
    use rtdb_plan::Scan;
    use rtdb_unit_store::cache::BufferPool;
    use {rtdb_value::{error::{InterruptedKind, Kind, Overload}, id::TableRef, timestamp::Timestamp}, rtdb_domain::scope::ScopeFilter};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{
        DatabaseSnapshot, Observation, QueryHost, QueryOptions, ReadSettings,
        execution::Execution, scan::ScanCursor,
    };

    #[test]
    fn interactive_headroom_survives_bulk_and_background_saturation() {
        let budget = ScanAdmissionBudget::new(LaneConcurrencyLimits::new(5, 3, 2, 1));
        let now = Tick::from_std(StdInstant::now());
        let live = Some(now + Duration::from_secs(1));

        let b1 = budget.admit(TrafficLane::Bulk, live, now).unwrap();
        let b2 = budget.admit(TrafficLane::Bulk, live, now).unwrap();
        assert_eq!(
            budget.admit(TrafficLane::Bulk, live, now).unwrap_err().overload(),
            Some(Overload::IoLane),
        );
        assert_eq!(
            budget.admit(TrafficLane::Background, live, now).unwrap_err().overload(),
            Some(Overload::IoLane),
        );

        let i1 = budget.admit(TrafficLane::Interactive, live, now).unwrap();
        let i2 = budget.admit(TrafficLane::Interactive, live, now).unwrap();
        let i3 = budget.admit(TrafficLane::Interactive, live, now).unwrap();
        assert_eq!(budget.snapshot().active_interactive, 3);
        assert_eq!(budget.snapshot().active_bulk, 2);
        assert_eq!(
            budget.admit(TrafficLane::Interactive, live, now).unwrap_err().overload(),
            Some(Overload::IoLane),
        );

        drop((b1, b2));
        let bg = budget.admit(TrafficLane::Background, live, now).unwrap();
        assert_eq!(
            budget.admit(TrafficLane::Background, live, now).unwrap_err().overload(),
            Some(Overload::IoLane),
        );
        drop((i1, i2, i3, bg));
        assert_eq!(budget.snapshot().active_total(), 0);
    }

    #[test]
    fn expired_deadline_fast_rejects_before_acquiring_scan_permit() {
        let budget = ScanAdmissionBudget::new(LaneConcurrencyLimits::new(4, 2, 2, 1));
        let base = Tick::from_std(StdInstant::now());
        let now = base + Duration::from_millis(500);

        for expired in [now, base + Duration::from_millis(100)] {
            for lane in [TrafficLane::Interactive, TrafficLane::Bulk, TrafficLane::Background] {
                let err = budget.admit(lane, Some(expired), now).unwrap_err();
                assert_eq!(err.code, crate::errors::DEADLINE_EXCEEDED);
                assert_eq!(err.kind, Kind::Interrupted(InterruptedKind::DeadlineExceeded));
                assert_eq!(budget.snapshot().active_total(), 0);
            }
        }

        // Even when bulk is saturated, an expired request fails with DeadlineExceeded rather than Overload.
        let _b1 = budget.admit(TrafficLane::Bulk, None, now).unwrap();
        let _b2 = budget.admit(TrafficLane::Bulk, None, now).unwrap();
        let err = budget.admit(TrafficLane::Bulk, Some(now), now).unwrap_err();
        assert_eq!(err.kind, Kind::Interrupted(InterruptedKind::DeadlineExceeded));
    }

    #[tokio::test]
    async fn scan_cursor_open_enforces_lane_headroom_and_expired_deadline_fast_reject() {
        use rtdb_eval::parameters::BoundParameters;
        use rtdb_fold_persisted::PartitionState;
        use rtdb_format::trie::TrieConfig;
        use rtdb_plan::{QualifiedTable, ScanAccess, TableBinding, TemporalFilter};
        use rtdb_query_operators::expression_execution::OuterRows;

        let monotonic = rtdb_effects::system::monotonic();
        let memory = MemoryBudget::new(64 << 20);
        let storage = Arc::new(BufferPool::in_memory(1 << 20, Arc::clone(&monotonic)));
        let state = PartitionState::empty(TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let snapshot = state.value().snapshot();
        let catalog = CatalogSnapshot::new(
            "db",
            BTreeMap::from([(
                "db".into(),
                DatabaseSnapshot::from_read(
                    over_bare_snapshot(snapshot),
                    storage,
                    crate::open_source,
                ),
            )]),
        )
        .unwrap();
        let budget = Arc::new(ScanAdmissionBudget::new(LaneConcurrencyLimits::new(3, 2, 1, 1)));
        let host = QueryHost {
            monotonic: Some(Arc::clone(&monotonic)),
            scan_admission: Some(Arc::clone(&budget)),
            ..QueryHost::detached()
        };
        let scan = Scan {
            table: TableBinding::new(
                QualifiedTable { database: "db".into(), table: TableRef::new("public", "items") },
                Some(1),
                BTreeMap::new().into(),
            ),
            columns: Vec::new(),
            access: ScanAccess::default(),
            system_time: TemporalFilter::All,
            valid_time: TemporalFilter::All,
            clamp_valid_time: false,
            predicates: Vec::new(),
            nullness: Default::default(),
            includes_expired: false,
        };
        let cancel = CancellationToken::new();

        let execution = |host: &QueryHost, lane: TrafficLane, deadline: Option<Tick>| {
            let settings = ReadSettings {
                traffic_lane: lane,
                deadline,
                ..ReadSettings::at(Timestamp(1_000), "UTC", crate::Asker::nobody(), ScopeFilter::Unrestricted, crate::DeliveryGuard::Unguarded(crate::Unguarded::Internal))
            };
            let context = QueryContext::hosted(
                catalog.clone(),
                host.clone(),
                Observation::unobserved(),
                settings,
                Arc::clone(&memory),
                QueryOptions::default(),
                &cancel,
                &cancel,
            )
            .unwrap();
            Execution {
                parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
                outer: OuterRows::empty(&memory).unwrap(),
                context,
                bindings: None,
                analysis: None,
            }
        };

        let make_exec = |lane, deadline| execution(&host, lane, deadline);

        let now = monotonic.now();
        let detached = execution(&QueryHost::detached(), TrafficLane::Bulk, Some(now));
        let expired = ScanCursor::open(scan.clone(), detached, None).await.err().unwrap();
        assert_eq!(expired.code, crate::errors::DEADLINE_EXCEEDED);

        let expired_err = ScanCursor::open(scan.clone(), make_exec(TrafficLane::Bulk, Some(now)), None)
            .await
            .err()
            .expect("expired deadline must fail before scan admission");
        assert_eq!(expired_err.kind, Kind::Interrupted(InterruptedKind::DeadlineExceeded));
        assert_eq!(budget.snapshot().active_total(), 0);

        let pending = make_exec(TrafficLane::Bulk, None);
        let held = memory.reserve(memory.limit_bytes() - memory.used_bytes()).unwrap();
        let borrowed = Arc::clone(&held);
        drop(held);
        let refused = ScanCursor::open(scan.clone(), pending, None).await.err().unwrap();
        assert_eq!(refused.code, rtdb_budget::errors::MEMORY_BUDGET_EXCEEDED);
        assert_eq!(budget.snapshot().active_total(), 0);
        assert_eq!(memory.used_bytes(), borrowed.bytes());
        drop(borrowed);
        assert_eq!(memory.used_bytes(), 0);

        // One bulk scan saturates the bulk cap (1); a second bulk scan is refused while 2 interactive scans succeed.
        let future = Some(now.saturating_add(Duration::from_secs(5)));
        let bulk_cursor = ScanCursor::open(scan.clone(), make_exec(TrafficLane::Bulk, future), None)
            .await
            .unwrap();
        assert_eq!(budget.snapshot().active_bulk, 1);

        let bulk_err = ScanCursor::open(scan.clone(), make_exec(TrafficLane::Bulk, future), None)
            .await
            .err()
            .expect("second bulk scan must be rejected under cap");
        assert_eq!(bulk_err.overload(), Some(Overload::IoLane));

        let interactive_1 = ScanCursor::open(scan.clone(), make_exec(TrafficLane::Interactive, future), None)
            .await
            .unwrap();
        let interactive_2 = ScanCursor::open(scan.clone(), make_exec(TrafficLane::Interactive, future), None)
            .await
            .unwrap();
        assert_eq!(budget.snapshot().active_interactive, 2);

        drop(bulk_cursor);
        assert_eq!(budget.snapshot().active_bulk, 0);
        let bulk_again = ScanCursor::open(scan, make_exec(TrafficLane::Bulk, future), None)
            .await
            .unwrap();
        drop((interactive_1, interactive_2, bulk_again));
        assert_eq!(budget.snapshot().active_total(), 0);
    }
}
