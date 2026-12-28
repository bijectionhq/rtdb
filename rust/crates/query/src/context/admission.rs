use super::{Arc, CancellationToken, CatalogSnapshot, MemoryBudget, Observation, QueryContext, QueryOptions, ReadSettings, Result, StatementSettings, cap_system_time, check_cancellation, invalid};

#[path = "admission_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;

use admission_step::InstantCheck;

/// Catalog and resources that SQL preparation can use without starting execution.
#[derive(Clone, Copy)]
pub struct QueryBinding<'a> {
    pub catalog: &'a CatalogSnapshot,
    pub memory: &'a Arc<MemoryBudget>,
    pub timezone: &'a str,
    pub generate_series_end_exclusive: bool,
    pub(super) cancellation: &'a CancellationToken,
    pub(super) owner_cancellation: &'a CancellationToken,
    pub(super) tracer: Option<&'a Arc<dyn rtdb_observe::Tracer>>,
    pub(super) parent: Option<rtdb_observe::SpanContext>,
}

impl QueryBinding<'_> {
    pub fn check_cancelled(self) -> Result<()> {
        check_cancellation(self.cancellation, self.owner_cancellation)
    }

    pub fn start_preparation_span(self, name: &'static str) -> Option<Box<dyn rtdb_observe::TraceSpan>> {
        self.tracer?.start(self.parent, name, &[])
    }
}

/// The ports a host's statements execute with, fixed when the host is assembled and stated when a context is built
/// (Pass J §3.1, I07-06): a context never gains or swaps one afterwards.
#[derive(Clone)]
pub struct QueryHost {
    pub workers: Arc<dyn rtdb_columnar::BatchWorkers>,
    pub entropy: Option<Arc<dyn bijection_effects::Entropy>>,
    /// The clock deadlines and delivery are measured on; absent, the default database's buffer pool's.
    pub monotonic: Option<Arc<dyn bijection_effects::Monotonic>>,
    pub wall: Option<Arc<dyn bijection_effects::WallClock>>,
    /// The side-index plug-ins whose claims and read ports scans consult before opening (Pass K §2).
    pub side_indexes: Arc<crate::SideIndexes>,
    /// Lane-isolated scan concurrency budget protecting interactive headroom from bulk/background scans.
    pub scan_admission: Option<Arc<crate::scan_admission::ScanAdmissionBudget>>,
}

impl QueryHost {
    /// A host with no effects, no wall clock and no derived index: the bare engine a tool or test runs.
    pub fn detached() -> Self {
        Self {
            workers: Arc::new(rtdb_columnar::Serial),
            entropy: None,
            monotonic: None,
            wall: None,
            side_indexes: Arc::new(crate::SideIndexes::empty()),
            scan_admission: None,
        }
    }

    /// A detached host drawing entropy and monotonic time from `effects`.
    pub fn of_effects(effects: &rtdb_effects::Effects) -> Self {
        Self { entropy: Some(Arc::clone(effects.entropy())), monotonic: Some(Arc::clone(effects.monotonic())), ..Self::detached() }
    }

    pub fn with_scan_admission(mut self, scan_admission: Arc<crate::scan_admission::ScanAdmissionBudget>) -> Self {
        self.scan_admission = Some(scan_admission);
        self
    }
}

/// An admitted catalog and the inputs for one execution.
/// Preparing a plan borrows the catalog while the admission still owns its capture pins.
#[derive(Clone)]
pub struct QueryAdmission {
    pub(super) catalog: CatalogSnapshot,
    pub(super) host: QueryHost,
    pub(super) observation: Observation,
    pub(super) settings: ReadSettings<rtdb_domain::scope::StatementScope>,
    pub(super) memory: Arc<MemoryBudget>,
    pub(super) options: QueryOptions,
    pub(super) cancellation: CancellationToken,
    pub(super) owner_cancellation: CancellationToken,
}

impl QueryAdmission {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        mut catalog: CatalogSnapshot, host: QueryHost, observation: Observation,
        settings: ReadSettings<impl Into<rtdb_domain::scope::StatementScope>>,
        memory: Arc<MemoryBudget>, options: QueryOptions,
        cancellation: &CancellationToken, owner_cancellation: &CancellationToken,
    ) -> Result<Self> {
        if !admission_step::options_have_room(options.batch_rows, options.list_batch_rows, options.sort_memory_bytes) {
            return Err(invalid(crate::errors::INVALID_OPTIONS, "Batch rows and sort bytes must be positive"));
        }
        let _ = catalog.database(&catalog.default_database)?;
        cap_system_time(&mut catalog, settings.system_time_cap)?;
        let ReadSettings { clock, pinned, timezone, asker, system_time_cap, default_valid_time, default_valid_time_range, scan_iid_range, snapshot_token, reader_scope, delivery_guard, traffic_lane, deadline } = settings;
        check_default_instant(default_valid_time, default_valid_time_range.is_some())?;
        check_iid_range(scan_iid_range)?;
        let settings = ReadSettings { clock, pinned, timezone, asker, system_time_cap, default_valid_time, default_valid_time_range, scan_iid_range, snapshot_token, reader_scope: reader_scope.into(), delivery_guard, traffic_lane, deadline };
        catalog.restricts_schema = settings.reader_scope.restricts_table(true);
        Ok(Self {
            catalog, host, observation, settings, memory, options,
            cancellation: cancellation.child_token(), owner_cancellation: owner_cancellation.child_token(),
        })
    }

    /// The admission of a read inside a read-write transaction, whose answer can decide a write.
    pub fn for_decisions(mut self) -> Self {
        self.host.side_indexes = Arc::new(self.host.side_indexes.for_decisions());
        self
    }

    pub fn binding(&self) -> QueryBinding<'_> {
        let tracer = self.observation.tracer.as_ref();
        QueryBinding {
            catalog: &self.catalog, memory: &self.memory, timezone: &self.settings.timezone,
            generate_series_end_exclusive: self.options.generate_series_end_exclusive,
            cancellation: &self.cancellation, owner_cancellation: &self.owner_cancellation,
            tracer: admission_step::query_tracer(tracer, tracer.is_some_and(|tracer| tracer.query_enabled())),
            parent: self.observation.parent,
        }
    }

    pub fn clock(&self) -> rtdb_value::instant_text::Instant { self.settings.clock }
    pub fn observes_execution(&self) -> bool { self.observation.observer.is_some() }
    pub fn snapshot_token(&self) -> Option<&str> { self.settings.snapshot_token.as_deref() }

    pub fn under_trace_parent(mut self, parent: Option<rtdb_observe::SpanContext>) -> Self {
        self.observation.parent = admission_step::trace_parent(self.observation.parent, parent);
        self
    }

    pub fn reader_scope_fingerprint(&self) -> [u8; 32] {
        match &self.settings.reader_scope {
            rtdb_domain::scope::StatementScope::Query(scope) => scope.read_fingerprint(),
            rtdb_domain::scope::StatementScope::Decision(decision) => decision.read_scope().read_fingerprint(),
        }
    }

    /// The same read for a statement that was prepared on `search_path`.
    pub fn with_search_path(mut self, search_path: &[String]) -> Self {
        self.settings.asker = self.settings.asker.looking_in(search_path);
        self
    }

    pub fn with_default_valid_time(mut self, valid_at: Option<rtdb_value::timestamp::Timestamp>) -> Result<Self> {
        check_default_instant(valid_at, self.settings.default_valid_time_range.is_some())?;
        self.settings.default_valid_time = valid_at;
        Ok(self)
    }

    pub fn with_default_valid_time_range(mut self, range: Option<rtdb_value::time::Interval>) -> Result<Self> {
        if !admission_step::defaults_agree(self.settings.default_valid_time.is_some(), range.is_some()) {
            return Err(two_defaults());
        }
        self.settings.default_valid_time_range = range;
        Ok(self)
    }

    /// Narrows the admitted reader scope to `requested`, refusing fail-closed with
    /// `rtdb_value::error::public::OUT_OF_SCOPE` if any requested label is not covered by the admitted scope.
    pub fn with_narrowed_reader_scope(
        mut self,
        requested: Option<&std::collections::BTreeSet<Vec<u8>>>,
    ) -> Result<Self> {
        let Some(requested) = requested else {
            return Ok(self);
        };
        self.settings.reader_scope = match &self.settings.reader_scope {
            rtdb_domain::scope::StatementScope::Query(scope) => {
                rtdb_domain::scope::StatementScope::Query(scope.narrow_to_read_labels(requested)?)
            }
            rtdb_domain::scope::StatementScope::Decision(decision) => {
                rtdb_domain::scope::StatementScope::Decision(
                    decision.read_scope().narrow_to_read_labels(requested)?.for_decision(),
                )
            }
        };
        self.catalog.restricts_schema = self.settings.reader_scope.restricts_table(true);
        Ok(self)
    }

    pub fn with_traffic_lane(mut self, lane: rtdb_budget::traffic_lane::TrafficLane) -> Self {
        self.settings.traffic_lane = lane;
        self
    }

    pub fn with_scan_iid_range(mut self, range: Option<(rtdb_storage_encoding::id::Iid, rtdb_storage_encoding::id::Iid)>) -> Result<Self> {
        check_iid_range(range)?;
        self.settings.scan_iid_range = range;
        Ok(self)
    }

    pub fn open(mut self, settings: StatementSettings) -> Result<Arc<QueryContext>> {
        let StatementSettings { clock, system_time_cap, clears_snapshot_token } = settings;
        cap_system_time(&mut self.catalog, system_time_cap)?;
        let held = (self.settings.clock, self.settings.pinned);
        (self.settings.clock, self.settings.pinned) = admission_step::statement_clock(held, clock);
        self.settings.snapshot_token = admission_step::token_after(self.settings.snapshot_token.take(), clears_snapshot_token);
        QueryContext::start(self)
    }
}

/// Refuses a default valid time beside a default range, and one that no later instant follows.
fn check_default_instant(instant: Option<rtdb_value::timestamp::Timestamp>, ranged: bool) -> Result<()> {
    match admission_step::instant_check(instant, ranged) {
        InstantCheck::Conflict => Err(two_defaults()),
        InstantCheck::Check(at) => rtdb_value::time::Interval::at(at).map(drop),
        InstantCheck::Unset => Ok(()),
    }
}

fn check_iid_range(range: Option<(rtdb_storage_encoding::id::Iid, rtdb_storage_encoding::id::Iid)>) -> Result<()> {
    if admission_step::range_is_reversed(range.map(|(start, end)| (u128::from_be_bytes(start.0), u128::from_be_bytes(end.0)))) {
        return Err(invalid(crate::errors::INVALID_OPTIONS, "Scan IID range start exceeds end"));
    }
    Ok(())
}

fn two_defaults() -> rtdb_value::error::Anomaly {
    invalid(crate::errors::INVALID_OPTIONS, "default_valid_time and default_valid_time_range are mutually exclusive")
}
