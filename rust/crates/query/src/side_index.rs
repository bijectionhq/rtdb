use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::{AtomicU64, Ordering}},
};

use async_trait::async_trait;
use futures::stream::BoxStream;
use parking_lot::Mutex;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    derived::{DerivedBuilder, KindDescriptor, entity_history::DESCRIPTOR as ENTITY_HISTORY_DESCRIPTOR},
    read::partition_share::PartitionShare,
    snapshot::Snapshot,
};
use rtdb_format::derived::{IndexDeclaration, IndexSpec, KindId};
use rtdb_observe::{Incident, IncidentSink};
use rtdb_plan::{AccessClaim, BoundParameters, ClaimProvider};
use rtdb_query_scan::CandidateIids;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    error::{Anomaly, Result},
    id::{Iid, TableRef},
    order::OrderBound,
    time::TemporalBounds,
};
use tokio_util::sync::CancellationToken;

/// Metric name for the single host counter tracking every side-index partition decline (`{kind, reason}`, K-18).
pub const SIDE_INDEX_DECLINE_METRIC: &str = "side_index_decline";

/// Why a side-index object was found damaged during a read.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DamageCause {
    Missing,
    Corrupt,
}

impl DamageCause {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Corrupt => "corrupt",
        }
    }
}

/// Closed host decline vocabulary: every other failure propagates as `Err` and fails the query.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Decline {
    NotCovered,
    OverBudget,
    Damaged(DamageCause),
}

impl Decline {
    pub const fn reason_label(self) -> &'static str {
        match self {
            Self::NotCovered => "not_covered",
            Self::OverBudget => "over_budget",
            Self::Damaged(DamageCause::Missing) => "damaged_missing",
            Self::Damaged(DamageCause::Corrupt) => "damaged_corrupt",
        }
    }
}

/// One candidate emitted by an ordered side-index stream with its sound upper/lower bound under the exact order key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderedEntry {
    pub iid: Iid,
    pub bound: OrderBound,
}

pub type OrderedStream = BoxStream<'static, Result<OrderedEntry>>;

/// What a plug-in reader returns for a partition: IIDs or bound-ordered IIDs only, never rows, values or visibility.
pub enum IndexAnswer {
    Candidates(CandidateIids),
    Ordered(OrderedStream),
}

/// Whole-partition outcome from [`IndexReader::read`].
pub enum ReadOutcome {
    Answer(IndexAnswer),
    Decline(Decline),
}

/// Per-partition route chosen by the host [`DeclinePolicy`] before the first batch (K-15d, K-17, K-18).
pub enum PartitionRoute {
    Indexed(IndexAnswer),
    Exact(Decline),
}

/// Repair notice emitted by [`DeclinePolicy`] to the database's `DerivedLane` on `Decline::Damaged(_)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RepairNotice {
    pub database: String,
    pub kind: KindId,
    pub table: TableRef,
    pub cause: DamageCause,
}

/// Passive host sink bridging [`DeclinePolicy`] damage notices to the database's `DerivedLane`.
pub trait RepairNotifier: Send + Sync {
    fn notify_repair(&self, notice: RepairNotice);
}

/// Thread-safe per-`(kind, reason)` counters backing `side_index_decline{kind, reason}` (K-18).
#[derive(Default)]
pub struct DeclineCounts {
    counts: Mutex<BTreeMap<(KindId, &'static str), Arc<AtomicU64>>>,
}

impl DeclineCounts {
    pub fn record(&self, kind: &KindId, decline: Decline) -> u64 {
        let counter = Arc::clone(
            self.counts
                .lock()
                .entry((kind.clone(), decline.reason_label()))
                .or_insert_with(|| Arc::new(AtomicU64::new(0))),
        );
        counter.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn get(&self, kind: &KindId, decline: Decline) -> u64 {
        self.counts
            .lock()
            .get(&(kind.clone(), decline.reason_label()))
            .map_or(0, |counter| counter.load(Ordering::Relaxed))
    }
}

/// Single closed host decline policy (Pass K §2, §3 Q1, K-15d, K-17, K-18).
///
/// Maps each partition's [`IndexReader::read`] outcome independently to [`PartitionRoute::Indexed`]
/// or [`PartitionRoute::Exact`]; counts every decline on `side_index_decline{kind, reason}`; records
/// an incident and dispatches a repair to the database's lane on [`Decline::Damaged`]; propagates
/// every `Err` to fail the query.
#[derive(Default)]
pub struct DeclinePolicy {
    counts: Arc<DeclineCounts>,
    incidents: Option<Arc<dyn IncidentSink>>,
    repairs: Option<Arc<dyn RepairNotifier>>,
}

impl DeclinePolicy {
    pub fn new(
        counts: Arc<DeclineCounts>,
        incidents: Option<Arc<dyn IncidentSink>>,
        repairs: Option<Arc<dyn RepairNotifier>>,
    ) -> Self {
        Self { counts, incidents, repairs }
    }

    pub fn counts(&self) -> &Arc<DeclineCounts> {
        &self.counts
    }

    pub fn decide(
        &self,
        database: &str,
        kind: &KindId,
        table: &TableRef,
        outcome: Result<ReadOutcome>,
    ) -> Result<PartitionRoute> {
        match outcome? {
            ReadOutcome::Answer(answer) => Ok(PartitionRoute::Indexed(answer)),
            ReadOutcome::Decline(decline) => {
                let total = self.counts.record(kind, decline);
                tracing::debug!(
                    metric = SIDE_INDEX_DECLINE_METRIC,
                    database,
                    kind = %kind,
                    reason = decline.reason_label(),
                    total,
                    "Side index declined partition read; taking exact route for this partition"
                );
                if let Decline::Damaged(cause) = decline {
                    if let Some(incidents) = &self.incidents {
                        incidents.record(
                            Incident::new(
                                "side_index_damaged",
                                "rtdb.side-index/damaged",
                                format!("Side index {kind} on {table} declined due to {} object", cause.as_str()),
                            )
                            .with_database(database),
                        );
                    }
                    if let Some(repairs) = &self.repairs {
                        repairs.notify_repair(RepairNotice {
                            database: database.to_owned(),
                            kind: kind.clone(),
                            table: table.clone(),
                            cause,
                        });
                    }
                }
                Ok(PartitionRoute::Exact(decline))
            }
        }
    }
}

/// Passive read-time context handed to [`IndexReader::read`] for one captured partition.
pub struct PartitionReadContext<'a> {
    pub database: &'a str,
    pub snapshot: &'a Snapshot,
    pub share: &'a PartitionShare,
    pub storage: &'a Arc<BufferPool>,
    pub bounds: TemporalBounds,
    pub parameters: &'a BoundParameters,
    pub memory: &'a Arc<MemoryBudget>,
    pub cancellation: &'a CancellationToken,
}

/// Passive read port implemented by each side-index plug-in.
///
/// Serves a claim against one captured partition, answering or declining for the whole partition before the
/// first batch is emitted.
#[async_trait]
pub trait IndexReader: Send + Sync {
    fn kind(&self) -> KindId;

    async fn read(
        &self,
        claim: &AccessClaim,
        declaration: &IndexDeclaration,
        partition: &PartitionReadContext<'_>,
    ) -> Result<ReadOutcome>;
}

/// One side-index plug-in's complete bundle of descriptor and passive ports.
#[derive(Clone)]
pub struct SideIndexPlugin {
    pub descriptor: KindDescriptor,
    pub spec: Arc<dyn IndexSpec>,
    pub claims: Arc<dyn ClaimProvider>,
    pub reader: Arc<dyn IndexReader>,
    pub builder: Arc<dyn DerivedBuilder>,
}

/// Immutable side-index registry built once at host assembly, keyed by [`KindId`].
#[derive(Clone, Default)]
pub struct SideIndexes {
    plugins: Arc<BTreeMap<KindId, SideIndexPlugin>>,
    /// Spec codecs kept even when scan acceleration for a kind is switched off, so DDL validation
    /// and `xt.indexes` rendering remain available.
    specs: Arc<BTreeMap<KindId, Arc<dyn IndexSpec>>>,
    /// Single host decline policy shared by every scan reading through this registry (K-18).
    decline_policy: Arc<DeclinePolicy>,
}

impl SideIndexes {
    pub fn empty() -> Self { Self::default() }

    pub fn new(plugins: impl IntoIterator<Item = SideIndexPlugin>) -> Result<Self> {
        let mut by_kind = BTreeMap::new();
        let mut specs = BTreeMap::new();
        for plugin in plugins {
            let id = plugin.descriptor.id.clone();
            if id == ENTITY_HISTORY_DESCRIPTOR.id {
                return Err(Anomaly::incorrect(
                    "rtdb.side-index/reserved-kind",
                    format!("Intrinsic derived kind {id} cannot be registered as a side-index plug-in"),
                ));
            }
            if plugin.spec.kind() != id
                || plugin.claims.kind() != id
                || plugin.reader.kind() != id
                || plugin.builder.descriptor().id != id
            {
                return Err(Anomaly::incorrect(
                    "rtdb.side-index/kind-mismatch",
                    format!("All ports of plug-in {id} must report the same kind identity"),
                ));
            }
            specs.insert(id.clone(), Arc::clone(&plugin.spec));
            if by_kind.insert(id.clone(), plugin).is_some() {
                return Err(Anomaly::incorrect(
                    "rtdb.side-index/duplicate-kind",
                    format!("Side-index kind {id} is registered twice"),
                ));
            }
        }
        Ok(Self {
            plugins: Arc::new(by_kind),
            specs: Arc::new(specs),
            decline_policy: Arc::new(DeclinePolicy::default()),
        })
    }

    /// Replaces the shared host [`DeclinePolicy`] attached to this registry (K-18).
    pub fn with_decline_policy(mut self, decline_policy: Arc<DeclinePolicy>) -> Self {
        self.decline_policy = decline_policy;
        self
    }

    /// The shared host [`DeclinePolicy`] that counts every decline and reports damaged objects (K-18).
    pub fn decline_policy(&self) -> &DeclinePolicy {
        &self.decline_policy
    }

    pub fn is_empty(&self) -> bool { self.plugins.is_empty() }

    /// This registry with only the plug-ins whose kind `keep` admits active for scan claims and
    /// reads, while keeping all spec codecs for DDL validation and `xt.indexes` rendering.
    pub fn retaining(&self, keep: impl Fn(&KindId) -> bool) -> Self {
        Self {
            plugins: Arc::new(
                self.plugins
                    .iter()
                    .filter(|(kind, _)| keep(kind))
                    .map(|(kind, plugin)| (kind.clone(), plugin.clone()))
                    .collect(),
            ),
            specs: Arc::clone(&self.specs),
            decline_policy: Arc::clone(&self.decline_policy),
        }
    }

    /// This registry with scan claims and readers switched off, keeping spec codecs intact.
    pub fn without_acceleration(&self) -> Self {
        self.retaining(|_| false)
    }

    pub fn get(&self, kind: &KindId) -> Option<&SideIndexPlugin> { self.plugins.get(kind) }

    pub fn spec(&self, kind: &KindId) -> Option<&dyn IndexSpec> {
        self.specs.get(kind).map(|spec| spec.as_ref())
    }

    pub fn reader(&self, kind: &KindId) -> Option<&dyn IndexReader> {
        self.plugins.get(kind).map(|plugin| plugin.reader.as_ref())
    }

    pub fn builder(&self, kind: &KindId) -> Option<&dyn DerivedBuilder> {
        self.plugins.get(kind).map(|plugin| plugin.builder.as_ref())
    }

    /// Every registered plug-in's builder port, by kind: what a domain's derived lanes build (K-21).
    pub fn builders(&self) -> impl Iterator<Item = Arc<dyn DerivedBuilder>> + '_ {
        self.plugins.values().map(|plugin| Arc::clone(&plugin.builder))
    }

    pub fn claim_providers(&self) -> Vec<&dyn ClaimProvider> {
        self.plugins.values().map(|plugin| plugin.claims.as_ref()).collect()
    }

    pub fn descriptors(&self) -> impl Iterator<Item = &KindDescriptor> {
        self.plugins.values().map(|plugin| &plugin.descriptor)
    }

    pub fn plugins(&self) -> impl Iterator<Item = (&KindId, &SideIndexPlugin)> {
        self.plugins.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::derived::{BuiltDerived, DerivedStager, OwnerEvents, OwnerPolicy};
    use rtdb_format::derived::FormatGeneration;
    use rtdb_plan::ClaimContext;
    use rtdb_value::{id::TableRef, value::Value};

    struct StubSpec(KindId);
    impl IndexSpec for StubSpec {
        fn kind(&self) -> KindId { self.0.clone() }
        fn validate(&self, _: &TableRef, _: &str, _: &[String], _: &[String], _: &BTreeMap<String, Value>) -> Result<Vec<u8>> {
            Ok(vec![1])
        }
        fn render(&self, _: &[u8]) -> Result<BTreeMap<String, String>> {
            Ok(BTreeMap::from([("analyzer".into(), "simple".into())]))
        }
    }

    struct StubClaims(KindId);
    impl ClaimProvider for StubClaims {
        fn kind(&self) -> KindId { self.0.clone() }
        fn propose(&self, _: &ClaimContext<'_>) -> Vec<AccessClaim> { Vec::new() }
    }

    struct StubReader(KindId);
    #[async_trait]
    impl IndexReader for StubReader {
        fn kind(&self) -> KindId { self.0.clone() }
        async fn read(&self, _: &AccessClaim, _: &IndexDeclaration, _: &PartitionReadContext<'_>) -> Result<ReadOutcome> {
            Ok(ReadOutcome::Decline(Decline::NotCovered))
        }
    }

    struct StubBuilder(KindId);
    #[async_trait]
    impl DerivedBuilder for StubBuilder {
        fn descriptor(&self) -> KindDescriptor {
            KindDescriptor { id: self.0.clone(), format: FormatGeneration::new(1).unwrap(), owner: OwnerPolicy::Trie }
        }
        async fn build(&self, _: Option<&IndexDeclaration>, _: &OwnerEvents, _: &dyn DerivedStager, _: &dyn rtdb_fold_persisted::derived::CancelCheck) -> Result<BuiltDerived> {
            unreachable!()
        }
    }

    fn plugin(name: &'static str) -> SideIndexPlugin {
        let id = KindId::literal(name);
        SideIndexPlugin {
            descriptor: KindDescriptor { id: id.clone(), format: FormatGeneration::new(1).unwrap(), owner: OwnerPolicy::Trie },
            spec: Arc::new(StubSpec(id.clone())),
            claims: Arc::new(StubClaims(id.clone())),
            reader: Arc::new(StubReader(id.clone())),
            builder: Arc::new(StubBuilder(id)),
        }
    }

    #[test]
    fn registry_binds_each_kind_once_and_reserves_entity_history() {
        let registry = SideIndexes::new([plugin("vector"), plugin("search")]).unwrap();
        assert_eq!(registry.descriptors().map(|d| d.id.as_str()).collect::<Vec<_>>(), ["search", "vector"]);
        assert!(registry.spec(&KindId::literal("search")).is_some());
        assert_eq!(SideIndexes::new([plugin("search"), plugin("search")]).err().unwrap().code, "rtdb.side-index/duplicate-kind");
        assert_eq!(SideIndexes::new([plugin("entity-history")]).err().unwrap().code, "rtdb.side-index/reserved-kind");

        let mut mismatched = plugin("spatial");
        mismatched.spec = Arc::new(StubSpec(KindId::literal("search")));
        assert_eq!(SideIndexes::new([mismatched]).err().unwrap().code, "rtdb.side-index/kind-mismatch");
    }

    #[test]
    fn decline_policy_counts_every_decline_repairs_damage_and_propagates_errors() {
        #[derive(Default)]
        struct RecordingIncidents(Mutex<Vec<Incident>>);
        impl IncidentSink for RecordingIncidents {
            fn record(&self, incident: Incident) { self.0.lock().push(incident); }
        }
        #[derive(Default)]
        struct RecordingRepairs(Mutex<Vec<RepairNotice>>);
        impl RepairNotifier for RecordingRepairs {
            fn notify_repair(&self, notice: RepairNotice) { self.0.lock().push(notice); }
        }

        let counts = Arc::new(DeclineCounts::default());
        let incidents = Arc::new(RecordingIncidents::default());
        let repairs = Arc::new(RecordingRepairs::default());
        let policy = DeclinePolicy::new(Arc::clone(&counts), Some(incidents.clone()), Some(repairs.clone()));
        let kind = KindId::literal("search");
        let table = TableRef::new("public", "docs");

        // Answering partition stays Indexed even when another partition declines.
        let candidates = CandidateIids::from_sorted(&[], &MemoryBudget::new(4096)).unwrap();
        let indexed = policy.decide("xtdb", &kind, &table, Ok(ReadOutcome::Answer(IndexAnswer::Candidates(candidates)))).unwrap();
        assert!(matches!(indexed, PartitionRoute::Indexed(_)));

        let not_covered = policy.decide("xtdb", &kind, &table, Ok(ReadOutcome::Decline(Decline::NotCovered))).unwrap();
        assert!(matches!(not_covered, PartitionRoute::Exact(Decline::NotCovered)));
        assert_eq!(counts.get(&kind, Decline::NotCovered), 1);
        assert!(incidents.0.lock().is_empty() && repairs.0.lock().is_empty());

        let over_budget = policy.decide("xtdb", &kind, &table, Ok(ReadOutcome::Decline(Decline::OverBudget))).unwrap();
        assert!(matches!(over_budget, PartitionRoute::Exact(Decline::OverBudget)));
        assert_eq!(counts.get(&kind, Decline::OverBudget), 1);

        let damaged = policy.decide("xtdb", &kind, &table, Ok(ReadOutcome::Decline(Decline::Damaged(DamageCause::Corrupt)))).unwrap();
        assert!(matches!(damaged, PartitionRoute::Exact(Decline::Damaged(DamageCause::Corrupt))));
        assert_eq!(counts.get(&kind, Decline::Damaged(DamageCause::Corrupt)), 1);
        assert_eq!(incidents.0.lock().len(), 1);
        assert_eq!(repairs.0.lock().len(), 1);
        assert_eq!(repairs.0.lock()[0].cause, DamageCause::Corrupt);

        // Non-decline faults always propagate to fail the query (K-17).
        let fault = policy.decide("xtdb", &kind, &table, Err(Anomaly::fault("rtdb.io/failed", "boom")));
        assert!(fault.is_err());

        // Registry keeps its shared decline policy across retaining / without_acceleration (K-18).
        let policy = Arc::new(policy);
        let registry = SideIndexes::empty().with_decline_policy(Arc::clone(&policy));
        let retained = registry.without_acceleration();
        retained.decline_policy().decide("xtdb", &kind, &table, Ok(ReadOutcome::Decline(Decline::NotCovered))).unwrap();
        assert_eq!(counts.get(&kind, Decline::NotCovered), 2);
    }
}
