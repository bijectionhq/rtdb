use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::{AtomicU64, Ordering}},
};

use async_trait::async_trait;
use futures::stream::BoxStream;
use parking_lot::Mutex;
use rtdb_budget::memory::MemoryBudget;
use rtdb_blob::key::ObjectKey;
use rtdb_fold_persisted::{
    derived::{
        Damage, DamageCause, DerivedBuilder, DerivedRepairs, KindDescriptor, RepairRequest,
        entity_history::DESCRIPTOR as ENTITY_HISTORY_DESCRIPTOR,
    },
    read::partition_share::PartitionShare,
    snapshot::Snapshot,
};
use rtdb_format::derived::{IndexDeclaration, IndexSpec, KindId};
use rtdb_observe::{Incident, IncidentSink};
use rtdb_plan::{AccessClaim, BoundParameters, ClaimProvider};
use rtdb_query_scan::CandidateIids;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    error::{Anomaly, FaultKind, Kind, NotFoundKind, Result},
    id::{Iid, TableRef},
    order::OrderBound,
    time::TemporalBounds,
};
use tokio_util::sync::CancellationToken;

/// Metric name for the single host counter tracking every side-index partition decline (`{kind, reason}`, K-18).
pub const SIDE_INDEX_DECLINE_METRIC: &str = "side_index_decline";

/// Closed host decline vocabulary: every other failure propagates as `Err` and fails the query.
/// A damaged decline names the artefact the reader could not use, so the policy can post its repair.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Decline {
    NotCovered,
    OverBudget,
    Damaged(Damage),
}

impl Decline {
    /// The decline for `artefact` when reading it failed with `error`: `Damaged` for a missing or corrupt object,
    /// `OverBudget` for exhausted read memory, and `Err` for every other fault (K-17).
    pub fn of_read_error(artefact: &ObjectKey, error: Anomaly) -> Result<Self> {
        let cause = match error.kind {
            Kind::NotFound(NotFoundKind::MissingObject) => DamageCause::Missing,
            Kind::Fault(FaultKind::CorruptObject) => DamageCause::Corrupt,
            Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted) => return Ok(Self::OverBudget),
            _ => return Err(error),
        };
        Ok(Self::Damaged(Damage { artefact: artefact.clone(), cause }))
    }

    /// The decline for a covering record whose receipt does not decode or does not match its declaration.
    pub fn corrupt(artefact: &ObjectKey) -> Self {
        Self::Damaged(Damage { artefact: artefact.clone(), cause: DamageCause::Corrupt })
    }

    pub const fn reason_label(&self) -> &'static str {
        match self {
            Self::NotCovered => "not_covered",
            Self::OverBudget => "over_budget",
            Self::Damaged(Damage { cause: DamageCause::Missing, .. }) => "damaged_missing",
            Self::Damaged(Damage { cause: DamageCause::Corrupt, .. }) => "damaged_corrupt",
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

/// Thread-safe per-`(kind, reason)` counters backing `side_index_decline{kind, reason}` (K-18).
#[derive(Default)]
pub struct DeclineCounts {
    counts: Mutex<BTreeMap<(KindId, &'static str), Arc<AtomicU64>>>,
}

impl DeclineCounts {
    pub fn record(&self, kind: &KindId, decline: &Decline) -> u64 {
        let counter = Arc::clone(
            self.counts
                .lock()
                .entry((kind.clone(), decline.reason_label()))
                .or_insert_with(|| Arc::new(AtomicU64::new(0))),
        );
        counter.fetch_add(1, Ordering::Relaxed) + 1
    }

    pub fn get(&self, kind: &KindId, decline: &Decline) -> u64 {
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
/// an incident and posts a [`RepairRequest`] to the derived builds' [`DerivedRepairs`] mailbox on
/// [`Decline::Damaged`]; propagates every `Err` to fail the query.
#[derive(Default)]
pub struct DeclinePolicy {
    counts: Arc<DeclineCounts>,
    incidents: Option<Arc<dyn IncidentSink>>,
    repairs: Arc<DerivedRepairs>,
}

impl DeclinePolicy {
    pub fn new(
        counts: Arc<DeclineCounts>,
        incidents: Option<Arc<dyn IncidentSink>>,
        repairs: Arc<DerivedRepairs>,
    ) -> Self {
        Self { counts, incidents, repairs }
    }

    pub fn counts(&self) -> &Arc<DeclineCounts> {
        &self.counts
    }

    /// The mailbox this policy posts damaged artefacts to; assembly hands the same one to the derived builds.
    pub fn repairs(&self) -> &Arc<DerivedRepairs> {
        &self.repairs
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
                let total = self.counts.record(kind, &decline);
                tracing::debug!(
                    metric = SIDE_INDEX_DECLINE_METRIC,
                    database,
                    kind = %kind,
                    reason = decline.reason_label(),
                    total,
                    "Side index declined partition read; taking exact route for this partition"
                );
                if let Decline::Damaged(damage) = &decline {
                    if let Some(incidents) = &self.incidents {
                        incidents.record(
                            Incident::new(
                                "side_index_damaged",
                                "rtdb.side-index/damaged",
                                format!(
                                    "Side index {kind} on {table} declined due to {} object {}",
                                    damage.cause.as_str(),
                                    damage.artefact,
                                ),
                            )
                            .with_database(database),
                        );
                    }
                    self.repairs.post(RepairRequest {
                        database: database.to_owned(),
                        kind: kind.clone(),
                        table: table.clone(),
                        damage: damage.clone(),
                    });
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
                return Err(Anomaly::from_code(crate::errors::RESERVED_KIND, format!("Intrinsic derived kind {id} cannot be registered as a side-index plug-in")));
            }
            if plugin.spec.kind() != id
                || plugin.claims.kind() != id
                || plugin.reader.kind() != id
                || plugin.builder.descriptor().id != id
            {
                return Err(Anomaly::from_code(crate::errors::KIND_MISMATCH, format!("All ports of plug-in {id} must report the same kind identity")));
            }
            specs.insert(id.clone(), Arc::clone(&plugin.spec));
            if by_kind.insert(id.clone(), plugin).is_some() {
                return Err(Anomaly::from_code(crate::errors::DUPLICATE_KIND, format!("Side-index kind {id} is registered twice")));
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
        assert_eq!(SideIndexes::new([plugin("search"), plugin("search")]).err().unwrap().code.name, "rtdb.side-index/duplicate-kind");
        assert_eq!(SideIndexes::new([plugin("entity-history")]).err().unwrap().code.name, "rtdb.side-index/reserved-kind");

        let mut mismatched = plugin("spatial");
        mismatched.spec = Arc::new(StubSpec(KindId::literal("search")));
        assert_eq!(SideIndexes::new([mismatched]).err().unwrap().code.name, "rtdb.side-index/kind-mismatch");
    }

    #[test]
    fn decline_policy_counts_every_decline_repairs_damage_and_propagates_errors() {
        #[derive(Default)]
        struct RecordingIncidents(Mutex<Vec<Incident>>);
        impl IncidentSink for RecordingIncidents {
            fn record(&self, incident: Incident) { self.0.lock().push(incident); }
        }

        let counts = Arc::new(DeclineCounts::default());
        let incidents = Arc::new(RecordingIncidents::default());
        let repairs = Arc::new(DerivedRepairs::default());
        let policy = DeclinePolicy::new(Arc::clone(&counts), Some(incidents.clone()), Arc::clone(&repairs));
        let kind = KindId::literal("search");
        let table = TableRef::new("public", "docs");
        let artefact = ObjectKey::new("tables/docs/artefacts/t1/search/d1/b1.17").unwrap();

        // Answering partition stays Indexed even when another partition declines.
        let candidates = CandidateIids::from_sorted(&[], &MemoryBudget::new(4096)).unwrap();
        let indexed = policy.decide("xtdb", &kind, &table, Ok(ReadOutcome::Answer(IndexAnswer::Candidates(candidates)))).unwrap();
        assert!(matches!(indexed, PartitionRoute::Indexed(_)));

        let not_covered = policy.decide("xtdb", &kind, &table, Ok(ReadOutcome::Decline(Decline::NotCovered))).unwrap();
        assert!(matches!(not_covered, PartitionRoute::Exact(Decline::NotCovered)));
        assert_eq!(counts.get(&kind, &Decline::NotCovered), 1);
        assert!(incidents.0.lock().is_empty() && !repairs.is_pending(&artefact));

        let over_budget = policy.decide("xtdb", &kind, &table, Ok(ReadOutcome::Decline(Decline::OverBudget))).unwrap();
        assert!(matches!(over_budget, PartitionRoute::Exact(Decline::OverBudget)));
        assert_eq!(counts.get(&kind, &Decline::OverBudget), 1);

        let corrupt = Decline::corrupt(&artefact);
        let damaged = policy.decide("xtdb", &kind, &table, Ok(ReadOutcome::Decline(corrupt.clone()))).unwrap();
        assert!(matches!(damaged, PartitionRoute::Exact(ref decline) if *decline == corrupt));
        assert_eq!(counts.get(&kind, &corrupt), 1);
        assert_eq!(incidents.0.lock().len(), 1);
        let posted = repairs.settle(&artefact).expect("damage posts a repair for the named artefact");
        assert_eq!((posted.database.as_str(), posted.kind.clone(), posted.table.clone()), ("xtdb", kind.clone(), table.clone()));
        assert_eq!(posted.damage.cause, DamageCause::Corrupt);

        let missing = Decline::of_read_error(
            &artefact,
            Anomaly::from_code(rtdb_value::error::Code::new("rtdb.store/missing", rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)), "gone"),
        )
        .unwrap();
        assert_eq!(missing.reason_label(), "damaged_missing");
        assert!(Decline::of_read_error(&artefact, Anomaly::from_code(rtdb_value::error::Code::new("rtdb.io/failed", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "boom")).is_err());

        // Non-decline faults always propagate to fail the query (K-17).
        let fault = policy.decide("xtdb", &kind, &table, Err(Anomaly::from_code(rtdb_value::error::Code::new("rtdb.io/failed", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "boom")));
        assert!(fault.is_err());

        // Registry keeps its shared decline policy across retaining / without_acceleration (K-18).
        let policy = Arc::new(policy);
        let registry = SideIndexes::empty().with_decline_policy(Arc::clone(&policy));
        let retained = registry.without_acceleration();
        retained.decline_policy().decide("xtdb", &kind, &table, Ok(ReadOutcome::Decline(Decline::NotCovered))).unwrap();
        assert_eq!(counts.get(&kind, &Decline::NotCovered), 2);
    }
}
