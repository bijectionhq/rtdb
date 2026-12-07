use std::{collections::BTreeMap, sync::Arc};

use async_trait::async_trait;
use futures::stream::BoxStream;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::{
    derived::{DerivedBuilder, KindDescriptor, entity_history::DESCRIPTOR as ENTITY_HISTORY_DESCRIPTOR},
    read::partition_share::PartitionShare,
    snapshot::Snapshot,
};
use rtdb_format::derived::{IndexDeclaration, IndexSpec, KindId};
use rtdb_plan::{AccessClaim, BoundParameters, ClaimProvider};
use rtdb_query_scan::CandidateIids;
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{
    error::{Anomaly, Result},
    id::Iid,
    order::OrderBound,
    time::TemporalBounds,
};
use tokio_util::sync::CancellationToken;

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
}

impl SideIndexes {
    pub fn empty() -> Self { Self::default() }

    pub fn new(plugins: impl IntoIterator<Item = SideIndexPlugin>) -> Result<Self> {
        let mut by_kind = BTreeMap::new();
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
            if by_kind.insert(id.clone(), plugin).is_some() {
                return Err(Anomaly::incorrect(
                    "rtdb.side-index/duplicate-kind",
                    format!("Side-index kind {id} is registered twice"),
                ));
            }
        }
        Ok(Self { plugins: Arc::new(by_kind) })
    }

    pub fn is_empty(&self) -> bool { self.plugins.is_empty() }

    pub fn get(&self, kind: &KindId) -> Option<&SideIndexPlugin> { self.plugins.get(kind) }

    pub fn spec(&self, kind: &KindId) -> Option<&dyn IndexSpec> {
        self.plugins.get(kind).map(|plugin| plugin.spec.as_ref())
    }

    pub fn reader(&self, kind: &KindId) -> Option<&dyn IndexReader> {
        self.plugins.get(kind).map(|plugin| plugin.reader.as_ref())
    }

    pub fn builder(&self, kind: &KindId) -> Option<&dyn DerivedBuilder> {
        self.plugins.get(kind).map(|plugin| plugin.builder.as_ref())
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
        async fn build(&self, _: Option<&IndexDeclaration>, _: &OwnerEvents, _: &dyn DerivedStager, _: &CancellationToken) -> Result<BuiltDerived> {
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
        assert_eq!(SideIndexes::new([plugin("search"), plugin("search")]).unwrap_err().code, "rtdb.side-index/duplicate-kind");
        assert_eq!(SideIndexes::new([plugin("entity-history")]).unwrap_err().code, "rtdb.side-index/reserved-kind");

        let mut mismatched = plugin("spatial");
        mismatched.spec = Arc::new(StubSpec(KindId::literal("search")));
        assert_eq!(SideIndexes::new([mismatched]).unwrap_err().code, "rtdb.side-index/kind-mismatch");
    }
}
