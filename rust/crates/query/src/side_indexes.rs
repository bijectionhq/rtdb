use std::{collections::BTreeMap, sync::Arc};

use rtdb_fold_persisted::derived::{DerivedBuilder, KindDescriptor, entity_history::DESCRIPTOR as ENTITY_HISTORY_DESCRIPTOR};
use rtdb_format::derived::{IndexSpec, KindId};
use rtdb_plan::ClaimProvider;
use rtdb_query_scan::side_index::{IndexReader, SideIndexPlugin};
use rtdb_value::error::{Anomaly, Result};

/// Immutable side-index registry built once at host assembly, keyed by [`KindId`].
#[derive(Clone, Default)]
pub struct SideIndexes {
    plugins: Arc<BTreeMap<KindId, SideIndexPlugin>>,
    /// Spec codecs kept even when scan acceleration for a kind is switched off, so DDL validation
    /// and `xt.indexes` rendering remain available.
    specs: Arc<BTreeMap<KindId, Arc<dyn IndexSpec>>>,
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
        })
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
    use async_trait::async_trait;
    use rtdb_fold_persisted::derived::{BuiltDerived, DerivedStager, OwnerEvents, OwnerPolicy};
    use rtdb_format::derived::{FormatGeneration, IndexDeclaration};
    use rtdb_plan::{AccessClaim, ClaimContext};
    use rtdb_query_scan::side_index::{IndexAnswer, PartitionReadContext};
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
        async fn read(&self, _: &AccessClaim, _: &IndexDeclaration, _: &PartitionReadContext<'_>) -> Result<IndexAnswer> {
            unreachable!("registry tests do not execute scans")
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
}
