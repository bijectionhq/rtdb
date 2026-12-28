use std::{collections::BTreeMap, sync::Arc};

use rtdb_catalog::derived::entity_history::DESCRIPTOR as ENTITY_HISTORY_DESCRIPTOR;
use rtdb_format_keys::spatial_index_spec::SPATIAL_KIND;
use rtdb_schema_vocab::index_declaration::{IndexSpec, KindId};
use rtdb_lang::FunctionCatalog;
use rtdb_plan::ClaimProvider;
use rtdb_plan::index_read::{IndexReader, SideIndexPlugin};
use rtdb_value::error::{Anomaly, Result};

#[path = "side_indexes_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod side_indexes_step;

use side_indexes_step::{Acceleration, Registration, ports_agree, registration, serves_scan};

/// Immutable side-index registry built once at host assembly, keyed by [`KindId`].
#[derive(Clone, Default)]
pub struct SideIndexes {
    plugins: Arc<BTreeMap<KindId, SideIndexPlugin>>,
    /// Spec codecs kept even when scan acceleration for a kind is switched off, so DDL validation
    /// and `xt.indexes` rendering remain available.
    specs: Arc<BTreeMap<KindId, Arc<dyn IndexSpec>>>,
    functions: Option<Arc<FunctionCatalog>>,
}

impl SideIndexes {
    pub fn empty() -> Self { Self::default() }

    pub fn new(plugins: impl IntoIterator<Item = SideIndexPlugin>) -> Result<Self> {
        let mut by_kind = BTreeMap::new();
        let mut specs = BTreeMap::new();
        for plugin in plugins {
            let id = plugin.spec.kind();
            require_registrable(&plugin, &id, by_kind.contains_key(&id))?;
            specs.insert(id.clone(), Arc::clone(&plugin.spec));
            by_kind.insert(id, plugin);
        }
        Ok(Self {
            plugins: Arc::new(by_kind),
            specs: Arc::new(specs),
            functions: None,
        })
    }

    pub fn with_functions(mut self, functions: Arc<FunctionCatalog>) -> Self {
        self.functions = Some(functions);
        self
    }

    pub fn functions(&self) -> &FunctionCatalog {
        self.functions.as_deref().unwrap_or_else(|| FunctionCatalog::shared_builtins())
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
            functions: self.functions.clone(),
        }
    }

    /// This registry with scan claims and readers switched off, keeping spec codecs intact.
    pub fn without_acceleration(&self) -> Self {
        self.retaining(|kind| serves_scan(Acceleration::Off, *kind == SPATIAL_KIND))
    }

    /// This registry for a statement that writes, or whose answer decides a write. That a spatial
    /// index leaves out no stored area rests on rounding bounds that are not proved (`spec/spatial.allium`). An erase or a
    /// guard must not rest on them, so a spatial condition there reads the table. Don't give it the index to make it faster.
    pub fn for_decisions(&self) -> Self {
        self.retaining(|kind| serves_scan(Acceleration::Decisions, *kind == SPATIAL_KIND))
    }

    pub fn get(&self, kind: &KindId) -> Option<&SideIndexPlugin> { self.plugins.get(kind) }

    pub fn spec(&self, kind: &KindId) -> Option<&dyn IndexSpec> {
        self.specs.get(kind).map(|spec| spec.as_ref())
    }

    pub fn reader(&self, kind: &KindId) -> Option<&dyn IndexReader> {
        self.plugins.get(kind).map(|plugin| plugin.reader.as_ref())
    }

    pub fn claim_providers(&self) -> Vec<&dyn ClaimProvider> {
        self.plugins.values().map(|plugin| plugin.claims.as_ref()).collect()
    }

    pub fn plugins(&self) -> impl Iterator<Item = (&KindId, &SideIndexPlugin)> {
        self.plugins.iter()
    }
}

/// Refuses a plug-in that the registry can't take under `id`. `registered` says that it has one of that kind.
fn require_registrable(plugin: &SideIndexPlugin, id: &KindId, registered: bool) -> Result<()> {
    let agree = ports_agree(plugin.claims.kind() == *id, plugin.reader.kind() == *id);
    match registration(*id == ENTITY_HISTORY_DESCRIPTOR.id, agree, registered) {
        Registration::Admitted => Ok(()),
        Registration::Reserved => Err(Anomaly::from_code(crate::errors::RESERVED_KIND, format!("Intrinsic derived kind {id} cannot be registered as a side-index plug-in"))),
        Registration::Mismatched => Err(Anomaly::from_code(crate::errors::KIND_MISMATCH, format!("All ports of plug-in {id} must report the same kind identity"))),
        Registration::Duplicate => Err(Anomaly::from_code(crate::errors::DUPLICATE_KIND, format!("Side-index kind {id} is registered twice"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use rtdb_schema_vocab::index_declaration::IndexDeclaration;
    use rtdb_plan::{AccessClaim, ClaimContext};
    use rtdb_plan::index_read::{IndexAnswer, PartitionReadContext};
    use rtdb_storage_encoding::{id::TableRef, value::Value};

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

    fn plugin(name: &'static str) -> SideIndexPlugin {
        let id = KindId::literal(name);
        SideIndexPlugin {
            spec: Arc::new(StubSpec(id.clone())),
            claims: Arc::new(StubClaims(id.clone())),
            reader: Arc::new(StubReader(id.clone())),
        }
    }

    #[test]
    fn registry_binds_each_kind_once_and_reserves_entity_history() {
        let registry = SideIndexes::new([plugin("vector"), plugin("search")]).unwrap();
        assert_eq!(registry.plugins().map(|(kind, _)| kind.as_str()).collect::<Vec<_>>(), ["search", "vector"]);
        assert!(registry.spec(&KindId::literal("search")).is_some());
        assert_eq!(SideIndexes::new([plugin("search"), plugin("search")]).err().unwrap().code.name, "rtdb.side-index/duplicate-kind");
        assert_eq!(SideIndexes::new([plugin("entity-history")]).err().unwrap().code.name, "rtdb.side-index/reserved-kind");

        let decisions = SideIndexes::new([plugin("search"), plugin("spatial")]).unwrap().for_decisions();
        assert_eq!(decisions.plugins().map(|(kind, _)| kind.as_str()).collect::<Vec<_>>(), ["search"]);
        assert!(decisions.reader(&SPATIAL_KIND).is_none() && decisions.spec(&SPATIAL_KIND).is_some());

        let mut mismatched = plugin("spatial");
        mismatched.claims = Arc::new(StubClaims(KindId::literal("search")));
        assert_eq!(SideIndexes::new([mismatched]).err().unwrap().code.name, "rtdb.side-index/kind-mismatch");
    }
}
