use std::{collections::BTreeMap, sync::Arc};

use rtdb_format::derived::KindId;
use rtdb_value::error::{Anomaly, Result};

use super::{DerivedBuilder, DerivedRepairs, entity_history::{DESCRIPTOR, EntityHistoryBuilder}};
use crate::index::{NoIndexes, Projections};

/// The passive builder ports fixed when the host assembles a domain: one per registered side-index kind, and the
/// intrinsic entity-history builder, which is in force for every table and cannot be registered (K-21, K-23r).
/// It also carries the repair mailbox the host's decline policy posts to and the domain's derived builds drain
/// (K-18, K-20); assembly hands the same mailbox to both. `sections` owns the domain's index projections (wave 46 I1):
/// which index sections its databases maintain and how they derive; [`crate::index::NoIndexes`] where none.
#[derive(Clone)]
pub struct DerivedKinds {
    plugins: Arc<BTreeMap<KindId, Arc<dyn DerivedBuilder>>>,
    intrinsic: EntityHistoryBuilder,
    repairs: Arc<DerivedRepairs>,
    sections: Arc<dyn Projections>,
}

impl Default for DerivedKinds {
    fn default() -> Self {
        Self { plugins: Arc::default(), intrinsic: EntityHistoryBuilder, repairs: Arc::default(), sections: Arc::new(NoIndexes) }
    }
}

impl DerivedKinds {
    pub fn new(plugins: impl IntoIterator<Item = Arc<dyn DerivedBuilder>>) -> Result<Self> {
        let mut by_kind = BTreeMap::new();
        for plugin in plugins {
            let id = plugin.descriptor().id;
            if id == DESCRIPTOR.id || by_kind.insert(id.clone(), plugin).is_some() {
                return Err(Anomaly::from_code(crate::errors::INVALID_OPTIONS, format!("Derived kind {id} is registered twice")));
            }
        }
        Ok(Self { plugins: Arc::new(by_kind), intrinsic: EntityHistoryBuilder, repairs: Arc::default(), sections: Arc::new(NoIndexes) })
    }

    /// These kinds with `sections` owning the domain's index projections.
    pub fn with_sections(mut self, sections: Arc<dyn Projections>) -> Self {
        self.sections = sections;
        self
    }

    pub fn sections(&self) -> &Arc<dyn Projections> { &self.sections }

    /// These kinds draining `repairs`, the mailbox the host's decline policy posts damaged artefacts to.
    pub fn with_repairs(mut self, repairs: Arc<DerivedRepairs>) -> Self {
        self.repairs = repairs;
        self
    }

    pub fn repairs(&self) -> &Arc<DerivedRepairs> { &self.repairs }

    /// The registered plug-in builders, by kind; the intrinsic kind is not among them.
    pub fn plugins(&self) -> impl Iterator<Item = Arc<dyn DerivedBuilder>> + '_ {
        self.plugins.values().cloned()
    }

    pub fn entity_history(&self) -> EntityHistoryBuilder { self.intrinsic }
}

#[cfg(test)]
mod tests {
    use async_trait::async_trait;
    use rtdb_format::derived::{FormatGeneration, IndexDeclaration};

    use super::*;
    use crate::derived::{BuiltDerived, CancelCheck, DerivedStager, KindDescriptor, OwnerEvents, OwnerPolicy};

    struct Plugin(KindId);

    #[async_trait]
    impl DerivedBuilder for Plugin {
        fn descriptor(&self) -> KindDescriptor {
            KindDescriptor { id: self.0.clone(), format: FormatGeneration::new(1).unwrap(), owner: OwnerPolicy::Trie }
        }

        async fn build(&self, _: Option<&IndexDeclaration>, _: &OwnerEvents, _: &dyn DerivedStager, _: &dyn CancelCheck)
            -> Result<BuiltDerived> {
            unreachable!("registry assembly builds nothing")
        }
    }

    fn plugin(name: &'static str) -> Arc<dyn DerivedBuilder> {
        Arc::new(Plugin(KindId::literal(name)))
    }

    #[test]
    fn a_kind_has_one_registration_and_intrinsic_history_is_reserved() {
        let kinds = DerivedKinds::new([plugin("vector"), plugin("search")]).unwrap();
        assert_eq!(kinds.plugins().map(|builder| builder.descriptor().id.as_str().to_owned()).collect::<Vec<_>>(), ["search", "vector"]);
        assert!(DerivedKinds::new([plugin("search"), plugin("search")]).is_err());
        assert!(DerivedKinds::new([plugin("entity-history")]).is_err());
    }
}
