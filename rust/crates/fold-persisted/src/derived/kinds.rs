use std::{collections::BTreeMap, sync::Arc};

use rtdb_format::derived::KindId;
use rtdb_value::error::{Anomaly, Result};

use crate::PartitionValue;

use super::{ArtefactKind, entity_history::{DESCRIPTOR, EntityHistoryBuilder}};

/// Build capabilities fixed when the host assembles a domain.
#[derive(Clone, Default)]
pub struct DerivedKinds {
    plugins: Arc<BTreeMap<KindId, Arc<dyn ArtefactKind<PartitionValue>>>>,
    intrinsic: EntityHistoryBuilder,
}

impl DerivedKinds {
    pub fn new(plugins: impl IntoIterator<Item = Arc<dyn ArtefactKind<PartitionValue>>>) -> Result<Self> {
        let mut by_kind = BTreeMap::new();
        for plugin in plugins {
            let id = plugin.kind();
            if id == DESCRIPTOR.id || by_kind.insert(id.clone(), plugin).is_some() {
                return Err(Anomaly::incorrect("rtdb.node/invalid-options", format!("Derived kind {id} is registered twice")));
            }
        }
        Ok(Self { plugins: Arc::new(by_kind), intrinsic: EntityHistoryBuilder })
    }

    pub fn plugins(&self) -> impl Iterator<Item = (&KindId, &dyn ArtefactKind<PartitionValue>)> {
        self.plugins.iter().map(|(id, plugin)| (id, plugin.as_ref()))
    }

    pub fn entity_history(&self) -> EntityHistoryBuilder { self.intrinsic }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{artefact::ArtefactDatabase, derived::ArtefactBuilder};

    struct Plugin(KindId);

    impl ArtefactKind<PartitionValue> for Plugin {
        fn kind(&self) -> KindId { self.0.clone() }

        fn builder(&self, _: ArtefactDatabase) -> Result<Arc<dyn ArtefactBuilder<PartitionValue>>> {
            unreachable!("registry assembly does not open database builders")
        }
    }

    fn plugin(name: &'static str) -> Arc<dyn ArtefactKind<PartitionValue>> {
        Arc::new(Plugin(KindId::literal(name)))
    }

    #[test]
    fn a_kind_has_one_registration_and_intrinsic_history_is_reserved() {
        let kinds = DerivedKinds::new([plugin("vector"), plugin("search")]).unwrap();
        assert_eq!(kinds.plugins().map(|(id, _)| id.as_str()).collect::<Vec<_>>(), ["search", "vector"]);
        assert!(DerivedKinds::new([plugin("search"), plugin("search")]).is_err());
        assert!(DerivedKinds::new([plugin("entity-history")]).is_err());
    }
}
