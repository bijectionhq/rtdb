use std::sync::Arc;

use rtdb_index::meta::RankedIndexDeclaration;
use rtdb_keys::storage::cache::BufferPool;
use rtdb_query::{QueryContext, QueryCursor, ranked_ivf::{RankedCatalog, Request, Target}};
use rtdb_types::Result;

#[cfg(feature = "native-ivf")]
use rtdb_plan::Catalog as _;
#[cfg(feature = "native-ivf")]
use rtdb_query::ranked_ivf::invalid;
#[cfg(feature = "native-ivf")]
use rtdb_types::{Anomaly, AnomalyCategory};
#[cfg(not(feature = "native-ivf"))]
use rtdb_query::ranked_ivf::unsupported;

pub struct RankedIvfCatalog {
    pub(crate) target: Target,
    pub(crate) declaration: RankedIndexDeclaration,
    pub(crate) physical: rtdb_types::CatalogCut,
    pub(crate) storage: Arc<BufferPool>,
    pub(crate) mounted: bool,
}

#[async_trait::async_trait]
impl RankedCatalog for RankedIvfCatalog {
    fn mounted_storage(&self) -> Option<&Arc<BufferPool>> {
        self.mounted.then_some(&self.storage)
    }

    async fn execute(
        self: Box<Self>,
        context: Arc<QueryContext>,
        request: Request,
    ) -> Result<(QueryCursor, usize, bool)> {
        #[cfg(not(feature = "native-ivf"))]
        {
            let _ = (
                self.target,
                self.declaration,
                self.physical,
                self.storage,
                context,
                request,
            );
            Err(unsupported())
        }
        #[cfg(feature = "native-ivf")]
        {
            use rtdb_columnar::EntityIdRef;
            use rtdb_index::meta::RankedIndexKind;
            use crate::{HeldVectorOverlay, NativeNearest, NearestQuery};

            if request.target != self.target {
                return Err(uncovered());
            }
            let database = context
                .catalog
                .database(context.catalog.default_database())?;
            let [snapshot] = database.partitions() else {
                return Err(uncovered());
            };
            if snapshot.catalog_cut() != Some(self.physical)
                || !Arc::ptr_eq(&database.storage, &self.storage)
            {
                return Err(uncovered());
            }
            let RankedIndexKind::Ivf { dimensions, .. } = self.declaration.definition.kind else {
                return Err(uncovered());
            };
            let Some((_, columns)) = self.declaration.definition.columns.split_first() else {
                return Err(uncovered());
            };
            if request.probe.len() != dimensions as usize
                || request
                    .filters
                    .iter()
                    .any(|(column, _)| !columns.contains(column))
            {
                return Err(invalid());
            }
            let bytes = request
                .filters
                .iter()
                .flat_map(|(_, values)| values)
                .fold(4096usize, |bytes, value| {
                    bytes.saturating_add(value.len()).saturating_add(128)
                });
            let _filter_memory = context.memory.reserve(bytes)?;
            let (filters, values): (Vec<_>, Vec<_>) = request
                .filters
                .into_iter()
                .map(|(column, values)| (column, values.into_iter().collect()))
                .unzip();
            let query = NearestQuery::new(request.probe, values, request.k)?;
            let mut overlay = HeldVectorOverlay::new(&context.memory)?;
            for staged in &request.staged {
                let id = EntityIdRef::from_handle_bytes(&staged.identity_key)?;
                let vector = staged
                    .replacement
                    .as_ref()
                    .map(|replacement| replacement.embedding.as_slice());
                let values = staged
                    .replacement
                    .as_ref()
                    .map_or(&[][..], |replacement| replacement.filter_values.as_slice());
                overlay.shadow_staged(
                    0,
                    id,
                    vector,
                    values.iter().map(Option::as_deref),
                    &query,
                )?;
            }
            let nearest = NativeNearest {
                table: &self.target.table,
                index: &self.target.index,
                declaration: &self.declaration,
                valid: request.valid,
                filters: &filters,
            };
            if self.mounted {
                let key = rtdb_fold::table_catalog::DefinitionKey { scope: "xt".into(), id: self.target.index.clone(),
                    version: i64::try_from(self.declaration.position).map_err(|_| uncovered())? };
                let ordinal = rtdb_query::definition_ordinal(&context, &key)?.ok_or_else(uncovered)?;
                let definition = crate::mounted_native_definition(&self.target.table, &self.target.index, &self.declaration, ordinal)?;
                nearest.query_mounted(context, &query, &overlay, &definition).await
            } else {
                nearest.query(context, &query, &overlay).await
            }
        }
    }
}

#[cfg(feature = "native-ivf")]
fn uncovered() -> Anomaly {
    Anomaly::new(
        AnomalyCategory::Unavailable,
        "rtdb.vector/native-uncovered",
        "The native IVF generation cannot cover this bounded exact-cut query",
    )
}
