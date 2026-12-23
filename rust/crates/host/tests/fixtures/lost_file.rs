//! A search index whose next read finds its file gone.

use std::sync::{Arc, atomic::{AtomicBool, AtomicUsize, Ordering}};

use async_trait::async_trait;
use rtdb_format::derived::{IndexDeclaration, KindId};
use rtdb_plan::AccessClaim;
use rtdb_query::SideIndexes;
use rtdb_query_scan::side_index::{IndexAnswer, IndexReader, PartitionReadContext};
use rtdb_value::error::{Anomaly, Code, Kind, NotFoundKind, Result};

const MISSING_OBJECT: Code = Code::new("rtdb.storage/missing-object", Kind::NotFound(NotFoundKind::MissingObject));

/// The search reader, failing the next read once armed as though the file it reads had been collected.
pub struct LosesAFile {
    inner: Arc<dyn IndexReader>,
    armed: AtomicBool,
    pub lost: AtomicUsize,
}

impl LosesAFile {
    pub fn arm(&self) {
        self.armed.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl IndexReader for LosesAFile {
    fn kind(&self) -> KindId {
        self.inner.kind()
    }

    async fn read(
        &self,
        claim: &AccessClaim,
        declaration: &IndexDeclaration,
        partition: &PartitionReadContext<'_>,
    ) -> Result<IndexAnswer> {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.lost.fetch_add(1, Ordering::SeqCst);
            return Err(Anomaly::from_code(MISSING_OBJECT, "collected"));
        }
        self.inner.read(claim, declaration, partition).await
    }
}

/// The default side indexes with that search reader.
pub fn losing_search() -> (Arc<LosesAFile>, SideIndexes) {
    let mut search = rtdb_sql_indexes::search::search_plugin();
    let files = Arc::new(LosesAFile { inner: Arc::clone(&search.reader), armed: AtomicBool::new(false), lost: AtomicUsize::new(0) });
    search.reader = Arc::clone(&files) as Arc<dyn IndexReader>;
    let side_indexes = SideIndexes::new([
        search,
        rtdb_host::node_assembly::default_side_indexes().unwrap()
            .get(&rtdb_format::vector_index_spec::VECTOR_KIND).unwrap().clone(),
        rtdb_sql_indexes::spatial::spatial_plugin(),
        rtdb_sql_indexes::ordered::ordered_index_plugin(),
    ])
    .unwrap()
    .with_functions(rtdb_host::node_assembly::default_function_catalog().unwrap());
    (files, side_indexes)
}
