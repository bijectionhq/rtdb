use std::sync::Arc;

use rtdb_types::{Timestamp, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};

use crate::{Snapshot, catalog::BoundedCatalog, fold_meta::FoldMeta};

/// An applied transaction cut: the position a request reads or writes at, and its system time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cut {
    pub basis: Basis,
    pub system_time: Timestamp,
}

/// Everything a holder decides against at its head: the live index over the current catalog, the catalog itself and the
/// bounded non-row metadata.
#[derive(Clone, Debug)]
pub struct HeadState {
    pub snapshot: Snapshot,
    pub catalog: Arc<BoundedCatalog>,
    pub meta: Arc<FoldMeta>,
}

impl HeadState {
    pub fn cut(&self) -> Cut { self.meta.head() }
}
