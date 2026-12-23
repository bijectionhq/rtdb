//! Tells an operator that the pages of a root grow towards the size from which no database opens, while it still opens.

use std::sync::Arc;

use rtdb_fold_persisted::{catalog::{BoundedCatalog, roots::ROOT_PAGE_BYTES}, errors::ROOT_PAGE_UNREADABLE};
use rtdb_observe::{Incident, IncidentSink};
use rtdb_value::{error::Result, object::ObjectRef};

use super::WriterCore;
use crate::incidents::ROOT_PAGE_LARGE_TOTAL;

/// A page above it is told with each root. The whole of it is in the memory of each node that opens the database.
const TOLD_FROM: usize = ROOT_PAGE_BYTES / 8;

/// Passive: whom a writer tells about the size of its roots.
pub(super) struct RootSize {
    database: uuid::Uuid,
    incidents: Arc<dyn IncidentSink>,
}

impl RootSize {
    pub(super) fn of(database: &WriterCore) -> Self {
        Self { database: database.options.database, incidents: Arc::clone(&database.options.incidents) }
    }

    /// Tells of the root that `written` stored or refused, and gives it back.
    pub(super) fn told(&self, written: Result<(ObjectRef, BoundedCatalog)>) -> Result<(ObjectRef, BoundedCatalog)> {
        let detail = match &written {
            Ok((_, catalog)) => growing(catalog.largest_state_page()),
            Err(error) if error.code == ROOT_PAGE_UNREADABLE => Some(format!(
                "{error}. No new root is stored. The database opens from its last root and its log, and it takes writes until its \
                 unpublished rows fill their limit")),
            Err(_) => None,
        };
        if let Some(detail) = detail {
            tracing::warn!(metric = ROOT_PAGE_LARGE_TOTAL, database = %self.database, %detail, "A page of the root of a database is large");
            self.incidents.record(Incident::new(ROOT_PAGE_LARGE_TOTAL, ROOT_PAGE_UNREADABLE.name, detail).with_database(self.database.to_string()));
        }
        written
    }
}

fn growing(bytes: usize) -> Option<String> {
    (bytes > TOLD_FROM).then(|| format!("A page of the root holds {bytes} bytes. Above {ROOT_PAGE_BYTES} no root is stored any more"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_page_is_told_long_before_it_is_refused() {
        assert!(growing(TOLD_FROM).is_none());
        assert!(growing(TOLD_FROM + 1).is_some());
        assert!(growing(ROOT_PAGE_BYTES).is_some());
    }
}
