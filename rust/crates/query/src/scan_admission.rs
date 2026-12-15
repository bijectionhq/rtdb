use std::collections::BTreeSet;

use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_plan::{Scan, access::{IdentityParameters, TableKeys}};
use rtdb_value::{error::{Anomaly, Result}, id::Iid, value::Value};

use crate::CatalogSnapshot;

/// The IIDs the scan's `_id` predicate selects, under the key of the database the catalog captured for it.
pub(crate) struct ScanParameters<'a>(pub(crate) rtdb_eval::Parameters<'a>);

impl IdentityParameters for ScanParameters<'_> {
    fn known(&self, index: usize) -> Option<&Value> { self.0.known(index) }
    fn arrow_cell(&self, index: usize) -> Option<rtdb_columnar::ArrowCell<'_>> { self.0.arrow_cell(index) }
}

pub(crate) struct ScanAdmission;

impl ScanAdmission {
    pub(crate) fn require_table(catalog: &CatalogSnapshot, scan: &Scan) -> Result<()> {
        if catalog.permits_table(&scan.table.name) {
            Ok(())
        } else {
            Err(Anomaly::from_code(crate::errors::SCAN_SCOPE, "The relation is outside the admitted scan scope"))
        }
    }

    pub(crate) fn inferred_iids(
        scan: &Scan, first: Option<&Snapshot>, parameters: rtdb_eval::Parameters<'_>,
    ) -> Option<BTreeSet<Iid>> {
        let rows = first?.row_iids(&scan.table.name.table).ok()?;
        TableKeys::for_scan(scan, &ScanParameters(parameters), &rows).into_iids()
    }

    pub(crate) fn normalize(
        mut scan: Scan,
        catalog: &CatalogSnapshot,
        first: Option<&Snapshot>,
        parameters: rtdb_eval::Parameters<'_>,
    ) -> Result<Scan> {
        Self::require_table(catalog, &scan)?;
        if scan.access.points().is_none()
            && let Some(iids) = Self::inferred_iids(&scan, first, parameters)
        {
            scan.access.restrict(iids);
        }
        Ok(scan)
    }
}
