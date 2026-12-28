use std::collections::BTreeSet;

use rtdb_plan::{Scan, ScanPath};
use rtdb_storage_encoding::id::Iid;
use rtdb_value::time::TemporalBounds;

use crate::{CatalogSnapshot, DatabaseSnapshot};
use crate::scan_admission::ScanAdmission;

use super::gather::PointGatherer;

#[path = "access_path_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod access_path_step;
use access_path_step as step;

pub(crate) struct AccessPathSelection<'a> {
    pub(crate) gatherer: &'a PointGatherer<'a>,
    pub(crate) database: &'a DatabaseSnapshot,
}

impl AccessPathSelection<'_> {
    pub(crate) fn planned(scan: &Scan, catalog: &CatalogSnapshot) -> ScanPath {
        let declared = ScanPath::planned(&scan.access);
        if !step::infers(declared == ScanPath::Full, scan.table.source().is_stored(), catalog.permits_table(&scan.table.name)) {
            return declared;
        }
        let Ok(database) = catalog.database(&scan.table.name.database) else { return declared; };
        let keys = ScanAdmission::inferred_iids(scan, database.snapshots().next(), rtdb_eval::Parameters::Values(&[]));
        step::path_with(keys.is_some(), ScanPath::Points, declared)
    }

    pub(crate) fn primary_path(scan: &Scan) -> ScanPath {
        step::path_with(scan.access.points().is_some(), ScanPath::Points, ScanPath::Full)
    }

    pub(crate) fn points(&self, bounds: TemporalBounds) -> Option<&BTreeSet<Iid>> {
        let scan = self.gatherer.scan;
        if !step::reads_points(
            scan.access.is_plain(), self.gatherer.pushdowns.is_some(), bounds.valid_time.is_point(), bounds.system_time.is_point(),
        ) {
            return None;
        }
        scan.access.points().filter(|iids| step::gathers(iids.len()))
    }
}
