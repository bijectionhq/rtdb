use std::collections::BTreeSet;

use rtdb_plan::{Scan, ScanPath};
use rtdb_query_scan::CandidateIids;
use rtdb_value::{id::Iid, time::TemporalBounds};

use crate::{CatalogSnapshot, DatabaseSnapshot};
use crate::scan::admission::ScanAdmission;

use super::gather::PointGatherer;

pub(crate) struct PrimaryAccess {
    pub(crate) candidate_iids: Option<CandidateIids>,
}

pub(crate) struct AccessPathSelection<'a> {
    pub(crate) gatherer: &'a PointGatherer<'a>,
    pub(crate) database: &'a DatabaseSnapshot,
}

impl AccessPathSelection<'_> {
    pub(crate) fn planned(scan: &Scan, catalog: &CatalogSnapshot) -> ScanPath {
        let declared = ScanPath::planned(&scan.access);
        if declared != ScanPath::Full || !scan.table.source().is_stored() || !catalog.permits_table(&scan.table.name) {
            return declared;
        }
        let Ok(database) = catalog.database(&scan.table.name.database) else { return declared; };
        if ScanAdmission::inferred_iids(scan, database.snapshots().next(), rtdb_eval::Parameters::Values(&[])).is_some() {
            ScanPath::Points
        } else {
            declared
        }
    }

    pub(crate) fn primary_path(scan: &Scan) -> ScanPath {
        if scan.access.points().is_some() { ScanPath::Points } else { ScanPath::Full }
    }

    pub(crate) fn points(&self, bounds: TemporalBounds) -> Option<&BTreeSet<Iid>> {
        let scan = self.gatherer.scan;
        if scan.access.is_plain()
            && self.gatherer.pushdowns.is_none()
            && bounds.valid_time.is_point()
            && bounds.system_time.is_point()
        {
            scan.access.points().filter(|iids| (1..=128).contains(&iids.len()))
        } else {
            None
        }
    }
}
