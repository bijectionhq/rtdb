use std::collections::BTreeSet;

use rtdb_plan::{Scan, ScanPath};
use rtdb_query_scan::{CandidateIids, ScanMatch};
use rtdb_value::{id::Iid, time::TemporalBounds};

use crate::{CatalogSnapshot, DatabaseSnapshot};

use crate::scan::admission::ScanAdmission;

use super::verifier::ScanVerifier;

pub(crate) struct PrimaryAccess {
    pub(crate) candidate_iids: Option<CandidateIids>,
    pub(crate) matches: Vec<ScanMatch>,
}

pub(crate) struct AccessPathSelection<'a> {
    pub(crate) verifier: &'a ScanVerifier<'a>,
    pub(crate) database: &'a DatabaseSnapshot,
}

impl AccessPathSelection<'_> {
    pub(crate) fn planned(scan: &Scan, catalog: &CatalogSnapshot) -> ScanPath {
        let declared = ScanPath::planned(&scan.access);
        if declared != ScanPath::Full || !scan.table.source().is_stored() || !catalog.permits_table(&scan.table.name) {
            return declared;
        }
        let Ok(database) = catalog.database(&scan.table.name.database) else { return declared; };
        if catalog.ranked_candidates(&scan.table.name).is_some()
            || ScanAdmission::inferred_iids(scan, database.partitions(), rtdb_eval::Parameters::Values(&[])).is_some()
        {
            ScanPath::Points
        } else {
            declared
        }
    }

    pub(crate) fn primary_path(scan: &Scan, candidates: Option<&CandidateIids>) -> ScanPath {
        if scan.access.points().is_some() || candidates.is_some() { ScanPath::Points } else { ScanPath::Full }
    }

    pub(crate) fn points(&self, bounds: TemporalBounds) -> Option<&BTreeSet<Iid>> {
        let scan = self.verifier.scan;
        if scan.access.is_plain() && self.verifier.pushdowns.is_none()
            && bounds.valid_time.is_point() && bounds.system_time.is_point()
        {
            scan.access.points().filter(|iids| (1..=128).contains(&iids.len()))
        } else {
            None
        }
    }
}
