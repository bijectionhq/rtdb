use std::collections::BTreeSet;
use std::sync::Arc;

use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::{Scan, ScanPath};
use rtdb_storage_encoding::id::Iid;
use rtdb_value::{error::Result, time::TemporalBounds};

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

    /// Exact IIDs pushed down from a selective hash-join build side when the probe has no static point set.
    /// Bounded to persisted tables and the same 1..=128 point-read ceiling as static `points`.
    pub(crate) fn pushed_points(
        &self,
        bounds: TemporalBounds,
        canonical_entity_iids: bool,
        confined: Option<(Iid, Iid)>,
    ) -> Result<Option<(BTreeSet<Iid>, Arc<MemoryReservation>)>> {
        let scan = self.gatherer.scan;
        if scan.access.points().is_some()
            || !self.gatherer.partition.trie_catalog().has_current_tries(&scan.table.name.table)
            || !step::reads_points(scan.access.is_plain(), false, bounds.valid_time.is_point(), bounds.system_time.is_point())
        {
            return Ok(None);
        }
        let Some(candidates) = self
            .gatherer
            .pushdowns
            .as_deref()
            .and_then(|pushdowns| pushdowns.iid_candidates(&scan.columns, canonical_entity_iids))
        else {
            return Ok(None);
        };
        let slice = match confined {
            Some((lower, upper)) => {
                let start = candidates.partition_point(|iid| *iid < lower);
                let end = candidates.partition_point(|iid| *iid <= upper);
                candidates.get(start..end).unwrap_or(&[])
            }
            None => candidates,
        };
        if !slice.is_empty() && !step::gathers(slice.len()) {
            return Ok(None);
        }
        let bytes = slice.len().saturating_mul(std::mem::size_of::<Iid>() + 32);
        let charge = self.gatherer.execution.context.memory.reserve(bytes)?;
        let keys: BTreeSet<Iid> = slice.iter().copied().collect();
        Ok(Some((keys, charge)))
    }
}
