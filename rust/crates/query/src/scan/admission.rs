use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_plan::{Scan, TemporalFilter, access::TableKeys};
use rtdb_query_scan::{CandidateIids, has_retained_metadata, projects_archive_history, projects_retained_metadata};
use rtdb_value::{error::{Anomaly, Result}, id::Iid};
use std::collections::BTreeSet;

use crate::{CatalogSnapshot, invalid};

use super::ScanParameters;

#[derive(Clone, Copy)]
pub(crate) enum IidAdmission<'a> {
    Nominate,
    Fixed,
    Candidates(&'a CandidateIids),
}

impl IidAdmission<'_> {
    pub(crate) fn candidates(&self) -> Option<&CandidateIids> {
        match self {
            Self::Candidates(iids) => Some(iids),
            Self::Nominate | Self::Fixed => None,
        }
    }
}

pub(crate) struct ScanAdmission<'a> {
    pub(crate) scan: Scan,
    pub(crate) iids: IidAdmission<'a>,
    pub(super) kind: ScanKind,
}

pub(super) enum ScanKind {
    Table,
    Archive,
    RetainedMetadata,
}

impl<'a> ScanAdmission<'a> {
    pub(crate) fn require_table(catalog: &CatalogSnapshot, scan: &Scan) -> Result<()> {
        if catalog.permits_table(&scan.table.name) {
            Ok(())
        } else {
            Err(Anomaly::incorrect("rtdb.owned/scan-scope", "The relation is outside the admitted scan scope"))
        }
    }

    pub(crate) fn inferred_iids(
        scan: &Scan, partitions: &[Snapshot], parameters: rtdb_expr::Parameters<'_>,
    ) -> Option<BTreeSet<Iid>> {
        let rows = partitions.first()?.row_iids(&scan.table.name.table).ok()?;
        TableKeys::for_scan(scan, &ScanParameters(parameters), &rows).into_iids()
    }

    pub(crate) fn normalize(
        mut scan: Scan,
        catalog: &CatalogSnapshot,
        partitions: &[Snapshot],
        parameters: rtdb_expr::Parameters<'_>,
        candidates: Option<&'a CandidateIids>,
    ) -> Result<Self> {
        let iids = match (scan.access.points(), candidates) {
            (Some(_), Some(_)) => return Err(invalid("scan-iid-scope", "A ranked candidate scan already has a fixed IID scope")),
            (Some(_), None) => IidAdmission::Fixed,
            (None, Some(iids)) => IidAdmission::Candidates(iids),
            (None, None) => IidAdmission::Nominate,
        };
        Self::require_table(catalog, &scan)?;
        let archive_history = projects_archive_history(&scan);
        if archive_history && (!catalog.admits_archive_history(&scan.table.name)
            || !matches!(&scan.system_time, TemporalFilter::All)
            || !scan.access.is_plain())
        {
            return Err(invalid("archive-history", "An admitted archive relation with FOR ALL SYSTEM_TIME is required"));
        }
        let virtual_metadata = projects_retained_metadata(&scan)
            && partitions.iter().any(has_retained_metadata);
        if virtual_metadata {
            // The filter above this scan evaluates the projected values.
            let metadata = scan.columns.iter().find(|field| field.name == "user_metadata").map(|field| field.id);
            scan.predicates.retain(|predicate| metadata.is_none_or(|id| !predicate.referenced_columns().contains(&id)));
        }
        if matches!(iids, IidAdmission::Nominate) && let Some(iids) = Self::inferred_iids(&scan, partitions, parameters)
        {
            scan.access.restrict(iids);
        }
        let kind = if virtual_metadata { ScanKind::RetainedMetadata }
            else if archive_history { ScanKind::Archive }
            else { ScanKind::Table };
        Ok(Self { scan, kind, iids })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_testkit::{TestHostClock, memory_store::MemoryStore};

    use super::*;
    use crate::scan::tests::{descriptor_scan, live_table};

    #[test]
    fn scan_admission_rejects_two_fixed_iid_scopes() {
        let (state, table, events) = live_table();
        let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock));
        let snapshot = state.value().snapshot();
        let (mut scan, execution, _) = descriptor_scan(snapshot.clone(), table, storage);
        scan.access.restrict([events[0].iid].into());
        let admit = |scan, restricted| ScanAdmission::normalize(
            scan, &execution.context.catalog, std::slice::from_ref(&snapshot), execution.parameters.evaluator(), restricted,
        );

        let candidates = CandidateIids::from_sorted(&[events[0].iid], &execution.context.memory).unwrap();
        assert!(matches!(admit(scan.clone(), None).unwrap().iids, IidAdmission::Fixed));
        assert!(admit(scan, Some(&candidates)).is_err());
    }
}
