use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_plan::{Scan, TemporalFilter};
use rtdb_query_scan::{has_retained_metadata, id_selection, projects_archive_history, projects_retained_metadata};
use rtdb_types::{Anomaly, Result};

use crate::{CatalogSnapshot, invalid};

use super::ScanParameters;

pub(super) struct ScanAdmission {
    pub(super) scan: Scan,
    pub(super) archive_history: bool,
    pub(super) virtual_metadata: bool,
    /// An explicit scope suppresses nomination. An inferred scope still intersects any candidates.
    pub(super) fixed_iids: bool,
}

impl ScanAdmission {
    pub(super) fn normalize(
        mut scan: Scan,
        catalog: &CatalogSnapshot,
        partitions: &[Snapshot],
        parameters: rtdb_expr::Parameters<'_>,
        restricted: bool,
    ) -> Result<Self> {
        if restricted && scan.access.points().is_some() {
            return Err(invalid("scan-iid-scope", "A ranked candidate scan already has a fixed IID scope"));
        }
        if !catalog.permits_table(&scan.table.name) {
            return Err(Anomaly::incorrect("rtdb.owned/scan-scope", "The relation is outside the admitted scan scope"));
        }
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
        let fixed_iids = scan.access.points().is_some() || restricted;
        if !fixed_iids && let Some(iids) = partitions.first()
            .and_then(|snapshot| snapshot.id_iids(&scan.table.name.table).ok())
            .and_then(|iids| id_selection(&scan, &ScanParameters(parameters), &iids))
        {
            scan.access.restrict(iids);
        }
        Ok(Self { scan, archive_history, virtual_metadata, fixed_iids })
    }
}
