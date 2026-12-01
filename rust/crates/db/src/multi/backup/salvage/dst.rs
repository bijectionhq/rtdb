use super::{
    Committed, HistoryArchive, Lsn, Page, ReplayError, Result, Retained, SalvageSource, check_cut,
    records_refused, unreplayable,
};
use std::sync::Arc;

pub(in crate::multi) async fn replay_test_retained(
    source: &SalvageSource<'_>,
    archive: &HistoryArchive,
    page: Page,
    end: Lsn,
) -> Result<Committed> {
    let cut = archive.cut();
    check_cut(&cut, archive, source.journal.anchor(), source.stream)?;
    if cut.end() != end {
        return Err(records_refused(
            "The checkpoint source does not cover the required cut",
        ));
    }
    let Page {
        floor,
        head,
        records,
    } = page;
    let mut retained = Retained {
        floor: Lsn(0),
        records: Vec::new(),
    };
    retained.extend(floor, head, records, end)?;
    if retained.last() != end {
        retained.extend(floor, head, Vec::new(), end)?;
    }
    retained.check_leaves(archive)?;
    let retained = Arc::new(retained);
    let mut stream = retained.stream(source);
    stream.verified_archive = Some(Arc::new(archive.clone()));
    retained.check_base(&stream, source.store).await?;
    Committed::read_through(&stream, source.store, end, None)
        .await
        .map_err(|error| match error {
            ReplayError::Regressed(anomaly) | ReplayError::Failed { error: anomaly, .. } => {
                unreplayable(&anomaly)
            }
        })
}
