//! Opens the placed evidence carried by a registered fork birth.

use crate::HeadPlacement as _;

use rtdb_fold_persisted::head::HeadState;
use rtdb_history::evidence::PlacedEvidence;
use rtdb_value::error::Result;
use rtdb_writer::runtime::RetainedForkCertificate;

pub(super) async fn retained(head: HeadState, request: RetainedForkCertificate<'_>) -> Result<Option<PlacedEvidence>> {
    let RetainedForkCertificate { storage, log, cut } = request;
    let placement = head.meta.shard_placement();
    let from = placement.mark_fold_state().placed_from();
    if from == 0 || cut.0 < from {
        return Ok(None);
    }

    let database = log.database();
    let logs = crate::shard_databases(storage, database, log).await?;
    crate::authenticate_retained_evidence(logs.as_ref(), database, placement, cut).await
}
