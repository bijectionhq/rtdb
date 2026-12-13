//! Issues the placed evidence carried by a registered fork birth.

use rtdb_fold_persisted::head::HeadState;
use rtdb_history::{certificate::{ReadKind, Selection}, evidence::PlacedEvidence};
use rtdb_value::{cell::CellRange, coord::Version, error::{Anomaly, Result}};
use rtdb_writer::{WriterHandle, runtime::{LiveForkCertificate, RetainedForkCertificate}};
use uuid::Uuid;

use crate::{CertifiedRounds, WriterShards};

pub(super) async fn live(stream: &WriterHandle, cut: Version) -> Result<LiveForkCertificate> {
    let Some(reads) = stream.shard_reads().await? else { return Ok(LiveForkCertificate::InspectRetained); };
    let from = reads.placement.mark_fold_state().placed_from();
    if from == 0 || cut.0 < from {
        return Ok(LiveForkCertificate::Checked(None));
    }

    CertifiedRounds::new().mark_for(&reads, cut, None).await?;
    let reads = stream.shard_reads().await?.ok_or_else(|| {
        Anomaly::from_code(crate::CERTIFICATE_REQUIRED, "The fork's placed parent is no longer seated")
            .with_context("cut", cut.0.into())
    })?;
    let database = Uuid::from_bytes(stream.database_id());
    let selection = Selection { tables: Vec::new(), windows: vec![CellRange::ALL] };
    let incarnation = reads.placement.mark_fold_state().incarnation().marker_position();
    let evidence = reads.authenticated_evidence(database, cut, &selection, &ReadKind::Coverage, None, incarnation).await?;
    Ok(LiveForkCertificate::Checked(Some(evidence)))
}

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
