use logkeeper_contract::{EndCause, Head, Lsn, Predecessor, Refusal, RootBasis, SegmentHeader, SegmentRef};
use rtdb_log::DatabaseLog;
use rtdb_unit_store::reclaim_ledger::{CollectionRecords, SegmentExtent};
use rtdb_value::error::Result;
use uuid::Uuid;

/// Records the fenced terminal chain before deleting any of its keys.
/// The checked End, rather than a covering live root, authorizes this drop.
pub(super) async fn retire(
    records: &CollectionRecords<'_>, log: &DatabaseLog, end: Lsn,
) -> Result<bool> {
    let head = match log.head().await {
        Ok(head) => head.value,
        Err(Refusal::NotFound) => return Ok(false),
        Err(error) => return Err(rtdb_log::log_error(error)),
    };
    log.check_head(&head).map_err(rtdb_log::log_error)?;
    let Head::End { end: current, basis, cause, .. } = &head else { return Ok(false) };
    if *current != end {
        return Ok(false);
    }
    let first = match (cause, basis) {
        (EndCause::Terminal { last: Some(last), .. }, _) => Some(SegmentRef::new((**last).clone())),
        (EndCause::Terminal { last: None, .. }, RootBasis::Empty) if end == Lsn(0) => return Ok(true),
        (EndCause::Terminal { last: None, .. }, RootBasis::Fork { cap, .. }) if *cap == end => return Ok(true),
        (EndCause::Terminal { last: None, .. } | EndCause::Split { .. }, RootBasis::Checkpoint(checkpoint))
            if checkpoint.db.same_database(&log.db) && checkpoint.through == end =>
        {
            describe(log, checkpoint.genesis()).await?
        }
        _ => return Ok(false),
    };

    let mut through = end;
    let mut segment = first;
    while let Some(current) = segment {
        if !current.genesis.db.same_database(&log.db) || !current.genesis.well_formed() {
            return Err(rtdb_log::log_error(Refusal::Corrupted));
        }
        let extent = SegmentExtent::fenced(&current.genesis, through);
        records.record_segment_drop(log.database(), Uuid::from_u128(current.id.0), extent).await?;
        (segment, through) = match &current.genesis.predecessor {
            Predecessor::Segment { id, members, end, .. } => {
                let older = match log.segments.genesis(*id, members).await {
                    Ok(older) => Some(older),
                    Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => None,
                    Err(error) => return Err(rtdb_log::log_error(error)),
                };
                (older, *end)
            }
            Predecessor::Checkpoint(checkpoint)
            | Predecessor::Root { basis: RootBasis::Reroot { prev: checkpoint, .. }, .. }
                if checkpoint.db.same_database(&log.db) =>
            {
                (describe(log, checkpoint.genesis()).await?, checkpoint.through)
            }
            _ => break,
        };
    }
    records.resume_segment_drops(log, None, |_| {}).await?;
    Ok(false)
}

async fn describe(log: &DatabaseLog, header: &SegmentHeader) -> Result<Option<SegmentRef>> {
    match log.segments.genesis(header.id(), &header.members).await {
        Ok(segment) => Ok(Some(segment)),
        Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => Ok(None),
        Err(error) => Err(rtdb_log::log_error(error)),
    }
}
