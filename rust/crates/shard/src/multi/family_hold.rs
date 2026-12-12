//! Settled independent streams of a descendant under a family hold fence.

use std::{future::Future, sync::Arc, time::Duration};
use tokio::time::Instant;

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::head::HeadState;
use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
use rtdb_history::frame_header::FrameStream;
use rtdb_log::segment_log::{SegmentLog, segment_log_error};
use rtdb_tx::{log_entry::RecordLog, transact::TransactState};
use rtdb_unit_store::crypt::lineage::hold_fence::{FenceInstance, fenced};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use rtdb_writer::{WriterCore, erasure::{SettledStream, StreamTakeover, settle_stream}};
use uuid::Uuid;

use crate::{
    CommittedFrame, GlobalRecord, LogShardDatabases,
    multi::{failover::driver::DETECTION_INTERVAL, home::ships_to_shards, remote::topology::ReadTail,
        topology::global_records, xacts::held::UnsettledHold},
    owner::writer::SLOT_WINDOW_MAX,
    stream_shard,
};

/// A stream can have only one unlanded terminal at its fixed cut.
/// Poll for that terminal even if a newer Held is already durable when it lands.
async fn await_capture_terminal<F: Future<Output = Result<Vec<CommittedFrame>>>>(
    holder: ShardId, prefix: &[CommittedFrame], wait_until: Instant, mut reread: impl FnMut() -> F,
) -> Result<Option<CommittedFrame>> {
    let Some(owed) = UnsettledHold::recover(holder, prefix, &[])? else { return Ok(None) };
    let wait = async {
        let mut pause = Duration::from_millis(1);
        loop {
            if let Some(terminal) = reread().await?.into_iter().find(|frame| {
                matches!(&frame.record, Record::Shard(ShardRecord::Copy { v, .. }) if *v == owed.v.0)
            }) {
                if terminal.version < owed.slots.terminal_at {
                    return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                        "The held transaction's terminal precedes its reserved version"));
                }
                return Ok(Some(terminal));
            }
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(Duration::from_millis(50));
        }
    };
    tokio::time::timeout_at(wait_until, wait).await.map_err(|_| fenced())?
}

async fn capture_tail(log: &SegmentLog, shard: ShardId, after: Lsn) -> Result<Vec<CommittedFrame>> {
    let end = log.head().await.map_err(segment_log_error)?;
    let (floor, frames) = log.read_retained(end, |at, bytes| log.decode(at, bytes)).await?;
    if end < after || floor.0 > after.0.saturating_add(1) {
        return Err(fenced());
    }
    frames.into_iter().filter(|frame| frame.at > after && stream_shard(frame.entry.coordinates.stream) == Some(shard))
        .map(|frame| Ok(CommittedFrame {
            version: frame.entry.coordinates.version(frame.at)?, lsn: frame.at,
            record: frame.entry.record, sections: frame.entry.sections,
        })).collect()
}

/// Folds the certified owners' retained roots and physical suffixes at the same placed cut.
pub(crate) async fn certified_owner_heads(dbs: &LogShardDatabases, home: &HeadState, at: Version) -> Result<Vec<HeadState>> {
    let database = Uuid::from_bytes(home.cut().basis.database_id());
    let missing = || Anomaly::from_code(crate::CERTIFICATE_REQUIRED, "The family hold cut has no certified owner coverage")
        .with_context("cut", at.0.into());
    let certificate = crate::authenticate_retained_cut(dbs, database, home.meta.shard_placement(), at)
        .await?.ok_or_else(missing)?;
    let (buffers, memory) = dbs.hold_fold()?;
    let wait_until = Instant::now() + SLOT_WINDOW_MAX + DETECTION_INTERVAL;
    let mut heads = Vec::new();
    for owner in certificate.owners {
        let row = owner.at_v.row;
        let shard = ShardId(row.shard);
        let physical = if shard == ShardId::HOME { database } else { Uuid::from_bytes(row.database) };
        let log = dbs.log_of(physical).await?;
        let (root, root_lsn, frontier) = dbs.hold_root_at(home, physical, at).await?;
        let mut frames = dbs.family_point_suffix(log.clone(), shard, root_lsn).await?;
        let split = frames.partition_point(|frame| frame.version <= at);
        if let Some(terminal) = await_capture_terminal(shard, &frames[..split], wait_until, || async {
            dbs.family_point_suffix(log.clone(), shard, root_lsn).await
        }).await? && !frames.iter().any(|frame| frame.lsn == terminal.lsn) {
            frames.push(terminal);
        }
        let globals = if shard == ShardId::HOME {
            Vec::new()
        } else {
            global_records(&ReadTail(dbs.home_reader().await?), frontier, at).await?
        };
        let root = rtdb_tx::typed::derive::TypedProjections.restore_owner_total_clearance(&root, buffers, memory, shard).await?;
        let mut state = TransactState::new(root, Arc::clone(memory));
        crate::fold_exact(&mut state, buffers, &frames, &globals, at, shard).await?;
        heads.push(state.head().clone());
    }
    Ok(heads)
}

/// The shard databases of the placed member whose Home log is `log`, read as the capture's reader.
fn member_databases(core: &WriterCore, log: &SegmentLog) -> Result<LogShardDatabases> {
    let store = core.unit_store();
    let home_log = &log.seat().ok_or_else(fenced)?.log;
    let protection = log.protection().ok_or_else(fenced)?;
    let owners = core
        .owner_pool_resolver()
        .cloned()
        .unwrap_or_else(|| Arc::new(home_log.pool()));
    let monotonic = core.monotonic();
    let archives = rtdb_writer::cut_evidence::ArchiveSource {
        store: Arc::clone(store),
        domain: core.options().domain.clone(),
        units: core.options().units.clone(),
    };
    let databases = LogShardDatabases::new(
        home_log.clone(),
        owners,
        Arc::clone(store),
        protection,
        Arc::new(move || monotonic.now().into_std()),
        core.options().limits.unpublished_bytes,
        archives,
        core.options().erase_ledger_bytes,
    ).with_hold_fold(core.buffers(), Arc::clone(&core.options().memory));
    Ok(databases)
}

/// Settles every owner stream of the placed member whose Home log is `log` for `instance` (§2.10-H.15.2, H.16).
pub(crate) async fn settle_owner_streams(core: &WriterCore, log: &SegmentLog, home: &HeadState, instance: &FenceInstance) -> Result<()> {
    let databases = member_databases(core, log)?;
    let family = Uuid::from_bytes(core.options().units.lineage().0);
    let placement = home.meta.shard_placement();
    for shard in placement.shards().filter(|shard| !placement.ranges_of(*shard).is_empty()) {
        let stream = placement.stream_of(shard).ok_or_else(fenced)?;
        let physical = databases.log_of(stream.database()).await?;
        settle_stream(core.unit_store(), family, instance, &physical, core.options().hold_lease, StreamTakeover::OwnerFailover).await?;
    }
    Ok(())
}

pub(crate) async fn owner_heads(
    core: &WriterCore,
    log: &SegmentLog,
    home: &HeadState,
    end: Lsn,
    instance: &FenceInstance,
) -> Result<Vec<HeadState>> {
    let store = core.unit_store();
    let databases = member_databases(core, log)?;
    let (floor, home_tail) = log
        .read_retained(end, |at, bytes| log.decode(at, bytes))
        .await?;
    let mut globals = Vec::new();
    let mut home_frames = Vec::new();
    for frame in home_tail {
        if frame.entry.coordinates.stream != FrameStream::Home {
            continue;
        }
        let version = frame.entry.coordinates.version(frame.at)?;
        home_frames.push(CommittedFrame::record(
            version,
            frame.at,
            frame.entry.record.clone(),
        ));
        if ships_to_shards(&frame.entry.record, &frame.entry.sections) {
            globals.push(GlobalRecord {
                version,
                record: frame.entry.record,
                sections: frame.entry.sections,
            });
        }
    }
    let wait_until = Instant::now() + SLOT_WINDOW_MAX + DETECTION_INTERVAL;
    let home_terminal = await_capture_terminal(ShardId::HOME, &home_frames, wait_until, || capture_tail(log, ShardId::HOME, end)).await?;

    let placement = home.meta.shard_placement();
    if placement
        .independent_streams()
        .any(|(shard, _)| placement.ranges_of(shard).is_empty())
    {
        return Err(fenced());
    }
    let mut heads = Vec::new();
    if let Some(terminal) = home_terminal.filter(|frame| frame.fold_version() < frame.version) {
        let mut state = TransactState::new(home.clone(), Arc::clone(&core.options().memory));
        crate::fold_exact(&mut state, &core.buffers(), &[terminal], &[], Version(u64::MAX), ShardId::HOME).await?;
        heads.push(state.head().clone());
    }
    for shard in placement
        .shards()
        .filter(|shard| !placement.ranges_of(*shard).is_empty())
    {
        let stream = placement.stream_of(shard).ok_or_else(fenced)?;
        let listed = home
            .catalog()
            .shard_roots()
            .iter()
            .find(|listed| listed.shard == shard)
            .ok_or_else(fenced)?;
        // A root covers the transferred history only once it has folded the placement changes.
        if listed.frontier.0 < placement.trail_floor()
            || placement
                .changes(listed.frontier.0, placement.version())
                .iter()
                .any(|change| change.to.shard == shard || change.from.contains(&shard))
            || (floor > Lsn(1) && listed.frontier < home.catalog().frontier())
        {
            return Err(fenced());
        }
        let physical = databases.log_of(stream.database()).await?;
        let family = Uuid::from_bytes(core.options().units.lineage().0);
        // H.19 G11: an owner under a pending private rewind is captured from its base by H-e's reader.
        let settled = settle_stream(store, family, instance, &physical, core.options().hold_lease, StreamTakeover::OwnerFailover).await?;
        let SettledStream::Head { head: held, through, .. } = settled else {
            return Err(fenced());
        };
        let (reader, _) = databases.reading_logs(stream.database(), physical).await?;
        let seat = reader.seat().ok_or_else(fenced)?;
        let listed_through = Lsn(listed.through.0);
        if !held
            .segment()
            .is_some_and(|segment| segment.id == seat.segment().id)
            || listed_through > through
        {
            return Err(fenced());
        }
        let (floor, retained) = reader
            .read_retained(through, |at, bytes| reader.decode(at, bytes))
            .await?;
        if floor.0 > listed_through.0.saturating_add(1)
            || (listed_through < through && retained.last().is_none_or(|frame| frame.at != through))
        {
            return Err(fenced());
        }
        let mut frames = Vec::new();
        for frame in retained {
            if stream_shard(frame.entry.coordinates.stream) == Some(shard) {
                frames.push(CommittedFrame {
                    version: frame.entry.coordinates.version(frame.at)?,
                    lsn: frame.at,
                    record: frame.entry.record,
                    sections: frame.entry.sections,
                });
            }
        }
        let terminal = await_capture_terminal(shard, &frames, wait_until, || capture_tail(&reader, shard, through)).await?;
        frames.retain(|frame| frame.version > listed.frontier);
        let reached = frames.iter().map(|frame| frame.version.0)
            .chain(terminal.iter().map(|frame| frame.fold_version().0))
            .max().unwrap_or(listed.frontier.0).max(listed.frontier.0);
        frames.extend(terminal);
        if placement
            .last_grant(shard)
            .is_some_and(|grant| grant > reached.max(placement.fenced_through(shard)))
        {
            return Err(fenced());
        }
        let globals: Vec<_> = globals
            .iter()
            .filter(|global| global.version > listed.frontier)
            .cloned()
            .collect();
        let head = home.shard_root_head(listed).await?;
        let head = rtdb_tx::typed::derive::TypedProjections
            .restore_owner_total_clearance(&head, &core.buffers(), &core.options().memory, shard)
            .await?;
        let mut state = TransactState::new(head, Arc::clone(&core.options().memory));
        crate::fold_exact(
            &mut state,
            &core.buffers(),
            &frames,
            &globals,
            Version(u64::MAX),
            shard,
        )
        .await?;
        heads.push(state.head().clone());
    }
    Ok(heads)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::log_record::shard::CopyKind;
    use rtdb_value::timestamp::Timestamp;

    fn held(at: u64, v: u64, terminal_at: u64) -> CommittedFrame {
        CommittedFrame::record(Version(at), Lsn(at), Record::Shard(ShardRecord::Held {
            v, terminal_at, coordinator: ShardId(1), coordinator_epoch: 7,
            transaction: [4; 32], terminal_time: Timestamp(207),
        }))
    }

    #[tokio::test(start_paused = true)]
    async fn capture_waits_for_the_terminal_at_its_original_cut() {
        let terminal = CommittedFrame::record(Version(15), Lsn(15), Record::Shard(ShardRecord::Copy {
            v: 10, kind: CopyKind::Refuse,
        }));
        let mut rereads = 0;
        let captured = await_capture_terminal(ShardId(2), &[held(8, 10, 15)], Instant::now() + SLOT_WINDOW_MAX + DETECTION_INTERVAL, || {
            rereads += 1;
            let tail = match rereads {
                1 => Vec::new(),
                _ => vec![terminal.clone(), held(16, 20, 25)],
            };
            std::future::ready(Ok(tail))
        }).await.unwrap();
        assert_eq!(rereads, 2);
        assert_eq!(captured, Some(terminal));
    }

    #[tokio::test(start_paused = true)]
    async fn capture_wait_has_a_deadline_when_its_terminal_never_lands() {
        let started = tokio::time::Instant::now();
        let error = await_capture_terminal(ShardId(2), &[held(8, 10, 15)], Instant::now() + SLOT_WINDOW_MAX + DETECTION_INTERVAL, || {
            std::future::ready(Ok(Vec::new()))
        }).await.unwrap_err();
        assert_eq!(error.code, fenced().code);
        assert_eq!(started.elapsed(), SLOT_WINDOW_MAX + DETECTION_INTERVAL);
    }
}
