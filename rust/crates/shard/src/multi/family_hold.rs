//! Settled independent streams of a descendant under a family hold fence.

use std::sync::Arc;

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::head::HeadState;
use rtdb_format::log_record::shard::ShardId;
use rtdb_history::frame_header::FrameStream;
use rtdb_log::segment_log::SegmentLog;
use rtdb_tx::{log_entry::RecordLog, transact::TransactState};
use rtdb_unit_store::crypt::lineage::hold_fence::fenced;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};
use rtdb_writer::{WriterCore, erasure::settled_family_cut};
use uuid::Uuid;

use crate::{
    CommittedFrame, GlobalRecord, LogShardDatabases,
    multi::{home::ships_to_shards, remote::topology::ReadTail, topology::global_records, xacts::held::UnsettledHold},
    stream_shard,
};

/// Folds the certified owners' retained roots and physical suffixes at the same placed cut.
pub(crate) async fn certified_owner_heads(dbs: &LogShardDatabases, home: &HeadState, at: Version) -> Result<Vec<HeadState>> {
    let database = Uuid::from_bytes(home.cut().basis.database_id());
    let missing = || Anomaly::from_code(crate::CERTIFICATE_REQUIRED, "The family hold cut has no certified owner coverage")
        .with_context("cut", at.0.into());
    let certificate = crate::authenticate_retained_cut(dbs, database, home.meta.shard_placement(), at)
        .await?.ok_or_else(missing)?;
    let (buffers, memory) = dbs.hold_fold()?;
    let mut heads = Vec::new();
    for owner in certificate.owners {
        let row = owner.at_v.row;
        let shard = ShardId(row.shard);
        let physical = if shard == ShardId::HOME { database } else { Uuid::from_bytes(row.database) };
        let log = dbs.log_of(physical).await?;
        let (root, root_lsn, frontier) = dbs.hold_root_at(home, physical, at).await?;
        let frames = dbs.family_point_suffix(log, shard, root_lsn).await?;
        if UnsettledHold::recover(shard, &frames, &[])?.is_some() {
            return Err(fenced());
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

pub(crate) async fn owner_heads(
    core: &WriterCore,
    log: &SegmentLog,
    home: &HeadState,
    end: Lsn,
) -> Result<Vec<HeadState>> {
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
    if UnsettledHold::recover(ShardId::HOME, &home_frames, &[])?.is_some() {
        return Err(fenced());
    }

    let placement = home.meta.shard_placement();
    if placement
        .independent_streams()
        .any(|(shard, _)| placement.ranges_of(shard).is_empty())
    {
        return Err(fenced());
    }
    let mut heads = Vec::new();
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
        let (held, _, through) = settled_family_cut(store, &physical).await?;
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
        if UnsettledHold::recover(shard, &frames, &[])?.is_some() {
            return Err(fenced());
        }
        frames.retain(|frame| frame.version > listed.frontier);
        let reached = frames
            .last()
            .map_or(listed.frontier.0, |frame| frame.version.0);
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
