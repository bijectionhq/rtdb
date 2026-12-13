//! Owner history admitted at one replica's applied Home prefix.

use crate::HeadPlacement as _;
use std::sync::Arc;

use logkeeper_contract::Lsn;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::head::HeadState;
use rtdb_format::log_record::shard::ShardId;
use rtdb_log::segment_log::SegmentLog;
use rtdb_shard_proof::record::{PlacedRecord, ShardRecord};
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use rtdb_value::{coord::{Version, WriterEpoch}, error::{Anomaly, Result}};
use rtdb_writer::runtime::{FollowedOwners, FollowedStream};

use crate::{LogShardDatabases, SegmentHomeLog, ShardDatabases, multi::topology::global_records, write::agreement::PlacedAgreement};

pub(super) async fn owners(stream: FollowedStream) -> Result<Option<FollowedOwners>> {
    let FollowedStream { prefix, services } = stream;
    let placement = prefix.home.meta.shard_placement();
    if placement.capacity().is_none() {
        return Ok(None);
    }

    let mut home_streamed = Version(0);
    for (version, record) in prefix.home_positions.iter().rev() {
        if !matches!(PlacedRecord::open_opaque(record)?, PlacedRecord::Shard(ShardRecord::Mark { .. }))
            && let Some(version) = version
        {
            home_streamed = *version;
            break;
        }
    }

    let seat = prefix.log.seat().ok_or_else(rtdb_log::no_writer)?;
    let owner_pools = services.owner_pools.clone().unwrap_or_else(|| Arc::new(seat.log.pool()));
    let monotonic = services.monotonic.clone();
    let protection = Arc::new(services.protection.with_agreement(&PlacedAgreement));
    let databases = Arc::new(LogShardDatabases::new(
        seat.log.clone(), owner_pools, services.archive.store.clone(), protection.clone(),
        Arc::new(move || monotonic.now().into_std()), services.unpublished_bytes,
        services.archive.clone(), services.erase_ledger_bytes,
    ));
    let log = prefix.log.with_record_protection(protection);
    let history = OwnerHistory {
        databases: databases.as_ref(), log: &log, store: &services.archive.store,
        memory: &services.memory, buffers: &services.buffers,
    };
    let shards: Vec<_> = placement.shards()
        .filter(|&shard| shard != ShardId::HOME && !placement.ranges_of(shard).is_empty()).collect();
    let mut heads = vec![(ShardId::HOME, services.masked(&prefix.home), home_streamed)];
    for shard in shards {
        let (head, streamed) = history.head_through(&prefix.home, prefix.end, shard, prefix.through).await?;
        let reached = streamed.max(Version(placement.fenced_through(shard)));
        heads.push((shard, services.masked(&head), reached));
    }
    Ok(Some(FollowedOwners { heads, epoch: prefix.epoch, certificates: databases }))
}

pub(crate) struct OwnerHistory<'a> {
    pub(crate) databases: &'a dyn ShardDatabases,
    pub(crate) log: &'a SegmentLog,
    pub(crate) store: &'a Arc<UnitStore>,
    pub(crate) memory: &'a Arc<MemoryBudget>,
    pub(crate) buffers: &'a Arc<BufferPool>,
}

impl OwnerHistory<'_> {
    pub(crate) async fn head_through(
        &self, home: &HeadState, end: Lsn, shard: ShardId, through: Version,
    ) -> Result<(HeadState, Version)> {
        let stream = home.meta.shard_placement().stream_of(shard)
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A placed shard's stream lives in a database of its own"))?;
        let listed = home.catalog().shard_roots().iter().find(|root| root.shard == shard && root.frontier <= through)
            .ok_or_else(|| Anomaly::from_code(crate::errors::SHARD_EXACT_ROOT_MISSING, "The cut has no root for a placed shard"))?;
        let head = home.shard_root_head(listed, &crate::PlacedHead).await?;
        let log = self.databases.reader(stream.database()).await?;
        let source = SegmentHomeLog::new(self.log.clone(), self.store.clone(), WriterEpoch(0), end)?;
        let frames = crate::own_tail(log.as_ref(), shard, listed.frontier, through).await?;
        let globals = global_records(&source, listed.frontier, through).await?;
        let mut state = crate::write::receipt::placed_state(head, self.memory.clone());
        crate::fold_exact(&mut state, self.buffers, &frames, &globals, through, shard).await?;
        let last = frames.last().map_or(listed.frontier, |frame| frame.version.max(listed.frontier));
        Ok((state.head().clone(), last))
    }
}
