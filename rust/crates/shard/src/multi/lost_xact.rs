//! Reconciles a lost append against the authoritative settled log prefix.

use logkeeper_contract::Lsn;
use rtdb_format::log_record::{
    Record,
    shard::{ShardId, ShardRecord},
};
use rtdb_value::{coord::Version, error::Result};

use crate::{CommittedFrame, owner::home::log::HomeLog};

pub(super) struct SettledLog<'a> {
    log: &'a dyn HomeLog,
    end: Lsn,
}

impl<'a> SettledLog<'a> {
    pub(super) async fn read(log: &'a dyn HomeLog) -> Result<Self> {
        Ok(Self {
            log,
            end: log.settled_end().await?,
        })
    }
}

pub(super) enum Pending {
    Copy {
        shard: ShardId,
        v: Version,
        after: Version,
    },
    Global {
        version: Version,
        after: Version,
    },
}

pub(super) enum Reconciliation {
    Copy {
        shard: ShardId,
        v: Version,
        landed: Option<CommittedFrame>,
    },
    Global {
        version: Version,
        landed: Option<CommittedFrame>,
    },
    Unresolved,
}

pub(super) async fn reconcile(settled_log: &SettledLog<'_>, pending: Pending) -> Reconciliation {
    let (shard, after) = match pending {
        Pending::Copy { shard, after, .. } => (shard, after),
        Pending::Global { after, .. } => (ShardId::HOME, after),
    };
    let frames = match settled_log
        .log
        .stream_end_at(shard, after, settled_log.end)
        .await
    {
        Ok(frames) => frames,
        // A log that reads no stream back holds only what its appends answered.
        Err(error) if crate::is_unsupported(&error) => Vec::new(),
        Err(error) => {
            tracing::warn!(%error, shard = shard.0, "Home could not read back a lost append");
            return Reconciliation::Unresolved;
        }
    };
    match pending {
        Pending::Copy { shard, v, .. } => Reconciliation::Copy {
            shard,
            v,
            landed: frames.into_iter().find(|frame| {
                matches!(&frame.record,
                Record::Shard(ShardRecord::Copy { v: at, .. }) if *at == v.0)
            }),
        },
        Pending::Global { version, .. } => Reconciliation::Global {
            version,
            landed: frames.into_iter().find(|frame| frame.version == version),
        },
    }
}
