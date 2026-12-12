//! Reconciles a lost append of home's own stream against the authoritative settled log prefix.
//!
//! Only home's own gating frames are read back here (V6). A frame home appended on a holder's behalf is never read back from
//! the holder's stream: its outcome is the appending seat's SL′ settlement (R87 X.37.3, `Home::settle_unknown_behalf`).

use logkeeper_contract::Lsn;
use rtdb_format::log_record::shard::ShardId;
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

/// Home's own frame at `version` whose append's outcome was lost, with home's stream head before its group.
pub(super) struct Pending {
    pub(super) version: Version,
    pub(super) after: Version,
}

pub(super) enum Reconciliation {
    Global {
        version: Version,
        landed: Option<CommittedFrame>,
    },
    Unresolved,
}

pub(super) async fn reconcile(settled_log: &SettledLog<'_>, pending: Pending) -> Reconciliation {
    let Pending { version, after } = pending;
    let frames = match settled_log
        .log
        .stream_end_at(ShardId::HOME, after, settled_log.end)
        .await
    {
        Ok(frames) => frames,
        // A log that reads no stream back holds only what its appends answered.
        Err(error) if crate::is_unsupported(&error) => Vec::new(),
        Err(error) => {
            tracing::warn!(%error, "Home could not read back a lost append of its own stream");
            return Reconciliation::Unresolved;
        }
    };
    Reconciliation::Global {
        version,
        landed: frames.into_iter().find(|frame| frame.version == version),
    }
}
