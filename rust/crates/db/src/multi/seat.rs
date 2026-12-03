//! The writer's entry points on the head register (IDEAL §2, SPEC r4 §3): a writer is installed on a `Hot` head whose
//! CAS it won, and appends only to that head's segment.

use std::sync::Arc;

use rtdb_stream_journal::{
    Epoch, Lsn,
    log::{DbId, Head, HeadVersion, Log, LogError, SegmentId},
};
use rtdb_types::{Anomaly, AnomalyCategory, Result, kernel::Pos};

use super::{MultiDatabase, Tenure, roots::{ColdImage, ColdRoot}};
use crate::{journal::Seat, replay::Committed};

/// A `Hot` head this node's CAS installed: `segment` is the one this writer alone appends to.
#[derive(Clone)]
pub struct Won {
    pub log: Arc<dyn Log>,
    pub db: DbId,
    /// The head's version after the CAS, which the writer's next seal expects.
    pub version: HeadVersion,
    pub segment: SegmentId,
    /// The root the writer opens from: on a wake, the `Cold` head the CAS replaced; on a failover or a move, the newest
    /// root object ([`super::roots::newest_root`]) or, if the database has cut none since it was born, its first `Cold`.
    pub root: ColdImage,
    /// The fenced segments that hold the records between `root` and `segment`, oldest first: empty on a wake.
    pub tail: Vec<SegmentId>,
}

/// The head this residence writes under: its database and the version its next seal expects.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WriterSeat {
    pub(crate) db: DbId,
    pub(crate) version: HeadVersion,
    /// The `through` of the root this writer opened from.
    pub(crate) opened: Lsn,
}

impl MultiDatabase {
    /// Installs this residence as the writer of the `Hot` head `won` names, and reports the position it opened at.
    ///
    /// It reads the head first and refuses `rtdb/no-writer` unless the head names `won.segment` at `won.version`: a
    /// writer appends nothing until it has observed its own CAS (SPEC r4 §2.3). It opens from `won.root`, replays the
    /// records above it from `won.tail` and its own segment, settles what a previous writer left
    /// pending, and only then appends. A fork child's first writer appends `Forked` as the log's first record.
    pub async fn open_writer(&mut self, won: Won) -> Result<Pos> {
        if self.writer.is_some() {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/open-writer",
                "An active writer reopens only through a fresh residence"));
        }
        let head = won.log.head(won.db).await.map_err(log_anomaly)?;
        match head.head {
            Head::Hot { segment, .. } if segment == won.segment && head.version == won.version => {}
            _ => return Err(super::no_writer()),
        }
        let cold = won.root.decode()?;
        // Head versions only grow, so they order this writer's entries after every earlier writer's.
        let tenure = Tenure { epoch: Epoch(won.version.0) };
        self.stream = self.stream.seated(Seat { log: Arc::clone(&won.log), segment: won.segment, tail: won.tail, epoch: tenure.epoch });
        self.seat = Some(WriterSeat { db: won.db, version: won.version, opened: cold.through() });
        self.clear_exact_mirror();
        let state = Committed::from_cold(self.options.database, &self.catalogs, &cold).await?;
        self.install_committed(state);
        self.refresh().await?;
        if self.state().epoch > tenure.epoch {
            return Err(super::no_writer());
        }
        self.tenure = Some(tenure);
        if matches!(cold, ColdRoot::Fork(_)) && self.state().head == Lsn(0) {
            // A failover finds these bytes only as a root object, so a creator that skipped writing it is covered here.
            super::roots::put_birth_root(self.store.as_ref(), self.options.database, &won.root).await?;
        }
        let first = match cold {
            ColdRoot::Fork(fork) if self.state().head == Lsn(0) => Some(rtdb_format::journal::Record::Forked {
                parent: fork.parent, at: fork.at, root: fork.root, cap: fork.cap.map(|cap| cap.0),
            }),
            _ => None,
        };
        self.start_writer(tenure, first).await?;
        let state = self.state();
        Ok(Pos(state.coordinates.position(state.head)?))
    }

    /// The head version this writer's next seal expects, once [`MultiDatabase::open_writer`] installed it.
    pub fn head_version(&self) -> Option<HeadVersion> {
        self.seat.map(|seat| seat.version)
    }
}

/// A log refusal as the anomaly a caller of the writer's entry points sees.
pub(crate) fn log_anomaly(error: LogError) -> Anomaly {
    match error {
        LogError::Moved { .. } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/head-moved",
            "The head moved since it was read"),
        LogError::TailBeyondRoot { .. } => Anomaly::new(AnomalyCategory::Conflict, "rtdb/tail-beyond-root",
            "The log recovered records past the root"),
        LogError::RootBeyondTail { .. } => Anomaly::fault("rtdb/root-beyond-tail", "A root claims positions the log does not hold"),
        LogError::Fenced | LogError::Unauthorized => super::no_writer(),
        LogError::Ended => Anomaly::gone("The database has ended"),
        LogError::Unknown => Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-database", "The database has no head"),
        LogError::Exists => Anomaly::new(AnomalyCategory::Conflict, "rtdb/database-exists", "The database already has a head"),
        LogError::Conflict { .. } | LogError::Unavailable => Anomaly::new(AnomalyCategory::Unavailable,
            "rtdb/log-unavailable", "The log did not answer"),
    }
}
