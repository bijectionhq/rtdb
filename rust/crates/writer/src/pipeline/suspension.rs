//! What a writer admits under its seated [`WriterAdmission`] grant, handed in by the acting cell
//! before the seal that won its seat: while the database is suspended it commits nothing but an erase, and admits no
//! call bound to a writer epoch; a call naming an epoch a resume retired is `Gone`.

use logkeeper_contract::Lsn;
use super::grant::WriterAdmission;
use rtdb_format::log_record::ContinuingRecord as Record;
use rtdb_log::{SegmentLogError, segment_log::{FindTxError, ScanError, next, segment_log_error}};
use rtdb_value::{error::{Anomaly, FaultKind, Kind, Result}, coord::Version};

use rtdb_tx::log_entry::{RecordLog, commits_beyond_erasure};

use super::{admission::Admission, WriterCore, writer::WriteView, seat::SeatLifecycle};

impl WriterCore {
    pub fn admission(&self) -> WriterAdmission { self.seat.admission.suspension }

    /// Refuses [`rtdb_value::error::SUSPENDED`] any request kind other than [`rtdb_tx::request::RequestKind::Erasure`]
    /// while the database is suspended.
    pub(super) fn require_admitted(&self, kind: rtdb_tx::request::RequestKind) -> Result<()> {
        self.require_locally_clear()?;
        Admission::check(&self.seat.admission, self.db_log.seat(), kind)
    }

    fn require_unsuspended(&self) -> Result<()> {
        Admission::require_unsuspended(&self.seat.admission, self.db_log.seat())
    }

    /// Checks the scope at admission and after taking a scoped read's snapshot.
    ///
    /// The suspension CAS is independent of the serving seat, so every check reads the register even while the
    /// segment's head lease is valid. Sample the lease after that read, which may have taken longer than the lease.
    pub async fn require_scope(&self, writer_epoch: u64) -> Result<()> {
        self.require_scope_in_pool(writer_epoch, None).await
    }

    pub async fn require_scope_in_pool(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        self.require_scope_admitting(writer_epoch, pool, rtdb_tx::request::RequestKind::Write).await
    }

    pub(super) async fn require_ordered_grant(
        &self, home_epoch: u64, epoch: u64, expiry: rtdb_value::timestamp::Timestamp, kind: rtdb_tx::request::RequestKind,
    ) -> Result<()> {
        let admitted = self.require_locally_clear().and_then(|()| {
            let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
            self.seat.admission.suspension.require_scope_for(&seat.log.db, home_epoch, epoch, kind)
        });
        admitted.map_err(Anomaly::with_prior_use_unknown)?;
        if self.keeper_time().await.map_err(Anomaly::with_prior_use_unknown)?.upper() >= expiry {
            return Err(Anomaly::from_code(crate::errors::WORKLOAD_GRANT,
                "The workload grant expired before the writer decision").with_prior_use_unknown());
        }
        Ok(())
    }

    /// The scope check for a request of `kind`: every kind but [`rtdb_tx::request::RequestKind::Erasure`] is refused
    /// while the database is suspended ([`WriterAdmission::require_scope_for`]); the epoch is checked for every kind.
    pub async fn require_scope_admitting(
        &self, writer_epoch: u64, pool: Option<&str>, kind: rtdb_tx::request::RequestKind,
    ) -> Result<()> {
        self.require_locally_clear()?;
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let log = &seat.log;
        if pool.is_some_and(|pool| pool != log.db.pool.name.as_str()) {
            return Err(Anomaly::from_code(crate::errors::WORKLOAD_GRANT,
                "The workload grant names a different writer pool"));
        }
        let admission = self.seat.admission.suspension;
        // A database of shards (SHARD-v1 §3): the scope names home's writer epoch, under which home appends for every
        // shard and the keepers fence its appends; this database holds no writer of its own.
        if let Some(home_epoch) = self.is_sharded().then(|| self.plane().home_epoch(self)).flatten() {
            return admission.require_scope_for(&log.db, home_epoch, writer_epoch, kind);
        }
        if seat.has_head_lease().is_some() && self.authority().is_ok() {
            return admission.require_scope_for(&log.db, seat.epoch.0, writer_epoch, kind);
        }
        let (recorded_epoch, owns_head) = seat.writer.observe_head(log).await.map_err(rtdb_log::log_error)?;
        // An in-place segment roll advances the register version while retaining the writer's epoch.
        let current_epoch = if owns_head { seat.epoch.0 } else { recorded_epoch };
        admission.require_scope_for(&log.db, current_epoch, writer_epoch, kind)?;
        if !owns_head || seat.stand().fence_seen() {
            return Err(rtdb_log::no_writer());
        }
        self.authority().map(drop)
    }
}

/// The segment a suspended writer rolled past and has not read yet: the head its reading starts after, and the
/// segment's end.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnreadSegment {
    pub from: u64,
    pub end: u64,
}

/// What a suspended writer's reading of its records found ([`WriteView::read_suspended`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentReading {
    /// Every record in `(from, end]` is erasure; its segments drop once a root covers them.
    Erasure { from: u64, end: u64 },
    /// The record at `position` is not erasure, an incident raised; its segments still drop once a root covers them.
    NonErase { from: u64, end: u64, position: u64 },
    /// The reading failed: the segment stays until a later one succeeds. `erase_by` is the earliest deadline of the
    /// erases the database holds open, which its drop serves.
    Unread { from: u64, end: u64, erase_by: Option<rtdb_value::timestamp::Timestamp> },
}

impl SegmentReading {
    pub fn from(&self) -> u64 {
        match self {
            Self::Erasure { from, .. } | Self::NonErase { from, .. } | Self::Unread { from, .. } => *from,
        }
    }

    pub fn end(&self) -> u64 {
        match self {
            Self::Erasure { end, .. } | Self::NonErase { end, .. } | Self::Unread { end, .. } => *end,
        }
    }
}

impl WriterCore {
    /// The end of the newest segment this writer may drop once a root covers it: under a decided suspension, the head
    /// through which its segments were read ([`WriteView::release_segments`]), and at least the end below its log's floor,
    /// which a park or an earlier reading already read before it dropped it; any end otherwise.
    pub(super) fn drop_limit(&self) -> Lsn {
        match self.seat.admission.suspension {
            WriterAdmission::Suspended { fence: Some(_), .. } => {
                Lsn(self.seat.segments_read.max(self.state().log_floor.0.saturating_sub(1)))
            }
            WriterAdmission::Suspended { fence: None, .. } | WriterAdmission::Serving { .. } => Lsn(u64::MAX),
        }
    }
}

impl SeatLifecycle<'_> {
    /// Lets the segments ending at or below `through` drop once a root covers them: their records were read.
    pub fn release_segments(&mut self, through: u64) {
        self.database.seat.segments_read = self.database.seat.segments_read.max(through);
    }
}

impl WriteView<'_> {
    /// Reads through the newest rolled segment or the writer's head, starting after the fence and the release cut.
    /// A retry uses the register's verified cut in place of the release cut.
    /// The caller records the reading before releasing segments ([`SeatLifecycle::release_segments`]).
    pub async fn read_suspended(&self, to: ReadTo, retry_from: Option<u64>) -> Result<Option<SegmentReading>> {
        let from = match self.database.seat.admission.suspension {
            WriterAdmission::Suspended { fence: Some(fence), .. } => {
                retry_from.unwrap_or_else(|| self.database.drop_limit().0).max(fence.position)
            }
            WriterAdmission::Suspended { fence: None, .. } | WriterAdmission::Serving { .. } => return Ok(None),
        };
        let end = match to {
            ReadTo::Rolled => match self.unread_segment() {
                Some(unread) if unread.end > from => unread.end,
                _ => return Ok(None),
            },
            ReadTo::Head => self.database.state().stream.version(self.database.state().head)?.0.max(from),
        };
        Ok(Some(match self.erasures_only_between(from, end).await {
            Ok(Some(through)) if through >= end => SegmentReading::Erasure { from, end },
            Err(error) if error.is(&Kind::Fault(FaultKind::NonEraseRecord)) => {
                let position = error.context.get("position").and_then(|at| at.as_u64()).unwrap_or(end);
                SegmentReading::NonErase { from, end, position }
            }
            Ok(_) | Err(_) => SegmentReading::Unread { from, end, erase_by: self.database.head().meta.earliest_erase_by(u64::MAX) },
        }))
    }
}

/// How far [`WriteView::read_suspended`] reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadTo {
    /// Through the end of the newest segment the writer rolled past: at each segment end, and each writer tick after.
    Rolled,
    /// Through the head: a park's reading of its tail.
    Head,
}

impl WriteView<'_> {
    /// Under a decided suspension, the newest segment this writer rolled past whose records it has not read; `None` with
    /// none, or under no such suspension.
    pub fn unread_segment(&self) -> Option<UnreadSegment> {
        let from = self.database.drop_limit().0;
        let seat = self.database.db_log.seat()?;
        if seat.stand().tail.is_empty() { return None; }
        let end = seat.segment().genesis.base.0.saturating_sub(1);
        (from < end).then_some(UnreadSegment { from, end })
    }

    /// [`Self::erasures_only_between`] through the head.
    pub async fn erasures_only_since(&self, after: u64) -> Result<Option<u64>> {
        let head = self.database.state().stream.version(self.database.state().head)?.0;
        self.erasures_only_between(after, head).await
    }

    /// The head, at most `through`, through which every record this writer's log holds in `(after, through]` commits
    /// nothing but erasure; `None` where the log no longer holds one of them. Refuses [`FaultKind::NonEraseRecord`] at
    /// the first record that commits more, and raises its incident.
    pub async fn erasures_only_between(&self, after: u64, through: u64) -> Result<Option<u64>> {
        let state = self.database.state();
        // A version the stream holds no record at or below commits nothing here.
        let Some(through) = state.stream.lsn(Version(through)) else { return Ok(Some(after)) };
        let (head, floor) = (state.head.min(through), state.log_floor);
        let read = state.stream.version(head)?.0;
        if after >= read { return Ok(Some(after)); }
        // Below the stream's first record, the read starts at its first log position.
        let from = next(state.stream.lsn(Version(after)).unwrap_or(Lsn(0)))?;
        if from < floor { return Ok(None); }
        match self.database.db_log.find_tx(from..=head, |lsn, bytes|
            commits_beyond_erasure(&self.database.db_log.decode(lsn, bytes)?, self.database.db_log.record_facts())
        ).await {
            Ok(None) => Ok(Some(read)),
            Ok(Some(lsn)) => {
                self.database.options.incidents.record(rtdb_observe::Incident::new(
                    crate::incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL,
                    crate::errors::SUSPENSION_NON_ERASE_RECORD.name,
                    format!("The record at {} commits more than erasure under a suspension", lsn.0),
                ).with_database(self.database.options.database.to_string()));
                tracing::error!(metric = crate::incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL,
                    database = %self.database.options.database, position = lsn.0, "A record past a suspension's fence commits more than erasure");
                Err(Anomaly::from_code(crate::errors::SUSPENSION_NON_ERASE_RECORD,
                    format!("The record at {} commits more than erasure under a suspension", lsn.0))
                    .with_context("position", lsn.0.into()))
            }
            Err(error) => suspended_scan_error(error),
        }
    }
}

fn suspended_scan_error(error: FindTxError) -> Result<Option<u64>> {
    match error {
        FindTxError::Scan(ScanError::Trimmed { floor }) => Err(segment_log_error(SegmentLogError::Trimmed { base: floor })),
        FindTxError::Scan(ScanError::Gap | ScanError::Regressed) => Ok(None),
        FindTxError::Scan(ScanError::Read(error)) => Err(segment_log_error(error)),
        FindTxError::Predicate(error) => Err(error),
    }
}

impl WriteView<'_> {
    /// The append-time backstop of [`WriterCore::require_admitted`]: refuses [`rtdb_value::error::SUSPENDED`] a record that
    /// commits more than an erase while the database is suspended.
    pub(super) fn require_append_admitted(&self, entry: &rtdb_log::segment_log::Entry<Record>) -> Result<()> {
        let admission = self.database.seat.admission.suspension;
        match admission {
            WriterAdmission::Serving { .. } => Ok(()),
            WriterAdmission::Suspended { .. } if commits_beyond_erasure(entry, self.database.db_log.record_facts())? => self.database.require_unsuspended(),
            WriterAdmission::Suspended { .. } => Ok(()),
        }
    }

    /// The settled head's position and the digest of its frame, as a read at that cut reports it; `None` at position
    /// zero, and where the log no longer holds the frame, as at a head the writer opened at and never wrote past.
    pub async fn settled_frame(&self) -> Result<Option<(u64, [u8; 32])>> {
        let head = self.database.state().head;
        if head.0 == 0 || head < self.database.state().log_floor { return Ok(None); }
        let position = self.database.state().stream.version(head)?.0;
        Ok(Some((position, self.adapter_frame_digest(position).await?)))
    }
}

#[cfg(test)]
mod scan_tests {
    use super::*;

    #[test]
    fn record_scan_suspension_requires_every_position() {
        for error in [ScanError::Gap, ScanError::Regressed] {
            assert_eq!(suspended_scan_error(FindTxError::Scan(error)).unwrap(), None);
        }
        let trimmed = suspended_scan_error(FindTxError::Scan(ScanError::Trimmed { floor: Lsn(3) }));
        assert_eq!(trimmed.unwrap_err().code.name, rtdb_value::error::HISTORY_WINDOW);
        let read = suspended_scan_error(FindTxError::Scan(ScanError::Read(SegmentLogError::Unavailable)));
        assert_eq!(read.unwrap_err().code.name, "rtdb/log-unavailable");
        let predicate = Anomaly::from_code(rtdb_value::error::Code::new("test/predicate", rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal)), "A malformed transaction");
        assert_eq!(suspended_scan_error(FindTxError::Predicate(predicate)).unwrap_err().code.name, "test/predicate");
    }
}
