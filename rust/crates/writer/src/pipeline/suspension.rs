//! What a writer admits under its seated [`WriterAdmission`] grant, handed in by the acting cell
//! before the seal that won its seat: while the database is suspended it commits nothing but an erase, and admits no
//! call bound to a writer epoch; a call naming an epoch a resume retired is `Gone`.

#[path = "suspension_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod suspension_step;
use rtdb_value::error::public;
use suspension_step as step;

use rtdb_storage_encoding::coord::Lsn;
use super::grant::{WriterAdmission, scope_step};
use rtdb_format_keys::log_record::ContinuingRecord as Record;
use rtdb_log::{SegmentLogError, segment_log::{FindTxError, ScanError, SegmentLog, segment_log_error}};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::{Anomaly, FaultKind, Kind, Result};

use rtdb_tx::log_entry::{RecordLog, commits_beyond_erasure, commits_beyond_erasure_to_an_older_server};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_frontier;
use read_frontier::{Park, Release, Scan, SuspendedReading};

use super::{admission::Admission, WriterCore, writer::WriteView, seat::SeatLifecycle};

/// Whether every server that can seat a database here counts the lapse of a turn and the expiry of staging releases as erasure.
///
/// A server that does not seals the record as more than erasure when it parks the suspended database. Nothing clears that
/// mark, so the resume is refused for good. A writer cannot know today what the other servers of its pool read, so the
/// answer is no, and a suspended writer leaves both for its first flush after the resume. A purge that waits is recoverable.
/// Only a gate over the whole pool may turn this on.
const LAPSES_COUNT_AS_ERASURE_EVERYWHERE: bool = false;

impl WriterCore {
    /// Whether this writer keeps the turns that lapsed and the staging releases that expired, and cuts its roots with them.
    pub(super) fn leaves_lapses(&self) -> bool {
        !LAPSES_COUNT_AS_ERASURE_EVERYWHERE && self.is_suspended()
    }

    pub(super) fn is_suspended(&self) -> bool { step::is_suspended(self.suspension_state()) }

    fn suspension_state(&self) -> step::Suspension<rtdb_storage_encoding::coord::SuspensionFence> {
        match self.admission() {
            WriterAdmission::Suspended { fence, .. } => step::under_suspension(fence),
            WriterAdmission::Serving { .. } => step::serving(),
        }
    }

    /// The fence of the suspension that this writer was seated under. A writer that a Resume seated has none any more.
    pub(super) fn suspension_fence(&self) -> Option<rtdb_storage_encoding::coord::SuspensionFence> {
        step::fence(self.suspension_state())
    }

    /// Tells an operator that a root keeps a turn that lapsed. An erase from after that turn is not purged before the resume.
    pub(super) fn report_lapse_left(&self) {
        let database = self.options.database;
        self.options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::SUSPENSION_LAPSE_LEFT_TOTAL,
            crate::errors::SUSPENDED.name,
            "The root of this suspended database keeps a turn that lapsed. An erase ordered after the turn is purged only once the database is resumed and flushes".to_owned(),
        ).with_database(database.to_string()));
        tracing::warn!(metric = crate::incidents::SUSPENSION_LAPSE_LEFT_TOTAL, %database,
            "A suspended database keeps a lapsed turn until it is resumed, and so does the purge of a later erase wait");
    }

    pub fn admission(&self) -> WriterAdmission { self.seat.admission.suspension }

    /// Refuses [`rtdb_value::error::SUSPENDED`] any request kind other than [`rtdb_tx::request::RequestKind::Erasure`]
    /// while the database is suspended.
    pub(super) fn require_admitted(&self, kind: rtdb_tx::request::RequestKind) -> Result<()> {
        self.require_locally_clear()?;
        Admission::check(&self.seat.admission, self.db_log.seat(), kind)
    }

    /// Checks the scope at admission and after taking a scoped read's snapshot.
    ///
    /// The writer serializes this check with grant narrowing before the suspension CAS.
    /// The segment lease can replace the remote head observation, never the grant check.
    pub async fn require_scope(&self, writer_epoch: u64) -> Result<()> {
        self.require_scope_in_pool(writer_epoch, None).await
    }

    pub async fn require_scope_in_pool(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        self.require_scope_admitting(writer_epoch, pool, rtdb_tx::request::RequestKind::Write).await
    }

    /// The scope check for a request of `kind`: every kind but [`rtdb_tx::request::RequestKind::Erasure`] is refused
    /// while the database is suspended ([`WriterAdmission::require_scope_for`]); the epoch is checked for every kind.
    pub async fn require_scope_admitting(
        &self, writer_epoch: u64, pool: Option<&str>, kind: rtdb_tx::request::RequestKind,
    ) -> Result<()> {
        self.require_locally_clear()?;
        let seat = self.db_log.seat().ok_or_else(rtdb_log::errors::no_writer)?;
        let log = &seat.log;
        if !scope_step::pool_allowed(pool.map(|name| name == log.db.pool.name.as_str())) {
            return Err(Anomaly::from_code(crate::errors::WORKLOAD_GRANT,
                "The workload grant names a different writer pool"));
        }
        let admission = self.seat.admission.suspension;
        let (current_epoch, owns_head) = seat.head_epoch().await.map_err(rtdb_log::log_error)?;
        admission.require_scope_for(&log.db, current_epoch, writer_epoch, kind)?;
        if !scope_step::seat_live(owns_head.then(|| seat.stand().fence_seen())) {
            return Err(rtdb_log::errors::no_writer());
        }
        self.authority().map(drop)
    }
}

impl WriterCore {
    /// The end of the newest segment this writer may drop once a root covers it: under a decided suspension, the head
    /// through which its segments were read ([`SeatLifecycle::release_read_segments`]), and at least the end below its log's floor,
    /// which a park or an earlier reading already read before it dropped it; any end otherwise.
    pub(super) fn drop_limit(&self) -> Result<Lsn> {
        Ok(match self.seat.admission.suspension {
            WriterAdmission::Suspended { fence: Some(_), .. } => {
                Lsn(read_frontier::drop_limit(self.seat.segments_read, self.require_prefix()?.log_floor.0))
            }
            WriterAdmission::Suspended { fence: None, .. } | WriterAdmission::Serving { .. } => Lsn(u64::MAX),
        })
    }
}

impl SeatLifecycle<'_> {
    /// Under a decided suspension, reads the segments this writer rolled past, and lets them drop once a root covers them
    /// if they hold nothing but erasure. A segment that could not be read stays until a later drop reads it, and one that
    /// holds another record stays as the evidence of it. A kept segment keeps its key, so it raises an incident once an open
    /// erase is near its deadline.
    pub(super) async fn release_read_segments(&mut self) -> Result<()> {
        let through = match self.database.db_log.seat() {
            Some(seat) => {
                let stand = seat.stand();
                if stand.tail.is_empty() { return Ok(()); }
                stand.segment.genesis.predecessor_end()
            }
            None => return Ok(()),
        };
        if !read_frontier::needs_scan(self.database.drop_limit()?.0, through.0) { return Ok(()); }
        let reading = self.database.write_view().read_suspended(through).await?;
        match read_frontier::release(reading, self.database.seat.segments_read, through.0) {
            Release::Advance(frontier) => {
                self.database.seat.segments_read = frontier;
                Ok(())
            }
            Release::Page => self.database.write_view().page_kept_records(through).await,
            Release::Idle => Ok(()),
        }
    }
}

impl WriteView<'_> {
    /// Raises an incident where this suspended writer keeps the records through `end` near or past the deadline of an erase that is
    /// still owed. Only the drop of their segment destroys the key that still opens the erased plaintext.
    async fn page_kept_records(&self, end: Lsn) -> Result<()> {
        let Some(erase_by) = self.database.erasure().earliest_owed_deadline().await? else {
            return Ok(());
        };
        let time = self.database.keeper_time_source().ok_or_else(rtdb_log::errors::no_writer)?;
        self.database.options.reclaim.page_kept_suspension(&time, self.database.options.database, end.0, erase_by).await;
        Ok(())
    }

    /// Reads the records through `through` that lie past both the suspension's fence and what this writer released;
    /// `None` under no decided suspension.
    async fn read_suspended(&self, through: Lsn) -> Result<Option<SuspendedReading>> {
        let from = match self.database.seat.admission.suspension {
            WriterAdmission::Suspended { fence: Some(fence), .. } => {
                Lsn(read_frontier::read_after(self.database.drop_limit()?.0, fence.at.0))
            }
            WriterAdmission::Suspended { fence: None, .. } | WriterAdmission::Serving { .. } => return Ok(None),
        };
        if !read_frontier::needs_scan(from.0, through.0) { return Ok(Some(SuspendedReading::Erasure)); }
        let stream = &self.database.require_prefix()?.stream;
        let (after, end) = (stream.version(from)?.0, stream.version(through)?.0);
        let scan = match self.erasures_only_between(after, end).await {
            Ok(Some(read)) => Scan::Through(read),
            Err(error) if error.has_detail(public::NON_ERASE_RECORD) => {
                Scan::Breach(error.context.get("position").and_then(|at| at.as_u64()))
            }
            Ok(None) | Err(_) => Scan::Unavailable,
        };
        Ok(Some(read_frontier::assess_scan(scan, end, through.0)))
    }

    /// The first record past a suspension's fence, through the parked cut `end`, that commits more than erasure. The park
    /// seals it with the cut, so it refuses a cut whose records it could not read.
    pub(super) async fn non_erase_through(&self, end: Lsn) -> Result<Option<u64>> {
        match read_frontier::park(self.read_suspended(end).await?) {
            Park::Seal(position) => Ok(position),
            Park::Retain => {
                self.page_kept_records(end).await?;
                Err(Anomaly::from_code(crate::errors::PARK_TAIL_RETAINED,
                    "The records past the suspension's fence could not be read; park again once the log answers"))
            }
        }
    }

    /// The head, at most `through`, through which every record this writer's log holds in `(after, through]` commits
    /// nothing but erasure; `None` where the log no longer holds one of them. Refuses [`rtdb_value::error::public::NON_ERASE_RECORD`] at
    /// the first record that commits more, and raises its incident.
    pub(super) async fn erasures_only_between(&self, after: u64, through: u64) -> Result<Option<u64>> {
        let state = self.database.require_prefix()?;
        // A version the stream holds no record at or below commits nothing here.
        let Some(through) = state.stream.lsn(Version(through)) else { return Ok(Some(after)) };
        let (head, floor) = (state.head.min(through), state.log_floor);
        let read = state.stream.version(head)?.0;
        if !read_frontier::needs_scan(after, read) { return Ok(Some(after)); }
        // Below the stream's first record, the read starts at its first log position.
        let from = Lsn(step::scan_predecessor(state.stream.lsn(Version(after)).map(|at| at.0))).next().ok_or_else(rtdb_log::errors::exhausted)?;
        if !step::retained(from.0, floor.0) { return Ok(None); }
        match self.first_non_erase(state, from, head).await {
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

    async fn first_non_erase(
        &self, state: &rtdb_tx::replay::Committed, from: Lsn, head: Lsn,
    ) -> std::result::Result<Option<Lsn>, FindTxError> {
        let log = &self.database.db_log;
        let facts = log.record_facts();
        if let Some(entries) = state.retained_entries(from, head) {
            let mut first = None;
            for (offset, (record, sections)) in entries.enumerate() {
                if commits_beyond_erasure(record, sections, facts).map_err(FindTxError::Predicate)? {
                    first = Some(Lsn(from.0 + offset as u64));
                    break;
                }
            }
            Ok(first)
        } else {
            log.find_tx(from..=head, |lsn, bytes| {
                let entry = log.decode(lsn, bytes)?;
                commits_beyond_erasure(&entry.record, &entry.sections, facts)
            }).await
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

/// The append-time backstop of [`WriterCore::require_admitted`]: refuses [`rtdb_value::error::SUSPENDED`] a record that
/// commits more than an erase while the database is suspended. A request is admitted by what it asks for, and its record can
/// commit something else. The park would mark such a record, and no resume follows that mark. Every append group passes here
/// after its frames are sealed, and [`WriterAdmission::allows_commit`] answers.
pub(super) fn require_append_admitted(
    admission: WriterAdmission, log: &SegmentLog, record: &Record, sections: &rtdb_history::Entry,
) -> Result<()> {
    // A grant that allows any record needs no reading of this one.
    if admission.allows_commit(false) { return Ok(()); }
    let erasure = !commits_beyond_erasure(record, sections, log.record_facts())?
        && (LAPSES_COUNT_AS_ERASURE_EVERYWHERE || !commits_beyond_erasure_to_an_older_server(record, sections)?);
    if admission.allows_commit(erasure) { return Ok(()); }
    admission.require_unsuspended(&log.seat().ok_or_else(rtdb_log::errors::no_writer)?.log.db)
}

impl WriteView<'_> {
    /// The frame at the settled head under the exact seal of its batch. `None` at position zero, where the log no longer holds
    /// the frame, as at a head the writer opened at and never wrote past, and while the seal is pending.
    pub async fn settled_frame(&self) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        let prefix = self.database.require_prefix()?;
        let Some(head) = step::frame_position(prefix.head.0, prefix.log_floor.0) else { return Ok(None); };
        self.adapter_acknowledged_cut_evidence(prefix.stream.version(Lsn(head))?.0).await
    }
}

#[cfg(test)]
mod scan_tests {
    use super::*;

    #[test]
    fn a_read_requires_the_named_pool_an_owned_unfenced_head_and_the_requested_epoch() {
        assert!(scope_step::pool_allowed(None));
        assert!(scope_step::pool_allowed(Some(true)));
        assert!(!scope_step::pool_allowed(Some(false)));
        assert!(!scope_step::seat_live(None));
        assert!(!scope_step::seat_live(Some(true)));
        assert!(scope_step::seat_live(Some(false)));
        for (named, expected) in [(None, 8), (Some(0), 0), (Some(7), 7), (Some(9), 9)] {
            assert_eq!(scope_step::snapshot_epoch(named, 8), expected);
        }
    }

    #[test]
    fn a_suspended_scan_compares_versions_and_seals_log_positions() {
        use read_frontier::assess_scan;
        assert!(matches!(assess_scan(Scan::Through(u64::MAX), u64::MAX, 17), SuspendedReading::Erasure));
        for scan in [Scan::Through(u64::MAX - 1), Scan::Unavailable] {
            assert!(matches!(read_frontier::park(Some(assess_scan(scan, u64::MAX, 17))), Park::Retain));
        }
        for (position, expected) in [(Some(9), 9), (None, 17)] {
            let reading = assess_scan(Scan::Breach(position), u64::MAX, 17);
            assert!(matches!(read_frontier::park(Some(reading)), Park::Seal(Some(at)) if at == expected));
        }
    }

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
