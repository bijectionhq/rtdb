//! What a writer admits under its seated [`WriterAdmission`] grant, handed in by the acting cell
//! before the seal that won its seat: while the database is suspended it commits nothing but an erase, and admits no
//! call bound to a writer epoch; a call naming an epoch a resume retired is `Gone`.

#[path = "suspension_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod suspension_step;
use rtdb_value::error::public;
use suspension_step::{self as step, Scanned};

use rtdb_storage_encoding::coord::Lsn;
use super::grant::scope_step;
use rtdb_format_keys::log_record::ContinuingRecord as Record;
use rtdb_log::StorageRefusal;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::{Anomaly, Result};

use futures::StreamExt;
use std::sync::Arc;
use rtdb_tx::{log_entry::{commits_beyond_erasure, commits_beyond_erasure_to_an_older_server}, record_codec::{OpeningPurpose, RecordCodec}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_frontier;
use read_frontier::{Park, Release, Scan, SuspendedReading};

use super::{WriterAdmission, WriterCore, writer::WriteView, seat::SeatLifecycle};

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
        self.seat.admission.check(&self.options.place, kind)
    }

    /// Checks the scope at admission and after taking a scoped read's snapshot.
    ///
    /// The writer serializes this check with grant narrowing before the suspension CAS.
    /// The lease of the log can stand for the question who holds it, never for the grant check.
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
        let place = &self.options.place;
        if !scope_step::pool_allowed(pool.map(|name| name == place.pool.name.as_str())) {
            return Err(Anomaly::from_code(crate::errors::WORKLOAD_GRANT,
                "The workload grant names a different writer pool"));
        }
        let admission = self.seat.admission.suspension;
        let current = self.db_log.seat().ok_or_else(rtdb_log::errors::no_writer)?.authority().epoch.0;
        drop(self.db_log.led_now().await?);
        admission.require_scope_for(place, current, writer_epoch, kind)?;
        self.require_live_seat()?;
        self.authority().map(drop)
    }
}

impl WriterCore {
    /// Through where this writer may give up its log once a root covers it: under a decided suspension, through where its
    /// records were read ([`SeatLifecycle::release_read_records`]), and at least below the first position that the log still
    /// holds, which a park or an earlier reading read before; without a bound otherwise.
    pub(super) fn drop_limit(&self) -> Result<Lsn> {
        Ok(match self.seat.admission.suspension {
            WriterAdmission::Suspended { fence: Some(_), .. } => {
                Lsn(read_frontier::drop_limit(self.seat.records_read, self.require_prefix()?.floor.0))
            }
            WriterAdmission::Suspended { fence: None, .. } | WriterAdmission::Serving { .. } => Lsn(u64::MAX),
        })
    }
}

impl SeatLifecycle<'_> {
    /// Under a decided suspension, reads the records through `through`, and lets them go if they are nothing but erasure.
    /// Records that could not be read stay until a later trim reads them, and a record that is more than erasure stays as the
    /// evidence of it. It keeps its key, so it raises an incident once an open erase is near its deadline.
    pub(super) async fn release_read_records(&mut self, through: Lsn) -> Result<()> {
        if !read_frontier::needs_scan(self.database.drop_limit()?.0, through.0) { return Ok(()); }
        let reading = self.database.write_view().read_suspended(through).await?;
        match read_frontier::release(reading, self.database.seat.records_read, through.0) {
            Release::Advance(frontier) => {
                self.database.seat.records_read = frontier;
                Ok(())
            }
            Release::Page => self.database.write_view().page_kept_records(through).await,
            Release::Idle => Ok(()),
        }
    }
}

impl WriteView<'_> {
    /// Raises an incident where this suspended writer keeps the records through `end` near or past the deadline of an erase that is
    /// still owed. Only their removal destroys the key that still opens the erased plaintext.
    async fn page_kept_records(&self, end: Lsn) -> Result<()> {
        let Some(erase_by) = self.database.erasure().earliest_owed_deadline().await? else {
            return Ok(());
        };
        let time = Arc::clone(self.database.log());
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
        let scan = self.erasures_only_between(after, end).await.map_or_else(failed_scan, read_scan);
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
        let (head, floor) = (state.head.min(through), state.floor);
        let read = state.stream.version(head)?.0;
        if !read_frontier::needs_scan(after, read) { return Ok(Some(after)); }
        // Below the stream's first record, the read starts at its first log position.
        let from = Lsn(step::scan_predecessor(state.stream.lsn(Version(after)).map(|at| at.0))).next().ok_or_else(rtdb_log::errors::exhausted)?;
        if !step::retained(from.0, floor.0) { return Ok(None); }
        self.scanned_through(self.first_non_erase(state, from, head).await?, read)
    }

    /// `read` where the scan found erasure alone, and `None` where the log lacks a record of it.
    fn scanned_through(&self, scanned: Scanned<Lsn>, read: u64) -> Result<Option<u64>> {
        match scanned {
            Scanned::Erasure => Ok(Some(read)),
            Scanned::Lacks => Ok(None),
            Scanned::Commits(at) => Err(self.report_non_erase(at)),
        }
    }

    /// Tells an operator that the record at `at` breaks the suspension, and gives the refusal that names it.
    fn report_non_erase(&self, at: Lsn) -> Anomaly {
        let database = self.database.options.database;
        let breach = format!("The record at {} commits more than erasure under a suspension", at.0);
        self.database.options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL, crate::errors::SUSPENSION_NON_ERASE_RECORD.name, breach.clone(),
        ).with_database(database.to_string()));
        tracing::error!(metric = crate::incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL,
            %database, position = at.0, "A record past a suspension's fence commits more than erasure");
        Anomaly::from_code(crate::errors::SUSPENSION_NON_ERASE_RECORD, breach).with_context("position", at.0.into())
    }

    async fn first_non_erase(&self, state: &rtdb_tx::replay::Committed, from: Lsn, head: Lsn) -> Result<Scanned<Lsn>> {
        let Some(entries) = state.retained_entries(from, head) else { return self.scan_log(from, head).await };
        let facts = self.database.db_log.codec().record_facts();
        for (offset, (record, sections)) in entries.enumerate() {
            if commits_beyond_erasure(record, sections, facts)? { return Ok(Scanned::Commits(Lsn(from.0 + offset as u64))); }
        }
        Ok(Scanned::Erasure)
    }

    /// Whether the record in `frame` commits more than erasure. A record whose key is gone cannot say what it committed.
    async fn frame_commits(&self, at: Lsn, frame: &rtdb_log::Frame) -> Result<Option<bool>> {
        let codec = self.database.db_log.codec();
        let Some(entry) = rtdb_tx::log_entry::decode(codec, at, frame, OpeningPurpose::Read).await? else { return Ok(None) };
        commits_beyond_erasure(&entry.entry.record, &entry.entry.sections, codec.record_facts()).map(Some)
    }

    /// The first record of the stored log between `from` and `head` that commits more than erasure.
    async fn scan_log(&self, from: Lsn, head: Lsn) -> Result<Scanned<Lsn>> {
        let log = &self.database.db_log;
        let mut frames = log.log().read(log.database_id(), from, head).map_err(StorageRefusal::anomaly)?;
        let mut next = from;
        while let Some(read) = frames.next().await {
            let (at, frame) = read.map_err(StorageRefusal::anomaly)?;
            if at != next { return Ok(Scanned::Lacks); }
            if let Some(found) = step::scanned_record(self.frame_commits(at, &frame).await?, at) { return Ok(found); }
            next = at.next().ok_or_else(rtdb_log::errors::exhausted)?;
        }
        Ok(step::scan_end_step(next.0, head.0))
    }
}

/// The append-time backstop of [`WriterCore::require_admitted`]: refuses [`rtdb_value::error::SUSPENDED`] a record that
/// commits more than an erase while the database is suspended. A request is admitted by what it asks for, and its record can
/// commit something else. The park would mark such a record, and no resume follows that mark. Every append group passes here
/// after its frames are sealed, and [`WriterAdmission::allows_commit`] answers.
pub(super) fn require_append_admitted(
    admission: WriterAdmission, place: &rtdb_domain::placement::DbRef, codec: &RecordCodec, record: &Record, sections: &rtdb_history::Entry,
) -> Result<()> {
    // A grant that allows any record needs no reading of this one.
    if admission.allows_commit(false) { return Ok(()); }
    // The control plane admitted this restore over the suspension, and its record ends it.
    if sections.section(<rtdb_history::lineage::Restored as rtdb_storage_encoding::schema::Schema>::NAME).is_some() { return Ok(()); }
    if admission.allows_commit(commits_erasure_alone(codec, record, sections)?) { return Ok(()); }
    admission.require_unsuspended(place)
}

/// Whether every server that can seat this database counts the record as erasure.
fn commits_erasure_alone(codec: &RecordCodec, record: &Record, sections: &rtdb_history::Entry) -> Result<bool> {
    Ok(!commits_beyond_erasure(record, sections, codec.record_facts())?
        && (LAPSES_COUNT_AS_ERASURE_EVERYWHERE || !commits_beyond_erasure_to_an_older_server(record, sections)?))
}

fn read_scan(read: Option<u64>) -> Scan { read.map_or(Scan::Unavailable, Scan::Through) }

/// A failed scan says something only where it names a record that is no erasure.
fn failed_scan(error: Anomaly) -> Scan {
    if !error.has_detail(public::NON_ERASE_RECORD) { return Scan::Unavailable; }
    Scan::Breach(error.context.get("position").and_then(|at| at.as_u64()))
}

impl WriteView<'_> {
    /// The packet that committed the settled head. `None` at position zero, and where the log no longer holds the record, as at
    /// a head that the writer opened at and never wrote past.
    pub async fn settled_packet(&self) -> Result<Option<rtdb_log::CommittedPacket>> {
        let prefix = self.database.require_prefix()?;
        let Some(head) = step::frame_position(prefix.head.0, prefix.floor.0) else { return Ok(None); };
        self.applied_packet(Lsn(head)).await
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
}
