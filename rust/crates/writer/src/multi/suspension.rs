//! What a writer admits under its database's suspension register (`rtdb_directory::registers::suspension`), read
//! before the seal that won its seat: while the database is suspended it commits nothing but an erase, and admits no
//! call bound to a writer epoch; a call naming an epoch a resume retired is `Gone`.

use logkeeper_contract::Lsn;
use rtdb_directory::registers::suspension::WriterAdmission;
use rtdb_format::db_log::Record;
use rtdb_tx::transact::TransactionRecord;
use rtdb_types::{Anomaly, Result};

use rtdb_tx::log_entry::RecordLog;

use super::{MultiDatabase, pipeline::WriteView, seat::SeatLifecycle};

/// A record past a suspension's fence commits more than erasure: a bug, which pages through
/// `rtdb_maintenance::gc::writer_incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL`. The `position` context names it.
pub const SUSPENSION_NON_ERASE_RECORD: &str = "rtdb.multi/suspension-non-erase-record";

impl SeatLifecycle<'_> {
    /// What the writer this database opens admits: the database's suspension register as the wake read it before its
    /// seal.
    pub fn admit_writes(&mut self, admission: WriterAdmission) {
        self.database.seat_state.admission = admission;
    }
}

impl MultiDatabase {
    pub fn admission(&self) -> WriterAdmission { self.seat_state.admission }

    /// Refuses [`rtdb_types::SUSPENDED`] a commit this writer does not admit: any while its database is suspended, but one
    /// that is `erasure_only`.
    pub(super) fn require_admitted(&self, erasure_only: bool) -> Result<()> {
        self.require_locally_clear()?;
        match self.seat_state.admission {
            WriterAdmission::Suspended { .. } if !erasure_only => Err(suspended(&self.seat_state.admission)),
            WriterAdmission::Suspended { .. } | WriterAdmission::Serving { .. } => Ok(()),
        }
    }

    /// Admits a call bound to `writer_epoch`: `Gone` for an epoch a resume retired, [`rtdb_types::SUSPENDED`] for any
    /// while the database is suspended.
    pub fn require_scope(&self, writer_epoch: u64) -> Result<()> {
        self.require_locally_clear()?;
        let admission = self.seat_state.admission;
        if writer_epoch <= admission.retired_through() {
            return Err(Anomaly::gone(format!("A resume retired the writer epoch {writer_epoch}")));
        }
        match admission {
            WriterAdmission::Suspended { .. } => Err(suspended(&admission)),
            WriterAdmission::Serving { .. } => Ok(()),
        }
    }
}

fn suspended(admission: &WriterAdmission) -> Anomaly {
    match admission {
        WriterAdmission::Suspended { scope, fence, .. } => {
            Anomaly::suspended(*scope.db.0.as_bytes(), scope.writer_epoch, fence.map(|fence| (fence.position, fence.time_micros)))
        }
        WriterAdmission::Serving { .. } => Anomaly::fault("rtdb/suspension", "A serving writer is not suspended"),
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
    Unread { from: u64, end: u64, erase_by: Option<rtdb_types::Timestamp> },
}

impl SegmentReading {
    pub fn end(&self) -> u64 {
        match self {
            Self::Erasure { end, .. } | Self::NonErase { end, .. } | Self::Unread { end, .. } => *end,
        }
    }
}

impl MultiDatabase {
    /// The end of the newest segment this writer may drop once a root covers it: under a decided suspension, the head
    /// through which its segments were read ([`WriteView::release_segments`]), and at least the end below its log's floor,
    /// which a park or an earlier reading already read before it dropped it; any end otherwise.
    pub(super) fn drop_limit(&self) -> Lsn {
        match self.seat_state.admission {
            WriterAdmission::Suspended { fence: Some(_), .. } => {
                Lsn(self.seat_state.segments_read.max(self.state().log_floor.0.saturating_sub(1)))
            }
            WriterAdmission::Suspended { fence: None, .. } | WriterAdmission::Serving { .. } => Lsn(u64::MAX),
        }
    }
}

impl SeatLifecycle<'_> {
    /// Lets the segments ending at or below `through` drop once a root covers them: their records were read.
    pub fn release_segments(&mut self, through: u64) {
        self.database.seat_state.segments_read = self.database.seat_state.segments_read.max(through);
    }
}

impl WriteView<'_> {
    /// Under a decided suspension, reads the records past the head through which this writer read its segments: through
    /// the end of the newest segment it rolled past (`None` with none unread), or through its head. A reading releases
    /// nothing: the caller records it, then releases the segments it read ([`SeatLifecycle::release_segments`]).
    /// `None` under no decided suspension.
    pub async fn read_suspended(&self, to: ReadTo) -> Result<Option<SegmentReading>> {
        let from = match self.database.seat_state.admission {
            WriterAdmission::Suspended { fence: Some(_), .. } => self.database.drop_limit().0,
            WriterAdmission::Suspended { fence: None, .. } | WriterAdmission::Serving { .. } => return Ok(None),
        };
        let end = match to {
            ReadTo::Rolled => match self.unread_segment() {
                Some(unread) => unread.end,
                None => return Ok(None),
            },
            ReadTo::Head => self.database.state().coordinates.position(self.database.state().head)?.max(from),
        };
        Ok(Some(match self.erasures_only_between(from, end).await {
            Ok(Some(through)) if through >= end => SegmentReading::Erasure { from, end },
            Err(error) if error.code == SUSPENSION_NON_ERASE_RECORD => {
                let position = error.context.get("position").and_then(|at| at.as_u64()).unwrap_or(end);
                SegmentReading::NonErase { from, end, position }
            }
            Ok(_) | Err(_) => SegmentReading::Unread { from, end, erase_by: self.database.head().meta.erasure().earliest_erase_by(u64::MAX) },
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
        let head = self.database.state().coordinates.position(self.database.state().head)?;
        self.erasures_only_between(after, head).await
    }

    /// The head, at most `through`, through which every record this writer's log holds in `(after, through]` commits
    /// nothing but erasure; `None` where the log no longer holds one of them. Refuses [`SUSPENSION_NON_ERASE_RECORD`] at
    /// the first record that commits more, and raises its incident.
    pub async fn erasures_only_between(&self, after: u64, through: u64) -> Result<Option<u64>> {
        let state = self.database.state();
        let (head, floor) = (state.head.min(state.coordinates.lsn(through)?), state.log_floor);
        let read = state.coordinates.position(head)?;
        let mut at = Lsn(after.saturating_add(1));
        if at > head { return Ok(Some(read.max(after))); }
        if at < floor { return Ok(None); }
        while at <= head {
            let page = self.database.db_log.read(at).await.map_err(rtdb_log::db_log::db_log_error)?;
            let before = at;
            for (lsn, bytes) in page.records {
                if lsn < at { continue; }
                if lsn > head { break; }
                if lsn != at { return Ok(None); }
                if commits(&self.database.db_log.decode(lsn, &bytes)?.record)? {
                    rtdb_maintenance::gc::writer_incidents::record_suspension_non_erase_record();
                    tracing::error!(metric = rtdb_maintenance::gc::writer_incidents::SUSPENSION_NON_ERASE_RECORD_TOTAL,
                        database = %self.database.options.database, position = lsn.0, "A record past a suspension's fence commits more than erasure");
                    return Err(Anomaly::fault(SUSPENSION_NON_ERASE_RECORD,
                        format!("The record at {} commits more than erasure under a suspension", lsn.0))
                        .with_context("position", lsn.0.into()));
                }
                at = Lsn(lsn.0.saturating_add(1));
            }
            if at == before { return Ok(None); }
        }
        Ok(Some(read))
    }
}

impl WriteView<'_> {
    /// The append-time backstop of [`MultiDatabase::require_admitted`]: refuses [`rtdb_types::SUSPENDED`] a record that
    /// commits more than an erase while the database is suspended.
    pub(super) fn require_append_admitted(&self, record: &Record) -> Result<()> {
        let admission = self.database.seat_state.admission;
        match admission {
            WriterAdmission::Serving { .. } => Ok(()),
            WriterAdmission::Suspended { .. } if commits(record)? => Err(suspended(&admission)),
            WriterAdmission::Suspended { .. } => Ok(()),
        }
    }

    /// The settled head's position and the digest of its frame, as a read at that cut reports it; `None` at position
    /// zero, and where the log no longer holds the frame, as at a head the writer opened at and never wrote past.
    pub async fn settled_frame(&self) -> Result<Option<(u64, [u8; 32])>> {
        let head = self.database.state().head;
        if head.0 == 0 || head < self.database.state().log_floor { return Ok(None); }
        let position = self.database.state().coordinates.position(head)?;
        Ok(Some((position, self.adapter_frame_digest(position).await?)))
    }
}

/// Whether `record` commits more than an erase: a transaction with any other effect, a history window or a restore.
fn commits(record: &Record) -> Result<bool> {
    Ok(match record {
        Record::Tx { payload, .. } => match TransactionRecord::decode(payload)? {
            TransactionRecord::Tx(tx) => tx.writes_beyond_erasure(),
            TransactionRecord::Settle { .. } | TransactionRecord::Refuse { .. } => false,
        },
        Record::HistoryWindow { .. } | Record::Restored { .. } => true,
        Record::Publish(_) | Record::RootPublish(_) | Record::Removed { .. } | Record::Pin(_) | Record::Unpin { .. }
        | Record::Settle { .. } | Record::Refuse { .. } | Record::Commissioned | Record::StorePurgeFloor { .. }
        | Record::StorePurgeReclaim { .. } | Record::StoreHold { .. } | Record::Fork { .. } | Record::ForkReleased { .. }
        | Record::Forked { .. } | Record::ForkMaterialized { .. } | Record::HistoryPin { .. } | Record::HistoryPinReleased { .. }
        | Record::FormatFloor { .. } | Record::EraseRecorded { .. } | Record::Punctured { .. } | Record::FlushCut { .. }
        | Record::Beacon | Record::SketchesDropped { .. } => false,
    })
}
