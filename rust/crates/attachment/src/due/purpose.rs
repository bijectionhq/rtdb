//! Identity, ownership and firing rules for one entry of a due report.

use rtdb_value::timestamp::Timestamp;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use uuid::Uuid;

use crate::timer::{EventTimer, TimerId};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use super::AfterEraseWire;
use super::{due_step::{self, Evidence}, first_step::fires_no_later};
#[cfg(verus_keep_ghost)]
use super::first_step::{first, no_later};

/// Application-contributed due entry (at most one per database; Pass C §3.3, Pass A seam).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct AppDue {
    pub at_micros: i64,
    pub opaque: Vec<u8>,
}

/// Work owed by an erase after its patch or purge.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(try_from = "AfterEraseWire", into = "AfterEraseWire"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct AfterErase {
    pub position: u64,
    pub database: Uuid,
    pub purpose: AfterErasePurpose,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AfterErasePurpose {
    ReviewArchive { turn: u64 },
    RouterRetirement,
    RewriteCondemned { issuer: Uuid, cell: String, due: Timestamp },
    /// The issuer's erase waits for `member`'s log frames at or before the erase to be destroyed.
    /// The issuer owns the follow-up, so it outlives the disposal of `member`.
    DestroyFrames { member: Uuid, due: Timestamp },
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AfterErase {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (AfterErase { database, position, purpose: AfterErasePurpose::ReviewArchive { turn: 0 } }),
    ))]
    pub fn review_archive(database: Uuid, position: u64) -> Self {
        Self { position, database, purpose: AfterErasePurpose::ReviewArchive { turn: 0 } }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (AfterErase { database, position, purpose: AfterErasePurpose::RouterRetirement }),
    ))]
    pub fn router_retirement(database: Uuid, position: u64) -> Self {
        Self { position, database, purpose: AfterErasePurpose::RouterRetirement }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.database == reader, out.position == position,
        out.purpose == (AfterErasePurpose::RewriteCondemned { issuer, cell, due }),
    ))]
    pub fn rewrite_condemned(issuer: Uuid, position: u64, reader: Uuid, cell: String, due: Timestamp) -> Self {
        let (database, issuer) = due_step::follow_up_pair(issuer, reader, true);
        Self { position, database, purpose: AfterErasePurpose::RewriteCondemned { issuer, cell, due } }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.database == issuer, out.position == position,
        out.purpose == (AfterErasePurpose::DestroyFrames { member, due }),
    ))]
    pub fn destroy_frames(issuer: Uuid, position: u64, member: Uuid, due: Timestamp) -> Self {
        let (database, member) = due_step::follow_up_pair(issuer, member, false);
        Self { position, database, purpose: AfterErasePurpose::DestroyFrames { member, due } }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.purpose {
            AfterErasePurpose::RewriteCondemned { issuer, .. } => issuer,
            _ => self.database,
        },
    ))]
    pub fn issuer(&self) -> Uuid {
        let rewrite = match self.purpose {
            AfterErasePurpose::ReviewArchive { .. }
            | AfterErasePurpose::RouterRetirement | AfterErasePurpose::DestroyFrames { .. } => None,
            AfterErasePurpose::RewriteCondemned { issuer, .. } => Some(issuer),
        };
        due_step::issuer(self.database, rewrite)
    }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize, Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub(super) enum OwedAfterErase {
    ReviewArchive { turn: u64 },
    RouterRetirement,
    RewriteCondemned,
    DestroyFrames,
    KeptTotals,
    OwnerFence,
    PurgeLog,
}

pub(super) enum InvalidInvitation {
    NotHome,
    EvidenceMismatch,
}

/// The rewrite payload travels with the two observations made on its UUID and cell name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (!home || placed != 0) <==> out == Err(InvalidInvitation::NotHome),
    home && placed == 0 ==> match (owed, rewrite, frames) {
        (OwedAfterErase::ReviewArchive { turn }, None, None) => out == Ok(Evidence::Review(turn)),
        (OwedAfterErase::RouterRetirement, None, None) => out == Ok(Evidence::Retire),
        (OwedAfterErase::RewriteCondemned, Some((payload, distinct, named)), None) =>
            out == if distinct && named { Ok(Evidence::Rewrite(payload)) } else { Err(InvalidInvitation::EvidenceMismatch) },
        (OwedAfterErase::DestroyFrames, None, Some(payload)) => out == Ok(Evidence::Destroy(payload)),
        _ => out == Err(InvalidInvitation::EvidenceMismatch),
    },
))]
pub(super) fn invitation<R, F>(
    home: bool, placed: u64, owed: OwedAfterErase, rewrite: Option<(R, bool, bool)>, frames: Option<F>,
) -> Result<Evidence<R, F>, InvalidInvitation> {
    if !home || placed != 0 {
        return Err(InvalidInvitation::NotHome);
    }
    match (owed, rewrite, frames) {
        (OwedAfterErase::ReviewArchive { turn }, None, None) => Ok(Evidence::Review(turn)),
        (OwedAfterErase::RouterRetirement, None, None) => Ok(Evidence::Retire),
        (OwedAfterErase::RewriteCondemned, Some((payload, true, true)), None) => Ok(Evidence::Rewrite(payload)),
        (OwedAfterErase::DestroyFrames, None, Some(payload)) => Ok(Evidence::Destroy(payload)),
        _ => Err(InvalidInvitation::EvidenceMismatch),
    }
}

/// One retention-hold close invitation per issuer (§2.10-H.2.5, H.19 G3).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct HoldFenceClose(pub Uuid);

/// Payload of the existing scope-job report, queue and member envelopes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ScopeJobDue {
    HoldFenceClose(HoldFenceClose),
}

/// Every due purpose a database's [`DueSet`](super::DueSet) can carry.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum DuePurpose {
    /// Pool-level erase job (runs without waking the database).
    Erase { due_at_micros: Option<i64> },
    /// Pool-level file collection pass.
    Collect { due_at_micros: Option<i64> },
    /// Folded history pin expiry (wakes writer).
    PinExpiry { at_micros: i64 },
    /// The next typed row expiry sweep wakes the writer when the database is parked.
    RowExpiry { at_micros: i64 },
    /// Earliest bounded retry horizon in `rtdb$receipts` whose reclamation wakes a quiet database.
    ReceiptReclamation { at_micros: i64 },
    /// An erase is about to be recorded, held copies stand without the record of their erase, or an erase still owes the names
    /// of its rows and stops the writes of a database that serves. The database's writer finishes the erase, removes the copies
    /// or names the rows, now.
    HeldCopies,
    /// Row deadline slot in Store microseconds (binding Amendment 7).
    RowDeadline(EventTimer),
    /// Single application-contributed due entry.
    App(AppDue),
    /// Pool-level lifecycle hygiene: end an unbound head.
    Unbound { at_micros: i64 },
    /// Pool-level lifecycle hygiene: end an abandoned fork.
    Fork { at_micros: i64 },
    /// Pool-level lifecycle hygiene: close an abandoned fork edge attempt on `parent` once keeper time passes `at_micros`.
    ForkEdge { parent: Uuid, attempt: Uuid, at_micros: i64 },
    /// Pool-level lifecycle hygiene: take back what a birth attempt wrote for a database that was disposed meanwhile, once
    /// keeper time passes `at_micros` and the attempt can write no more. `import`: it stands for a whole import from a lost
    /// region, of which no attempt can bear the database after `at_micros`.
    LateBirth { attempt: Uuid, at_micros: i64, import: bool },
    /// Pool-level lifecycle hygiene: collect an abandoned fork staging attempt (T9a).
    ForkStaging { attempt: String, at_micros: i64 },
    /// Pool-level disposal of a dropped database. A failing one keeps the time of its first failure.
    Dispose { at_micros: i64 },
    /// Pool-level silent-writer awake check.
    Awake { at_micros: i64 },
    /// An erase's follow-up, fired at the writer of the owner that owes it (SHARD-v2 R52, R53).
    AfterErase(AfterErase),
    /// A hold close or placed scoped-erase job, paced by the keeper-witnessed clock.
    ScopeJob { due: ScopeJobDue, at_micros: i64 },
}

#[cfg(verus_keep_ghost)]
verus! {

impl DuePurpose {
    pub(super) open spec fn instant(self) -> Option<i64> {
        match self {
            Self::Erase { due_at_micros } | Self::Collect { due_at_micros } => due_at_micros,
            Self::HeldCopies | Self::AfterErase(_) => None,
            Self::RowDeadline(timer) => Some(timer.at_micros),
            Self::App(app) => Some(app.at_micros),
            Self::PinExpiry { at_micros } | Self::RowExpiry { at_micros } | Self::ReceiptReclamation { at_micros }
            | Self::Unbound { at_micros } | Self::Fork { at_micros } | Self::ForkEdge { at_micros, .. }
            | Self::LateBirth { at_micros, .. } | Self::ForkStaging { at_micros, .. } | Self::Dispose { at_micros }
            | Self::Awake { at_micros } | Self::ScopeJob { at_micros, .. } => Some(at_micros),
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DuePurpose {
    /// True for pool-level purposes that run without waking the database.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> match *self {
            Self::Erase { .. } | Self::Collect { .. } | Self::Unbound { .. } | Self::Fork { .. }
            | Self::ForkEdge { .. } | Self::LateBirth { .. } | Self::ForkStaging { .. }
            | Self::Dispose { .. } | Self::Awake { .. } => true,
            Self::AfterErase(after) => after.purpose is ReviewArchive,
            _ => false,
        },
    ))]
    pub const fn is_pool_level(&self) -> bool {
        let pool_job = matches!(
            self,
            Self::Erase { .. }
                | Self::Collect { .. }
                | Self::Unbound { .. }
                | Self::Fork { .. }
                | Self::ForkEdge { .. }
                | Self::LateBirth { .. }
                | Self::ForkStaging { .. }
                | Self::Dispose { .. }
                | Self::Awake { .. }
        );
        let review = matches!(self, Self::AfterErase(AfterErase { purpose: AfterErasePurpose::ReviewArchive { .. }, .. }));
        due_step::pool_level(pool_job, review)
    }

    /// Stable merge key within one database's [`DueSet`](super::DueSet).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match *self {
            Self::Erase { .. } => out is Erase,
            Self::Collect { .. } => out is Collect,
            Self::PinExpiry { .. } => out is PinExpiry,
            Self::RowExpiry { .. } => out is RowExpiry,
            Self::ReceiptReclamation { .. } => out is ReceiptReclamation,
            Self::HeldCopies => out is HeldCopies,
            Self::RowDeadline(timer) => out == DueKey::RowDeadline(timer.id),
            Self::App(_) => out is App,
            Self::Unbound { .. } => out is Unbound,
            Self::Fork { .. } => out is Fork,
            Self::ForkEdge { parent, attempt, .. } => out == (DueKey::ForkEdge { parent, attempt }),
            Self::LateBirth { attempt, .. } => out == (DueKey::LateBirth { attempt }),
            Self::ForkStaging { attempt, .. } =>
                out matches DueKey::ForkStaging { attempt: kept } && kept@ == attempt@,
            Self::Dispose { .. } => out is Dispose,
            Self::Awake { .. } => out is Awake,
            Self::AfterErase(after) => out matches DueKey::AfterErase(key)
                && key.database == after.database && key.position == after.position
                && match after.purpose {
                    AfterErasePurpose::ReviewArchive { .. } => key.purpose == (AfterErasePurpose::ReviewArchive { turn: 0 }),
                    AfterErasePurpose::RewriteCondemned { issuer, cell, due } =>
                        key.purpose matches AfterErasePurpose::RewriteCondemned { issuer: i, cell: c, due: d }
                            && i == issuer && c@ == cell@ && d == due,
                    _ => key.purpose == after.purpose,
                },
            Self::ScopeJob { due, .. } => out == DueKey::ScopeJob(due),
        },
    ))]
    pub fn key(&self) -> DueKey {
        match self {
            Self::Erase { .. } => DueKey::Erase,
            Self::Collect { .. } => DueKey::Collect,
            Self::PinExpiry { .. } => DueKey::PinExpiry,
            Self::RowExpiry { .. } => DueKey::RowExpiry,
            Self::ReceiptReclamation { .. } => DueKey::ReceiptReclamation,
            Self::HeldCopies => DueKey::HeldCopies,
            Self::RowDeadline(timer) => DueKey::RowDeadline(timer.id),
            Self::App(_) => DueKey::App,
            Self::Unbound { .. } => DueKey::Unbound,
            Self::Fork { .. } => DueKey::Fork,
            Self::ForkEdge { parent, attempt, .. } => DueKey::ForkEdge { parent: *parent, attempt: *attempt },
            Self::LateBirth { attempt, .. } => DueKey::LateBirth { attempt: *attempt },
            Self::ForkStaging { attempt, .. } => DueKey::ForkStaging { attempt: attempt.clone() },
            Self::Dispose { .. } => DueKey::Dispose,
            Self::Awake { .. } => DueKey::Awake,
            Self::AfterErase(after) => DueKey::AfterErase(match &after.purpose {
                AfterErasePurpose::ReviewArchive { .. } => AfterErase::review_archive(after.database, after.position),
                AfterErasePurpose::RouterRetirement => AfterErase::router_retirement(after.database, after.position),
                AfterErasePurpose::RewriteCondemned { issuer, cell, due } =>
                    AfterErase::rewrite_condemned(*issuer, after.position, after.database, cell.clone(), *due),
                AfterErasePurpose::DestroyFrames { member, due } =>
                    AfterErase::destroy_frames(after.database, after.position, *member, *due),
            }),
            Self::ScopeJob { due, .. } => DueKey::ScopeJob(*due),
        }
    }

    /// When the duty is due, `None` for now. A follow-up of an erase carries no instant of its own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.instant(),
    ))]
    fn due_at(&self) -> Option<i64> {
        use due_step::Deadline;
        due_step::firing_time(match self {
            Self::Erase { due_at_micros } | Self::Collect { due_at_micros } => Deadline::Reclaim(*due_at_micros),
            Self::PinExpiry { at_micros } | Self::RowExpiry { at_micros } | Self::ReceiptReclamation { at_micros }
            | Self::Unbound { at_micros } | Self::Fork { at_micros } | Self::ForkEdge { at_micros, .. }
            | Self::LateBirth { at_micros, .. } | Self::ForkStaging { at_micros, .. } | Self::Dispose { at_micros }
            | Self::Awake { at_micros } | Self::ScopeJob { at_micros, .. } => Deadline::Scheduled(*at_micros),
            Self::RowDeadline(timer) => Deadline::Scheduled(timer.at_micros),
            Self::App(app) => Deadline::Scheduled(app.at_micros),
            Self::AfterErase(_) | Self::HeldCopies => Deadline::Immediate,
        })
    }

    /// Joins two entries of one [`DueKey`] toward firing (T11a-P): the first to fire stays, and `self` where both fire
    /// together.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if no_later(self.instant(), other.instant()) { self } else { other },
        out.instant() == first(self.instant(), other.instant()),
    ))]
    pub(super) fn join(self, other: Self) -> Self {
        if fires_no_later(self.due_at(), other.due_at()) { self } else { other }
    }
}

/// Unique key of one due purpose within a database's [`DueSet`](super::DueSet).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum DueKey {
    Erase,
    Collect,
    PinExpiry,
    RowDeadline(TimerId),
    App,
    Unbound,
    Fork,
    ForkEdge { parent: Uuid, attempt: Uuid },
    LateBirth { attempt: Uuid },
    ForkStaging { attempt: String },
    Dispose,
    Awake,
    RowExpiry,
    ReceiptReclamation,
    HeldCopies,
    AfterErase(AfterErase),
    ScopeJob(ScopeJobDue),
}
