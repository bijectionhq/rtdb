//! Physical archives and replication of one database, without the storage model behind them.
//!
//! An [`ArchiveSource`] lends what the database holds at one cut, and [`ArchiveHandle`] asks it. What a copy keeps between two
//! calls is a [`ReplicationCursor`]. An [`ArchiveCatalog`] orders the sealed objects of a point-in-time archive over an
//! [`ArchiveSink`], an [`ArchiveJournal`] keeps the private image of one derived copy, and an [`ArchiveCustody`] lists every
//! copy that an erasure still has to reach.
//!
//! `rtdb-derivation` and `rtdb-history` decide all of it. A caller of this module names neither.
use std::{collections::BTreeSet, fmt, sync::Arc};

use async_trait::async_trait;
use rtdb_derivation::closure;
use rtdb_history::archive::{Refusal, SourceTip};
use rtdb_typed::{
    model::{Row, TableDef, TableName},
    replication::{Continuation, observation::{self, Captured, ClosureBasis, ClosureCursor, ClosurePage, Observation, Request}},
};
use rtdb_value::coord::{DatabaseId, TimedCut, Version};
use serde::{Deserialize, Serialize};

mod archive_step;
mod catalog;
mod custody;
mod journal;
pub mod provider;
/// The conditional register that excludes two publications of one database from each other.
pub mod register {
    pub use rtdb_derivation::publication::{
        Action, Claim, Destination, Disclosure, Epoch, Intent, Observation, Phase, Proposal, Purpose, Settlement, State, Verdict,
    };
}

pub use catalog::{ArchiveCatalog, ArchiveCommit, ArchiveCut, ArchiveEdit, ArchiveProposal, ArchiveSink, RestoreAt, Restored, SealedRow};
pub use custody::{ArchiveCustody, CleanupOrder, CopyBirth, CopyRevision, CustodyRefusal, DueVisit, SourceBirth, VisitOutcome};
pub use journal::{ArchiveJournal, CheckpointReceipt, JournalError, JournalState, Publication, RetiredCopy, inspect_journal};

/// A SHA-256 digest: of an object, of an erasure unit or of a commitment.
pub type Digest = [u8; 32];

/// Why an archive operation gave nothing. None of them advanced a cursor, a catalog or a journal, except that
/// [`Self::PublicationUnknown`] leaves a transfer in doubt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArchiveError {
    /// The right to release could not be established now. It says nothing about what was collected or erased.
    AuthorityUnavailable,
    /// The caller may not have this, or not any more.
    GrantRevoked,
    /// The writer, the selected image or the erasures moved. Observe again.
    SourceChanged,
    /// The source gave no answer. Repeat without advancing.
    Unavailable,
    /// Older erasures are still being looked up. Repeat the same request.
    ClosurePending,
    /// The transfer may have happened. Reconcile it before repeating.
    PublicationUnknown,
    InvalidHistory,
    /// The target or the cursor lies outside the history that is kept.
    OutsideArchive,
    Corrupt,
    Pinned,
    TooLarge,
}

impl ArchiveError {
    fn text(self) -> &'static str {
        match self {
            Self::AuthorityUnavailable => "the right to release the archive could not be established",
            Self::GrantRevoked => "the archive may not be released to this caller",
            Self::SourceChanged => "the source of the archive changed",
            Self::Unavailable => "the source of the archive gave no answer",
            Self::ClosurePending => "older erasures are still being looked up",
            Self::PublicationUnknown => "nobody knows whether the archive was published",
            Self::InvalidHistory => "the archive does not follow from its history",
            Self::OutsideArchive => "the archive does not reach that point",
            Self::Corrupt => "the archive is corrupt",
            Self::Pinned => "a pin holds that part of the archive",
            Self::TooLarge => "the archive exceeds its budget",
        }
    }
}

impl From<Refusal> for ArchiveError {
    fn from(refusal: Refusal) -> Self {
        match refusal {
            Refusal::AuthorityUnavailable => Self::AuthorityUnavailable,
            Refusal::GrantRevoked => Self::GrantRevoked,
            Refusal::SourceChanged => Self::SourceChanged,
            Refusal::ProviderUnavailable => Self::Unavailable,
            Refusal::ClosurePending => Self::ClosurePending,
            Refusal::PublicationUnknown => Self::PublicationUnknown,
            Refusal::InvalidHistory => Self::InvalidHistory,
            Refusal::OutsideArchive => Self::OutsideArchive,
            Refusal::Corrupt => Self::Corrupt,
            Refusal::Pinned => Self::Pinned,
            Refusal::TooLarge => Self::TooLarge,
        }
    }
}

impl fmt::Display for ArchiveError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result { out.write_str(self.text()) }
}

impl std::error::Error for ArchiveError {}

/// Where a copy stands: its source, its selection, its cut and every erasure unit that ever contributed to it.
///
/// It is private to the custodian of the copy. Store it beside the copy, and never hand it to a reader of the copy.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ReplicationCursor(SourceTip);

impl ReplicationCursor {
    pub fn database(&self) -> DatabaseId { DatabaseId(self.0.database) }
    pub fn version(&self) -> Version { Version(self.0.position) }
    pub fn timestamp_us(&self) -> u64 { self.0.timestamp_us }
    /// Binds the writer, the ancestry, the schema and the units of the copy.
    pub fn commitment(&self) -> Digest { self.0.digest }
    /// The erasure units that the copy depends on, also through rows that were removed since.
    pub fn dependencies(&self) -> &BTreeSet<Digest> { &self.0.dependencies }

    /// The birth of the source, for an [`ArchiveCustody`]. `None` where the source has no keeper of its own.
    pub fn source(&self) -> Option<SourceBirth> { SourceBirth::of(&self.0) }

    /// The page of dependencies after `at`, and whether it is the last one.
    fn page(&self, at: Option<&SweepCursor>) -> ClosurePage {
        use std::ops::Bound::{Excluded, Unbounded};
        let after = at.map_or(Unbounded, |at| Excluded(at.0.through));
        let mut units = self.0.dependencies.range((after, Unbounded)).copied();
        let dependencies = units.by_ref().take(observation::CLOSURE_PAGE_UNITS).collect();
        ClosurePage {
            basis: ClosureBasis::new(&self.0), manifest: self.0.digest, ordinal: archive_step::page_ordinal(at.map(|at| at.0.ordinal)),
            terminal: archive_step::is_last(units.next().is_some()), dependencies,
        }
    }
}

impl fmt::Debug for ReplicationCursor {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("ReplicationCursor").field("database", &self.database()).field("version", &self.version()).finish_non_exhaustive()
    }
}

/// The places whose rows a copy holds, and the units that it depends on already.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ArchiveScope {
    relations: Vec<rtdb_history::archive::Relation>,
    dependencies: BTreeSet<Digest>,
}

impl ArchiveScope {
    pub fn of<'a>(places: impl IntoIterator<Item = (&'a TableName, &'a [u8])>) -> Self {
        let relations = places.into_iter().map(|(table, place)| observation::relation(table, place)).collect();
        Self { relations, dependencies: BTreeSet::new() }
    }

    /// Keeps the units of an earlier copy, whose readers can still hold rows that the new one no longer has.
    #[must_use]
    pub fn also_depending_on(mut self, cursor: &ReplicationCursor) -> Self {
        self.dependencies.extend(cursor.dependencies());
        self
    }
}

/// One question to an [`ArchiveSource`]. [`ArchiveHandle`] makes it.
#[derive(Clone)]
pub struct ArchiveRequest(Request);

/// The answer to one [`ArchiveRequest`], checked against it.
pub struct ArchiveReply {
    captured: Captured,
    closure_revision: Digest,
}

impl ArchiveReply {
    /// The head of the database when it was observed.
    pub fn head(&self) -> TimedCut { self.captured.head }

    /// Changes with every erasure, also with one that does not move the head.
    pub fn closure_revision(&self) -> Digest { self.closure_revision }
}

/// Takes the answer while the source holds it.
pub type Delivery<'a> = Box<dyn FnOnce(ArchiveReply) + Send + 'a>;

/// A database that lends its physical history to a trusted custodian.
///
/// `deliver` runs at most once. The source holds its writer, or the authority to release, from before the observation until
/// `deliver` returns, so what `deliver` publishes is still true when it is published. `deliver` never calls the source again.
/// Only an unrestricted authority over the whole database may ask.
#[async_trait]
pub trait ArchiveSource: Send + Sync {
    async fn capture(&self, request: ArchiveRequest, deliver: Delivery<'_>) -> Result<(), ArchiveError>;
}

/// The right to release the archive of a hosted database. The installation grants it.
///
/// A signed observation proves what the database held. It does not prove that the caller may still publish that.
#[async_trait]
pub trait ReleaseAuthority: Send + Sync {
    /// The epoch of the writer that the release would stand on, or why the request could never be released. The database
    /// answers under that epoch alone, so a release never covers what another writer said.
    async fn admit(&self, request: &ArchiveRequest) -> Result<u64, ArchiveError>;

    /// Holds off every erasure, writer and grant that would make `reply` stale, until the hold is dropped.
    async fn hold(&self, request: &ArchiveRequest, reply: &ArchiveReply) -> Result<ReleaseHold, ArchiveError>;
}

/// Keeps a release valid while it lives.
#[must_use = "a release is valid only while its hold lives"]
pub struct ReleaseHold(#[allow(dead_code, reason = "Only its drop matters.")] Box<dyn Send>);

impl ReleaseHold {
    pub fn new(guard: impl Send + 'static) -> Self { Self(Box::new(guard)) }
}

/// One row of a copy, with the image that it had at its cut.
pub struct ArchivedRow(observation::Record);

impl ArchivedRow {
    /// The same for every image of one row.
    pub fn key(&self) -> Digest { self.0.key }
    /// The stored image, for a copy that seals it whole.
    pub fn image(&self) -> &[u8] { &self.0.bytes }
    pub fn decode(&self) -> Result<(TableName, Row), ArchiveError> { Ok(observation::decode_record(&self.0.bytes)?) }

    /// The erasure units of the row.
    pub fn units(&self) -> Result<BTreeSet<Digest>, ArchiveError> {
        Ok(self.decode()?.1.units.iter().map(|unit| observation::unit_id(unit)).collect())
    }
}

/// The definitions of the tables of a copy at one cut, in a form that only RTDB reads.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ArchiveSchema(Vec<TableDef>);

impl ArchiveSchema {
    pub fn tables(&self) -> impl Iterator<Item = &TableName> { self.0.iter().map(|def| &def.table) }

    /// The columns of a table, in their order.
    pub fn columns(&self, table: &TableName) -> Option<impl Iterator<Item = &str>> {
        self.0.iter().find(|def| def.table == *table).map(|def| def.columns.iter().map(|column| column.name.as_str()))
    }
}

/// Every row of a scope at one cut.
pub struct ArchiveSnapshot {
    pub cursor: ReplicationCursor,
    pub schema: ArchiveSchema,
    pub rows: Vec<ArchivedRow>,
}

pub enum ArchivedEdit {
    Put { before: Option<ArchivedRow>, after: ArchivedRow },
    Remove(ArchivedRow),
}

/// What one commit did to the rows of a scope.
pub struct ArchivedTurn {
    pub version: Version,
    pub timestamp_us: u64,
    /// The whole schema, where this commit changed it.
    pub schema: Option<ArchiveSchema>,
    pub edits: Vec<ArchivedEdit>,
}

/// How a copy goes on from its cursor.
pub enum Advance {
    /// Nothing was committed after the cursor.
    Current,
    /// Every commit after the cursor, up to the new one. A commit that changed no row of the scope is there without edits.
    Changes { cursor: ReplicationCursor, turns: Vec<ArchivedTurn> },
    /// These units of the copy were erased. Remove what depends on them, or replace the copy.
    Erased(BTreeSet<Digest>),
    /// The history after the cursor is gone below `floor`. Take a new snapshot.
    Collected { floor: Version },
    /// The source is another database than that of the cursor. Take a new snapshot.
    Replaced,
    /// Ask again for no more than `through`. If that is the cursor itself, one commit alone is too large.
    TooMuch { through: Version },
}

/// Where a sweep over the units of a large copy goes on. Store it with what the sweep removed so far.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SweepCursor(ClosureCursor);

/// What to do once every removal of a page is durable.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SweepEnd {
    Next(SweepCursor),
    /// Units were erased behind the sweep. Start again from the first page.
    Again,
    /// Every unit of the copy was looked up at one state of the erasures.
    Done,
}

pub struct SweepPage {
    pub at: Version,
    pub erased: BTreeSet<Digest>,
    pub end: SweepEnd,
}

/// The archive of one database under one authority.
///
/// Each callback runs while the source holds what it lends. Copy out or publish in it, and do not call the handle there.
#[derive(Clone)]
pub struct ArchiveHandle {
    source: Arc<dyn ArchiveSource>,
}

impl ArchiveHandle {
    pub fn new(source: Arc<dyn ArchiveSource>) -> Self { Self { source } }

    async fn ask<T: Send>(
        &self, request: Request, take: impl FnOnce(ArchiveReply) -> Result<T, ArchiveError> + Send,
    ) -> Result<T, ArchiveError> {
        let mut taken = None;
        self.source.capture(ArchiveRequest(request), Box::new(|reply| taken = Some(take(reply)))).await?;
        archive_step::delivered(taken, ArchiveError::Unavailable)
    }

    /// The head of the source and the revision of its erasures, for [`ArchiveCustody::observe`].
    pub async fn standing(&self) -> Result<(Version, Digest), ArchiveError> {
        self.ask(Request::Standing, |reply| Ok((reply.head().basis.version(), reply.closure_revision()))).await
    }

    /// Every row of `scope` at the head.
    pub async fn snapshot<T: Send>(
        &self, scope: &ArchiveScope, publish: impl FnOnce(ArchiveSnapshot) -> T + Send,
    ) -> Result<T, ArchiveError> {
        let ArchiveScope { relations, dependencies } = scope.clone();
        self.ask(Request::Baseline { relations, dependencies }, |reply| {
            let Observation::Baseline { tip, baseline } = reply.captured.observation else { return Err(ArchiveError::Corrupt) };
            Ok(publish(ArchiveSnapshot {
                cursor: ReplicationCursor(tip), schema: ArchiveSchema(baseline.schema),
                rows: baseline.records.into_iter().map(ArchivedRow).collect(),
            }))
        }).await
    }

    /// What was committed after `cursor`, up to the head or to `through`.
    pub async fn advance<T: Send>(
        &self, cursor: &ReplicationCursor, through: Option<Version>, publish: impl FnOnce(Advance) -> T + Send,
    ) -> Result<T, ArchiveError> {
        let request = Request::Resume { prior: cursor.0.clone(), through: through.map(|version| version.0) };
        self.ask(request, |reply| {
            let Observation::Resumed(plan) = reply.captured.observation else { return Err(ArchiveError::Corrupt) };
            Ok(publish(advance(plan)))
        }).await
    }

    /// The units of a copy that are erased now. A copy can owe a removal although nothing was committed after its cursor.
    pub async fn erased<T: Send>(
        &self, cursor: &ReplicationCursor, publish: impl FnOnce(Version, BTreeSet<Digest>) -> T + Send,
    ) -> Result<T, ArchiveError> {
        self.ask(Request::Reconcile { prior: cursor.0.clone() }, |reply| {
            let Observation::Reconciled { position, closed } = reply.captured.observation else { return Err(ArchiveError::Corrupt) };
            Ok(publish(Version(position), closed))
        }).await
    }

    /// The same for a copy with more units than one answer holds, one page at a time.
    pub async fn sweep<T: Send>(
        &self, cursor: &ReplicationCursor, at: Option<&SweepCursor>, publish: impl FnOnce(SweepPage) -> T + Send,
    ) -> Result<T, ArchiveError> {
        let (page, prefix) = (cursor.page(at), at.map(|at| at.0));
        self.ask(Request::ReconcilePage(page.clone()), |reply| {
            let head = reply.captured.head;
            let Observation::ReconciledPage { coverage, closed, .. } = reply.captured.observation else {
                return Err(ArchiveError::Corrupt);
            };
            let window = closure::Window::observed(prefix, &page, coverage, closed)?;
            Ok(publish(SweepPage {
                at: head.basis.version(), erased: window.closed,
                end: match window.end {
                    closure::End::Next(next) => SweepEnd::Next(SweepCursor(next)),
                    closure::End::Revisit => SweepEnd::Again,
                    closure::End::Complete => SweepEnd::Done,
                },
            }))
        }).await
    }
}

fn advance(plan: observation::Advancement) -> Advance {
    match plan {
        Continuation::Current(_) => Advance::Current,
        Continuation::Changes((tip, turns)) => {
            Advance::Changes { cursor: ReplicationCursor(tip), turns: turns.into_iter().map(turn).collect() }
        }
        Continuation::Invalidated { closed } => Advance::Erased(closed),
        Continuation::Collected { floor } => Advance::Collected { floor: Version(floor) },
        Continuation::Replaced => Advance::Replaced,
        Continuation::BudgetExceeded { through } => Advance::TooMuch { through: Version(through) },
    }
}

fn turn(turn: observation::Turn) -> ArchivedTurn {
    ArchivedTurn {
        version: Version(turn.position), timestamp_us: turn.timestamp_us, schema: turn.schema.map(ArchiveSchema),
        edits: turn.edits.into_iter().map(|edit| match edit {
            observation::Edit::Put { before, after } => {
                ArchivedEdit::Put { before: before.map(ArchivedRow), after: ArchivedRow(after) }
            }
            observation::Edit::Remove(row) => ArchivedEdit::Remove(ArchivedRow(row)),
        }).collect(),
    }
}

#[cfg(test)]
mod tests;
