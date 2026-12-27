//! What an ended log still answers for generations that no stored root or sealed pack certifies.

use logkeeper_contract::{
    BoxFuture, Checkpoint, DbRef, EndCause, Head, Lsn, Member, Predecessor, ReadResult, Refusal, SegmentGenesis, SegmentId,
    SegmentRef, SignedDrop, StoreGone, UnheldSegment,
};
use rtdb_effects::plan::{MayStop, drive, lent};
use rtdb_value::error::{Anomaly, Result};

use crate::{
    DatabaseLog, HistoryHolding, HistoryRead, HistoryRelease, SegmentRetirementProbe,
    database_scope::{GoneKey, SegmentKeepers, keeper_release::Owing},
    log_error, sealed_frame::SealedFrames,
    ended::LogEnded,
    lost_end::GivenUp,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod accounting;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod asked;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod descent;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod extent_read;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod nowhere;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod segment_read;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod unread_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod walk;

pub use asked::Asked;
use extent_read::Place;
use walk::{GivenEnd, HeadEnd, SegmentAccount};

/// The observation that proves a range can never be read again. A keeper or key home that does not answer proves nothing,
/// and neither does a quorum of keepers that hold nothing: a silent member can still hold the frames and return.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UnreadableEvidence {
    /// Both regions hold the permanent tombstone of the segment's key.
    KeyRetired { key: GoneKey },
    /// Every member of the segment's genesis answered itself that it stores nothing of the segment, or the exact store it
    /// had is recorded as destroyed. A member that answers is never excused by such a record.
    StoredNowhere { segment: SegmentId, destroyed: Vec<DestroyedStore> },
}

/// A silent member whose exact store an operator stated to be destroyed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DestroyedStore {
    pub member: Member,
    pub statement: String,
}

/// One completed inspection, kept until the caller selects either the
/// disposal evidence or Logkeeper's checked proof for a predecessor walk.
struct StoreEvidence {
    signed: Vec<SignedDrop>,
    destroyed: Vec<DestroyedStore>,
}

impl StoreEvidence {
    fn prove(self, genesis: SegmentGenesis, verifier: &dyn logkeeper_contract::IdentityVerifier) -> Option<UnheldSegment> {
        let stores: Vec<_> = self.signed.into_iter().map(StoreGone::Signed)
            .chain(self.destroyed.into_iter().map(|gone| StoreGone::Destroyed {
                keeper: gone.member.keeper, store: gone.member.store,
            })).collect();
        UnheldSegment::prove(genesis, &stores, verifier)
    }
}

/// A range that can never be read again.
pub type UnreadableRange = walk::UnreadableRange<UnreadableEvidence>;

/// What [`DatabaseLog::account_uncovered`] says of the positions that it was asked for.
pub type UncoveredHistory = walk::UncoveredHistory<UnreadableEvidence>;

type Extent = walk::Extent<SegmentRef, UnreadableEvidence>;
type Link = extent_read::Link<SegmentRef, SegmentKeepers, UnreadableEvidence>;
type Opened = extent_read::Opened<SegmentRef, SegmentKeepers, UnreadableEvidence>;

/// The operator's permanent records of keeper stores that no longer exist.
pub trait DestroyedStores: Send + Sync {
    /// The operator's statement about the exact store of `member`.
    fn statement<'a>(&'a self, member: &'a Member) -> BoxFuture<'a, Result<Option<String>>>;

    /// `member` answered although `statement` says that its store no longer exists (premise X-4).
    fn answered(&self, member: &Member, statement: &str);
}

/// A caller without access to those records: every silent keeper may return.
pub struct NoneDestroyed;

impl DestroyedStores for NoneDestroyed {
    fn statement<'a>(&'a self, _: &'a Member) -> BoxFuture<'a, Result<Option<String>>> { Box::pin(async { Ok(None) }) }
    fn answered(&self, _: &logkeeper_contract::Member, _: &str) {}
}

/// A segment that is neither opened nor proven unreadable, and what would settle it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UndecidedSegment {
    pub segment: SegmentId,
    /// The first position that waits for it.
    pub from: u64,
    pub waits: UndecidedOn,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UndecidedOn {
    /// `silent` members did not answer: each can answer, or an operator can record its store as destroyed. `answering`
    /// members exist and may hold the segment, so only a read that opens it, or their own answer that it is gone, helps.
    Members { silent: Vec<Member>, answering: Vec<Member> },
    /// The segment is on the keepers of `pool`, which this node cannot ask.
    OtherPool { pool: String },
}

/// What [`DatabaseLog::account_uncovered`] established.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Accounting {
    Whole(UncoveredHistory),
    Undecided(UndecidedSegment),
}

/// The end that `head` names, when it is one.
fn head_end(head: &Head) -> Option<HeadEnd> {
    match head {
        Head::End { end, cause: EndCause::Terminal { last: Some(last), .. }, .. } =>
            Some(HeadEnd { end: end.0, last_from: Some(last.base.0) }),
        Head::End { end, .. } => Some(HeadEnd { end: end.0, last_from: None }),
        Head::Hot { .. } | Head::Cold(_) => None,
    }
}

/// Why a walk stopped before the end of its ranges.
enum Stop {
    Undecided(UndecidedSegment),
    Failed(Anomaly),
}

// These requests read only.
impl MayStop<Stop> for walk::Ask<SegmentRef> {}
impl MayStop<Stop> for segment_read::Ask {}
impl MayStop<Stop> for (nowhere::Ask<'_, Member>, Vec<SignedDrop>) {}
impl MayStop<Stop> for extent_read::Ask<SegmentRef, SegmentKeepers> {}

impl From<walk::Refusal> for Stop {
    fn from(refusal: walk::Refusal) -> Self {
        Self::Failed(log_error(match refusal {
            walk::Refusal::OtherEnd | walk::Refusal::BadRange => Refusal::InvalidBasis,
            walk::Refusal::Stuck | walk::Refusal::Stray => Refusal::Corrupted,
        }))
    }
}

impl From<extent_read::Refusal> for Stop {
    fn from(_: extent_read::Refusal) -> Self { Self::Failed(log_error(Refusal::Corrupted)) }
}

impl From<Anomaly> for Stop {
    fn from(error: Anomaly) -> Self { Self::Failed(error) }
}

/// Whether a loss is proven. A member that may still hold the segment leaves it open.
fn decided(loss: std::result::Result<UnreadableEvidence, Stop>) -> Result<bool> {
    match loss {
        Ok(_) => Ok(true),
        Err(Stop::Undecided(_)) => Ok(false),
        Err(Stop::Failed(error)) => Err(error),
    }
}

/// How the checked chain names one segment of this log, whether or not a keeper still describes it.
struct Named<'a> {
    db: &'a DbRef,
    id: SegmentId,
    members: &'a [Member],
    /// Its genesis issue time ([`SegmentKeepers::issued_by_ms`](crate::database_scope::SegmentKeepers)).
    issued_by_ms: u64,
    base: Lsn,
    end: Lsn,
}

/// What one read of the chain or of a batch established.
enum Answer<T> {
    Held(T),
    /// The keepers or the chain say that the segment is released. That proves nothing: an empty one is also released when
    /// only the lease on it ended, and a read refuses once one region holds the tombstone. The key itself decides
    /// ([`DatabaseLog::retired`]).
    Released,
    /// Neither held nor retired. Only the keepers themselves can turn this into evidence.
    Undecided,
}

fn chain_answer(read: std::result::Result<HistoryRead<SegmentRef>, Refusal>) -> Answer<SegmentRef> {
    match read {
        Ok(HistoryRead::Held(segment)) => Answer::Held(segment),
        Ok(HistoryRead::Released(HistoryRelease::Dropped { .. })) => Answer::Released,
        Ok(HistoryRead::Released(_) | HistoryRead::Uncommitted | HistoryRead::Lost(_)) | Err(_) => Answer::Undecided,
    }
}

/// What a sealed batch says to a read of `segment` from `at` to `last`: the span that it seals, and whether a frame that the
/// read asks for may owe an erase. Every frame of a batch that fits is verified.
fn batch_told(
    batch: &SealedFrames, segment: &SegmentRef, at: u64, last: u64, owes: impl Fn(Lsn, u64) -> bool,
) -> Result<(segment_read::Span, bool)> {
    let corrupted = || log_error(Refusal::Corrupted);
    let seal = batch.witness().seal.ok_or_else(corrupted)?;
    let span = segment_read::Span {
        own: batch.witness().genesis == segment.genesis, previous_last: seal.previous_last.0, last: seal.last.0,
    };
    let read = unread_step::frames_read(segment_read::fits(at, span), batch.frames().len());
    let mut owes_erase = false;
    for (offset, frame) in batch.frames().iter().take(read).enumerate() {
        let position = unread_step::frame_position(span.previous_last, offset as u64).map(Lsn).ok_or_else(corrupted)?;
        frame.verify(batch.witness(), position)?;
        let version = frame.opening.header.coordinates()?.version(position)?;
        let asked = unread_step::is_asked(position.0, at, last);
        owes_erase = unread_step::still_owes(owes_erase, asked, owes(position, version.0));
    }
    Ok((span, owes_erase))
}

fn predecessor_answer(read: std::result::Result<HistoryHolding, Refusal>) -> Answer<SegmentRef> {
    match read {
        Ok(HistoryHolding::Segment { segment, .. }) => Answer::Held(segment),
        Ok(HistoryHolding::Released(release)) if unread_step::asks_key(release_kind(&release)) => Answer::Released,
        Ok(HistoryHolding::Released(_) | HistoryHolding::Lost(_)) | Err(_) => Answer::Undecided,
    }
}

/// The kind of a release, without where it reaches.
fn release_kind(release: &HistoryRelease) -> unread_step::Release {
    match release {
        HistoryRelease::BeforeChain { .. } => unread_step::Release::BeforeChain,
        HistoryRelease::Trimmed { .. } => unread_step::Release::Trimmed,
        HistoryRelease::Dropped { .. } => unread_step::Release::Dropped,
    }
}

impl DatabaseLog {
    /// Accounts for the positions of `ranges`, inclusive and ascending, that `asked` names, of the log that `ended`. Each one
    /// is opened now, proven unreadable for good, or below this log's own first segment. An outage, a pending key retirement, a
    /// refusal, a trim or a batch that does not open settles nothing: the answer then names the segment and the members it
    /// waits for. A key whose state can't be read is an error, and nothing is known until a later call reads it.
    /// `erased_through` is the version of the last erase the database published.
    pub async fn account_uncovered(
        &self, ended: LogEnded, ranges: &[(u64, u64)], asked: Asked, erased_through: Option<u64>, destroyed: &dyn DestroyedStores,
    ) -> Result<Accounting> {
        match self.walk_uncovered(ended, ranges, asked, erased_through, destroyed).await {
            Ok(history) => Ok(Accounting::Whole(history)),
            Err(Stop::Undecided(segment)) => Ok(Accounting::Undecided(segment)),
            Err(Stop::Failed(error)) => Err(error),
        }
    }

    /// The proof that `segment` can never be read again, by its key.
    async fn retired(&self, db: &DbRef, segment: SegmentId) -> Result<Option<UnreadableEvidence>> {
        Ok(self.gone_key(db, segment).await?.map(|key| UnreadableEvidence::KeyRetired { key }))
    }

    /// The link to the segment that `named` names. Its keepers are asked where neither the chain nor its key settles it.
    async fn link_to(&self, answer: Answer<SegmentRef>, named: &Named<'_>) -> Result<Link> {
        let place = Place { id: named.id.0, base: named.base.0, end: named.end.0 };
        let retired = match answer {
            Answer::Held(segment) => return Ok(Link::Segment { place, segment }),
            Answer::Released => self.retired(named.db, named.id).await?,
            Answer::Undecided => None,
        };
        Ok(match retired {
            Some(evidence) => Link::Retired { place, evidence },
            None => Link::Closed { place, keepers: SegmentKeepers {
                db: named.db.clone(), segment: named.id, members: named.members.to_vec(), issued_by_ms: named.issued_by_ms,
            } },
        })
    }

    async fn walk_uncovered(
        &self, ended: LogEnded, ranges: &[(u64, u64)], asked: Asked, erased_through: Option<u64>, destroyed: &dyn DestroyedStores,
    ) -> std::result::Result<UncoveredHistory, Stop> {
        let head = self.head().await.map_err(log_error)?;
        self.check_head(&head.value).map_err(log_error)?;
        let given = GivenEnd { database: ended.db().as_u128(), kind: ended.kind(), end: ended.end().0 };
        let first = walk::begin(self.database().as_u128(), given, head_end(&head.value), ranges, asked);
        let (head, last_masking) = (&head.value, ended.last_masking().0);
        let owes = |at: Lsn, version: u64| accounting::may_owe_erase(at.0, last_masking, version, erased_through);
        let read = |ask: walk::Ask<SegmentRef>| async move {
            match ask {
                walk::Ask::Holder { at } => self.uncovered_extent(head, Lsn(at), destroyed).await.map(walk::Told::Holder),
                walk::Ask::Account { segment, end, from, last } =>
                    self.account_segment(&segment, Lsn(end), from, last, owes, destroyed).await.map(walk::Told::Account),
            }
        };
        Ok(drive(first, read).await??)
    }

    /// Opens the batches of one sealed segment from `from` to `last`, or to its `end` where that comes first.
    async fn account_segment(
        &self, segment: &SegmentRef, end: Lsn, from: u64, last: u64, owes: impl Fn(Lsn, u64) -> bool,
        destroyed: &dyn DestroyedStores,
    ) -> std::result::Result<SegmentAccount<UnreadableEvidence>, Stop> {
        let owes = &owes;
        let read = |ask: segment_read::Ask| async move {
            let (at, last) = match ask {
                segment_read::Ask::Batch { at, last } => (at, last),
                segment_read::Ask::Loss { at } => {
                    let named = Named {
                        db: segment.db(), id: segment.id, members: segment.members(), issued_by_ms: segment.genesis.issued_ms(),
                        base: segment.genesis.base, end,
                    };
                    return self.stored_nowhere(&named, at, destroyed).await.map(segment_read::Told::Lost);
                }
            };
            let batch = match self.retained_frame_batch(segment, Lsn(at), Some(end)).await {
                Ok(HistoryRead::Held(batch)) => batch,
                Ok(HistoryRead::Released(HistoryRelease::Dropped { segment: retired, .. })) =>
                    return Ok(match self.retired(segment.db(), retired).await? {
                        Some(evidence) => segment_read::Told::Retired(evidence),
                        None => segment_read::Told::Closed,
                    }),
                Ok(HistoryRead::Released(_) | HistoryRead::Uncommitted | HistoryRead::Lost(_)) | Err(_) =>
                    return Ok(segment_read::Told::Closed),
            };
            let (span, owes_erase) = batch_told(&batch, segment, at, last, owes)?;
            Ok(segment_read::Told::Batch { span, owes_erase })
        };
        drive(segment_read::begin(end.0, from, last), read).await?
            .map_err(|_: segment_read::Refusal| log_error(Refusal::Corrupted).into())
    }

    /// Descends from the checked end to what holds `at`. Unlike [`DatabaseLog::segment_holding_from`], it passes through
    /// the log's own checkpoints, because a checkpoint does not say that the frames below it are gone. A lost segment ends
    /// the chain, but not the descent: the older segments on record are asked for themselves.
    ///
    /// The record names every segment that a head installed, except those the collection ledger took over. It takes one over
    /// only to destroy it, below a published root or after this decision.
    async fn uncovered_extent(&self, head: &Head, at: Lsn, destroyed: &dyn DestroyedStores) -> std::result::Result<Extent, Stop> {
        let read = |ask: extent_read::Ask<SegmentRef, SegmentKeepers>| async move {
            Ok::<_, Stop>(match ask {
                extent_read::Ask::End => extent_read::Told::Leads(self.end_link(head, at).await?),
                extent_read::Ask::Below { segment } => extent_read::Told::Leads(self.link_below(&segment, at).await?),
                extent_read::Ask::Record => {
                    // Without the head registers the record is empty and says nothing about the segments.
                    if self.scoped_heads().is_none() { return Err(log_error(Refusal::InvalidBasis).into()); }
                    extent_read::Told::Record(
                        self.installed_keepers().await.map_err(log_error)?.into_iter()
                            .map(|keepers| extent_read::Kept { id: keepers.segment.0, keepers }).collect(),
                    )
                }
                extent_read::Ask::Open { kept } => extent_read::Told::Opened(self.open_recorded(kept.keepers).await?),
                extent_read::Ask::Gone { kept: extent_read::Kept { keepers, .. }, from } => {
                    // The record doesn't say where a segment begins or ends. Its keepers are asked for all of it.
                    let named = Named {
                        db: &keepers.db, id: keepers.segment, members: &keepers.members, issued_by_ms: keepers.issued_by_ms,
                        base: Lsn(from), end: Lsn(from),
                    };
                    extent_read::Told::Gone(self.stored_nowhere(&named, from, destroyed).await?)
                }
            })
        };
        Ok(drive(extent_read::begin(at.0), read).await??)
    }

    async fn end_link(&self, head: &Head, at: Lsn) -> Result<Link> {
        if let Head::End { end, cause: EndCause::Terminal { last: Some(last), .. }, .. } = head {
            let segment = SegmentRef::new((**last).clone());
            let place = Place { id: segment.id.0, base: segment.genesis.base.0, end: end.0 };
            return Ok(Link::Segment { place, segment });
        }
        let checkpoint = head.checkpoint().filter(|checkpoint| checkpoint.db.same_database(&self.db))
            .ok_or_else(|| log_error(Refusal::InvalidBasis))?;
        self.link_to_checkpoint(checkpoint, at).await
    }

    async fn link_below(&self, segment: &SegmentRef, at: Lsn) -> Result<Link> {
        match &segment.genesis.predecessor {
            Predecessor::Segment { id, base, members, end, header, .. } => {
                let answer = predecessor_answer(self.predecessor_evidence(segment).await);
                self.link_to(answer, &Named {
                    db: segment.db(), id: *id, members: members.as_slice(),
                    issued_by_ms: header.issued_ms(), base: *base, end: *end,
                }).await
            }
            Predecessor::Checkpoint(checkpoint) if checkpoint.db.same_database(&self.db) =>
                self.link_to_checkpoint(checkpoint, at).await,
            _ => Ok(Link::BeforeOwn { through: segment.genesis.predecessor_end().0 }),
        }
    }

    async fn link_to_checkpoint(&self, checkpoint: &Checkpoint, at: Lsn) -> Result<Link> {
        let header = checkpoint.genesis();
        self.link_to(chain_answer(self.checkpoint_genesis(checkpoint, at).await), &Named {
            db: &header.db, id: header.id(), members: header.members.as_slice(), issued_by_ms: header.issued_ms(),
            base: header.base, end: checkpoint.through,
        }).await
    }

    async fn retired_or_closed(&self, kept: SegmentKeepers) -> std::result::Result<Opened, Stop> {
        Ok(match self.retired(&kept.db, kept.segment).await? {
            Some(evidence) => Opened::Retired(evidence),
            None => Opened::Closed(kept),
        })
    }

    /// Opens a segment on record. It has a successor, so a fence recorded its end, and its last seal is there.
    async fn open_recorded(&self, kept: SegmentKeepers) -> std::result::Result<Opened, Stop> {
        let segment = match self.segments().genesis(&kept.db, kept.segment, &kept.members).await {
            Ok(segment) if unread_step::same_segment(segment.id.0, kept.segment.0) => segment,
            Ok(_) => return Err(log_error(Refusal::Corrupted).into()),
            Err(Refusal::Punctured) => return self.retired_or_closed(kept).await,
            Err(_) => return Ok(Opened::Closed(kept)),
        };
        self.open_sealed(segment, kept).await
    }

    /// Opens the described `segment` of a record, up to its last seal.
    async fn open_sealed(&self, segment: SegmentRef, kept: SegmentKeepers) -> std::result::Result<Opened, Stop> {
        Ok(match self.segments().latest_seal(&segment).await {
            Ok(seal) => {
                let end = unread_step::recorded_end(seal.map(|seal| seal.last.0), segment.genesis.predecessor_end().0);
                Opened::Opens { base: segment.genesis.base.0, end, segment }
            }
            Err(Refusal::Punctured) => return self.retired_or_closed(kept).await,
            Err(_) => Opened::Closed(kept),
        })
    }

    /// Whether the segment that `hot` replaced is stored nowhere any more, so that a declared loss of `hot` can give up its
    /// records from `from` on. Every member is asked now. A signed absence settles a member. Silence settles one only
    /// under the operator's statement `stated` about that member (premise X-4, the rule of the lost segment itself), and
    /// every other answer outranks a statement. An outage of a register or a key proves nothing here, and none is read.
    /// `from` lies in that segment: its members say nothing about the records of an older one.
    pub async fn account_replaced(
        &self, hot: &SegmentGenesis, from: Lsn, stated: &dyn DestroyedStores,
    ) -> Result<std::result::Result<GivenUp, UndecidedOn>> {
        let (Predecessor::Segment { header, .. }, Some(end)) = (&hot.predecessor, hot.replaced_end()) else {
            return Err(log_error(Refusal::InvalidBasis));
        };
        if unread_step::is_below(from.0, header.base.0) { return Err(log_error(Refusal::InvalidBasis)); }
        let named = Named {
            db: &header.db, id: header.id(), members: header.members.as_slice(), issued_by_ms: header.issued_ms(),
            base: header.base, end: end.through,
        };
        match self.stored_nowhere(&named, from.0, stated).await {
            Ok(UnreadableEvidence::StoredNowhere { destroyed, .. }) => {
                let silent: Vec<_> = destroyed.into_iter().map(|destroyed| destroyed.member).collect();
                Ok(Ok(GivenUp::of(&end, from, &silent)))
            }
            Ok(UnreadableEvidence::KeyRetired { .. }) => Err(log_error(Refusal::InvalidBasis)),
            Err(Stop::Undecided(undecided)) => Ok(Err(undecided.waits)),
            Err(Stop::Failed(error)) => Err(error),
        }
    }

    /// Empty segments have no archive pack. A stored genesis only identifies the members to ask.
    pub async fn probe_empty_segment(
        &self, id: SegmentId, base: Lsn, end: Lsn, destroyed: &dyn DestroyedStores,
    ) -> ReadResult<Option<UnheldSegment>> {
        if !crate::scoped_head::empty_restore(base.0, end.0) { return Err(Refusal::InvalidBasis); }
        let Some(heads) = self.scoped_heads() else { return Ok(None) };
        let Some(genesis) = heads.empty_genesis(&self.db, id).await? else { return Ok(None) };
        if genesis.base != base { return Err(Refusal::Corrupted); }
        self.probe_stored_nowhere(id, end, genesis, destroyed).await
    }

    /// Certify a stored genesis for a predecessor walk. Each final signed reply and
    /// each operator statement comes from the same inspection of the named stores.
    pub async fn probe_stored_nowhere(
        &self, id: SegmentId, end: Lsn, genesis: SegmentGenesis, destroyed: &dyn DestroyedStores,
    ) -> ReadResult<Option<UnheldSegment>> {
        let segment = SegmentRef::new(genesis);
        if segment.id != id || !segment.db().same_database(&self.db) { return Err(Refusal::InvalidBasis); }
        self.verifier.now().replication().refuse_other(segment.members())?;
        segment.genesis.verify_kept(self.verifier.as_ref()).map_err(|_| Refusal::Corrupted)?;
        let named = Named {
            db: segment.db(), id, members: segment.members(), issued_by_ms: segment.genesis.issued_ms(),
            base: segment.genesis.base, end,
        };
        match self.store_evidence(&named, named.base.0, destroyed).await {
            Ok(evidence) => Ok(evidence.prove(segment.genesis, self.verifier.now())),
            Err(Stop::Undecided(UndecidedSegment { waits: UndecidedOn::OtherPool { .. }, .. })) => Err(Refusal::NotInScope),
            Err(Stop::Undecided(_)) => Ok(None),
            Err(Stop::Failed(error)) => Err(crate::refusal::evidence_read_error(error)),
        }
    }

    /// A proof can be shared across the walk, but the live key observation cannot.
    pub async fn probe_unheld_retirement(&self, unheld: &UnheldSegment) -> ReadResult<SegmentRetirementProbe> {
        let segment = unheld.segment();
        if !segment.db().same_database(&self.db) { return Err(Refusal::InvalidBasis); }
        self.retirement_after_description(segment.db(), segment.id, Ok(Some(segment.clone()))).await
    }

    /// Whether nothing of the segments that `head`, a declared loss, gave up is stored anywhere any more: every member says so
    /// itself, or its exact store is recorded as destroyed. An answer that is missing, or a segment of another pool, is no.
    /// Where no image reaches the end, the segment before the last one was given up too.
    pub async fn lost_segments_stored_nowhere(
        &self, head: &logkeeper_contract::Versioned<Head>, destroyed: &dyn DestroyedStores,
    ) -> Result<bool> {
        let Some(lost) = self.lost_segment(head).await.map_err(log_error)? else { return Ok(false) };
        let end = head.value.recorded();
        let last = Named {
            db: lost.db(), id: lost.id, members: lost.members(), issued_by_ms: lost.genesis.issued_ms(), base: lost.genesis.base, end,
        };
        let replaced = head.value.unrooted_segment().map(|header| Named {
            db: &header.db, id: header.id(), members: header.members.as_slice(), issued_by_ms: header.issued_ms(),
            base: header.base, end,
        });
        for named in [Some(last), replaced].into_iter().flatten() {
            if !decided(self.stored_nowhere(&named, named.base.0, destroyed).await)? { return Ok(false); }
        }
        Ok(true)
    }

    /// Every member answers for itself. A quorum is not enough, because one returning member can serve a sealed segment.
    async fn stored_nowhere(
        &self, named: &Named<'_>, from: u64, destroyed: &dyn DestroyedStores,
    ) -> std::result::Result<UnreadableEvidence, Stop> {
        let evidence = self.store_evidence(named, from, destroyed).await?;
        Ok(UnreadableEvidence::StoredNowhere { segment: named.id, destroyed: evidence.destroyed })
    }

    async fn store_evidence(
        &self, named: &Named<'_>, from: u64, destroyed: &dyn DestroyedStores,
    ) -> std::result::Result<StoreEvidence, Stop> {
        let first = lent(nowhere::begin(named.members), Vec::new());
        let (judged, signed) = drive(first, |(ask, mut signed)| async move {
            let told = match ask {
                nowhere::Ask::Members(members) => {
                    match self.inspect_members(named.db, named.id, members, named.issued_by_ms).await {
                        Ok(inspected) => {
                            signed = inspected.signed;
                            nowhere::Told::Owing(inspected.owing.into_iter()
                                .map(|Owing { member, answered }| nowhere::Owes { member, answered }).collect())
                        }
                        Err(Refusal::NotInScope) => nowhere::Told::OtherPool,
                        Err(refusal) => return Err(log_error(refusal).into()),
                    }
                }
                nowhere::Ask::Statement { member } => {
                    let statement = destroyed.statement(&member).await?;
                    nowhere::Told::Stated { member, statement }
                }
                // An answer decides alone, so a record that cannot be read changes nothing.
                nowhere::Ask::Answering { member } => {
                    if let Ok(Some(statement)) = destroyed.statement(&member).await {
                        destroyed.answered(&member, &statement);
                    }
                    nowhere::Told::Reported { member }
                }
            };
            Ok::<_, Stop>((told, signed))
        }).await?;
        let destroyed = judge(named, from, judged)?;
        Ok(StoreEvidence { signed, destroyed })
    }
}

/// What the answers of all members say of the segment that `named` names.
fn judge(
    named: &Named<'_>, from: u64, judged: std::result::Result<Vec<(Member, String)>, nowhere::Refusal<Member>>,
) -> std::result::Result<Vec<DestroyedStore>, Stop> {
    let undecided = |waits| Stop::Undecided(UndecidedSegment { segment: named.id, from, waits });
    match judged {
        Ok(stated) => Ok(stated.into_iter().map(|(member, statement)| DestroyedStore { member, statement }).collect()),
        Err(nowhere::Refusal::OtherPool) =>
            Err(undecided(UndecidedOn::OtherPool { pool: named.db.pool.name.as_str().to_owned() })),
        Err(nowhere::Refusal::Members { silent, answering }) => Err(undecided(UndecidedOn::Members { silent, answering })),
        Err(nowhere::Refusal::NoMembers) => Err(log_error(Refusal::InvalidBasis).into()),
        Err(nowhere::Refusal::Stray) => Err(log_error(Refusal::Corrupted).into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{HistoryLoss, HistoryLossEvidence};
    use super::asked::split_asked;

    fn member(id: u128) -> Member {
        Member {
            keeper: logkeeper_contract::KeeperId(id),
            zone: logkeeper_contract::Zone::new("z1").unwrap(),
            store: logkeeper_contract::StoreIncarnation(id + 100),
        }
    }

    #[test]
    fn archived_genesis_needs_exact_evidence_for_each_store() {
        use logkeeper_contract::{ClockBounds, DropState, Signer};
        use logkeeper_testkit::TestIdentities;

        let genesis = crate::sealed_frame::tests::test_genesis(&Signer::from_seed(&[1; 32]), Lsn(1));
        let identities = TestIdentities::new();
        let signed = |member: &Member, state| {
            let signer = identities.issue(member.keeper, member.zone.clone());
            SignedDrop::sign(&signer, member.store, genesis.id(), state, 1_000, ClockBounds::DEFAULT).unwrap()
        };
        let [one, two, three] = genesis.members.as_slice() else { panic!("three-member genesis") };
        let prove = |state, member| StoreEvidence {
            signed: vec![signed(one, DropState::Dropped), signed(two, state)],
            destroyed: vec![DestroyedStore { member, statement: "destroyed".to_owned() }],
        }.prove(genesis.clone(), &identities);
        assert!(prove(DropState::Absent, three.clone()).is_none());
        assert!(prove(DropState::Dropped, Member { store: two.store, ..three.clone() }).is_none());
        let proof = prove(DropState::Dropped, three.clone()).unwrap();
        assert_eq!(proof.segment().genesis, genesis);
    }

    #[test]
    fn an_undecided_segment_is_not_lost_and_a_failed_proof_is_an_error() {
        let segment = SegmentId(7);
        let waits = UndecidedOn::Members { silent: vec![member(3)], answering: vec![] };
        assert!(decided(Ok(UnreadableEvidence::StoredNowhere { segment, destroyed: vec![] })).unwrap());
        assert!(!decided(Err(Stop::Undecided(UndecidedSegment { segment, from: 1, waits }))).unwrap());
        assert!(decided(Err(Stop::Failed(log_error(Refusal::Busy)))).is_err());
    }

    /// Two of three members hold nothing and never appear here. What the third does decides.
    fn third_member(answered: Option<bool>, statement: Option<&str>) -> std::result::Result<Vec<(Member, String)>, nowhere::Refusal<Member>> {
        use rtdb_effects::plan::{Next, Plan};

        let members = [member(1), member(2), member(3)];
        let mut next = nowhere::begin(&members);
        loop {
            next = match next {
                Next::Done(end) => return end,
                Next::Ask(nowhere::Ask::Members(_), read) => read.step(nowhere::Told::Owing(
                    answered.into_iter().map(|answered| nowhere::Owes { member: member(3), answered }).collect(),
                )),
                Next::Ask(nowhere::Ask::Statement { member }, read) =>
                    read.step(nowhere::Told::Stated { member, statement: statement.map(str::to_owned) }),
                Next::Ask(nowhere::Ask::Answering { member }, read) => read.step(nowhere::Told::Reported { member }),
            };
        }
    }

    #[test]
    fn a_silent_member_keeps_the_range_until_its_exact_store_is_stated_destroyed() {
        assert_eq!(third_member(Some(false), None), Err(nowhere::Refusal::Members { silent: vec![member(3)], answering: vec![] }));
        assert_eq!(third_member(Some(false), Some("disk shredded")), Ok(vec![(member(3), "disk shredded".to_owned())]));
        assert_eq!(third_member(None, None), Ok(vec![]));
    }

    #[test]
    fn a_member_that_answers_again_outranks_the_statement_that_its_store_is_destroyed() {
        assert_eq!(third_member(Some(true), Some("disk shredded")),
            Err(nowhere::Refusal::Members { silent: vec![], answering: vec![member(3)] }));
    }

    #[test]
    fn without_a_reader_only_the_last_segment_is_asked_about() {
        let ranges = [(1, 4), (6, 12)];
        assert_eq!(split_asked(Asked::Every, &ranges, Some(9)), (ranges.to_vec(), vec![]));
        assert_eq!(split_asked(Asked::LastSegment, &ranges, Some(9)), (vec![(9, 12)], vec![(1, 4), (6, 8)]));
        assert_eq!(split_asked(Asked::LastSegment, &ranges, Some(3)), (vec![(3, 4), (6, 12)], vec![(1, 2)]));
        assert_eq!(split_asked(Asked::LastSegment, &ranges, Some(13)), (vec![], ranges.to_vec()));
        assert_eq!(split_asked(Asked::LastSegment, &ranges, None), (vec![], ranges.to_vec()), "a parked End names no segment");
    }

    #[test]
    fn a_quorum_without_the_segment_a_trim_or_a_checkpoint_proves_nothing_by_itself() {
        let segment = SegmentId(7);
        let undecided = |read| matches!(chain_answer(read), Answer::Undecided);
        assert!(undecided(Ok(HistoryRead::Released(HistoryRelease::BeforeChain { through: Lsn(9) }))));
        assert!(undecided(Ok(HistoryRead::Released(HistoryRelease::Trimmed { through: Lsn(9) }))));
        for evidence in [HistoryLossEvidence::QuorumMissing { segment }, HistoryLossEvidence::Lapsed { segment }] {
            assert!(undecided(Ok(HistoryRead::Lost(HistoryLoss { from: Lsn(1), to: Lsn(9), evidence }))));
        }
        for refusal in [Refusal::Unreachable, Refusal::Busy] {
            assert!(undecided(Err(refusal)));
        }
        assert!(matches!(
            chain_answer(Ok(HistoryRead::Released(HistoryRelease::Dropped { segment, through: Lsn(9) }))),
            Answer::Released,
        ));
    }
}
