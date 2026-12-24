//! What an ended log still answers for generations that no stored root or sealed pack certifies.

use logkeeper_contract::{BoxFuture, Checkpoint, DbRef, EndCause, Head, Lsn, Member, Predecessor, Refusal, SegmentGenesis, SegmentId, SegmentRef};
use rtdb_value::error::{Anomaly, Result};

use crate::{
    DatabaseLog, HistoryHolding, HistoryRead, HistoryRelease, SegmentRetirementProbe,
    database_scope::{SegmentKeepers, keeper_release::{Owing, header_issued_ms, predecessor_issued_by_ms}},
    log_error,
    ended::{EndKind, LogEnded},
    lost_end::GivenUp,
};

pub(crate) mod accounting;
mod descent;

/// The observation that proves a range can never be read again. A keeper or key home that does not answer proves nothing,
/// and neither does a quorum of keepers that hold nothing: a silent member can still hold the frames and return.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UnreadableEvidence {
    /// The segment's wrapping key is tombstoned in the key home.
    KeyRetired { segment: SegmentId },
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

/// The inclusive range `[from, through]`, which the named segment held, or could have held where no opened segment says
/// which one did.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UnreadableRange {
    pub from: u64,
    pub through: u64,
    pub evidence: UnreadableEvidence,
}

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

/// Which uncovered positions must be accounted for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Asked {
    /// A living relative can miss an erase in any of them.
    Every,
    /// Nobody else can read the family. Only the last segment is asked about, which the disposal could have certified: an
    /// outage there must not end as a recorded loss.
    LastSegment,
}

/// Every position that was asked for, once each. Only [`DatabaseLog::account_uncovered`] makes one.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct UncoveredHistory {
    unreadable: Vec<UnreadableRange>,
    not_asked: Vec<(u64, u64)>,
    owes_erase: bool,
    last_segment_opens: bool,
}

impl UncoveredHistory {
    pub fn unreadable(&self) -> &[UnreadableRange] { &self.unreadable }

    /// The parts of the given ranges that [`Asked`] left out. Nothing is known about them.
    pub fn not_asked(&self) -> &[(u64, u64)] { &self.not_asked }

    /// Whether an opened generation may hold an erase that was never published. It lies after the last published one, and
    /// the log has a masking record at or after it. An opening does not say which records erase, so a later record that
    /// masks for another reason also counts.
    pub fn owes_erase(&self) -> bool { self.owes_erase }

    /// Whether an asked position of the last segment opened now. Then it was only out of reach when the disposal tried to
    /// certify it, and the next pass can.
    pub fn last_segment_opens(&self) -> bool { self.last_segment_opens }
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

/// The first position of the last segment that `head`, an End, names.
fn last_segment_from(head: &Head) -> Option<u64> {
    match head {
        Head::End { cause: EndCause::Terminal { last: Some(last), .. }, .. } => Some(last.base.0),
        _ => None,
    }
}

/// The part of `ranges` that `asked` needs, and the part that it leaves out, where the last segment starts at `last_from`.
fn split_asked(asked: Asked, ranges: &[(u64, u64)], last_from: Option<u64>) -> (Vec<(u64, u64)>, Vec<(u64, u64)>) {
    let from = match (asked, last_from) {
        (Asked::Every, _) => 0,
        (Asked::LastSegment, Some(from)) => from,
        (Asked::LastSegment, None) => return (Vec::new(), ranges.to_vec()),
    };
    let (mut needed, mut left_out) = (Vec::new(), Vec::new());
    for range in ranges {
        let (asked, rest) = accounting::split(*range, from);
        needed.extend(asked);
        left_out.extend(rest);
    }
    (needed, left_out)
}

/// Why a walk stopped before the end of its ranges.
enum Stop {
    Undecided(UndecidedSegment),
    Failed(Anomaly),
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
    /// A time by which its genesis was issued ([`SegmentKeepers::issued_by_ms`](crate::database_scope::SegmentKeepers)).
    issued_by_ms: u64,
    base: Lsn,
    end: Lsn,
}

/// What one link of the chain leads to.
enum Below {
    Segment { segment: SegmentRef, end: Lsn },
    Lost(LostSegment),
    /// The log's own history starts after this position. An ancestor or an import holds what is below.
    BeforeOwn { through: Lsn },
}

/// A segment proven unreadable for good, through the bounds that the link to it names. It held the chain's only link to
/// the older segments, and says nothing about them.
struct LostSegment {
    id: SegmentId,
    base: Lsn,
    end: Lsn,
    evidence: UnreadableEvidence,
}

/// What holds one position of the log.
enum Extent {
    Segment { segment: SegmentRef, end: Lsn },
    /// Every segment that could hold the position is proven unreadable, one by one.
    Unreadable { through: Lsn, evidence: Vec<UnreadableEvidence> },
    BeforeOwn { through: Lsn },
}

/// What the keepers on record for one segment say about it.
enum Recorded {
    /// It opens and ends here. An empty one ends below its base.
    Opens(SegmentRef, Lsn),
    KeyRetired,
    /// Neither. Only the keepers themselves can prove that it is gone.
    Closed,
}

/// What one read of the chain or of a batch established.
enum Answer<T> {
    Held(T),
    KeyRetired,
    /// Neither held nor retired. Only the keepers themselves can turn this into evidence.
    Undecided,
}

fn chain_answer(read: std::result::Result<HistoryRead<SegmentRef>, Refusal>) -> Answer<SegmentRef> {
    match read {
        Ok(HistoryRead::Held(segment)) => Answer::Held(segment),
        Ok(HistoryRead::Released(HistoryRelease::Dropped { .. })) => Answer::KeyRetired,
        Ok(HistoryRead::Released(_) | HistoryRead::Uncommitted | HistoryRead::Lost(_)) | Err(_) => Answer::Undecided,
    }
}

impl DatabaseLog {
    /// Accounts for the positions of `ranges`, inclusive and ascending, that `asked` names, of the log that `ended`. Each one
    /// is opened now, proven unreadable for good, or below this log's own first segment. An outage, a pending key retirement, a
    /// refusal, a trim or a batch that does not open settles nothing: the answer then names the segment and the members it
    /// waits for. `erased_through` is the version of the last erase the database published.
    pub async fn account_uncovered(
        &self, ended: LogEnded, ranges: &[(u64, u64)], asked: Asked, erased_through: Option<u64>, destroyed: &dyn DestroyedStores,
    ) -> Result<Accounting> {
        match self.walk_uncovered(ended, ranges, asked, erased_through, destroyed).await {
            Ok(history) => Ok(Accounting::Whole(history)),
            Err(Stop::Undecided(segment)) => Ok(Accounting::Undecided(segment)),
            Err(Stop::Failed(error)) => Err(error),
        }
    }

    async fn walk_uncovered(
        &self, ended: LogEnded, ranges: &[(u64, u64)], asked: Asked, erased_through: Option<u64>, destroyed: &dyn DestroyedStores,
    ) -> std::result::Result<UncoveredHistory, Stop> {
        let head = self.head().await.map_err(log_error)?;
        self.check_head(&head.value).map_err(log_error)?;
        if ended.db() != self.database() || ended.kind() != EndKind::Dropped || !matches!(&head.value, Head::End { .. })
            || head.value.recorded() != ended.end()
        {
            return Err(log_error(Refusal::InvalidBasis).into());
        }
        let last_masking = ended.last_masking();
        let mut history = UncoveredHistory::default();
        let last_from = last_segment_from(&head.value);
        let (needed, left_out) = split_asked(asked, ranges, last_from);
        history.not_asked = left_out;
        for (from, last) in needed {
            if from == 0 || from > last || last > ended.end().0 { return Err(log_error(Refusal::InvalidBasis).into()); }
            let mut at = from;
            loop {
                let through = match self.uncovered_extent(&head.value, Lsn(at), destroyed).await? {
                    Extent::BeforeOwn { through } => through.0,
                    Extent::Unreadable { through, evidence } => {
                        let through = through.0.min(last);
                        history.unreadable.extend(evidence.into_iter().map(|evidence| UnreadableRange { from: at, through, evidence }));
                        through
                    }
                    Extent::Segment { segment, end } => {
                        let owes = |at: Lsn, version: u64| accounting::may_owe_erase(at.0, last_masking.0, version, erased_through);
                        let proven = history.unreadable.len();
                        let through = self.account_segment(&segment, end, at, last, owes, destroyed, &mut history).await?;
                        // An unreadable rest that starts at `at` means that nothing of the segment opened.
                        history.last_segment_opens |= last_from == Some(segment.genesis.base.0)
                            && history.unreadable.get(proven).is_none_or(|rest| rest.from > at);
                        through
                    }
                };
                match accounting::walked(at, through, last) {
                    accounting::Walked::Stuck => return Err(log_error(Refusal::Corrupted).into()),
                    accounting::Walked::Whole => break,
                    accounting::Walked::Next(next) => at = next,
                }
            }
        }
        Ok(history)
    }

    /// Opens the batches of one sealed segment from `from` and returns the last position accounted for.
    #[allow(clippy::too_many_arguments)]
    async fn account_segment(
        &self, segment: &SegmentRef, end: Lsn, from: u64, last: u64, owes: impl Fn(Lsn, u64) -> bool,
        destroyed: &dyn DestroyedStores, history: &mut UncoveredHistory,
    ) -> std::result::Result<u64, Stop> {
        let last = last.min(end.0);
        let mut at = from;
        while at <= last {
            let batch = match self.retained_frame_batch(segment, Lsn(at), Some(end)).await {
                Ok(HistoryRead::Held(batch)) => batch,
                read => {
                    let retired = match &read {
                        Ok(HistoryRead::Released(HistoryRelease::Dropped { segment, .. })) => Some(*segment),
                        _ => None,
                    };
                    let evidence = if let Some(segment) = retired {
                        UnreadableEvidence::KeyRetired { segment }
                    } else {
                        let named = Named {
                            db: segment.db(), id: segment.id, members: segment.members(), issued_by_ms: segment.genesis.issued_ms(),
                            base: segment.genesis.base, end,
                        };
                        self.stored_nowhere(&named, at, destroyed).await?
                    };
                    history.unreadable.push(UnreadableRange { from: at, through: last, evidence });
                    return Ok(last);
                }
            };
            let seal = batch.witness().seal.ok_or_else(|| log_error(Refusal::Corrupted))?;
            if batch.witness().genesis != segment.genesis || seal.previous_last.0 >= at || seal.last.0 < at {
                return Err(log_error(Refusal::Corrupted).into());
            }
            for (offset, frame) in batch.frames().iter().enumerate() {
                let position = Lsn(seal.previous_last.0 + 1 + offset as u64);
                frame.verify(batch.witness(), position)?;
                let version = frame.opening.header.coordinates()?.version(position)?;
                history.owes_erase |= position.0 >= at && position.0 <= last && owes(position, version.0);
            }
            let through = seal.last.0.min(last);
            let Some(next) = through.checked_add(1) else { return Ok(through) };
            at = next;
        }
        Ok(last)
    }

    /// Descends from the checked end to what holds `at`. Unlike [`DatabaseLog::segment_holding_from`], it passes through
    /// the log's own checkpoints, because a checkpoint does not say that the frames below it are gone. A lost segment ends
    /// the chain, but not the descent: the older segments on record are asked for themselves.
    async fn uncovered_extent(&self, head: &Head, at: Lsn, destroyed: &dyn DestroyedStores) -> std::result::Result<Extent, Stop> {
        let mut below = match head {
            Head::End { end, cause: EndCause::Terminal { last: Some(last), .. }, .. } =>
                Below::Segment { segment: SegmentRef::new((**last).clone()), end: *end },
            parked => {
                let checkpoint = parked.checkpoint().filter(|checkpoint| checkpoint.db.same_database(&self.db))
                    .ok_or_else(|| log_error(Refusal::InvalidBasis))?;
                self.below_checkpoint(checkpoint, at, destroyed).await?
            }
        };
        let (mut walked, mut above) = (Vec::new(), None::<Lsn>);
        loop {
            let (segment, end) = match below {
                Below::Segment { segment, end } => (segment, end),
                Below::BeforeOwn { through } => return Ok(Extent::BeforeOwn { through }),
                Below::Lost(lost) if at >= lost.base =>
                    return Ok(Extent::Unreadable { through: lost.end, evidence: vec![lost.evidence] }),
                Below::Lost(lost) => {
                    walked.push(lost.id);
                    match self.below_lost(lost, at, &walked, destroyed).await? {
                        Extent::Segment { segment, end } => (segment, end),
                        extent => return Ok(extent),
                    }
                }
            };
            match descent::descend(above.map(|above| above.0), segment.genesis.base.0, end.0, at.0) {
                descent::Descent::Holds => return Ok(Extent::Segment { segment, end }),
                descent::Descent::Broken => return Err(log_error(Refusal::Corrupted).into()),
                descent::Descent::Older => walked.push(segment.id),
            }
            above = Some(segment.genesis.base);
            below = match &segment.genesis.predecessor {
                Predecessor::Segment { id, base, members, end, .. } => {
                    let named = Named {
                        db: segment.db(), id: *id, members: members.as_slice(),
                        issued_by_ms: predecessor_issued_by_ms(&segment.genesis), base: *base, end: *end,
                    };
                    let answer = match self.predecessor_evidence(&segment).await {
                        Ok(HistoryHolding::Segment { segment, .. }) => Answer::Held(segment),
                        // A checkpoint covers the empty predecessor only once its key is tombstoned.
                        Ok(HistoryHolding::Released(HistoryRelease::Dropped { .. } | HistoryRelease::BeforeChain { .. })) =>
                            Answer::KeyRetired,
                        Ok(HistoryHolding::Released(HistoryRelease::Trimmed { .. }) | HistoryHolding::Lost(_)) | Err(_) =>
                            Answer::Undecided,
                    };
                    self.judge(answer, named, at, destroyed).await?
                }
                Predecessor::Checkpoint(checkpoint) if checkpoint.db.same_database(&self.db) =>
                    self.below_checkpoint(checkpoint, at, destroyed).await?,
                _ => Below::BeforeOwn { through: segment.genesis.predecessor_end() },
            };
        }
    }

    /// What holds `at`, which lies below the lost segment. The newest older segment that opens carries the chain on. Above
    /// it, the position is lost only if every other segment on record is itself proven lost: a silent keeper of one of them
    /// may hold it.
    ///
    /// The record names every segment that a head installed, except those the collection ledger took over. It takes one over
    /// only to destroy it, below a published root or after this decision.
    async fn below_lost(
        &self, lost: LostSegment, at: Lsn, walked: &[SegmentId], destroyed: &dyn DestroyedStores,
    ) -> std::result::Result<Extent, Stop> {
        let mut newest: Option<(SegmentRef, Lsn)> = None;
        let mut closed = Vec::new();
        for kept in self.installed_keepers().await.map_err(log_error)? {
            if walked.contains(&kept.segment) { continue; }
            match self.open_recorded(&kept).await? {
                Recorded::Opens(segment, end) => match descent::beside_lost(segment.genesis.base.0, end.0, lost.base.0) {
                    descent::BesideLost::Newer => {}
                    descent::BesideLost::Overlaps => return Err(log_error(Refusal::Corrupted).into()),
                    descent::BesideLost::Older => {
                        if descent::carries_on(newest.as_ref().map(|(_, held)| held.0), end.0) { newest = Some((segment, end)); }
                    }
                },
                Recorded::KeyRetired => closed.push((kept, true)),
                Recorded::Closed => closed.push((kept, false)),
            }
        }
        if let Some((segment, end)) = newest.filter(|(_, end)| at <= *end) {
            return Ok(Extent::Segment { segment, end });
        }
        let through = Lsn(lost.base.0.checked_sub(1).ok_or_else(|| log_error(Refusal::Corrupted))?);
        let mut evidence = Vec::with_capacity(closed.len());
        for (kept, retired) in closed {
            evidence.push(if retired {
                UnreadableEvidence::KeyRetired { segment: kept.segment }
            } else {
                let named = Named {
                    db: &kept.db, id: kept.segment, members: &kept.members, issued_by_ms: kept.issued_by_ms, base: at, end: through,
                };
                self.stored_nowhere(&named, at.0, destroyed).await?
            });
        }
        // The ledger took over whatever else lay here, or it was never this log's own. The lost segment held the only link.
        if evidence.is_empty() { evidence.push(lost.evidence); }
        Ok(Extent::Unreadable { through, evidence })
    }

    /// Opens a segment on record. It has a successor, so a fence recorded its end, and its last seal is there.
    async fn open_recorded(&self, kept: &SegmentKeepers) -> std::result::Result<Recorded, Stop> {
        let segment = match self.segments.genesis(&kept.db, kept.segment, &kept.members).await {
            Ok(segment) if segment.id == kept.segment => segment,
            Ok(_) => return Err(log_error(Refusal::Corrupted).into()),
            Err(Refusal::Punctured) => return Ok(Recorded::KeyRetired),
            Err(_) => return Ok(Recorded::Closed),
        };
        Ok(match self.segments.latest_seal(&segment).await {
            Ok(seal) => {
                let end = seal.map_or_else(|| segment.genesis.predecessor_end(), |seal| seal.last);
                Recorded::Opens(segment, end)
            }
            Err(Refusal::Punctured) => Recorded::KeyRetired,
            Err(_) => Recorded::Closed,
        })
    }

    async fn below_checkpoint(&self, checkpoint: &Checkpoint, at: Lsn, destroyed: &dyn DestroyedStores) -> std::result::Result<Below, Stop> {
        let header = checkpoint.genesis();
        let named = Named {
            db: &header.db, id: header.id(), members: header.members.as_slice(), issued_by_ms: header_issued_ms(header),
            base: header.base, end: checkpoint.through,
        };
        self.judge(chain_answer(self.checkpoint_genesis(checkpoint, at).await), named, at, destroyed).await
    }

    async fn judge(
        &self, answer: Answer<SegmentRef>, named: Named<'_>, at: Lsn, destroyed: &dyn DestroyedStores,
    ) -> std::result::Result<Below, Stop> {
        let evidence = match answer {
            Answer::Held(segment) => return Ok(Below::Segment { segment, end: named.end }),
            Answer::KeyRetired => UnreadableEvidence::KeyRetired { segment: named.id },
            Answer::Undecided => self.stored_nowhere(&named, at.0, destroyed).await?,
        };
        Ok(Below::Lost(LostSegment { id: named.id, base: named.base, end: named.end, evidence }))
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
        if from < header.base { return Err(log_error(Refusal::InvalidBasis)); }
        let named = Named {
            db: &header.db, id: header.id(), members: header.members.as_slice(), issued_by_ms: header_issued_ms(header),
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

    /// Where the segment `id`, which ends at `end`, stands, described by `genesis`, a copy that did not come from a keeper.
    /// `None` unless every keeper of the segment is proven to store nothing of it: until then a keeper can still describe it,
    /// and its records can still be read. The id is the digest of the header, so a copy with another header is refused.
    pub async fn probe_stored_nowhere(
        &self, id: SegmentId, end: Lsn, genesis: SegmentGenesis, destroyed: &dyn DestroyedStores,
    ) -> Result<Option<SegmentRetirementProbe>> {
        let segment = SegmentRef::new(genesis);
        if segment.id != id || !segment.db().same_database(&self.db) { return Err(log_error(Refusal::InvalidBasis)); }
        if !self.segment_stored_nowhere(&segment, end, destroyed).await? { return Ok(None); }
        let db = segment.db().clone();
        self.retirement_after_description(&db, id, Ok(Some(segment))).await.map(Some).map_err(log_error)
    }

    /// Whether every keeper of `segment`, which ends at `end`, is proven to store nothing of it, so no record of it can be read
    /// again. An outage proves nothing.
    pub async fn segment_stored_nowhere(&self, segment: &SegmentRef, end: Lsn, destroyed: &dyn DestroyedStores) -> Result<bool> {
        if !segment.consistent() { return Err(log_error(Refusal::InvalidBasis)); }
        let named = Named {
            db: segment.db(), id: segment.id, members: segment.members(), issued_by_ms: segment.genesis.issued_ms(),
            base: segment.genesis.base, end,
        };
        decided(self.stored_nowhere(&named, segment.genesis.base.0, destroyed).await)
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
            db: &header.db, id: header.id(), members: header.members.as_slice(), issued_by_ms: header_issued_ms(header),
            base: header.base, end,
        });
        for named in [Some(last), replaced].into_iter().flatten() {
            match self.stored_nowhere(&named, named.base.0, destroyed).await {
                Ok(_) => {}
                Err(Stop::Undecided(_)) => return Ok(false),
                Err(Stop::Failed(error)) => return Err(error),
            }
        }
        Ok(true)
    }

    /// Every member answers for itself. A quorum is not enough, because one returning member can serve a sealed segment.
    async fn stored_nowhere(
        &self, named: &Named<'_>, from: u64, destroyed: &dyn DestroyedStores,
    ) -> std::result::Result<UnreadableEvidence, Stop> {
        let undecided = |waits| Stop::Undecided(UndecidedSegment { segment: named.id, from, waits });
        if named.members.is_empty() { return Err(log_error(Refusal::InvalidBasis).into()); }
        let owing = match self.members_not_empty(named.db, named.id, named.members, named.issued_by_ms).await {
            Ok(owing) => owing,
            Err(Refusal::NotInScope) => return Err(undecided(UndecidedOn::OtherPool { pool: named.db.pool.name.as_str().to_owned() })),
            Err(refusal) => return Err(log_error(refusal).into()),
        };
        let mut stated = Vec::with_capacity(owing.len());
        for owing in owing {
            // An answer decides alone, so a record that cannot be read changes nothing.
            let statement = if owing.answered {
                if let Ok(Some(statement)) = destroyed.statement(&owing.member).await {
                    destroyed.answered(&owing.member, &statement);
                }
                None
            } else {
                destroyed.statement(&owing.member).await?
            };
            stated.push((owing, statement));
        }
        settled_members(named.id, stated).map_err(undecided)
    }
}

/// Judges the members of `segment` that did not say themselves that they store nothing of it, each with the operator's
/// statement about its store. A member that answers has a store, whatever a statement says.
fn settled_members(
    segment: SegmentId, owing: Vec<(Owing, Option<String>)>,
) -> std::result::Result<UnreadableEvidence, UndecidedOn> {
    let (mut destroyed, mut silent, mut answering) = (Vec::new(), Vec::new(), Vec::new());
    for (Owing { member, answered }, statement) in owing {
        match accounting::owes(answered, statement) {
            accounting::Owes::Answering => answering.push(member),
            accounting::Owes::Destroyed(statement) => destroyed.push(DestroyedStore { member, statement }),
            accounting::Owes::Silent => silent.push(member),
        }
    }
    if silent.is_empty() && answering.is_empty() {
        Ok(UnreadableEvidence::StoredNowhere { segment, destroyed })
    } else {
        Err(UndecidedOn::Members { silent, answering })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{HistoryLoss, HistoryLossEvidence};

    fn member(id: u128) -> Member {
        Member {
            keeper: logkeeper_contract::KeeperId(id),
            zone: logkeeper_contract::Zone::new("z1").unwrap(),
            store: logkeeper_contract::StoreIncarnation(id + 100),
        }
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
    #[test]
    fn a_silent_member_keeps_the_range_until_its_exact_store_is_stated_destroyed() {
        let segment = SegmentId(7);
        let owing = |answered, statement: Option<&str>| {
            settled_members(segment, vec![(Owing { member: member(3), answered }, statement.map(str::to_owned))])
        };
        assert_eq!(owing(false, None), Err(UndecidedOn::Members { silent: vec![member(3)], answering: vec![] }));
        assert_eq!(owing(false, Some("disk shredded")), Ok(UnreadableEvidence::StoredNowhere {
            segment, destroyed: vec![DestroyedStore { member: member(3), statement: "disk shredded".into() }],
        }));
        assert_eq!(settled_members(segment, Vec::new()),
            Ok(UnreadableEvidence::StoredNowhere { segment, destroyed: Vec::new() }));
    }

    #[test]
    fn a_member_that_answers_again_outranks_the_statement_that_its_store_is_destroyed() {
        assert_eq!(
            settled_members(SegmentId(7), vec![(Owing { member: member(3), answered: true }, Some("disk shredded".into()))]),
            Err(UndecidedOn::Members { silent: vec![], answering: vec![member(3)] }),
        );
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
            Answer::KeyRetired,
        ));
    }
}
