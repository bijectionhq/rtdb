#[path = "terminal_segments_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal_segments_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod terminal_segments_w41_step;

use logkeeper_contract::{
    DurablePoint, EndCause, EndedKeys, Head, LogRef, Lsn, Member, Predecessor, ReadResult, Refusal, SegmentHeader, SegmentId, SegmentRef,
};

use crate::{log_address, settled_children::SettledChildren};

use super::{
    DatabaseLog, SegmentKeepers, HistoryGivenUp, release_step,
};

pub enum TerminalSegments {
    Unconfirmed,
    Local { segments: Vec<TerminalSegment>, ended: EndedLog },
}

/// Proof that the host gave up the database's history, that its public head was a checked final `End` at the recorded
/// position, and that no successor of that end still reads the log, or that a log which an ended node kept for itself has ended. [`DatabaseLog::terminal_segments`] makes the first
/// and [`DatabaseLog::ended_own_log`] the second.
pub struct EndedLog {
    pub(super) keys: EndedKeys,
}

impl EndedLog {
    pub(super) fn log_ref(&self) -> &LogRef { self.keys.log_ref() }
}

/// Whether a keeper set leaves a segment undescribed. Silence counts, and it is never evidence that the segment was
/// dropped: an ended log's keys are deleted by name, and a live log only reports the gap.
pub(super) fn undescribed(refusal: &Refusal) -> bool {
    terminal_segments_step::no_description(
        matches!(refusal, Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }),
        matches!(refusal, Refusal::Lapsed | Refusal::Unreachable),
    )
}

/// One local extent reached from the checked terminal head.
pub struct TerminalSegment {
    link: LocalLink,
    end: Lsn,
}

/// How the checked chain names a segment of this database.
enum LocalLink {
    Opened(SegmentRef),
    /// No keeper answers for its genesis. Its checked successor still names the segment and its members, which is all that
    /// deleting its key and asking its keepers to drop it take. What came before it is unknown.
    Named { log_ref: LogRef, id: SegmentId, members: Vec<Member>, base: Lsn, issued_by_ms: u64 },
}

impl TerminalSegment {
    pub(super) fn log_ref(&self) -> &LogRef {
        match &self.link { LocalLink::Opened(segment) => segment.log_ref(), LocalLink::Named { log_ref, .. } => log_ref }
    }

    fn evidence(&self) -> terminal_segments_step::Evidence<&SegmentRef> {
        match &self.link {
            LocalLink::Opened(segment) => terminal_segments_step::observed(segment, segment.id.0, segment.genesis.base.0),
            LocalLink::Named { id, base, .. } => terminal_segments_step::named(id.0, base.0),
        }
    }

    pub fn id(&self) -> SegmentId { SegmentId(terminal_segments_step::identity(self.evidence())) }

    pub fn base(&self) -> Lsn { Lsn(terminal_segments_step::start(self.evidence())) }

    pub fn end(&self) -> Lsn { self.end }

    /// The segment, when a keeper still answered for its genesis.
    pub fn opened(&self) -> Option<&SegmentRef> {
        terminal_segments_step::genesis(self.evidence())
    }

    /// The segment and the keepers that may store its bytes.
    pub fn keepers(&self) -> ReadResult<SegmentKeepers> {
        match &self.link {
            LocalLink::Opened(segment) => SegmentKeepers::of(segment),
            LocalLink::Named { log_ref, id, members, issued_by_ms, .. } =>
                SegmentKeepers::named(log_ref, *id, members, *issued_by_ms),
        }
    }
}

enum TerminalStart {
    Unconfirmed,
    Confirmed(Option<LocalLink>),
}

impl DatabaseLog {
    /// Opens the local chain of the ending that `given_up` records. Refuses [`Refusal::InvalidBasis`] where `children` was judged
    /// on another database or another head.
    pub async fn terminal_segments(&self, given_up: &HistoryGivenUp, children: &SettledChildren) -> ReadResult<TerminalSegments> {
        if given_up.db() != self.database() {
            return Err(Refusal::InvalidBasis);
        }
        self.require_public_head()?;
        let end = given_up.end();
        let read = self.head().await;
        let absent = matches!(read, Err(Refusal::NotFound));
        let Some(head) = terminal_segments_w41_step::shown_head(read, absent)? else { return Ok(TerminalSegments::Unconfirmed) };
        self.check_head(&head.value)?;
        let Head::Ended { cut, cause } = &head.value else { return Ok(TerminalSegments::Unconfirmed) };
        if !children.settles(self.database(), &head) { return Err(Refusal::InvalidBasis); }
        let TerminalStart::Confirmed(segment) = self.newest_terminal_link(&head, cause, end, cut.through).await? else {
            return Ok(TerminalSegments::Unconfirmed);
        };
        let local = self.walk_terminal_links(segment, end).await?;
        Ok(TerminalSegments::Local { segments: local, ended: self.admit_ended().await? })
    }

    fn terminal_start(&self, cause: &EndCause, end: Lsn, through: Lsn) -> release_step::Newest {
        let ended = match cause {
            EndCause::Closed { last: Some(_), .. } => release_step::Ended::Opened,
            EndCause::Closed { last: None, .. } => release_step::Ended::Parked,
            EndCause::Lost { .. } => release_step::Ended::Lost,
        };
        let rests = match cause {
            EndCause::Closed { proof: DurablePoint::Empty, .. } => release_step::Rests::Nothing,
            EndCause::Closed { proof: DurablePoint::Checkpoint(checkpoint), .. } => release_step::Rests::Checkpoint {
                own: log_address::names(&checkpoint.log_ref, &self.db), through: checkpoint.through.0,
            },
            EndCause::Lost { .. } => release_step::Rests::Lost,
        };
        release_step::newest(ended, rests, end.0, through.0)
    }

    async fn newest_terminal_link(
        &self, head: &logkeeper_contract::Versioned<Head>, cause: &EndCause, end: Lsn, through: Lsn,
    ) -> ReadResult<TerminalStart> {
        let segment = match (self.terminal_start(cause, end, through), cause) {
            (release_step::Newest::Last, EndCause::Closed { last: Some(last), .. }) =>
                Some(LocalLink::Opened(SegmentRef::new((**last).clone()))),
            // The chain has no segment of its own, but the database can still have keys: a restore of the parked birth that was
            // cancelled, given up or ended with the database installed a segment that no public head ever named.
            (release_step::Newest::Never, _) => None,
            (release_step::Newest::OfCheckpoint, EndCause::Closed { proof: DurablePoint::Checkpoint(checkpoint), .. }) =>
                Some(self.describe_terminal_segment(checkpoint.genesis()).await?),
            // The lost segment may hold frames past `end`. They were given up with it, and its one key covers them all.
            (release_step::Newest::OfLoss, _) => match self.lost_segment(head).await? {
                Some(lost) => Some(LocalLink::Opened(lost)),
                None => return Ok(TerminalStart::Unconfirmed),
            },
            (release_step::Newest::Unconfirmed | release_step::Newest::Last | release_step::Newest::OfCheckpoint, _) =>
                return Ok(TerminalStart::Unconfirmed),
        };
        Ok(TerminalStart::Confirmed(segment))
    }

    async fn walk_terminal_links(&self, mut segment: Option<LocalLink>, end: Lsn) -> ReadResult<Vec<TerminalSegment>> {
        // One log has one replication policy, so only the newest segment can tell that another one wrote this log.
        if let Some(LocalLink::Opened(newest)) = &segment { self.verifier.now().replication().refuse_other(newest.members())?; }
        let mut through = end;
        let mut local = Vec::new();
        while let Some(link) = segment {
            let current = match link {
                LocalLink::Opened(current) => current,
                LocalLink::Named { log_ref, id, members, base, issued_by_ms } => {
                    if !release_step::ends_after_base(base.0, through.0) { return Err(Refusal::Corrupted); }
                    local.push(TerminalSegment { link: LocalLink::Named { log_ref, id, members, base, issued_by_ms }, end: through });
                    break;
                }
            };
            let previous = self.terminal_predecessor(&current, through).await?;
            local.push(TerminalSegment { link: LocalLink::Opened(current), end: through });
            (segment, through) = previous;
        }
        Ok(local)
    }

    async fn terminal_predecessor(&self, current: &SegmentRef, through: Lsn) -> ReadResult<(Option<LocalLink>, Lsn)> {
        if !current.consistent() || !current.genesis.well_formed_with_replication(self.verifier.now().replication())
            || !release_step::local_extent(log_address::names(current.log_ref(), &self.db), current.genesis.predecessor_end().0, through.0)
        {
            return Err(Refusal::Corrupted);
        }
        self.read_terminal_predecessor(current, through).await
    }

    async fn read_terminal_predecessor(&self, current: &SegmentRef, through: Lsn) -> ReadResult<(Option<LocalLink>, Lsn)> {
        let previous = match &current.genesis.predecessor {
            Predecessor::Segment { id, members, base, end, header, .. } => {
                let older = match self.segments().genesis(current.log_ref(), *id, members).await {
                    Ok(older) => LocalLink::Opened(release_step::predecessor(
                        id.0, base.0, older.id.0, older.genesis.base.0, older.members() == members.as_slice(), older,
                    ).ok_or(Refusal::Corrupted)?),
                    Err(error) => {
                        let missing = undescribed(&error);
                        terminal_segments_step::fallback(error, missing)?;
                        LocalLink::Named {
                            log_ref: current.log_ref().clone(), id: *id, members: members.clone(), base: *base,
                            issued_by_ms: header.issued_ms(),
                        }
                    }
                };
                (Some(older), *end)
            }
            Predecessor::Checkpoint(checkpoint) if log_address::names(&checkpoint.log_ref, &self.db) => {
                (Some(self.describe_terminal_segment(checkpoint.genesis()).await?), checkpoint.through)
            }
            _ => (None, through),
        };
        Ok(previous)
    }

    /// For a log whose segments nothing needs once its public head is a final `End` ([`Self::ended_own_log`]).
    pub(crate) async fn admit_ended(&self) -> ReadResult<EndedLog> {
        self.require_public_head()?;
        let keys = logkeeper_contract::admit_ended_keys(
            self.head_reads().as_ref(), &self.log_ref(), self.verifier.as_ref(),
        ).await?;
        Ok(EndedLog { keys })
    }

    async fn describe_terminal_segment(&self, header: &SegmentHeader) -> ReadResult<LocalLink> {
        match self.segments().genesis(&header.log_ref, header.id(), &header.members).await {
            Ok(segment) => {
                let matches = segment.genesis.header() == *header;
                terminal_segments_step::checked(segment, matches).map(LocalLink::Opened).ok_or(Refusal::Corrupted)
            }
            Err(error) => {
                let missing = undescribed(&error);
                terminal_segments_step::fallback(error, missing)?;
                Ok(LocalLink::Named {
                    log_ref: header.log_ref.clone(), id: header.id(), members: header.members.clone(), base: header.base,
                    issued_by_ms: header.issued_ms(),
                })
            }
        }
    }
}
