use logkeeper_contract::{EndCause, Head, Lsn, Predecessor, ReadResult, Refusal, RootBasis, SegmentHeader, SegmentRef};

use super::DatabaseLog;

pub enum TerminalSegments {
    Unconfirmed,
    Empty,
    Local(Vec<TerminalSegment>),
}

/// One local extent reached from the checked terminal head.
pub struct TerminalSegment {
    segment: SegmentRef,
    end: Lsn,
}

impl TerminalSegment {
    pub fn segment(&self) -> &SegmentRef { &self.segment }
    pub fn end(&self) -> Lsn { self.end }
}

impl DatabaseLog {
    /// Opens the local chain of an ending the disposal caller already recorded as dropped or as a released loss.
    pub async fn terminal_segments(&self, end: Lsn) -> ReadResult<TerminalSegments> {
        let head = match self.head().await {
            Ok(head) => head,
            Err(Refusal::NotFound) => return Ok(TerminalSegments::Unconfirmed),
            Err(error) => return Err(error),
        };
        self.check_head(&head.value)?;
        let Head::End { end: current, basis, cause, .. } = &head.value else {
            return Ok(TerminalSegments::Unconfirmed);
        };
        if *current != end {
            return Ok(TerminalSegments::Unconfirmed);
        }
        let mut segment = match (cause, basis) {
            (EndCause::Terminal { last: Some(last), .. }, _) => Some(SegmentRef::new((**last).clone())),
            (EndCause::Terminal { last: None, .. }, RootBasis::Empty) if end == Lsn(0) => {
                return Ok(TerminalSegments::Empty);
            }
            (EndCause::Terminal { last: None, .. }, RootBasis::Fork { cap, .. }) if *cap == end => {
                return Ok(TerminalSegments::Empty);
            }
            (EndCause::Terminal { last: None, .. } | EndCause::Split { .. }, RootBasis::Checkpoint(checkpoint))
                if checkpoint.db.same_database(&self.db) && checkpoint.through == end =>
            {
                self.describe_terminal_segment(checkpoint.genesis()).await?
            }
            // The lost segment may hold frames past `end`. They were given up with it, and its one key covers them all.
            (EndCause::Lost { .. }, RootBasis::Lost { .. }) => match self.lost_segment(&head).await? {
                Some(lost) => Some(lost),
                None => return Ok(TerminalSegments::Unconfirmed),
            },
            _ => return Ok(TerminalSegments::Unconfirmed),
        };
        let mut through = end;
        let mut local = Vec::new();
        while let Some(current) = segment {
            if !current.consistent() || !current.genesis.well_formed_with_replication(self.verifier.replication())
                || !current.db().same_database(&self.db)
                || through < current.genesis.predecessor_end()
            {
                return Err(Refusal::Corrupted);
            }
            let previous = match &current.genesis.predecessor {
                Predecessor::Segment { id, members, base, end, .. } => {
                    let older = match self.segments.genesis(*id, members).await {
                        Ok(older) if older.id == *id && older.genesis.base == *base && older.members() == members.as_slice() => Some(older),
                        Ok(_) => return Err(Refusal::Corrupted),
                        Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => None,
                        Err(error) => return Err(error),
                    };
                    (older, *end)
                }
                Predecessor::Checkpoint(checkpoint) if checkpoint.db.same_database(&self.db) => {
                    (self.describe_terminal_segment(checkpoint.genesis()).await?, checkpoint.through)
                }
                _ => (None, through),
            };
            local.push(TerminalSegment { segment: current, end: through });
            (segment, through) = previous;
        }
        Ok(TerminalSegments::Local(local))
    }

    async fn describe_terminal_segment(&self, header: &SegmentHeader) -> ReadResult<Option<SegmentRef>> {
        match self.segments.genesis(header.id(), &header.members).await {
            Ok(segment) if segment.genesis.header() == *header => Ok(Some(segment)),
            Ok(_) => Err(Refusal::Corrupted),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }
}
