use logkeeper_contract::{Digest32, EndCause, Head, Lsn, ReadResult, Record, Refusal, SegmentReads, Versioned, WriteResult, plain_root};

use crate::{DatabaseLog, head_annex::HeadAnnex};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RowDeadlineRoots {
    pub slots: Option<Digest32>,
    pub fired: Option<Digest32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RowDeadlineAppend {
    at: Lsn,
    commitment: Digest32,
    next: RowDeadlineRoots,
}

impl RowDeadlineAppend {
    pub fn new(at: Lsn, commitment: Digest32, next: RowDeadlineRoots) -> Option<Self> {
        (at != Lsn(0) && commitment != [0; 32]).then_some(Self { at, commitment, next })
    }

    pub fn at(self) -> Lsn { self.at }

    /// Binds the resulting roots to the whole atomic keeper append.
    pub fn for_group(records: &[(Lsn, Record)], next: RowDeadlineRoots) -> Option<Self> {
        let &(last, _) = records.last()?;
        let commitment = match records {
            [(_, record)] => record.plain_commit,
            _ => {
                plain_root(records.first()?.0, records.iter().map(|(_, record)| record.plain_commit))?
            }
        };
        Self::new(last, commitment, next)
    }

    pub fn commitment(self) -> Digest32 { self.commitment }

    pub fn next(self) -> RowDeadlineRoots { self.next }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowDeadlineHead {
    Open(RowDeadlineRoots),
    Moving(RowDeadlineRoots),
    Frozen { through: Lsn, fired: Option<Digest32> },
    Gone,
}

impl RowDeadlineHead {
    pub fn from_head(head: &Versioned<Head>) -> Result<Self, Refusal> {
        let annex = HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted)?;
        if annex.row_deadline_append.is_some() { return Err(Refusal::Busy); }
        Ok(Self::at_head(&head.value, annex.row_deadlines))
    }

    fn at_head(head: &Head, roots: RowDeadlineRoots) -> Self {
        match head {
            Head::End { end, cause: EndCause::Terminal { .. } | EndCause::Split { .. }, .. } =>
                Self::Frozen { through: *end, fired: roots.fired },
            Head::End { cause: EndCause::Moved { .. }, .. } => Self::Moving(roots),
            Head::End { .. } => Self::Gone,
            Head::Hot { .. } | Head::Cold(_) => Self::Open(roots),
        }
    }
}

impl DatabaseLog {
    /// Commits already durable index roots. The exact head version fences publication against terminal seals.
    pub async fn compare_row_deadline_roots(
        &self, observed: Versioned<Head>, next: RowDeadlineRoots,
    ) -> WriteResult<Versioned<Head>> {
        self.check_head(&observed.value)?;
        if matches!(observed.value, Head::End { .. }) {
            return Err(Refusal::Ended { current: Box::new(observed) }.into());
        }
        let mut annex = HeadAnnex::decode(&observed.annex).ok_or(Refusal::Corrupted)?;
        if annex.row_deadline_append.is_some() { return Err(Refusal::Busy.into()); }
        annex.row_deadlines = next;
        self.heads.set_annex(&self.db, observed.version, annex.encode()).await
    }

    /// Commits the row-deadline firing into the head annex via the same head CAS.
    pub async fn publish_row_deadline_fire(
        &self, observed: Versioned<Head>, next: RowDeadlineRoots,
    ) -> WriteResult<Versioned<Head>> {
        if matches!(observed.value, Head::End { .. }) {
            return Err(Refusal::Ended { current: Box::new(observed) }.into());
        }
        let current = HeadAnnex::decode(&observed.annex).ok_or(Refusal::Corrupted)?.row_deadlines;
        if next.fired.is_none() || next.fired == current.fired || next.slots == current.slots {
            return Err(Refusal::InvalidBasis.into());
        }
        self.compare_row_deadline_roots(observed, next).await
    }

    /// Reserves the exact atomic group that decides the row-deadline transitions before sending it to the keepers.
    pub async fn reserve_row_deadline_append(
        &self, observed: Versioned<Head>, append: RowDeadlineAppend,
    ) -> WriteResult<Versioned<Head>> {
        self.check_head(&observed.value)?;
        match &observed.value {
            Head::End { .. } => return Err(Refusal::Ended { current: Box::new(observed) }.into()),
            Head::Cold(_) => return Err(Refusal::NotWriter.into()),
            Head::Hot { genesis, .. } if append.at < genesis.base => return Err(Refusal::InvalidBasis.into()),
            Head::Hot { .. } => {}
        }
        let mut annex = HeadAnnex::decode(&observed.annex).ok_or(Refusal::Corrupted)?;
        if annex.row_deadline_append == Some(append) { return Ok(observed); }
        if annex.row_deadline_append.is_some() { return Err(Refusal::Busy.into()); }
        annex.row_deadline_append = Some(append);
        self.heads.set_annex(&self.db, observed.version, annex.encode()).await
    }

    pub async fn cancel_unwritten_row_deadline_append(&self, observed: Versioned<Head>, append: RowDeadlineAppend) -> WriteResult<Versioned<Head>> {
        let mut annex = HeadAnnex::decode(&observed.annex).ok_or(Refusal::Corrupted)?;
        if annex.row_deadline_append != Some(append) || !matches!(observed.value, Head::Hot { .. }) {
            return Err(Refusal::InvalidBasis.into());
        }
        annex.row_deadline_append = None;
        self.heads.set_annex(&self.db, observed.version, annex.encode()).await
    }

    /// Selects the index roots from the exact append. A sealed head can resolve its frozen index without a new CAS.
    pub async fn read_row_deadline_head(&self, observed: &Versioned<Head>) -> ReadResult<RowDeadlineHead> {
        self.check_head(&observed.value)?;
        let annex = HeadAnnex::decode(&observed.annex).ok_or(Refusal::Corrupted)?;
        let roots = self.decided_row_deadline_roots(&observed.value, &annex).await?;
        Ok(RowDeadlineHead::at_head(&observed.value, roots))
    }

    /// Historical slot evidence for a fork, including at a retained terminal cut.
    pub async fn retained_deadline_slots(&self, observed: &Versioned<Head>) -> ReadResult<Option<Digest32>> {
        self.check_head(&observed.value)?;
        let annex = HeadAnnex::decode(&observed.annex).ok_or(Refusal::Corrupted)?;
        if let Some(slots) = annex.retained_deadline_slots {
            return Ok(Some(slots));
        }
        Ok(self.decided_row_deadline_roots(&observed.value, &annex).await?.slots)
    }

    pub async fn settle_row_deadline_append(&self, observed: Versioned<Head>) -> WriteResult<Versioned<Head>> {
        self.check_head(&observed.value)?;
        if matches!(observed.value, Head::End { .. }) {
            return Err(Refusal::Ended { current: Box::new(observed) }.into());
        }
        let mut annex = HeadAnnex::decode(&observed.annex).ok_or(Refusal::Corrupted)?;
        if annex.row_deadline_append.is_none() { return Ok(observed); }
        annex.row_deadlines = self.decided_row_deadline_roots(&observed.value, &annex).await?;
        annex.row_deadline_append = None;
        self.heads.set_annex(&self.db, observed.version, annex.encode()).await
    }

    async fn decided_row_deadline_roots(&self, head: &Head, annex: &HeadAnnex) -> ReadResult<RowDeadlineRoots> {
        let through = match head {
            Head::Cold(_) | Head::End { .. } => Some(head.recorded()),
            Head::Hot { .. } => None,
        };
        decided_row_deadline_roots(self.segments.as_ref(), head, through, annex).await
    }
}

pub(crate) fn terminal_end(head: &Head) -> Option<Lsn> {
    match head {
        Head::End { end, cause: EndCause::Terminal { .. } | EndCause::Split { .. }, .. } => Some(*end),
        _ => None,
    }
}

pub(crate) async fn decided_row_deadline_roots(
    segments: &dyn SegmentReads, head: &Head, through: Option<Lsn>, annex: &HeadAnnex,
) -> ReadResult<RowDeadlineRoots> {
    let Some(append) = annex.row_deadline_append else { return Ok(annex.row_deadlines) };
    if through.is_some_and(|end| end < append.at) {
        return Ok(annex.row_deadlines);
    }
    let segment = crate::database_scope::segment_holding_from(segments, head, append.at).await?.ok_or(Refusal::Busy)?;
    let batch = segments.plain_batch(&segment, append.at).await?;
    let path = batch.path(append.at).ok_or(Refusal::Corrupted)?;
    let index = usize::try_from(path.index).map_err(|_| Refusal::Corrupted)?;
    let commit = batch.commits.get(index).ok_or(Refusal::Corrupted)?;
    if !batch.seal.verifies_plain_commitment(&segment.genesis.header(), append.at, commit, &path) {
        return Err(Refusal::Corrupted);
    }
    let commitment = if batch.commits.len() == 1 { *commit } else { batch.seal.plain_root };
    Ok(if batch.seal.last == append.at && commitment == append.commitment { append.next } else { annex.row_deadlines })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_history::row_deadline::valid_role;

    #[test]
    fn deadline_role_is_bounded_ascii() {
        assert!(valid_role("Refresh_9-next"));
        assert!(valid_role(&"a".repeat(64)));
        assert!(!valid_role(&"a".repeat(65)));
        for invalid in ["", "réfresh", "a/b", "a b"] {
            assert!(!valid_role(invalid));
        }
    }
}
