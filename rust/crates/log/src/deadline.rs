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
    Frozen { through: Lsn, fired: Option<Digest32> },
    Gone,
}

impl RowDeadlineHead {
    pub fn from_head(head: &Versioned<Head>) -> Result<Self, Refusal> {
        let annex = HeadAnnex::decode(&head.annex).ok_or(Refusal::Corrupted)?;
        if annex.has_pending_row_deadline_append() { return Err(Refusal::Busy); }
        Ok(Self::at_head(&head.value, annex.row_deadlines))
    }

    fn at_head(head: &Head, roots: RowDeadlineRoots) -> Self {
        match head {
            Head::End { end, cause: EndCause::Terminal { .. } | EndCause::Split { .. }, .. } =>
                Self::Frozen { through: *end, fired: roots.fired },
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
        self.require_not_moving(&observed).await?;
        if matches!(observed.value, Head::End { .. }) {
            return Err(Refusal::Ended { current: Box::new(observed) }.into());
        }
        let mut annex = self.read_annex(&observed).await?;
        if annex.row_deadline_append.is_some() { return Err(Refusal::Busy.into()); }
        annex.row_deadlines = next;
        self.update_annex(&observed, annex).await
    }

    /// Commits the row-deadline firing into the head annex via the same head CAS.
    pub async fn publish_row_deadline_fire(
        &self, observed: Versioned<Head>, next: RowDeadlineRoots,
    ) -> WriteResult<Versioned<Head>> {
        self.require_not_moving(&observed).await?;
        if matches!(observed.value, Head::End { .. }) {
            return Err(Refusal::Ended { current: Box::new(observed) }.into());
        }
        let current = self.read_annex(&observed).await?.row_deadlines;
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
        let mut annex = self.read_annex(&observed).await?;
        if annex.row_deadline_append == Some(append) { return Ok(observed); }
        if annex.row_deadline_append.is_some() { return Err(Refusal::Busy.into()); }
        annex.row_deadline_append = Some(append);
        self.update_annex(&observed, annex).await
    }

    pub async fn cancel_unwritten_row_deadline_append(&self, observed: Versioned<Head>, append: RowDeadlineAppend) -> WriteResult<Versioned<Head>> {
        let mut annex = self.read_annex(&observed).await?;
        if annex.row_deadline_append != Some(append) || !matches!(observed.value, Head::Hot { .. }) {
            return Err(Refusal::InvalidBasis.into());
        }
        annex.row_deadline_append = None;
        self.update_annex(&observed, annex).await
    }

    /// Selects the index roots from the exact append. A sealed head can resolve its frozen index without a new CAS.
    pub async fn read_row_deadline_head(&self, observed: &Versioned<Head>) -> ReadResult<RowDeadlineHead> {
        self.check_head(&observed.value)?;
        let annex = self.read_annex(observed).await?;
        let roots = self.decided_row_deadline_roots(&observed.value, &annex).await?;
        Ok(RowDeadlineHead::at_head(&observed.value, roots))
    }

    /// Historical slot evidence for a fork, including at a retained terminal cut.
    pub async fn retained_deadline_slots(&self, observed: &Versioned<Head>) -> ReadResult<Option<Digest32>> {
        self.check_head(&observed.value)?;
        let annex = self.read_annex(observed).await?;
        if let Some(slots) = annex.retained_deadline_slots {
            return Ok(Some(slots));
        }
        Ok(self.decided_row_deadline_roots(&observed.value, &annex).await?.slots)
    }

    pub async fn settle_row_deadline_append(&self, observed: Versioned<Head>) -> WriteResult<Versioned<Head>> {
        self.settle_row_deadline_reservation(observed, None).await
    }

    /// Settles the writer's acknowledged reservation even if its commit beacon is still in flight.
    pub async fn settle_acknowledged_row_deadline_append(
        &self, observed: Versioned<Head>, append: RowDeadlineAppend,
    ) -> WriteResult<Versioned<Head>> {
        self.settle_row_deadline_reservation(observed, Some(append)).await
    }

    async fn settle_row_deadline_reservation(
        &self, observed: Versioned<Head>, acknowledged: Option<RowDeadlineAppend>,
    ) -> WriteResult<Versioned<Head>> {
        self.check_head(&observed.value)?;
        self.require_not_moving(&observed).await?;
        if matches!(observed.value, Head::End { .. }) {
            return Err(Refusal::Ended { current: Box::new(observed) }.into());
        }
        let mut annex = self.read_annex(&observed).await?;
        let Some(reserved) = annex.row_deadline_append else { return Ok(observed) };
        let mut backoff = crate::retry::Backoff::new();
        annex.row_deadlines = loop {
            match self.decided_row_deadline_roots(&observed.value, &annex).await {
                Err(Refusal::NotFound) if acknowledged == Some(reserved) && backoff.pause().await => {}
                roots => break roots?,
            }
        };
        annex.row_deadline_append = None;
        self.update_annex(&observed, annex).await
    }

    async fn decided_row_deadline_roots(&self, head: &Head, annex: &HeadAnnex) -> ReadResult<RowDeadlineRoots> {
        let through = match head {
            Head::Cold(_) | Head::End { .. } => Some(head.recorded()),
            Head::Hot { .. } => None,
        };
        decided_row_deadline_roots(
            self.segments.as_ref(), Some(self.segment_keys.as_ref()), &self.db, head, through, annex, self.verifier.replication(),
        ).await
    }
}

pub(crate) async fn decided_row_deadline_roots(
    segments: &dyn SegmentReads, segment_keys: Option<&dyn logkeeper_contract::SegmentKeys>, db: &logkeeper_contract::DbRef,
    head: &Head, through: Option<Lsn>, annex: &HeadAnnex, replication: logkeeper_contract::Replication,
) -> ReadResult<RowDeadlineRoots> {
    let Some(append) = annex.row_deadline_append else { return Ok(annex.row_deadlines) };
    if through.is_some_and(|end| end < append.at) {
        return Ok(annex.row_deadlines);
    }
    let (segment, segment_end) = match crate::database_scope::resolve_history_holding(segments, segment_keys, db, head, append.at).await? {
        crate::HistoryHolding::Segment { segment, end } => (segment, end),
        crate::HistoryHolding::Released(_) => return Err(Refusal::Busy),
        crate::HistoryHolding::Lost(loss) => return Err(loss.into_refusal()),
    };
    let batch = match segments.plain_batch(&segment, append.at).await {
        Ok(batch) => batch,
        Err(refusal) => match crate::database_scope::classify_segment_read_refusal_with_keys::<logkeeper_contract::PlainBatch>(
            segments, segment_keys, db, &segment, append.at, segment_end, refusal,
        ).await? {
            crate::HistoryRead::Held(batch) => batch,
            crate::HistoryRead::Uncommitted => return Err(Refusal::NotFound),
            crate::HistoryRead::Released(_) => return Err(Refusal::Busy),
            crate::HistoryRead::Lost(loss) => return Err(loss.into_refusal()),
        },
    };
    let path = batch.path(append.at).ok_or(Refusal::Corrupted)?;
    let index = usize::try_from(path.index).map_err(|_| Refusal::Corrupted)?;
    let commit = batch.commits.get(index).ok_or(Refusal::Corrupted)?;
    if !batch.seal.verifies_plain_commitment_with_replication(&segment.genesis.header(), append.at, commit, &path, replication) {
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

    #[tokio::test]
    async fn decided_row_deadline_roots_fails_closed_without_key_service_and_surfaces_history_lost() {
        use std::sync::Arc;
        use std::time::Duration;
        use bytes::Bytes;
        use logkeeper_contract::{
            Birth, CellId, Next, NodeId, NoRoots, Replication, Scope, SealEnvelope, Sealed,
            SegmentKeys as _, WriteError, Writer as _,
        };
        use logkeeper_testkit::{FaultLog, LogCall, MemoryLog, MemorySegmentKeys};
        use crate::{CellLimits, PoolLog};

        let db = uuid::Uuid::from_u128(905);
        let world = MemoryLog::world(Duration::from_millis(50));
        let verifier = world.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).identities();
        let keys = world.lock().unwrap().segment_keys();
        let scope = Scope { cell: CellId::new("test").unwrap(), pool: logkeeper_testkit::test_pool("pool") };
        let inner = MemoryLog::handle(
            &world, [1; 32], NodeId(1), scope.cell.clone(), scope.pool.clone(), Arc::new(NoRoots),
        );
        let faults = Arc::new(FaultLog::new(inner));
        let db_log = PoolLog::over(
            Arc::clone(&faults), Arc::clone(&keys), verifier, CellLimits::TEST_DEFAULT, scope,
        ).database(db);

        let cold = db_log.heads.birth(
            &db_log.db, Birth::empty(db_log.db.db, Bytes::from_static(b"root0")),
        ).await.unwrap();
        let Sealed::Hot { head: first, writer: w1 } = db_log.heads.seal(
            SealEnvelope::new(&db_log.db, cold.version, Next::Hot { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };
        let s1 = first.value.segment().unwrap();
        w1.send(Lsn(1), vec![Record::plain(Bytes::from_static(b"r1"), [7; 32])])
            .unwrap().await.unwrap();
        let Sealed::Hot { head: second, writer: _w2 } = db_log.heads.seal(
            SealEnvelope::new(&db_log.db, first.version, Next::Hot { checkpoint: None, last_allowed: None }),
        ).await.unwrap() else { unreachable!() };

        let mut annex = HeadAnnex::default();
        annex.row_deadline_append = RowDeadlineAppend::new(
            Lsn(1),
            [7; 32],
            RowDeadlineRoots { slots: Some([1; 32]), fired: None },
        );

        // 1. Absent key service (`None`) on Punctured predecessor fails closed with `Unreachable` (never `Busy`).
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Punctured));
        assert_eq!(
            decided_row_deadline_roots(
                faults.as_ref(), None, &db_log.db, &second.value, None, &annex, Replication::Standard,
            ).await,
            Err(Refusal::Unreachable)
        );

        // 2. Quorum-missing predecessor returns `JudgeRefused("rtdb/history-lost")`, NEVER `Refusal::NotFound`.
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::NotFound));
        let lost = decided_row_deadline_roots(
            faults.as_ref(), Some(keys.as_ref()), &db_log.db, &second.value, None, &annex, Replication::Standard,
        ).await.unwrap_err();
        assert_eq!(crate::log_error(lost.clone()).code, crate::errors::HISTORY_LOST);
        assert_eq!(crate::log_anomaly(lost).code, crate::errors::HISTORY_LOST);

        // 3. Punctured predecessor with still-live key -> `HISTORY_LOST` (`UncoveredTombstone`).
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Punctured));
        let uncovered = decided_row_deadline_roots(
            faults.as_ref(), Some(keys.as_ref()), &db_log.db, &second.value, None, &annex, Replication::Standard,
        ).await.unwrap_err();
        assert_eq!(crate::log_error(uncovered).code, crate::errors::HISTORY_LOST);

        // 4. Punctured predecessor with absent key -> `HISTORY_LOST` (`AbsentSegmentKey`).
        let empty_keys = MemorySegmentKeys::for_domain(logkeeper_testkit::test_domain());
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Punctured));
        let absent = decided_row_deadline_roots(
            faults.as_ref(), Some(&empty_keys), &db_log.db, &second.value, None, &annex, Replication::Standard,
        ).await.unwrap_err();
        assert_eq!(crate::log_error(absent).code, crate::errors::HISTORY_LOST);

        // 5. One-region partial tombstone (`Unsettled`) -> `Refusal::Busy` (retryable, neither lost nor dropped).
        keys.mark_unsettled_retirement(&db_log.db, s1.id);
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Punctured));
        assert_eq!(
            decided_row_deadline_roots(
                faults.as_ref(), Some(keys.as_ref()), &db_log.db, &second.value, None, &annex, Replication::Standard,
            ).await,
            Err(Refusal::Busy)
        );

        // 6. Positively retired key (`Tombstoned`) -> `Refusal::Busy` (`Released::Dropped`).
        keys.delete(&db_log.db, s1.id).await.unwrap();
        faults.inject(LogCall::Predecessor, WriteError::Definite(Refusal::Punctured));
        assert_eq!(
            decided_row_deadline_roots(
                faults.as_ref(), Some(keys.as_ref()), &db_log.db, &second.value, None, &annex, Replication::Standard,
            ).await,
            Err(Refusal::Busy)
        );

        // 7. Uncommitted position on active Hot segment (`at > query.commit`) still returns `Refusal::NotFound`
        // so `settle_acknowledged_row_deadline_append` retries genuinely in-flight commit beacons.
        annex.row_deadline_append = RowDeadlineAppend::new(
            Lsn(2),
            [8; 32],
            RowDeadlineRoots { slots: Some([2; 32]), fired: None },
        );
        assert_eq!(
            decided_row_deadline_roots(
                faults.as_ref(), Some(keys.as_ref()), &db_log.db, &second.value, None, &annex, Replication::Standard,
            ).await,
            Err(Refusal::NotFound)
        );
    }
}
