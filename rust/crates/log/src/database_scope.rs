//! The roles of Logkeeper's log one database is written and read through, bound to the database's address.

use std::sync::Arc;

use bytes::Bytes;
use logkeeper_contract::{
    BatchSeal, Birth, Checkpoint, CheckpointEvidence, Clock, ColdImage, Cut, DbRef, Digest32, EndCause, Ending, FeedKey,
    FenceCertificate, Head, HeadReads, HeadVersion, Heads, IdentityVerifier, Lsn, Maintenance, Next, ReadResult, Refusal,
    RootBasis, Scope, Sealed, SegmentGenesis, SegmentId, SegmentKeys, SegmentReads, SegmentRef, Versioned, WriteError, WriteResult, fork_chain,
};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::coord::Version;
use uuid::Uuid;

use crate::{CellLimits, deadline::RowDeadlineRoots, restorable_floor::RestorableFloor, scoped_head::{HeadObservation, RecordedCut, RestoreTurn, ScopedHeadGuard, ScopedHeadRegisters}};
use crate::log_address;
use crate::append_capacity::AppendCapacity;
use crate::recovery_history::SegmentShipper;

mod terminal_segments;
pub use terminal_segments::{TerminalSegment, TerminalSegments};

/// Reconciles only a tombstone already present at the exact segment-key object.
pub trait SegmentKeyReconciliation: Send + Sync {
    fn reconcile(&self, db: logkeeper_contract::DbId, segment: SegmentId) -> logkeeper_contract::BoxFuture<'_, KeyTombstone>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyTombstone {
    Pending,
    Retired,
}

/// Regional acknowledgement for one exact segment key.
pub struct RegionalSegmentDrop {
    db: DbRef,
    segment: SegmentId,
}

impl RegionalSegmentDrop {
    pub fn segment_for(&self, log: &DatabaseLog) -> Result<SegmentId> {
        if !self.db.same_database(&log.db) {
            return Err(crate::log_error(Refusal::InvalidBasis));
        }
        Ok(self.segment)
    }
}

/// One pool's log, as one node holds it: the roles of the pool's log handle, the verifier every head read through
/// it is checked under, and the cell's limits its databases are written under.
#[derive(Clone)]
pub struct PoolLog {
    pub heads: Arc<dyn Heads>,
    pub head_reads: Arc<dyn HeadReads>,
    pub segments: Arc<dyn SegmentReads>,
    pub maintenance: Arc<dyn Maintenance>,
    segment_keys: Arc<dyn SegmentKeys>,
    segment_key_reconciliation: Option<Arc<dyn SegmentKeyReconciliation>>,
    pub clock: Arc<dyn Clock>,
    pub verifier: Arc<dyn IdentityVerifier>,
    /// The cell's limits written under.
    pub limits: CellLimits,
    pub scope: Scope,
    pub scoped_heads: Option<Arc<ScopedHeadRegisters>>,
    append_capacity: Option<Arc<AppendCapacity>>,
    recovery: Option<SegmentShipper>,
}

impl PoolLog {
    /// `scope`'s pool, through `log`, the pool's handle.
    pub fn new(log: Arc<logkeeper::Log>, verifier: Arc<dyn IdentityVerifier>, limits: CellLimits, scope: Scope) -> Self {
        let keys = Arc::clone(log.segment_keys());
        Self::over(log, keys, verifier, limits, scope)
    }

    /// Assembles separately supplied log roles with the key home that serves their segments.
    pub fn over<L>(
        log: Arc<L>, segment_keys: Arc<dyn SegmentKeys>, verifier: Arc<dyn IdentityVerifier>, limits: CellLimits, scope: Scope,
    ) -> Self
    where
        L: Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        Self {
            heads: Arc::clone(&log) as Arc<dyn Heads>,
            head_reads: Arc::clone(&log) as Arc<dyn HeadReads>,
            segments: Arc::clone(&log) as Arc<dyn SegmentReads>,
            maintenance: Arc::clone(&log) as Arc<dyn Maintenance>,
            segment_keys,
            segment_key_reconciliation: None,
            clock: log as Arc<dyn Clock>,
            verifier,
            limits,
            scope,
            scoped_heads: None,
            append_capacity: None,
            recovery: None,
        }
    }

    pub fn with_scoped_heads(mut self, scoped_heads: Arc<ScopedHeadRegisters>) -> Self {
        self.scoped_heads = Some(scoped_heads);
        self
    }

    pub fn with_recovery_history(mut self, shipper: SegmentShipper) -> Self {
        self.recovery = Some(shipper);
        self
    }

    pub fn with_segment_key_reconciliation(mut self, port: Arc<dyn SegmentKeyReconciliation>) -> Self {
        self.segment_key_reconciliation = Some(port);
        self
    }

    pub fn with_append_capacity(mut self, capacity: Arc<AppendCapacity>) -> Self {
        self.append_capacity = Some(capacity);
        self
    }

    pub fn append_capacity(&self) -> Option<&Arc<AppendCapacity>> { self.append_capacity.as_ref() }

    /// The witness of `db`'s declared loss, from its checked head: `None` unless its `End` names a successor.
    pub async fn lost_end(&self, db: Uuid) -> Result<Option<crate::lost_end::LostEnd>> {
        let log = self.database(db);
        let head = match log.head().await {
            Ok(versioned) => versioned.value,
            Err(Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(crate::log_error(error)),
        };
        crate::checked_head(&log, &head)?;
        Ok(crate::lost_end::LostEnd::checked(db, &head).ok())
    }

    /// The log of the pool's database `db`: where a database's address is built.
    pub fn database(&self, db: Uuid) -> DatabaseLog {
        DatabaseLog {
            heads: Arc::clone(&self.heads),
            head_reads: Arc::clone(&self.head_reads),
            segments: Arc::clone(&self.segments),
            maintenance: Arc::clone(&self.maintenance),
            segment_keys: Arc::clone(&self.segment_keys),
            segment_key_reconciliation: self.segment_key_reconciliation.clone(),
            clock: Arc::clone(&self.clock),
            verifier: Arc::clone(&self.verifier),
            limits: self.limits,
            db: log_address::db_ref(&self.scope, db),
            scoped_heads: self.scoped_heads.clone(),
            append_capacity: self.append_capacity.clone(),
            recovery: self.recovery.clone(),
            restore: None,
        }
    }
}

/// One database's log: the roles of the pool's log handle, the verifier every head read through it is checked
/// under, and the cell's limits it is written under ([`PoolLog::database`]).
#[derive(Clone)]
pub struct DatabaseLog {
    pub heads: Arc<dyn Heads>,
    pub head_reads: Arc<dyn HeadReads>,
    pub segments: Arc<dyn SegmentReads>,
    pub maintenance: Arc<dyn Maintenance>,
    segment_keys: Arc<dyn SegmentKeys>,
    segment_key_reconciliation: Option<Arc<dyn SegmentKeyReconciliation>>,
    pub clock: Arc<dyn Clock>,
    pub verifier: Arc<dyn IdentityVerifier>,
    /// The cell's limits written under.
    pub limits: CellLimits,
    pub db: DbRef,
    pub scoped_heads: Option<Arc<ScopedHeadRegisters>>,
    append_capacity: Option<Arc<AppendCapacity>>,
    recovery: Option<SegmentShipper>,
    restore: Option<RestoreTurn>,
}

impl DatabaseLog {
    pub fn facts(&self) -> &'static dyn rtdb_history::frame_facts::FrameFacts {
        self.scoped_heads.as_ref().map_or(&rtdb_history::frame_facts::AlignedFacts, |registers| registers.facts)
    }

    pub fn append_capacity(&self) -> Option<&Arc<AppendCapacity>> { self.append_capacity.as_ref() }

    /// `db` of `scope`'s pool, through `log`, the pool's handle.
    pub fn open(log: Arc<logkeeper::Log>, verifier: Arc<dyn IdentityVerifier>, limits: CellLimits, scope: &Scope, db: Uuid) -> Self {
        PoolLog::new(log, verifier, limits, scope.clone()).database(db)
    }

    pub fn over<L>(
        log: Arc<L>, segment_keys: Arc<dyn SegmentKeys>, verifier: Arc<dyn IdentityVerifier>, limits: CellLimits, scope: &Scope, db: Uuid,
    ) -> Self
    where
        L: Heads + HeadReads + SegmentReads + Maintenance + Clock + 'static,
    {
        PoolLog::over(log, segment_keys, verifier, limits, scope.clone()).database(db)
    }

    /// The pool this database lives in, through the same handle.
    pub fn pool(&self) -> PoolLog {
        PoolLog {
            heads: Arc::clone(&self.heads),
            head_reads: Arc::clone(&self.head_reads),
            segments: Arc::clone(&self.segments),
            maintenance: Arc::clone(&self.maintenance),
            segment_keys: Arc::clone(&self.segment_keys),
            segment_key_reconciliation: self.segment_key_reconciliation.clone(),
            clock: Arc::clone(&self.clock),
            verifier: Arc::clone(&self.verifier),
            limits: self.limits,
            scope: self.scope(),
            scoped_heads: self.scoped_heads.clone(),
            append_capacity: self.append_capacity.clone(),
            recovery: self.recovery.clone(),
        }
    }

    /// Another database of the same pool, through the same handle: a fork child, or a declared loss's successor.
    pub fn sibling(&self, db: Uuid) -> Self {
        self.pool().database(db)
    }

    pub fn database(&self) -> Uuid {
        log_address::database(&self.db)
    }

    pub fn recovery_shipper(&self) -> Option<&SegmentShipper> {
        self.recovery.as_ref()
    }

    /// Sends the full Logkeeper operation, which admits the drop before sending the key delete.
    pub async fn drop_covered_segment(&self, segment: &SegmentRef, coverage: &Checkpoint) -> WriteResult<RegionalSegmentDrop> {
        if !segment.consistent() || !segment.db().same_database(&self.db) {
            return Err(Refusal::InvalidBasis.into());
        }
        let _restore = self.scope_restore_register();
        self.maintenance.drop_segment(segment, coverage).await?;
        Ok(self.regional_segment_drop(segment.id))
    }

    /// Follows an existing key tombstone to both regions.
    pub async fn reconcile_segment_drop(&self, segment: SegmentId) -> Option<RegionalSegmentDrop> {
        let port = self.segment_key_reconciliation.as_ref()?;
        match port.reconcile(self.db.db, segment).await {
            KeyTombstone::Pending => None,
            KeyTombstone::Retired => Some(self.regional_segment_drop(segment)),
        }
    }

    fn regional_segment_drop(&self, segment: SegmentId) -> RegionalSegmentDrop {
        RegionalSegmentDrop { db: self.db.clone(), segment }
    }

    /// Deletes the exact key proved local by the checked ending and its predecessor walk.
    pub async fn drop_terminal_segment(&self, segment: &TerminalSegment) -> Result<RegionalSegmentDrop> {
        use logkeeper_contract::SegmentKeyError;

        if !segment.segment().db().same_database(&self.db) {
            return Err(crate::log_error(Refusal::InvalidBasis));
        }
        let id = segment.segment().id;
        self.segment_keys.delete(&self.db, id).await.map_err(|error| {
            let refusal = match error {
                SegmentKeyError::Busy(_) => Refusal::Busy,
                SegmentKeyError::Corrupt(_) => Refusal::Corrupted,
                SegmentKeyError::Invalid(_) => Refusal::InvalidSegmentKey,
                SegmentKeyError::Punctured | SegmentKeyError::NotFound | SegmentKeyError::Conflict
                | SegmentKeyError::Unavailable(_) => Refusal::Unreachable,
            };
            crate::log_error(refusal)
        })?;
        Ok(self.regional_segment_drop(id))
    }

    /// Bounds the end of leases that might have been obtained before a regional deletion acknowledged.
    pub async fn segment_key_lease_deadline(&self) -> Result<crate::WitnessedDeadline> {
        let observed = crate::KeeperTime::new(self).witness().await?;
        crate::WitnessedDeadline::after(observed, logkeeper_contract::L_KEY)
    }

    pub fn scope(&self) -> Scope {
        Scope { cell: self.db.cell.clone(), pool: self.db.pool.clone() }
    }

    /// Returns a handle on the same database authorised to read and seal under `turn`'s private restore.
    pub fn for_restore(&self, turn: RestoreTurn) -> Self {
        Self { restore: Some(turn), ..self.clone() }
    }

    /// Scopes this handle's private restore turn on its `ScopedHeadRegisters` for one Logkeeper call.
    pub fn scope_restore_register(&self) -> Option<ScopedHeadGuard> {
        self.restore.as_ref().zip(self.scoped_heads.as_ref())
            .map(|(turn, registers)| registers.scope_restore(turn.clone()))
    }

    /// A linearizable read of the head register: `NotFound` if it was never created.
    pub async fn head(&self) -> ReadResult<Versioned<Head>> {
        if self.restore.is_some() && let Some(registers) = &self.scoped_heads {
            return Ok(registers.read(&self.db, self.restore.as_ref()).await?.head);
        }
        self.head_reads.head(&self.db).await?.ok_or(Refusal::NotFound)
    }

    pub async fn head_with_epoch(&self) -> ReadResult<(Versioned<Head>, u64)> {
        let observed = self.observe_head().await?;
        Ok((observed.head, observed.writer_epoch))
    }

    pub async fn observe_head(&self) -> ReadResult<HeadObservation> {
        if let Some(registers) = &self.scoped_heads { return registers.read(&self.db, self.restore.as_ref()).await; }
        let head = self.head().await?;
        let version = head.version;
        Ok(HeadObservation::from_parts(head, version.0, version, RecordedCut::default()))
    }

    pub async fn seal_parked(&self, version: HeadVersion, next: Next, cut: RecordedCut) -> WriteResult<Versioned<Head>> {
        if !matches!(next, Next::Park { .. }) { return Err(Refusal::InvalidBasis.into()); }
        self.seal_with_cut(version, next, Some(cut), None).await.map(Sealed::into_head)
    }

    pub async fn seal_parked_with_row_deadlines(
        &self, version: HeadVersion, next: Next, cut: RecordedCut, row_deadlines: Option<RowDeadlineRoots>,
    ) -> WriteResult<Versioned<Head>> {
        if !matches!(next, Next::Park { .. }) { return Err(Refusal::InvalidBasis.into()); }
        self.seal_with_cut(version, next, Some(cut), row_deadlines).await.map(Sealed::into_head)
    }

    pub async fn seal(&self, version: HeadVersion, next: Next) -> WriteResult<Sealed> {
        if let Next::Move { to } = &next {
            if to != &self.db.pool { return Err(Refusal::InvalidBasis.into()); }
            let _move = self.scoped_heads.as_ref().map(|registers| registers.scope_move(self.db.clone(), version)).transpose()?;
            return self.heads.seal(&self.db, version, next).await;
        }
        self.seal_with_cut(version, next, None, None).await
    }

    /// Retry a seal across floor raises. Each attempt uses the current
    /// register version so the seal's CAS carries the latest annex forward.
    async fn seal_with_cut(
        &self, version: HeadVersion, next: Next, cut: Option<RecordedCut>, row_deadlines: Option<RowDeadlineRoots>,
    ) -> WriteResult<Sealed> {
        let mut observed = self.observe_head().await?;
        const MAX_ANNEX_RETRY: usize = 16;
        for _ in 0..MAX_ANNEX_RETRY {
            if matches!(&next, Next::End(Ending::Lost { .. })) {
                crate::head_annex::HeadAnnex::require_escrow_rewind(&observed.head.annex)?;
            }
            if version < observed.last_seal || version > observed.head.version {
                return Err(Refusal::HeadMoved { current: Box::new(observed.head) }.into());
            }
            let expected = observed.head.version;
            let _restore = self.scope_restore_register();
            let _row_deadlines = row_deadlines.zip(self.scoped_heads.as_ref())
                .map(|(roots, registers)| registers.scope_restore_row_deadlines(self.db.clone(), roots));
            let _park_cut = match (&next, cut, &self.scoped_heads) {
                (Next::Park { through, .. }, Some(cut), Some(registers)) => {
                    Some(registers.scope_park_cut(self.db.clone(), expected, *through, cut))
                }
                _ => None,
            };
            let result = self.heads.seal(&self.db, expected, next.clone()).await;
            drop(_park_cut);
            drop(_row_deadlines);
            drop(_restore);
            match result {
                Err(WriteError::Definite(Refusal::HeadMoved { current })) if current.differs_only_by_annex(&observed.head) => {
                    let moved = self.observe_head().await?;
                    if moved.last_seal != observed.last_seal {
                        return Err(Refusal::HeadMoved { current: Box::new(moved.head) }.into());
                    }
                    observed = moved;
                }
                Ok(Sealed::Settled(head)) if crate::deadline::terminal_end(&head.value).is_some() && self.scoped_heads.is_some() => {
                    let stored = self.head().await.map_err(|_| WriteError::unknown(logkeeper_contract::UnknownCause::Register))?;
                    if stored.version != head.version || stored.value != head.value {
                        return Err(WriteError::unknown(logkeeper_contract::UnknownCause::Register));
                    }
                    return Ok(Sealed::Settled(stored));
                }
                result => return result,
            }
        }
        Err(Refusal::Busy.into())
    }

    /// Reads the opaque control-plane section carried by `observed`'s head annex.
    pub fn control_annex(observed: &Versioned<Head>) -> ReadResult<Bytes> {
        Ok(crate::head_annex::HeadAnnex::decode(&observed.annex).ok_or(Refusal::Corrupted)?.control)
    }

    /// Preflights a recovery operation against the current head even if its data cut predates escrow.
    pub async fn require_escrow_rewind(&self) -> Result<()> {
        let observed = self.observe_head().await.map_err(crate::log_anomaly)?;
        crate::head_annex::HeadAnnex::require_escrow_rewind(&observed.head.annex).map_err(crate::log_anomaly)
    }

    /// Marks a namespace in its ledger's head before appending its first lineage stamp.
    pub async fn mark_lineage_stamp(&self, writer_epoch: u64, namespace: Digest32) -> WriteResult<()> {
        for _ in 0..8 {
            let observed = self.observe_head().await?;
            if observed.writer_epoch != writer_epoch || !matches!(&observed.head.value, Head::Hot { .. }) {
                return Err(Refusal::HeadMoved { current: Box::new(observed.head) }.into());
            }
            let mut annex = crate::head_annex::HeadAnnex::decode(&observed.head.annex)
                .ok_or(Refusal::Corrupted)?;
            if !annex.lineage_stamps.insert(namespace) {
                return Ok(());
            }
            let encoded = annex.encode();
            if encoded.len() > logkeeper_contract::MAX_HEAD_ANNEX {
                return Err(Refusal::InvalidBasis.into());
            }
            match self.heads.set_annex(&self.db, observed.head.version, encoded).await {
                Ok(kept) => {
                    if !crate::head_annex::HeadAnnex::decode(&kept.annex)
                        .is_some_and(|annex| annex.lineage_stamps.contains(&namespace))
                    {
                        return Err(Refusal::Corrupted.into());
                    }
                    return Ok(());
                }
                Err(WriteError::Definite(Refusal::HeadMoved { .. })) | Err(WriteError::Unknown(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Refusal::Busy.into())
    }

    /// Checks or records every affected declaration under the caller's live writer epoch before its first affected append.
    pub async fn mark_external_escrow_bounds(
        &self, writer_epoch: u64, segment: SegmentId, bounds: &std::collections::BTreeSet<crate::head_annex::EscrowBound>,
    ) -> WriteResult<()> {
        if bounds.is_empty() { return Ok(()); }
        for _ in 0..8 {
            let observed = self.observe_head().await?;
            if (self.scoped_heads.is_some() && observed.writer_epoch != writer_epoch)
                || !matches!(&observed.head.value, Head::Hot { segment: live, .. } if *live == segment)
            {
                return Err(Refusal::HeadMoved { current: Box::new(observed.head) }.into());
            }
            let mut annex = crate::head_annex::HeadAnnex::decode(&observed.head.annex).ok_or(Refusal::Corrupted)?;
            if annex.external_escrow_bounds.is_superset(bounds) { return Ok(()); }
            if annex.external_escrow_bounds.union(bounds).count() > usize::from(u16::MAX) {
                return Err(Refusal::InvalidBasis.into());
            }
            annex.external_escrow_bounds.extend(bounds.iter().cloned());
            let encoded = annex.encode();
            if encoded.len() > logkeeper_contract::MAX_HEAD_ANNEX { return Err(Refusal::InvalidBasis.into()); }
            match self.heads.set_annex(&self.db, observed.head.version, encoded).await {
                Ok(kept) => {
                    if !crate::head_annex::HeadAnnex::decode(&kept.annex)
                        .is_some_and(|annex| annex.external_escrow_bounds.is_superset(bounds))
                    {
                        return Err(Refusal::Corrupted.into());
                    }
                    return Ok(());
                }
                Err(WriteError::Definite(Refusal::HeadMoved { .. })) | Err(WriteError::Unknown(_)) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Refusal::Busy.into())
    }

    /// Records a verified founder authority before it is used under the caller's writer epoch.
    pub async fn advance_founder_revision(
        &self, writer_epoch: u64, founder: [u8; 16], candidate: crate::head_annex::FounderRevision,
    ) -> Result<()> {
        for _ in 0..8 {
            let observed = self.observe_head().await.map_err(crate::log_anomaly)?;
            if observed.writer_epoch != writer_epoch || !matches!(&observed.head.value, Head::Hot { .. }) {
                return Err(crate::log_anomaly(Refusal::HeadMoved { current: Box::new(observed.head) }));
            }
            let mut annex = crate::head_annex::HeadAnnex::decode(&observed.head.annex)
                .ok_or_else(|| crate::log_anomaly(Refusal::Corrupted))?;
            if !annex.advance_founder_revision(founder, candidate)? {
                return Ok(());
            }
            let encoded = annex.encode();
            if encoded.len() > logkeeper_contract::MAX_HEAD_ANNEX {
                return Err(crate::log_anomaly(Refusal::InvalidBasis));
            }
            match self.heads.set_annex(&self.db, observed.head.version, encoded).await {
                Ok(kept) => {
                    let exact = crate::head_annex::HeadAnnex::decode(&kept.annex)
                        .and_then(|annex| annex.founder_revisions.get(&founder).copied());
                    if exact != Some(candidate) {
                        return Err(crate::log_anomaly(Refusal::Corrupted));
                    }
                    return Ok(());
                }
                Err(WriteError::Definite(Refusal::HeadMoved { .. })) | Err(WriteError::Unknown(_)) => {}
                Err(error) => return Err(crate::write_anomaly(error)),
            }
        }
        Err(crate::log_anomaly(Refusal::Busy))
    }

    /// Atomically updates the opaque control-plane section in `observed`'s head annex, keeping the
    /// writer epoch and all other annex sections intact (Pass C §3.1, T5).
    pub async fn compare_control_annex(
        &self, observed: Versioned<Head>, control: Bytes,
    ) -> WriteResult<Versioned<Head>> {
        self.check_head(&observed.value)?;
        let mut annex = crate::head_annex::HeadAnnex::decode(&observed.annex).ok_or(Refusal::Corrupted)?;
        annex.control = control;
        let encoded = annex.encode();
        if encoded.len() > logkeeper_contract::MAX_HEAD_ANNEX {
            return Err(Refusal::InvalidBasis.into());
        }
        self.heads.set_annex(&self.db, observed.version, encoded).await
    }

    async fn birth_feed_key(&self) -> WriteResult<FeedKey> {
        let Some(lookup) = self.scoped_heads.as_ref().and_then(|registers| registers.feed_keys()) else {
            return Ok(FeedKey::for_database(self.db.db));
        };
        let key = lookup.feed_key(&self.db).await.map_err(crate::scoped_head::read_error)?;
        FeedKey::new(key).ok_or_else(|| Refusal::InvalidBasis.into())
    }

    pub async fn create(&self, root: Bytes) -> WriteResult<Versioned<Head>> {
        let birth = Birth { feed_key: self.birth_feed_key().await?, ..Birth::empty(self.db.db, root) };
        self.heads.birth(&self.db, birth).await
    }

    /// Creates a fork child or declared-loss successor as Cold at its parent checkpoint's cap.
    pub async fn adopt_fork(&self, root: Bytes, basis: RootBasis) -> WriteResult<Versioned<Head>> {
        self.adopt_fork_with_deadlines(root, basis, crate::deadline::RowDeadlineRoots::default()).await
    }

    /// The inherited slot roots and the Cold birth become visible in the same create-only head put.
    pub async fn adopt_fork_with_deadlines(
        &self, root: Bytes, basis: RootBasis, roots: crate::deadline::RowDeadlineRoots,
    ) -> WriteResult<Versioned<Head>> {
        self.adopt_fork_with_evidence(root, basis, roots, None).await
    }

    /// Retains the parent certificate alongside the child's immutable birth, including across head moves.
    pub async fn adopt_fork_with_evidence(
        &self, root: Bytes, basis: RootBasis, roots: crate::deadline::RowDeadlineRoots,
        certificate: Option<&rtdb_history::evidence::PlacedEvidence>,
    ) -> WriteResult<Versioned<Head>> {
        let RootBasis::Fork { parent, cap } = &basis else { return Err(Refusal::InvalidBasis.into()) };
        let _adoption = if roots == crate::deadline::RowDeadlineRoots::default() && certificate.is_none() {
            None
        } else {
            let registers = self.scoped_heads.as_ref().ok_or(Refusal::Unreachable)?;
            if certificate.is_some_and(|certificate| certificate.tag() != rtdb_history::evidence::EvidenceTag::CUT_CERTIFICATE) {
                return Err(Refusal::InvalidBasis.into());
            }
            let evidence = certificate.map(|certificate| Bytes::copy_from_slice(certificate.bytes())).unwrap_or_default();
            Some(registers.scope_fork_row_deadlines(self.db.clone(), logkeeper_contract::root_digest(&root), roots, evidence))
        };
        let cut = fork_child(parent, *cap);
        let birth = Birth { image: ColdImage { root, cut, basis }, feed_key: self.birth_feed_key().await? };
        self.heads.birth(&self.db, birth).await
    }

    /// The segment a park sealed Cold that its parker did not drop, as a crash between the seal and the drop leaves it, or a
    /// suspended park whose tail reading was not recorded: the park's checkpoint names it, and no head does. A woken writer
    /// takes it into its tail, and a cold restore drops it before installing its successor. `None` once it is dropped, or for a checkpoint
    /// of another database's log, such as a fork parent's.
    pub async fn parked_undropped(&self, checkpoint: &Checkpoint) -> ReadResult<Option<SegmentRef>> {
        let (CheckpointEvidence::Sealed { genesis, .. } | CheckpointEvidence::Committed { genesis, .. }) = &checkpoint.evidence;
        if !genesis.db.same_database(&self.db) {
            return Ok(None);
        }
        let segment = match self.segments.genesis(genesis.id(), &genesis.members).await {
            Ok(segment) => segment,
            Err(Refusal::NotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        Ok(match self.segments.read(&segment, segment.genesis.base, 1).await {
            Err(Refusal::Punctured) => None,
            _ => Some(segment),
        })
    }

    /// The writer's seal of the batch holding `at`, with its segment's genesis, as the keepers stored it with the batch
    /// (`SegmentReads::seal_holding`): in the segment the head names, or the one its checkpoint was taken on, or a predecessor of
    /// either. `None` once no keeper holds that batch: its segment was dropped or trimmed below `at`, or `at` is above the
    /// committed history or below its first segment.
    pub async fn seal_holding(&self, at: Lsn) -> ReadResult<Option<(SegmentGenesis, BatchSeal)>> {
        let Some(segment) = self.segment_holding(at).await? else { return Ok(None) };
        match self.segments.seal_holding(&segment, at).await {
            Ok(seal) => Ok(Some((segment.genesis, seal))),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. }) => Ok(None),
            Err(refusal) => Err(refusal),
        }
    }

    pub async fn seal_holding_from(&self, observed: &HeadObservation, at: Lsn) -> ReadResult<Option<(SegmentGenesis, BatchSeal)>> {
        let Some(segment) = self.segment_holding_from(&observed.head.value, at).await? else { return Ok(None) };
        match observed.read_seal(self.segments.as_ref(), self.scoped_heads.as_deref(), &segment, at).await {
            Ok(seal) => Ok(Some((segment.genesis, seal))),
            Err(Refusal::NotFound | Refusal::Trimmed { .. } | Refusal::Punctured | Refusal::Unreachable) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// The segment responsible for `at` on the current predecessor chain, including below the replay tail.
    pub async fn segment_holding(&self, at: Lsn) -> ReadResult<Option<SegmentRef>> {
        self.segment_holding_from(&self.head().await?.value, at).await
    }

    /// Reopens one exact segment, including empty predecessors that share their successor's base.
    pub async fn segment_at_base(&self, id: SegmentId, base: Lsn) -> ReadResult<Option<SegmentRef>> {
        let mut current = self.segment_holding(base).await?;
        while let Some(segment) = current {
            if segment.genesis.base != base {
                break;
            }
            if segment.id == id {
                return Ok(Some(segment));
            }
            current = self.segments.predecessor(&segment).await?;
        }
        Ok(None)
    }

    pub async fn segment_holding_from(&self, head: &Head, at: Lsn) -> ReadResult<Option<SegmentRef>> {
        segment_holding_from(self.segments.as_ref(), head, at).await
    }

    /// Checks a head of this database as read ([`Head::check_basis`]), each checkpoint's evidence under the verifier.
    /// The head carries its own root bytes, which the basis names by digest, so nothing is fetched.
    pub fn check_head(&self, head: &Head) -> ReadResult<()> {
        head.check_basis(&self.db, self.verifier.as_ref(), None)
    }
}

pub(crate) async fn segment_holding_from(
    segments: &dyn SegmentReads, head: &Head, at: Lsn,
) -> ReadResult<Option<SegmentRef>> {
    let gone = |refusal: &Refusal| matches!(refusal, Refusal::NotFound | Refusal::Punctured | Refusal::Trimmed { .. });
    let mut segment = match head {
        Head::Hot { genesis, .. } => SegmentRef::new(genesis.clone()),
        Head::End { cause: EndCause::Terminal { last: Some(last), .. }, .. } => SegmentRef::new((**last).clone()),
        parked => {
            let Some(checkpoint) = parked.checkpoint() else { return Ok(None) };
            let header = checkpoint.genesis();
            match segments.genesis(header.id(), &header.members).await {
                Ok(segment) => segment,
                Err(refusal) if gone(&refusal) => return Ok(None),
                Err(refusal) => return Err(refusal),
            }
        }
    };
    while at < segment.genesis.base {
        segment = match segments.predecessor(&segment).await {
            Ok(Some(older)) => older,
            Ok(None) => return Ok(None),
            Err(refusal) if gone(&refusal) => return Ok(None),
            Err(refusal) => return Err(refusal),
        };
    }
    Ok(Some(segment))
}

/// The `Hot` head a fork child wakes to continues its parent checkpoint `parent` capped at `cap`: the chain its genesis
/// starts at, seeded by the parent checkpoint and the cap, and the last masking position it inherits, the lower of the
/// parent checkpoint's and the cap.
pub fn fork_child(parent: &Checkpoint, cap: Lsn) -> Cut {
    Cut { through: cap, chain: fork_chain(parent, cap), last_masking: Lsn(parent.last_masking.0.min(cap.0)) }
}

/// The end and chain digest a fence recovered, once its certificate holds a quorum of replies signed by keeper
/// identities `verifier` admits. Refuses `rtdb/fence-certificate` otherwise: a park or a move on an end no quorum signed
/// could drop a record.
pub fn fenced_end(verifier: &dyn IdentityVerifier, segment: &SegmentRef, certificate: FenceCertificate) -> Result<(Lsn, Digest32)> {
    let refused = || Anomaly::from_code(crate::errors::FENCE_CERTIFICATE, "The fence's certificate does not hold a quorum of signed replies");
    match certificate.check_for(segment.id, segment.genesis.predecessor_end(), &segment.genesis.members, verifier) {
        Ok((end, chain, true)) => Ok((end, chain)),
        Ok((_, _, false)) | Err(_) => Err(refused()),
    }
}
