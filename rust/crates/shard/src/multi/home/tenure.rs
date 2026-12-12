//! Home's grant enrollment authority. The cell store and the durable tag record live behind the writer's fold.

use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc, time::Duration};

use logkeeper_contract::Lsn;

use rtdb_fold_persisted::{head::HeadState, history::{DbHead, FenceEdits, FencesEnrolled}};
use rtdb_store::register::Cell;
use rtdb_typed::fence::{FenceIncarnation, FenceIssuer, FenceNamespace};
use rtdb_writer::FenceRegisters;
use tokio::sync::watch;
use tokio_util::task::AbortOnDropHandle;
use uuid::Uuid;

use rtdb_value::{
    coord::{DatabaseId, Version, WriterEpoch},
    error::{Anomaly, Result},
    schema::Schema,
};

use crate::{Bound, FenceGrant, FrameBatch, owner::reads::fresh::monitor::AppliedHead};

use super::{Home, HomeState};

/// The home epoch and drain counter sampled when a linearizable register read is issued.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FenceRead {
    epoch: WriterEpoch,
    drain: u64,
    edited: Version,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum NamespaceDrain {
    Active(Uuid),
    Resumed(Uuid),
}

pub(super) struct FenceOpen {
    namespaces: BTreeMap<FenceNamespace, (u64, NamespaceDrain)>,
    incarnation: FenceIncarnation,
    drain: u64,
    edited: Version,
    grant: FenceGrant,
}

impl FenceOpen {
    pub(super) fn new(incarnation: FenceIncarnation) -> Self {
        Self { incarnation, drain: 0, edited: Version(0), grant: FenceGrant::Pending, namespaces: BTreeMap::new() }
    }

    pub(super) fn edited_at(&mut self, version: Version) {
        self.edited = self.edited.max(version);
    }

    pub(super) fn restored_at(&mut self, version: Version) {
        self.incarnation.marker = self.incarnation.marker.max(version);
    }

    pub(super) fn incarnation_marker(&self) -> Version { self.incarnation.marker }

    pub(super) fn grant(&self) -> FenceGrant { self.grant }

    fn reading(&self, epoch: WriterEpoch) -> FenceRead {
        FenceRead { epoch, drain: self.drain, edited: self.edited }
    }

    fn draining(&self) -> bool {
        self.namespaces.values().any(|(_, drain)| matches!(drain, NamespaceDrain::Active(_)))
    }

    fn drain(&mut self) -> Result<()> {
        self.drain = self.drain.checked_add(1).ok_or_else(rebuilt)?;
        self.grant = FenceGrant::Pending;
        Ok(())
    }

    fn unavailable(&mut self) {
        if self.grant == FenceGrant::Pending {
            self.grant = FenceGrant::Unavailable;
        }
    }

    fn committed(&mut self, version: Version) {
        if let Some(vf) = NonZeroU64::new(version.0)
            && !matches!(self.grant, FenceGrant::FoldedAt(current) if current >= vf)
        {
            self.grant = FenceGrant::FoldedAt(vf);
        }
    }
}

fn rebuilt() -> Anomaly {
    Anomaly::from_code(rtdb_typed::errors::FENCE_REGISTER_REBUILT,
        "Fence enrollment must read the cell registers again after home was drained")
}

impl HomeState {
    /// Check the sampled drain counter while admitting the queued append under home's ordering lock.
    pub(super) fn admit_fence_enrollment(
        &self, batch: &FrameBatch, read: Option<FenceRead>, grouped_fence_edit: bool,
    ) -> Result<()> {
        for frame in &batch.frames {
            if let Some(section) = frame.sections.section(FenceEdits::NAME) {
                let edits: FenceEdits = section.decode()?;
                if edits.operations().iter().any(|operation| operation.issuer().is_some()) {
                    let namespace = edits.namespace();
                    let count = match self.fences.namespaces.get(&namespace) {
                        Some((_, NamespaceDrain::Active(_))) => return Err(rebuilt()),
                        Some((count, NamespaceDrain::Resumed(_))) => *count,
                        None => 0,
                    };
                    if frame.fence_read != Some((namespace, count)) {
                        return Err(rebuilt());
                    }
                }
            }
            let Some(section) = frame.sections.section(FencesEnrolled::NAME) else { continue };
            self.check_not_restoring()?;
            let record: FencesEnrolled = section.decode()?;
            let epoch = self.sequencer.home_epoch();
            if grouped_fence_edit
                || self.fences.draining()
                || read != Some(self.fences.reading(epoch))
                || record.open.get() != epoch.0
                || record.incarnation != self.fences.incarnation
            {
                return Err(rebuilt());
            }
        }
        Ok(())
    }
}

impl Home {
    /// Capture this before issuing a linearizable read of the fence registers.
    pub fn begin_fence_read(&self) -> FenceRead {
        let state = self.lock();
        state.fences.reading(state.sequencer.home_epoch())
    }

    /// Reject a read that was issued before a drain or on a previous home.
    pub fn require_current_fence_read(&self, read: FenceRead) -> Result<()> {
        let state = self.lock();
        if state.fences.draining() || state.fences.reading(state.sequencer.home_epoch()) != read {
            return Err(rebuilt());
        }
        Ok(())
    }

    /// Record a store outage for this open, without pausing any grants.
    pub fn fence_registers_unavailable(&self, read: FenceRead) -> Result<()> {
        let mut state = self.lock();
        if state.fences.reading(state.sequencer.home_epoch()) != read { return Err(rebuilt()); }
        state.fences.unavailable();
        Ok(())
    }

    /// Order the open's complete tag replacement at home. Store work finishes before the global is armed.
    pub async fn publish_fences_enrolled(
        self: &Arc<Self>, read: FenceRead, source: &DbHead, record: &FencesEnrolled,
    ) -> Result<Bound> {
        self.require_current_fence_read(read)?;
        if record.open.get() != read.epoch.0 || source.head().basis.version() < read.edited {
            return Err(rebuilt());
        }
        record.fold(source.fence_floors(), source.fence_incarnation())?;
        let pending = self.begin_global_after_slot(rtdb_history::Entry::single(record)?).await?;
        let bound = pending.commit_ordered(Some(read)).await?;
        let mut state = self.lock();
        if state.fences.reading(state.sequencer.home_epoch()) != read || record.incarnation != state.fences.incarnation {
            return Err(rebuilt());
        }
        state.fences.committed(bound.through);
        Ok(bound)
    }

    /// Invalidate approvals, then wait for home's issued append group to finish.
    pub(crate) async fn drain_fence_lineage(&self, namespace: FenceNamespace, rebuild: Uuid) -> Result<Lsn> {
        {
            let mut state = self.lock();
            let count = match state.fences.namespaces.get(&namespace) {
                Some((_, NamespaceDrain::Active(active))) if *active != rebuild => return Err(rebuilt()),
                Some((_, NamespaceDrain::Active(_))) => None,
                Some((_, NamespaceDrain::Resumed(previous))) if *previous == rebuild => None,
                Some((count, NamespaceDrain::Resumed(_))) => Some(count.checked_add(1).ok_or_else(rebuilt)?),
                None => Some(1),
            };
            if let Some(count) = count {
                state.fences.drain()?;
                state.fences.namespaces.insert(namespace, (count, NamespaceDrain::Active(rebuild)));
            }
        }
        loop {
            let mut idle = std::pin::pin!(self.idle.notified());
            idle.as_mut().enable();
            {
                let state = self.lock();
                if !state.appending {
                    // R87 X.37.3: an append made on a holder's behalf whose outcome is unsettled leaves the end unknown too.
                    if !state.lost_globals.is_empty() || !state.unknown_behalf.is_empty() {
                        return Err(rebuilt());
                    }
                    return Ok(Lsn(self.log.next().0.saturating_sub(1)));
                }
            }
            idle.await;
        }
    }

    pub(crate) fn resume_fence_lineage(&self, namespace: FenceNamespace, rebuild: Uuid) -> Result<()> {
        let mut state = self.lock();
        match state.fences.namespaces.get_mut(&namespace) {
            Some((_, drain)) if *drain == NamespaceDrain::Active(rebuild) => {
                *drain = NamespaceDrain::Resumed(rebuild);
            }
            Some((_, NamespaceDrain::Resumed(previous))) if *previous == rebuild => {}
            _ => return Err(rebuilt()),
        }
        drop(state);
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        Ok(())
    }

    /// Clear the enrollment in subsequent grants as soon as the drain arrives.
    pub fn drain_fence_grants(&self) -> Result<()> {
        self.lock().fences.drain()
    }
}

/// The home task that reads cell registers for opens and rebuilds, independent of the grant path.
pub(crate) struct FenceOpener {
    home: Arc<Home>,
    cell: Cell,
    registers: Arc<dyn FenceRegisters>,
    heads: watch::Receiver<Option<AppliedHead>>,
}

impl FenceOpener {
    pub(crate) fn spawn(
        home: Arc<Home>, cell: Cell, registers: Arc<dyn FenceRegisters>, reader: crate::ShardReader,
    ) -> AbortOnDropHandle<()> {
        let heads = reader.published_heads();
        AbortOnDropHandle::new(tokio::spawn(Self { home, cell, registers, heads }.run()))
    }

    async fn run(mut self) {
        let mut changed = self.home.globals_committed.subscribe();
        loop {
            let at = self.heads.borrow_and_update().clone();
            let read = {
                let state = self.home.lock();
                (!state.fences.draining() && !matches!(state.fences.grant(), FenceGrant::FoldedAt(_)))
                    .then(|| state.fences.reading(state.sequencer.home_epoch()))
            };
            let retry = match (read, at) {
                (Some(read), Some(at)) => self.refresh(read, &at.head).await.is_err(),
                _ => false,
            };
            tokio::select! {
                head = self.heads.changed() => if head.is_err() { return },
                home = changed.changed() => if home.is_err() { return },
                () = tokio::time::sleep(Duration::from_secs(1)), if retry => {}
            }
        }
    }

    async fn refresh(&self, read: FenceRead, at: &HeadState) -> Result<()> {
        let mut namespaces = BTreeMap::<_, Vec<_>>::new();
        for (namespace, ledger, tag) in at.meta.fence_floors().ledgers() {
            if let Some(tag) = tag {
                namespaces.entry(namespace).or_default().push((ledger, tag));
            }
        }
        if namespaces.is_empty() {
            return Ok(());
        }
        let record = match self.observe(read, at.meta.fence_incarnation(), namespaces).await {
            Ok(record) => record,
            Err(error) => {
                if error.code == rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE {
                    self.home.fence_registers_unavailable(read)?;
                }
                return Err(error);
            }
        };
        self.home.publish_fences_enrolled(read, &at.meta, &record).await?;
        Ok(())
    }

    async fn observe(
        &self, read: FenceRead, incarnation: FenceIncarnation,
        namespaces: BTreeMap<FenceNamespace, Vec<(DatabaseId, FenceIssuer)>>,
    ) -> Result<FencesEnrolled> {
        let mut tags = BTreeMap::new();
        for (namespace, ledgers) in namespaces {
            self.home.require_current_fence_read(read)?;
            let current = self.registers.current_lineage(&self.cell, namespace).await?.issuer();
            self.home.require_current_fence_read(read)?;
            for (ledger, tag) in ledgers {
                if tag.lineage != current.lineage {
                    continue;
                }
                if tag.store_epoch != current.store_epoch {
                    self.registers.enroll(&self.cell, namespace, ledger, incarnation.database).await?;
                }
                tags.insert((namespace, ledger), current);
            }
        }
        Ok(FencesEnrolled {
            incarnation,
            open: NonZeroU64::new(read.epoch.0).ok_or_else(rebuilt)?,
            tags,
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_fold_persisted::history::DbHead;
    use rtdb_format::log_record::shard::ShardId;
    use rtdb_tx::{system_time::TimeReq, time_window::TimeWindow};
    use rtdb_value::timestamp::Timestamp;

    use crate::{Ask, GrantAsk, OwnerPort};

    use super::*;

    struct Registers {
        stamp: rtdb_typed::fence::LineageStamp,
        reads: std::sync::atomic::AtomicUsize,
        puts: std::sync::Mutex<Vec<DatabaseId>>,
    }

    #[async_trait::async_trait]
    impl FenceRegisters for Registers {
        async fn enroll(
            &self, _: &Cell, _: FenceNamespace, ledger: DatabaseId, _: DatabaseId,
        ) -> Result<()> {
            self.puts.lock().unwrap().push(ledger);
            Ok(())
        }

        async fn current_lineage(&self, _: &Cell, _: FenceNamespace) -> Result<rtdb_typed::fence::LineageStamp> {
            self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(self.stamp.clone())
        }
    }

    #[tokio::test]
    async fn tenure_fence_open_reuses_same_store_tags_and_enrolls_rebuilt_tags_once() {
        use rtdb_typed::fence::{FenceLineage, LineageStamp};

        let epoch = WriterEpoch(7);
        let source = DbHead::genesis([1; 16]);
        let (home, _) = crate::in_memory_home(epoch, source.clone());
        let namespace = FenceNamespace([5; 32]);
        let ledger = DatabaseId([6; 16]);
        let inherited = DatabaseId([7; 16]);
        let omitted = DatabaseId([8; 16]);
        let lineage = FenceLineage::first(ledger);
        let current = FenceIssuer { store_epoch: 2, generation: NonZeroU64::MIN, lineage };
        let rebuilt = FenceIssuer { store_epoch: 1, ..current };
        let stale = FenceIssuer { lineage: FenceLineage::first(omitted), ..current };
        let registers = Arc::new(Registers { stamp: LineageStamp::new(current, Default::default(), lineage).unwrap(),
            reads: Default::default(), puts: Default::default(),
        });
        let opener = FenceOpener {
            home: home.clone(), cell: Cell::new("test"), registers: registers.clone(),
            heads: watch::channel(None).1,
        };
        let event = opener.observe(home.begin_fence_read(), source.fence_incarnation(),
            BTreeMap::from([(namespace, vec![(ledger, current), (inherited, rebuilt), (omitted, stale)])]),
        ).await.unwrap();
        assert_eq!(registers.reads.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(*registers.puts.lock().unwrap(), vec![inherited]);
        assert_eq!(event.tags, BTreeMap::from([((namespace, ledger), current), ((namespace, inherited), current)]));
    }

    #[tokio::test]
    async fn tenure_fence_drain_rejects_an_approval_that_outlives_the_namespace_drain() {
        use rtdb_typed::fence::{FenceLineage, FenceWrite};

        let epoch = WriterEpoch(7);
        let source = DbHead::genesis([1; 16]);
        let (home, _) = crate::in_memory_home(epoch, source.clone());
        let namespace = FenceNamespace([5; 32]);
        let lineage = FenceLineage::first(DatabaseId([6; 16]));
        let issued_under = FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
        let edits = FenceEdits::new(namespace, source.fence_incarnation(),
            vec![FenceWrite::Confirm { lineage, issued_under }]).unwrap();
        let mut frame = crate::ShardFrame::sections(Version(1), rtdb_history::Entry::single(&edits).unwrap());
        frame.fence_read = Some((namespace, 0));
        let mut batch = FrameBatch { shard: ShardId::HOME, epoch: epoch.0, home_epoch: epoch,
            frames: vec![frame], released: vec![], terms: Default::default(),
        };
        assert!(home.lock().admit_fence_enrollment(&batch, None, false).is_ok());

        let rebuild = Uuid::from_u128(17);
        home.drain_fence_lineage(namespace, rebuild).await.unwrap();
        home.resume_fence_lineage(namespace, rebuild).unwrap();
        let refused = home.lock().admit_fence_enrollment(&batch, None, false).unwrap_err();
        assert_eq!(refused.code, rtdb_typed::errors::FENCE_REGISTER_REBUILT);
        batch.frames[0].fence_read = Some((namespace, 1));
        assert!(home.lock().admit_fence_enrollment(&batch, None, false).is_ok());
    }

    #[tokio::test]
    async fn tenure_fence_grants_continue_during_a_drain_and_store_outage() {
        let epoch = WriterEpoch(7);
        let (home, _) = crate::in_memory_home(epoch, DbHead::genesis([1; 16]));
        let ask = GrantAsk {
            adopt_place: None,
            vector_seen: 0,
            shard: ShardId::HOME, epoch: epoch.0, home_epoch: epoch,
            globals_through: Version(0), applied_through: Version(0),
            asks: vec![Ask { floor: Timestamp(10), time: TimeReq::Observed(10), window: TimeWindow::OPEN, global: false }],
        };
        let open = home.grant(ask.clone()).await.unwrap().grants[0];
        assert_eq!(open.fence_enrollment, FenceGrant::Pending);
        let read = home.begin_fence_read();
        home.release(ShardId::HOME, &[open.version]);
        let source = DbHead::genesis([1; 16]);
        let record = FencesEnrolled {
            incarnation: source.fence_incarnation(),
            open: NonZeroU64::new(epoch.0).unwrap(),
            tags: Default::default(),
        };
        let vf = home.publish_fences_enrolled(read, &source, &record).await.unwrap().through;
        let enrolled = home.grant(ask.clone()).await.unwrap().grants[0];
        assert!(enrolled.fence_enrollment.folded_before(vf, enrolled.version));
        assert!(!enrolled.fence_enrollment.folded_before(Version(0), enrolled.version));
        assert!(!enrolled.fence_enrollment.folded_before(vf, vf));

        home.drain_fence_grants().unwrap();
        let stale_read = home.publish_fences_enrolled(read, &source, &record).await.unwrap_err();
        assert_eq!(stale_read.code, rtdb_typed::errors::FENCE_REGISTER_REBUILT);
        let pending = home.grant(ask.clone()).await.unwrap().grants[0];
        assert_eq!(pending.fence_enrollment, FenceGrant::Pending);
        home.fence_registers_unavailable(home.begin_fence_read()).unwrap();
        let unavailable = home.grant(ask).await.unwrap().grants[0];
        assert_eq!(unavailable.fence_enrollment, FenceGrant::Unavailable);
        assert!(unavailable.version > pending.version);
    }
}
