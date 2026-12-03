use crate::{CycleWorker, RemovalPublisher};
use async_trait::async_trait;
use rtdb_storage::{
    ObjectKey, ObjectStore,
    reclaim::{
        deletion::ReclamationDeleter,
        kernel::{Edges, Epoch, Name, Position},
        ledger::{CasOutcome, CommittedGrant, GrantOutcome, ReclamationLedger},
        names::ObjectCoordinate,
    },
};
use rtdb_types::{Anomaly, Result, TableRef, kernel::ObjectName};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

pub trait CollectionObserver: Send + Sync {
    fn table_failed(&self, table: Option<&TableRef>, error: &Anomaly);
    /// The time taken to delete one collected object, as XTDB's `xtdb.gc.tries.delete.timer`.
    fn trie_deleted(&self, _elapsed: Duration) {}
}

/// Acquires the writer's publication lock and captures the applied history.
#[async_trait]
pub trait ReclamationHistory: Send + Sync {
    async fn lock_head(&self) -> Result<Box<dyn ReclamationHead + '_>>;
}

/// The applied history with its writer publication lock still held.
#[async_trait]
pub trait ReclamationHead: Send + Sync {
    fn epoch(&self) -> Epoch;
    fn position(&self) -> Position;
    fn edges(&self) -> &(dyn Edges + Sync);

    /// Idempotently appends missing mirrors under this writer tenure and confirms application.
    /// The append and read-back use the held publication lock.
    async fn ensure_mirrored(&mut self, grants: &[CommittedGrant]) -> Result<()>;
}

/// One database's reclamation cycle, called by the writer's maintenance driver.
pub struct ReclamationCollector {
    history: Arc<dyn ReclamationHistory>,
    ledger: Arc<ReclamationLedger>,
    store: Arc<dyn ObjectStore>,
    removals: Arc<dyn RemovalPublisher>,
    observer: Arc<dyn CollectionObserver>,
    deleter: ReclamationDeleter,
}

impl ReclamationCollector {
    /// All collaborators must address the same database residence.
    pub fn new(
        history: Arc<dyn ReclamationHistory>,
        ledger: Arc<ReclamationLedger>,
        store: Arc<dyn ObjectStore>,
        removals: Arc<dyn RemovalPublisher>,
        observer: Arc<dyn CollectionObserver>,
    ) -> Self {
        let deleter = ReclamationDeleter::new(&ledger, Arc::clone(&store));
        Self {
            history,
            ledger,
            store,
            removals,
            observer,
            deleter,
        }
    }

    /// Supplies positive listing evidence for late uploads at previously settled allocations.
    pub async fn sweep_orphans(&self, cancellation: &CancellationToken) -> Result<()> {
        let prefix = ObjectKey::new("~objects")?;
        let objects = self.store.list(Some(&prefix)).await?;
        let discovered = objects
            .into_iter()
            .filter_map(|object| {
                ObjectCoordinate::from_listing(&object.key, self.ledger.database())
            })
            .collect::<Vec<_>>();
        self.run_cycle(&discovered, cancellation).await
    }

    async fn run_cycle(
        &self,
        discovered: &[ObjectCoordinate],
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let grants = loop {
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let mut head = self.history.lock_head().await?;
            let snapshot = self.ledger.read().await?;
            if snapshot.state().head() != head.position() {
                return Err(Anomaly::fault(
                    "rtdb.maintenance/reclaim-head",
                    "Reclamation needs the ledger folded through the locked applied head",
                ));
            }
            let mut pending = snapshot
                .pending_grants()
                .filter(|grant| matches!(grant.grant().name(), Name::Obj(..)))
                .map(|grant| (grant.grant().name().clone(), grant))
                .collect::<BTreeMap<_, _>>();
            for coordinate in discovered {
                if let Some(grant) = snapshot.retry_grant(&coordinate.name())
                    && coordinate
                        .recorded_digest()
                        .is_none_or(|digest| grant.grant().digest() == Some(digest))
                {
                    pending.insert(grant.grant().name().clone(), grant);
                }
            }
            let candidates = snapshot
                .state()
                .allocations()
                .map(|(name, _)| name)
                .filter(|name| matches!(name, Name::Obj(..)))
                .cloned()
                .collect::<Vec<_>>();
            match snapshot
                .grant(head.epoch(), head.edges(), &candidates)
                .await?
            {
                GrantOutcome::Committed { grants, .. } => {
                    pending.extend(
                        grants
                            .into_iter()
                            .map(|grant| (grant.grant().name().clone(), grant)),
                    );
                }
                GrantOutcome::NoEligibleObjects => {}
                GrantOutcome::Conflict => continue,
            }
            let grants = pending.into_values().collect::<Vec<_>>();
            if !grants.is_empty() {
                head.ensure_mirrored(&grants).await?;
            }
            break grants;
        };
        // The catalog forgets a name only after its grant commits, and before its object is deleted.
        let removed = grants.iter().filter_map(|grant| match grant.grant().name() {
            Name::Obj(name) => Some(*name),
            _ => None,
        }).collect::<Vec<ObjectName>>();
        if !removed.is_empty() {
            self.removals.remove(removed).await?;
        }
        let mut failure = None;
        for grant in &grants {
            if cancellation.is_cancelled() {
                return Err(crate::closed());
            }
            let started = Instant::now();
            match self.settle_grant(grant, cancellation).await {
                Ok(()) => self.observer.trie_deleted(started.elapsed()),
                Err(error) => { failure.get_or_insert(error); }
            }
        }
        failure.map_or(Ok(()), Err)
    }

    async fn settle_grant(
        &self,
        grant: &CommittedGrant,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        let deletion = self.deleter.delete_grant(grant).await?;
        loop {
            let snapshot = self.ledger.read().await?;
            if snapshot.state().is_settled(grant.grant().name()) {
                return Ok(());
            }
            match snapshot.settle(&deletion).await? {
                CasOutcome::Committed { .. } => return Ok(()),
                CasOutcome::Conflict if cancellation.is_cancelled() => return Err(crate::closed()),
                CasOutcome::Conflict => {}
            }
        }
    }
}

#[async_trait]
impl CycleWorker for ReclamationCollector {
    async fn collect(&self, cancellation: &CancellationToken) -> Result<()> {
        let outcome = self.run_cycle(&[], cancellation).await;
        if let Err(error) = &outcome { self.observer.table_failed(None, error); }
        outcome
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeSet,
        ops::RangeInclusive,
        sync::atomic::{AtomicBool, AtomicU64, Ordering},
    };

    use bytes::Bytes;
    use rtdb_storage::reclaim::kernel::{
        EdgeSet, Incarnation, SourcePosition, SourceWatermarks, Src,
    };
    use rtdb_storage::{
        MemoryStore,
        reclaim::{allocate::AllocationWriter, ledger::Ledger},
        sealing::cipher::Cipher,
    };

    use super::*;

    struct IgnoredFailures;

    impl CollectionObserver for IgnoredFailures {
        fn table_failed(&self, _: Option<&TableRef>, _: &Anomaly) {}
    }

    #[derive(Default)]
    struct RecordedRemovals(std::sync::Mutex<Vec<ObjectName>>);

    #[async_trait]
    impl RemovalPublisher for RecordedRemovals {
        async fn remove(&self, names: Vec<ObjectName>) -> Result<()> {
            self.0.lock().unwrap().extend(names);
            Ok(())
        }
    }

    struct TestHistory {
        publication: tokio::sync::Mutex<()>,
        epoch: AtomicU64,
        applied: AtomicU64,
        available: AtomicBool,
        mirrored: std::sync::Mutex<BTreeSet<Name>>,
        source_heads: BTreeMap<Src, SourcePosition>,
    }

    struct TestHead<'a> {
        history: &'a TestHistory,
        _lock: tokio::sync::MutexGuard<'a, ()>,
    }

    impl SourceWatermarks for TestHistory {
        fn intake_at(&self, _: &Src, _: Position) -> Option<SourcePosition> {
            None
        }
    }

    impl Edges for TestHistory {
        fn catalog(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn replica(&self, _: RangeInclusive<Position>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source(&self, _: &Src, _: RangeInclusive<SourcePosition>) -> EdgeSet {
            EdgeSet::Known(Vec::new())
        }
        fn source_heads(&self) -> Option<&BTreeMap<Src, SourcePosition>> {
            Some(&self.source_heads)
        }
    }

    #[async_trait]
    impl ReclamationHistory for TestHistory {
        async fn lock_head(&self) -> Result<Box<dyn ReclamationHead + '_>> {
            Ok(Box::new(TestHead {
                history: self,
                _lock: self.publication.lock().await,
            }))
        }
    }

    #[async_trait]
    impl ReclamationHead for TestHead<'_> {
        fn epoch(&self) -> Epoch {
            self.history.epoch.load(Ordering::Acquire)
        }
        fn position(&self) -> Position {
            self.history.applied.load(Ordering::Acquire)
        }
        fn edges(&self) -> &(dyn Edges + Sync) {
            self.history
        }

        async fn ensure_mirrored(&mut self, grants: &[CommittedGrant]) -> Result<()> {
            if !self.history.available.load(Ordering::Acquire) {
                return Err(crate::closed());
            }
            self.history
                .mirrored
                .lock()
                .unwrap()
                .extend(grants.iter().map(|grant| grant.grant().name().clone()));
            Ok(())
        }
    }

    #[tokio::test]
    async fn gc_resumes_a_committed_grant_after_mirror_failure_and_rechecks_late_uploads() {
        let history = Arc::new(TestHistory {
            publication: tokio::sync::Mutex::new(()),
            epoch: AtomicU64::new(1),
            applied: AtomicU64::new(1),
            available: AtomicBool::new(false),
            mirrored: std::sync::Mutex::new(BTreeSet::new()),
            source_heads: BTreeMap::new(),
        });
        let store: Arc<dyn ObjectStore> = Arc::new(MemoryStore::default());
        let ledger = Arc::new(ReclamationLedger::new(
            Ledger::memory(),
            Incarnation([1; 32]),
            Arc::new(Cipher::new(&[1; 32]).unwrap()),
        ));
        ledger.initialize(1, Bytes::new()).await.unwrap();
        assert!(matches!(
            ledger
                .read()
                .await
                .unwrap()
                .advance_head(1, 1, history.as_ref())
                .await
                .unwrap(),
            CasOutcome::Committed { .. }
        ));
        let writer = AllocationWriter::new(Arc::clone(&ledger), Arc::clone(&store));
        let body = Bytes::from_static(b"same bytes");
        let retired = writer
            .put_at(1, history.as_ref(), &[], body.clone())
            .await
            .unwrap();
        let retained = writer
            .put_at(1, history.as_ref(), &[], body.clone())
            .await
            .unwrap();
        writer.release(&retired).await.unwrap();

        let retired = ObjectCoordinate::Default(retired.name);
        let retained = ObjectCoordinate::Default(retained.name);
        let retired_key = retired.key().unwrap();
        let retained_key = retained.key().unwrap();
        let removals = Arc::new(RecordedRemovals::default());
        let collector = ReclamationCollector::new(history.clone(), Arc::clone(&ledger), Arc::clone(&store),
            Arc::clone(&removals) as Arc<dyn RemovalPublisher>, Arc::new(IgnoredFailures));
        let cancellation = CancellationToken::new();
        assert!(collector.collect(&cancellation).await.is_err());
        let pending = ledger.read().await.unwrap();
        assert_eq!(
            pending
                .pending_grants()
                .map(|grant| grant.grant().name().clone())
                .collect::<Vec<_>>(),
            [retired.name()]
        );
        assert_eq!(store.get(&retired_key).await.unwrap(), body);

        ledger.install(2).await.unwrap();
        history.epoch.store(2, Ordering::Release);
        history.available.store(true, Ordering::Release);
        collector.collect(&cancellation).await.unwrap();
        assert_eq!(
            *history.mirrored.lock().unwrap(),
            BTreeSet::from([retired.name()])
        );
        assert_eq!(
            removals.0.lock().unwrap().iter().map(|name| Name::Obj(*name)).collect::<Vec<_>>(),
            [retired.name()],
            "the collector appends Removed for the granted name before deleting it"
        );
        assert!(
            ledger
                .read()
                .await
                .unwrap()
                .state()
                .is_settled(&retired.name())
        );
        assert!(matches!(
            store.get(&retired_key).await,
            Err(rtdb_storage::Error::MissingObject(_))
        ));

        store.put(&retired_key, body.clone()).await.unwrap();
        collector.sweep_orphans(&cancellation).await.unwrap();
        assert!(matches!(
            store.get(&retired_key).await,
            Err(rtdb_storage::Error::MissingObject(_))
        ));
        assert_eq!(store.get(&retained_key).await.unwrap(), body);
    }
}
