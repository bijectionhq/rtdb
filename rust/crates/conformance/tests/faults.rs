use rtdb_store::ObjectStore as _;
use rtdb_store::ObjectRead;
use async_trait::async_trait;
use rtdb_unit_store::ReservedReads;
use bytes::Bytes;
use rtdb_conformance::faults::{Action, EventKind, FaultSchedule, FaultStore, GateDecision, KeyMatch, Operation, Phase, Rule};
use rtdb_testkit::memory_store::MemoryStore;
use rtdb_store::StoredObject;
use rtdb_blob::{error::Error, key::ObjectKey, error::Result};
use rtdb_unit_store::{ObjectStore, object_store::ReadReservation};
use std::{future::{Future, pending, poll_fn}, path::Path, sync::{Arc, atomic::{AtomicBool, Ordering}}, task::Poll};

fn rule(operation: Operation, phase: Phase, action: Action) -> Rule {
    Rule { owner: "database".into(), operation, phase, key: KeyMatch::Any, occurrence: 1, action }
}

#[tokio::test]
async fn ordered_fault_completions_preserve_already_applied_effects() {
    let key = ObjectKey::new("checkpoint").unwrap();
    let receipt_key = ObjectKey::new("receipt").unwrap();
    let after_put = |key: &ObjectKey, gate: &str| {
        let mut selected = rule(Operation::Put, Phase::After, Action::Hold(gate.into()));
        selected.key = KeyMatch::Exact(key.to_string());
        selected
    };
    let schedule = FaultSchedule::new(vec![after_put(&key, "object"), after_put(&receipt_key, "receipt")], 64).unwrap();
    let objects = Arc::new(MemoryStore::default());
    let store = FaultStore::new(objects.clone(), "database".into(), schedule.clone());
    let object = tokio::spawn({
        let key = key.clone();
        let store = Arc::clone(&store);
        async move { store.put(&key, Bytes::from_static(b"manifest")).await }
    });
    let write = tokio::spawn({
        let receipt_key = receipt_key.clone();
        async move { store.put(&receipt_key, Bytes::from_static(b"commit")).await }
    });

    schedule.wait_for_rule(0).await.unwrap();
    schedule.wait_for_rule(1).await.unwrap();
    assert_eq!(objects.read_object(&key, ObjectRead::Whole).await.unwrap(), Bytes::from_static(b"manifest"));
    assert_eq!(objects.read_object(&receipt_key, ObjectRead::Whole).await.unwrap(), Bytes::from_static(b"commit"));

    let decision = GateDecision::Fail("lost commit reply".into());
    schedule.resolve_gate("receipt", decision.clone()).unwrap();
    schedule.resolve_gate("receipt", decision).unwrap();
    assert!(schedule.release("receipt").is_err());
    let lost = schedule.wait_for_rule_completion(1).await.unwrap();
    assert_eq!(lost.kind, EventKind::InjectedFailure);
    assert_eq!(lost.detail.as_deref(), Some("lost commit reply"));
    assert!(write.await.unwrap().is_err());

    schedule.release("object").unwrap();
    let delivered = schedule.wait_for_rule_completion(0).await.unwrap();
    assert_eq!(delivered.kind, EventKind::Released);
    assert!(lost.sequence < delivered.sequence);
    object.await.unwrap().unwrap();
    schedule.assert_exhausted().unwrap();
}

#[derive(Default)]
struct PendingRead { inner: MemoryStore, started: AtomicBool, dropped: AtomicBool }
struct ReadGuard<'a>(&'a AtomicBool);
impl Drop for ReadGuard<'_> { fn drop(&mut self) { self.0.store(true, Ordering::SeqCst); } }
#[async_trait]
impl rtdb_store::ObjectStore for PendingRead {
    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
        match read {
            ObjectRead::Range(range) => self.inner.read_object(key, ObjectRead::Range(range)).await,
            ObjectRead::FreshExact(length) => rtdb_store::read_fresh_exact(self, key, length).await,
            ObjectRead::Whole | ObjectRead::Expecting(_) | ObjectRead::Sealed(_) | ObjectRead::Fresh => {
                let _guard = ReadGuard(&self.dropped);
                self.started.store(true, Ordering::SeqCst);
                pending().await
            }
        }
    }
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> { self.inner.head(key).await }
    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(bytes::Bytes, rtdb_store::Tag)>> {
        self.inner.get_tagged(key).await
    }
    async fn put_if(&self, key: &ObjectKey, bytes: Bytes, precondition: rtdb_store::Condition) -> Result<rtdb_store::PutOutcome> { self.inner.put_if(key, bytes, precondition).await }
    async fn put_file(&self, key: &ObjectKey, path: &Path) -> Result<()> { self.inner.put_file(key, path).await }
    async fn list(&self, key: Option<&ObjectKey>) -> Result<Vec<StoredObject>> { self.inner.list(key).await }
    async fn delete(&self, key: &ObjectKey) -> Result<()> { self.inner.delete(key).await }
}

#[async_trait]
impl ObjectStore for PendingRead {
    async fn put_unit(&self, name: &rtdb_unit_store::unit_name::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, bytes: Bytes) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> {
        let stored = rtdb_unit_store::StoredUnit { sha256: rtdb_store::sha256(&bytes), length: bytes.len() as u64, sealed: None };
        self.put(name.key(), bytes).await?;
        Ok(stored)
    }
    async fn put_unit_file(&self, name: &rtdb_unit_store::unit_name::UnitName, _form: rtdb_columnar::page_layout::ObjectForm, source: &Path) -> rtdb_blob::error::Result<rtdb_unit_store::StoredUnit> {
        let path = source.to_path_buf();
        let (sha256, length) = tokio::task::spawn_blocking(move || rtdb_store::file_sha256(&path))
            .await
            .map_err(|error| rtdb_blob::error::Error::Task(error.to_string()))??;
        self.put_file(name.key(), source).await?;
        Ok(rtdb_unit_store::StoredUnit { sha256, length, sealed: None })
    }
}

impl ReservedReads for PendingRead {}

#[tokio::test]
async fn cancelling_a_pending_provider_records_abandonment_and_drops_the_provider_future() {
    let schedule = FaultSchedule::new(vec![], 32).unwrap();
    let provider = Arc::new(PendingRead::default());
    let store = FaultStore::new(provider.clone(), "database".into(), schedule.clone());
    let key = ObjectKey::new("tables/t/data/page.arrow").unwrap();
    let mut read = Box::pin(store.read_object(&key, ObjectRead::Whole));
    poll_fn(|context| { assert!(read.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
    assert!(provider.started.load(Ordering::SeqCst));
    assert!(schedule.assert_exhausted().is_err());
    drop(read);
    assert!(provider.dropped.load(Ordering::SeqCst));
    schedule.assert_exhausted().unwrap();
    let events = schedule.events();
    let started = events.iter().find(|event| event.kind == EventKind::ProviderStarted).unwrap();
    let ended: Vec<_> = events.iter().filter(|event| event.hit == started.hit).collect();
    assert_eq!(ended.len(), 2);
    assert_eq!(ended[1].kind, EventKind::ProviderAbandoned);
    assert_eq!(ended[1].point.operation, Operation::Get);
    assert_eq!(ended[1].point.key.as_deref(), Some(key.as_str()));
    assert!(!events.iter().any(|event| event.point.phase == Phase::After));
}

#[tokio::test]
async fn trace_capacity_exhausted_by_provider_abandonment_cannot_establish_a_scenario() {
    let schedule = FaultSchedule::new(vec![], 3).unwrap();
    let provider = Arc::new(PendingRead::default());
    let store = FaultStore::new(provider.clone(), "database".into(), schedule.clone());
    let key = ObjectKey::new("tables/t/data/page.arrow").unwrap();
    let mut read = Box::pin(store.read_object(&key, ObjectRead::Whole));
    poll_fn(|context| { assert!(read.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
    drop(read);
    assert!(provider.dropped.load(Ordering::SeqCst));
    assert!(schedule.assert_exhausted().is_err());
    assert_eq!(schedule.events().len(), 3);
}

#[tokio::test]
async fn publication_failure_after_put_keeps_identical_retry_bytes() {
    let schedule = FaultSchedule::new(vec![rule(Operation::Put, Phase::After, Action::Fail("lost object acknowledgement".into()))], 128).unwrap();
    let inner = Arc::new(MemoryStore::default());
    let store = FaultStore::new(inner.clone(), "database".into(), schedule.clone());
    let key = ObjectKey::new("tables/t/meta/trie.arrow").unwrap();
    let payload = Bytes::from_static(b"immutable metadata");
    assert!(store.put(&key, payload.clone()).await.is_err());
    assert_eq!(inner.read_object(&key, ObjectRead::Whole).await.unwrap(), payload);
    store.put(&key, payload.clone()).await.unwrap();
    assert_eq!(store.read_object(&key, ObjectRead::Whole).await.unwrap(), payload);
    assert!(store.put(&key, Bytes::from_static(b"different retry")).await.is_err());
    schedule.assert_exhausted().unwrap();
    assert!(schedule.events().iter().any(|event| event.kind == EventKind::InjectedFailure));
    assert!(schedule.events().iter().any(|event| event.kind == EventKind::ProviderFailure));
}

#[tokio::test]
async fn publication_failure_before_put_leaves_no_completion_marker() {
    let schedule = FaultSchedule::new(vec![rule(Operation::Put, Phase::Before, Action::Fail("before publication".into()))], 32).unwrap();
    let inner = Arc::new(MemoryStore::default());
    let store = FaultStore::new(inner.clone(), "database".into(), schedule.clone());
    let key = ObjectKey::new("blocks/00000000.binpb").unwrap();
    assert!(store.put(&key, Bytes::from_static(b"block")).await.is_err());
    assert!(inner.head(&key).await.is_err());
    schedule.assert_exhausted().unwrap();
}

#[tokio::test]
async fn gates_release_on_the_recorded_occurrence_and_close_wakes_remaining_waiters() {
    let mut selected = rule(Operation::Delete, Phase::Before, Action::Hold("before-delete".into()));
    selected.occurrence = 2;
    selected.key = KeyMatch::Prefix("tables/t/meta/".into());
    let schedule = FaultSchedule::new(vec![selected], 128).unwrap();
    let inner = Arc::new(MemoryStore::default());
    let store = FaultStore::new(inner, "database".into(), schedule.clone());
    let key = ObjectKey::new("tables/t/meta/trie.arrow").unwrap();
    store.delete(&key).await.unwrap();
    let mut deletion = Box::pin(store.delete(&key));
    poll_fn(|context| { assert!(deletion.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
    schedule.wait_for_rule(0).await.unwrap();
    schedule.release("before-delete").unwrap();
    deletion.await.unwrap();
    schedule.assert_exhausted().unwrap();
    schedule.close();
    assert!(schedule.release("before-delete").is_err());

    let schedule = FaultSchedule::new(vec![rule(Operation::Delete, Phase::Before, Action::Hold("blocked".into()))], 32).unwrap();
    let store = FaultStore::new(Arc::new(MemoryStore::default()), "database".into(), schedule.clone());
    let mut deletion = Box::pin(store.delete(&key));
    poll_fn(|context| { assert!(deletion.as_mut().poll(context).is_pending()); Poll::Ready(()) }).await;
    schedule.close();
    assert!(deletion.await.is_err());
    schedule.assert_exhausted().unwrap();
}

#[tokio::test]
async fn missing_fault_injections_and_trace_overflow_cannot_establish_a_scenario() {
    let schedule = FaultSchedule::new(vec![rule(Operation::Put, Phase::Before, Action::Fail("never reached".into()))], 8).unwrap();
    assert!(schedule.assert_exhausted().is_err());
    let schedule = FaultSchedule::new(vec![], 1).unwrap();
    let store = FaultStore::new(Arc::new(MemoryStore::default()), "database".into(), schedule.clone());
    assert!(store.list(None).await.is_err());
    assert!(schedule.assert_exhausted().is_err());
}
