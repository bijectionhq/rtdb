//! Reusable behavioural contract suite for [`ObjectStore`] implementations and decorators
//! (Pass O §3.2, N10(b), N23).

use bytes::Bytes;
use rtdb_blob::{error::Error, key::ObjectKey};

use crate::{
    Condition, ObjectRead, ObjectStore, PutOutcome, UploadStaging, sha256,
};

/// Exercises conditional create/replace, immutable retry, digest/size/range reads, listing,
/// and tagged/unconditional deletion over any [`ObjectStore`].
pub async fn exercise(store: &dyn ObjectStore, prefix: &str) {
    let k1 = ObjectKey::new(format!("{prefix}/a")).unwrap();
    let k2 = ObjectKey::new(format!("{prefix}/b")).unwrap();
    let missing = ObjectKey::new(format!("{prefix}/missing")).unwrap();

    assert!(matches!(
        store.read_object(&missing, ObjectRead::Whole).await,
        Err(Error::MissingObject(_))
    ));
    assert_eq!(store.get_tagged(&missing).await.unwrap(), None);

    let payload = Bytes::from_static(b"rtdb-store-contract");
    let PutOutcome::Applied(t1) = store
        .put_if(&k1, payload.clone(), Condition::Absent, UploadStaging::Plain)
        .await
        .unwrap()
    else {
        panic!("expected Applied");
    };
    assert_eq!(
        store
            .put_if(&k1, payload.clone(), Condition::Absent, UploadStaging::Plain)
            .await
            .unwrap(),
        PutOutcome::Conflict
    );
    assert!(matches!(
        store
            .put_if(
                &k1,
                payload.clone(),
                Condition::AbsentOrIdentical,
                UploadStaging::Plain,
            )
            .await
            .unwrap(),
        PutOutcome::Applied(_)
    ));

    let digest = sha256(&payload);
    assert_eq!(
        store
            .read_object(&k1, ObjectRead::Expecting(&digest))
            .await
            .unwrap(),
        payload
    );
    assert_eq!(
        store.read_object(&k1, ObjectRead::Range(5..10)).await.unwrap(),
        Bytes::from_static(b"store")
    );
    assert_eq!(store.head(&k1).await.unwrap().size, payload.len() as u64);

    let next = Bytes::from_static(b"rtdb-store-v2");
    let PutOutcome::Applied(t2) = store
        .put_if(&k1, next.clone(), Condition::Matches(t1.clone()), UploadStaging::Plain)
        .await
        .unwrap()
    else {
        panic!("expected CAS Applied");
    };
    assert_eq!(
        store
            .put_if(&k1, Bytes::from_static(b"stale"), Condition::Matches(t1.clone()), UploadStaging::Plain)
            .await
            .unwrap(),
        PutOutcome::Conflict
    );

    store.put(&k2, Bytes::from_static(b"second")).await.unwrap();
    let listed = store
        .list(Some(&ObjectKey::new(prefix).unwrap()))
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);

    assert!(!store.delete_tagged(&k1, &t1).await.unwrap());
    assert!(store.delete_tagged(&k1, &t2).await.unwrap());
    store.delete(&k2).await.unwrap();
    assert!(matches!(store.head(&k2).await, Err(Error::MissingObject(_))));
}

#[cfg(test)]
mod tests {
    use rtdb_effects::deterministic::{
        CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed,
        TraceOutcome,
    };
    use rtdb_value::error::{Anomaly, AnomalyCategory};

    use super::*;
    use crate::{faulty::Faulty, memory::MemoryStore};

    #[test]
    fn memory_store_and_undecorated_faulty_pass_contract_suite() {
        let det = DeterministicEffects::new(Seed(20), FaultPlan::empty()).unwrap();
        let consultation = det.consultation();
        det.block_on(async move {
            let mem = MemoryStore::new();
            exercise(&mem, "plain").await;

            let faulty = Faulty::new(mem, consultation, ProcessIdentity::new("n1"));
            exercise(&faulty, "decorated").await;
        });
        assert!(!det.trace().is_empty());
    }

    #[test]
    fn memory_store_counts_lists_per_directory_and_reads_under_a_directory() {
        let det = DeterministicEffects::new(Seed(22), FaultPlan::empty()).unwrap();
        det.block_on(async move {
            let mem = MemoryStore::new();
            let rows = ObjectKey::new("~objects").unwrap();
            let roots = ObjectKey::new("roots").unwrap();
            let row = ObjectKey::new("~objects/a").unwrap();
            let root = ObjectKey::new("roots/a").unwrap();
            mem.put(&row, Bytes::from_static(b"row")).await.unwrap();
            mem.put(&root, Bytes::from_static(b"root")).await.unwrap();

            mem.read_object(&root, ObjectRead::Whole).await.unwrap();
            assert_eq!(mem.reads_under(&rows), 0);
            mem.read_object(&row, ObjectRead::Range(0..1)).await.unwrap();
            assert!(mem.read_object(&ObjectKey::new("~objects/absent").unwrap(), ObjectRead::Whole).await.is_err());
            assert_eq!(mem.reads_under(&rows), 2);
            assert_eq!(mem.reads_under(&roots), 1);

            assert_eq!(mem.list_count(&roots), 0);
            mem.list(Some(&roots)).await.unwrap();
            mem.list(Some(&roots)).await.unwrap();
            mem.list(None).await.unwrap();
            assert_eq!(mem.list_count(&roots), 2);
            assert_eq!(mem.list_count(&rows), 0);
            assert_eq!(mem.clone().list_count(&roots), 2, "clones share their observations");
        });
    }

    #[test]
    fn faulty_store_injects_lose_ack_and_refuse_and_records_trace() {
        let plan = FaultPlan::empty()
            .with_call_rule(CallRule {
                process: Some(ProcessIdentity::new("n1")),
                domain: "store".into(),
                operation: Some("put_if".into()),
                detail: None,
                occurrence: Occurrence::At(0),
                fault: CallFault::LoseAck,
            })
            .with_call_rule(CallRule {
                process: Some(ProcessIdentity::new("n1")),
                domain: "store".into(),
                operation: Some("head".into()),
                detail: None,
                occurrence: Occurrence::At(0),
                fault: CallFault::Refuse(Anomaly::new(
                    AnomalyCategory::Unavailable,
                    "rtdb.test/store-head-outage",
                    "injected store head failure",
                )),
            });
        let det = DeterministicEffects::new(Seed(21), plan).unwrap();
        let consultation = det.consultation();

        det.block_on(async move {
            let mem = MemoryStore::new();
            let faulty = Faulty::new(mem.clone(), consultation, ProcessIdentity::new("n1"));
            let key = ObjectKey::new("k/1").unwrap();
            assert!(
                faulty
                    .put_if(&key, Bytes::from_static(b"landed"), Condition::Absent, UploadStaging::Plain)
                    .await
                    .is_err()
            );
            assert_eq!(
                mem.read_object(&key, ObjectRead::Whole).await.unwrap(),
                Bytes::from_static(b"landed")
            );
            assert!(faulty.head(&key).await.is_err());
        });

        let trace = det.trace();
        assert!(trace.iter().any(|e| e.operation == "put_if" && e.outcome == TraceOutcome::LoseAck));
        assert!(trace.iter().any(|e| {
            e.operation == "head"
                && e.outcome == TraceOutcome::Refuse("rtdb.test/store-head-outage".into())
        }));
    }
}
