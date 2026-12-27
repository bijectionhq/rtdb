//! Reusable behavioural contract suite for [`BlobStore`] implementations and decorators
//! (Pass O §3.2, N10(b), N23).

#[path = "contract_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod contract_step;

use bytes::Bytes;

use crate::{
    Tag,
    error::Error,
    io_region::ReadContext,
    key::ObjectKey,
    object::{AbortOutcome, CreateOutcome, DeleteOutcome, ReplaceOutcome, StagePayload, UploadToken},
    store::{BlobStore, list_all},
};
use contract_step::AbortSeen;

/// Exercises create/occupied, replace/conflict, read/range, head, get_tagged, list_page,
/// staged upload + complete/abort, and tagged delete over any [`BlobStore`].
pub async fn exercise(store: &dyn BlobStore, prefix: &str) {
    let ctx = ReadContext::foreground();
    let k1 = ObjectKey::new(format!("{prefix}/alpha")).unwrap();
    let k2 = ObjectKey::new(format!("{prefix}/beta")).unwrap();

    reads_nothing_at(store, &ObjectKey::new(format!("{prefix}/missing")).unwrap(), &ctx).await;
    let t1 = creates_once(store, &k1, &ctx).await;
    let t2 = replaces_only_its_tag(store, &k1, &t1).await;
    let aborted = aborts_for_good(store, &k2, &ctx).await;
    completes_once(store, &k2, &aborted).await;

    let listed = list_all(store, Some(&ObjectKey::new(prefix).unwrap()), 1, &ctx).await.unwrap();
    assert_eq!(listed.len(), 2);

    deletes_only_its_tag(store, &k1, [&t1, &t2], &ctx).await;
}

async fn reads_nothing_at(store: &dyn BlobStore, missing: &ObjectKey, ctx: &ReadContext) {
    assert!(matches!(store.read(missing, None, ctx).await, Err(Error::MissingObject(_))));
    assert!(matches!(store.head(missing, ctx).await, Err(Error::MissingObject(_))));
    assert_eq!(store.get_tagged(missing, ctx).await.unwrap(), None);
}

async fn creates_once(store: &dyn BlobStore, key: &ObjectKey, ctx: &ReadContext) -> Tag {
    let CreateOutcome::Created(tag) = store.create(key, Bytes::from_static(b"hello world")).await.unwrap() else {
        panic!("expected Created");
    };
    assert_eq!(store.create(key, Bytes::from_static(b"dup")).await.unwrap(), CreateOutcome::Occupied);

    assert_eq!(store.read(key, None, ctx).await.unwrap(), Bytes::from_static(b"hello world"));
    assert_eq!(store.read(key, Some(6..11), ctx).await.unwrap(), Bytes::from_static(b"world"));
    assert_eq!(store.head(key, ctx).await.unwrap().size, 11);
    let (body, observed_tag) = store.get_tagged(key, ctx).await.unwrap().unwrap();
    assert_eq!(body, Bytes::from_static(b"hello world"));
    assert_eq!(observed_tag, tag);
    tag
}

async fn replaces_only_its_tag(store: &dyn BlobStore, key: &ObjectKey, tag: &Tag) -> Tag {
    let ReplaceOutcome::Replaced(next) = store.replace(key, tag, Bytes::from_static(b"updated")).await.unwrap() else {
        panic!("expected Replaced");
    };
    assert_eq!(store.replace(key, tag, Bytes::from_static(b"stale")).await.unwrap(), ReplaceOutcome::Conflict);
    next
}

/// A staged upload is invisible until it completes, and an aborted one cannot complete.
async fn aborts_for_good(store: &dyn BlobStore, key: &ObjectKey, ctx: &ReadContext) -> UploadToken {
    let aborted = store.stage(key, StagePayload::Bytes(Bytes::from_static(b"aborted"))).await.unwrap();
    assert!(matches!(store.read(key, None, ctx).await, Err(Error::MissingObject(_))));
    let first_abort = store.abort(&aborted).await.unwrap();
    assert!(
        contract_step::first_abort_holds(abort_seen(&first_abort)),
        "first abort of an uncompleted upload must be Revoked (fencing store) or Unconfirmed (S3/Azure): {first_abort:?}"
    );
    let second_abort = store.abort(&aborted).await.unwrap();
    assert!(
        contract_step::second_abort_holds(abort_seen(&second_abort)),
        "second abort of an uncompleted upload must not fabricate completion: {second_abort:?}"
    );
    assert!(store.complete(&aborted).await.is_err());
    aborted
}

fn abort_seen(outcome: &AbortOutcome) -> AbortSeen {
    match outcome {
        AbortOutcome::Revoked => AbortSeen::Revoked,
        AbortOutcome::AlreadyEnded { completed: None } => AbortSeen::EndedUnpublished,
        AbortOutcome::AlreadyEnded { completed: Some(_) } => AbortSeen::EndedPublished,
        AbortOutcome::Unconfirmed => AbortSeen::Unconfirmed,
    }
}

async fn completes_once(store: &dyn BlobStore, key: &ObjectKey, aborted: &UploadToken) {
    let staged = store.stage(key, StagePayload::Bytes(Bytes::from_static(b"staged-ok"))).await.unwrap();
    let CreateOutcome::Created(staged_tag) = store.complete(&staged).await.unwrap() else {
        panic!("expected Created");
    };
    let completed = store.completed(&staged).await.unwrap().expect("staged completed");
    assert_eq!(completed.tag, staged_tag);
    assert_eq!(store.completed(aborted).await.unwrap(), None);
    assert_eq!(
        store.abort(&staged).await.unwrap(),
        AbortOutcome::AlreadyEnded { completed: Some(completed) }
    );
}

async fn deletes_only_its_tag(store: &dyn BlobStore, key: &ObjectKey, [stale, held]: [&Tag; 2], ctx: &ReadContext) {
    let deleted = store.delete_tagged(key, stale).await.unwrap();
    let retained = store.get_tagged(key, ctx).await.unwrap();
    assert_eq!(
        (deleted, retained),
        (DeleteOutcome::Conflict, Some((Bytes::from_static(b"updated"), held.clone()))),
        "a stale delete must report a conflict and preserve the replacement and its tag",
    );
    assert_eq!(store.delete_tagged(key, held).await.unwrap(), DeleteOutcome::Deleted);
    assert_eq!(store.delete_tagged(key, held).await.unwrap(), DeleteOutcome::Missing);
    assert!(matches!(store.read(key, None, ctx).await, Err(Error::MissingObject(_))));
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_effects::deterministic::{
        CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed,
        TraceOutcome,
    };
    use rtdb_value::error::Anomaly;

    use super::*;
    use crate::{consulted::Consulted, memory::MemoryBlobStore};

    #[test]
    fn memory_blob_store_and_undecorated_faulty_pass_contract_suite() {
        let det = DeterministicEffects::new(Seed(10), FaultPlan::empty()).unwrap();
        let consultation = det.consultation();
        det.block_on(async move {
            let mem = MemoryBlobStore::new("contract-ns");
            exercise(mem.as_ref(), "plain").await;

            let faulty = Consulted::new(Arc::clone(&mem), consultation, ProcessIdentity::new("n1"));
            exercise(&faulty, "decorated").await;
        });
        assert!(!det.trace().is_empty());
    }

    #[test]
    fn faulty_dispatch_preserves_operation_and_typed_refusal() {
        use std::num::NonZeroUsize;
        use rtdb_value::error::{Code, ForbiddenKind, Kind};
        use crate::ChildRequest;

        const DENIED: Code = Code::new("rtdb.test/blob-denied", Kind::Forbidden(ForbiddenKind::PermissionDenied));
        let failure = Anomaly::from_code(DENIED, "denied");
        let fault = |operation: &str| CallRule {
            process: None,
            domain: "blob".into(),
            operation: Some(operation.into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: CallFault::Refuse(failure.clone()),
        };
        let plan = FaultPlan::empty()
            .with_call_rule(fault("get_if_changed"))
            .with_call_rule(fault("list_children"));
        let det = DeterministicEffects::new(Seed(12), plan).unwrap();
        let consultation = det.consultation();
        det.block_on(async move {
            let store = Consulted::new(MemoryBlobStore::new("fault-op"), consultation, ProcessIdentity::new("n"));
            let key = ObjectKey::new("objects/a").unwrap();
            let context = ReadContext::foreground();
            let error = store.get_if_changed(&key, &crate::Tag("old".into()), &context).await.unwrap_err();
            assert_eq!(Anomaly::from(error).code, DENIED);
            let request = ChildRequest { limit: NonZeroUsize::new(1).unwrap(), cursor: None };
            let error = store.list_children(&key, request, &context).await.unwrap_err();
            assert_eq!(Anomaly::from(error).code, DENIED);
        });
    }

    #[test]
    fn faulty_blob_store_injects_refuse_and_lose_ack_with_trace() {
        let plan = FaultPlan::empty()
            .with_call_rule(CallRule {
                process: Some(ProcessIdentity::new("n1")),
                domain: "blob".into(),
                operation: Some("create".into()),
                detail: None,
                occurrence: Occurrence::At(0),
                fault: CallFault::LoseAck,
            })
            .with_call_rule(CallRule {
                process: Some(ProcessIdentity::new("n1")),
                domain: "blob".into(),
                operation: Some("head".into()),
                detail: None,
                occurrence: Occurrence::At(0),
                fault: CallFault::Refuse(Anomaly::from_code(
                    rtdb_value::error::Code::new("rtdb.test/blob-head-outage", rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable)),
                    "injected head failure",
                )),
            });
        let det = DeterministicEffects::new(Seed(11), plan).unwrap();
        let consultation = det.consultation();

        det.block_on(async move {
            let mem = MemoryBlobStore::new("fault-ns");
            let faulty = Consulted::new(Arc::clone(&mem), consultation, ProcessIdentity::new("n1"));
            let key = ObjectKey::new("k/1").unwrap();
            let ctx = ReadContext::foreground();
            // LoseAck: error returned to caller, yet object landed on inner store.
            assert!(faulty.create(&key, Bytes::from_static(b"val")).await.is_err());
            assert_eq!(mem.read(&key, None, &ctx).await.unwrap(), Bytes::from_static(b"val"));
            // Refuse: head fails before hitting store.
            assert!(faulty.head(&key, &ctx).await.is_err());
        });

        let trace = det.trace();
        assert!(trace.iter().any(|e| e.operation == "create" && e.outcome == TraceOutcome::LoseAck));
        assert!(trace.iter().any(|e| {
            e.operation == "head"
                && e.outcome == TraceOutcome::Refuse("rtdb.test/blob-head-outage".into())
        }));
    }
}
