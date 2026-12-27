use std::sync::Arc;

use bytes::Bytes;
use bijection_object_store::{Condition, Objects, RegisterError, Tag};
use {logkeeper_proto::BoxFuture, bijection_object_store::ObjectOperation};
use bijection_object_store::TaggedObject;
use rtdb_blob::{CreateOutcome, ObjectKey, ReadContext, RegisterSpace, ReplaceOutcome, error::Error};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod head_objects_step;
use head_objects_step::{Failure, Told};

type Reply<'a, T> = BoxFuture<'a, Result<T, RegisterError>>;

/// The objects that the log tier of a node reads and writes: the heads in Logkeeper's own registers, and what RTDB keeps beside
/// a head (`rtdb_log::scoped_head::sidecar_key`) in the registers of the cell. The disposal of a database deletes the latter
/// through the same register space, so they lie there in every deployment.
pub struct HeadObjects {
    heads: Arc<dyn Objects>,
    registers: RegisterSpace,
}

impl HeadObjects {
    pub fn new(heads: Arc<dyn Objects>, registers: RegisterSpace) -> Self { Self { heads, registers } }

    /// The key within the cell's registers, or `None` for an object of Logkeeper.
    fn beside_head(&self, key: &str) -> Result<Option<ObjectKey>, RegisterError> {
        if !head_objects_step::lies_below(key.as_bytes(), self.registers.prefix().as_str().as_bytes()) { return Ok(None); }
        let key = ObjectKey::new(key).map_err(|error| RegisterError::Failed(error.to_string()))?;
        Ok(key.strip_prefix(self.registers.prefix()))
    }
}

impl Objects for HeadObjects {
    fn get<'a>(&'a self, key: &'a str) -> Reply<'a, Option<(Bytes, Tag)>> {
        Box::pin(async move {
            let Some(kept) = self.beside_head(key)? else { return self.heads.get(key).await };
            self.registers.get_tagged(&kept, &ReadContext::foreground()).await.map_err(|error| unread(key, error))
        })
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> Reply<'a, Tag> {
        Box::pin(async move {
            let Some(kept) = self.beside_head(key)? else { return self.heads.put_if(key, bytes, condition).await };
            let unwritten = |error| unwritten(key, error);
            match condition {
                Condition::Absent => match self.registers.create(&kept, bytes).await.map_err(unwritten)? {
                    CreateOutcome::Created(tag) => Ok(tag),
                    CreateOutcome::Occupied => Err(RegisterError::Lost),
                },
                Condition::Matches(tag) => match self.registers.replace(&kept, &tag, bytes).await.map_err(unwritten)? {
                    ReplaceOutcome::Replaced(tag) => Ok(tag),
                    ReplaceOutcome::Conflict => Err(RegisterError::Lost),
                },
            }
        })
    }

    fn get_if_changed<'a>(&'a self, key: &'a str, known: Option<&'a Tag>) -> Reply<'a, TaggedObject> {
        Box::pin(async move {
            let Some(kept) = self.beside_head(key)? else { return self.heads.get_if_changed(key, known).await };
            let context = ReadContext::foreground();
            let read = match known {
                Some(known) => self.registers.get_if_changed(&kept, known, &context).await,
                None => self.registers.get_tagged(&kept, &context).await
                    .map(|found| found.map_or(TaggedObject::Missing, |(bytes, tag)| TaggedObject::Changed(bytes, tag))),
            };
            read.map_err(|error| unread(key, error))
        })
    }
}

fn unread(key: &str, error: Error) -> RegisterError {
    told(head_objects_step::read_told(failure(&error)), ObjectOperation::Get, key, &error)
}

/// After an error that leaves a doubt the caller reads the object.
fn unwritten(key: &str, error: Error) -> RegisterError {
    told(head_objects_step::write_told(failure(&error)), ObjectOperation::Put, key, &error)
}

fn failure(error: &Error) -> Failure {
    match error {
        Error::PermissionDenied { .. } => Failure::Denied,
        Error::InvalidKey(_) => Failure::BadKey,
        Error::Unsent(_) | Error::IoLaneFull => Failure::Unsent,
        _ => Failure::Unknown,
    }
}

fn told(told: Told, operation: ObjectOperation, key: &str, error: &Error) -> RegisterError {
    match told {
        Told::Denied => RegisterError::denied(operation, key),
        Told::Failed => RegisterError::Failed(error.to_string()),
        Told::Busy => RegisterError::Busy,
        Told::Ambiguous => RegisterError::Ambiguous,
    }
}

#[cfg(test)]
mod tests {
    use rtdb_domain::placement::DbRef;
    use rtdb_log::{EvidenceKind, LastHead, delete_evidence, memory::named, scoped_head::{ScopedHeadRegisters, sidecar_key}};
    use rtdb_store::register::RegisterStore;
    use uuid::Uuid;

    use super::*;

    fn db() -> DbRef { named("cell", "pool").db(Uuid::from_u128(1)) }

    #[tokio::test]
    async fn disposal_deletes_from_the_cells_registers_the_evidence_that_a_node_kept() {
        let heads = Arc::new(logkeeper_testkit::MemoryRegisters::new());
        let store = RegisterStore::in_memory();
        let node = ScopedHeadRegisters::new(Arc::new(HeadObjects::new(heads.clone(), store.space().clone())));
        let body = Bytes::from_static(b"order");
        let digest = node.keep_evidence(&db(), EvidenceKind::Terminal, body.clone()).await.unwrap();
        assert_eq!(node.keep_evidence(&db(), EvidenceKind::Terminal, body.clone()).await, Ok(digest), "a repeat finds its own");
        assert_eq!(node.evidence(&db(), EvidenceKind::Terminal, digest).await, Ok(body));
        assert!(node.evidence(&db(), EvidenceKind::FenceSeal, digest).await.is_err());
        let alone = ScopedHeadRegisters::new(heads);
        assert!(alone.evidence(&db(), EvidenceKind::Terminal, digest).await.is_err(), "Logkeeper's registers hold none");

        delete_evidence(store.space(), &db(), LastHead::Unborn).await.unwrap();
        assert!(node.evidence(&db(), EvidenceKind::Terminal, digest).await.is_err());
    }

    #[tokio::test]
    async fn heads_and_the_objects_beside_them_are_each_put_under_a_condition_in_their_own_registers() {
        let heads = Arc::new(logkeeper_testkit::MemoryRegisters::new());
        let objects = HeadObjects::new(heads.clone(), RegisterStore::in_memory().space().clone());
        for (key, in_heads) in [(logkeeper_proto::locator::head_key(&rtdb_log::log_address::log_ref(&db())), true), (sidecar_key(&db(), "held-votes"), false)] {
            let first = objects.put_if(&key, Bytes::from_static(b"one"), Condition::Absent).await.unwrap();
            assert_eq!(objects.put_if(&key, Bytes::from_static(b"two"), Condition::Absent).await, Err(RegisterError::Lost));
            assert!(matches!(objects.get_if_changed(&key, Some(&first)).await, Ok(TaggedObject::Unchanged)));
            objects.put_if(&key, Bytes::from_static(b"two"), Condition::Matches(first.clone())).await.unwrap();
            assert_eq!(objects.put_if(&key, Bytes::from_static(b"three"), Condition::Matches(first)).await, Err(RegisterError::Lost));
            assert_eq!(objects.get(&key).await.unwrap().unwrap().0, "two");
            assert_eq!(heads.get(&key).await.unwrap().is_some(), in_heads);
        }
    }
}
