//! Log registers and key custody share the physical object store in local deployments.
//! Preserve the provider's conditional-write outcome in both directions.

use std::sync::Arc;

use bytes::Bytes;
use keyhome::{KeyBucket, KeyBucketError, KeyCondition, KeyOperation, KeyTag, KeyVersioning, MemoryKeyBucket};
use logkeeper_contract::{BoxFuture, ObjectOperation};
use logkeeper_proto::{Bucket, BucketListPage, Condition, Objects, RegisterError, Tag, Versioning};

pub struct RegisterMedia<B = MemoryKeyBucket>(pub B);

impl RegisterMedia {
    pub fn memory(name: impl Into<String>) -> Self { Self(MemoryKeyBucket::new(name)) }

    pub fn with_versioning(name: &str, versioning: Versioning) -> Self {
        Self(MemoryKeyBucket::with_versioning(name, match versioning {
            Versioning::Unversioned => KeyVersioning::Unversioned,
            Versioning::Versioned => KeyVersioning::Versioned,
            Versioning::Unknown => KeyVersioning::Unknown,
        }))
    }

    pub fn paths(&self) -> Vec<String> { self.0.paths() }
    pub fn lose(&self, path: &str) { self.0.lose(path); }
}

pub fn recovery_replica(scope: &str, bucket: Arc<dyn Bucket>) -> keyhome::Result<keyhome::RecoveryReplica> {
    keyhome::RecoveryReplica::open(scope, Arc::new(logkeeper_segment_keys::ProtoBucket(bucket)))
}

pub fn object_operation(operation: KeyOperation) -> ObjectOperation {
    match operation {
        KeyOperation::Get => ObjectOperation::Get,
        KeyOperation::Put => ObjectOperation::Put,
        KeyOperation::List => ObjectOperation::List,
        KeyOperation::Versioning => ObjectOperation::Versioning,
    }
}

fn failure(error: KeyBucketError) -> RegisterError {
    match error {
        KeyBucketError::Lost => RegisterError::Lost,
        KeyBucketError::Busy => RegisterError::Busy,
        KeyBucketError::Ambiguous => RegisterError::Ambiguous,
        KeyBucketError::Failed(detail) => RegisterError::Failed(detail),
        KeyBucketError::Denied { operation, object } => RegisterError::Denied { operation: object_operation(operation), object },
        KeyBucketError::Unprovisioned { object } => RegisterError::Unprovisioned { object },
    }
}

fn condition_of(condition: Condition) -> KeyCondition {
    match condition {
        Condition::Absent => KeyCondition::Absent,
        Condition::Matches(Tag(tag)) => KeyCondition::Matches(KeyTag(tag)),
    }
}

impl<B: KeyBucket> Objects for RegisterMedia<B> {
    fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            Ok(self.0.get(path).await.map_err(failure)?.map(|(bytes, tag)| (bytes, Tag(tag.0))))
        })
    }

    fn put_if<'a>(&'a self, path: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move { self.0.put_if(path, bytes, condition_of(condition)).await.map(|tag| Tag(tag.0)).map_err(failure) })
    }
}

impl<B: KeyBucket> Bucket for RegisterMedia<B> {
    fn name(&self) -> &str { self.0.name() }

    fn versioning(&self) -> BoxFuture<'_, Result<Versioning, RegisterError>> {
        Box::pin(async move {
            Ok(match self.0.versioning().await.map_err(failure)? {
                KeyVersioning::Unversioned => Versioning::Unversioned,
                KeyVersioning::Versioned => Versioning::Versioned,
                KeyVersioning::Unknown => Versioning::Unknown,
            })
        })
    }

    fn put_retired<'a>(&'a self, path: &'a str, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move { self.0.put_retired(path, condition_of(condition)).await.map(|tag| Tag(tag.0)).map_err(failure) })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, RegisterError>> {
        Box::pin(async move { Ok(self.0.list(prefix).await.map_err(failure)?.into_iter().map(|(path, _)| path).collect()) })
    }

    fn list_sizes<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<(String, Option<u64>)>, RegisterError>> {
        Box::pin(async move { self.0.list(prefix).await.map_err(failure) })
    }

    fn list_sizes_page<'a>(
        &'a self, prefix: &'a str, after: Option<&'a str>, limit: usize,
    ) -> BoxFuture<'a, Result<BucketListPage, RegisterError>> {
        Box::pin(async move {
            let page = self.0.list_page(prefix, after, limit).await.map_err(failure)?;
            Ok(BucketListPage { entries: page.entries, truncated: page.truncated })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_register_and_the_key_home_observe_the_same_conditional_write() {
        let media = Arc::new(RegisterMedia::memory("local"));
        let keys = logkeeper_segment_keys::ProtoBucket(media.clone());
        let tag = media.put_if("key", Bytes::from_static(b"first"), Condition::Absent).await.unwrap();
        use keyhome::KeyObjects;
        assert_eq!(keys.put_if("key", Bytes::new(), KeyCondition::Absent).await, Err(KeyBucketError::Lost));
        assert_eq!(keys.get("key").await.unwrap().unwrap().1.0, tag.0);
    }
}
