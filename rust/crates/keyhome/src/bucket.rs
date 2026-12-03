use std::collections::BTreeMap;

use bytes::Bytes;
use futures::future::BoxFuture;

use crate::{Error, Result};

/// An object's entity tag, which a conditional write names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Tag(pub String);

/// What a conditional write requires of the object it replaces.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Precondition {
    Absent,
    Matches(Tag),
}

/// Whether a bucket keeps the versions an overwrite leaves behind.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Versioning {
    Unversioned,
    Versioned,
    /// The client cannot tell; the deployment declares the bucket unversioned.
    Unknown,
}

/// One of the key home's two buckets.
pub trait KeyBucket: Send + Sync {
    /// The bucket's name, which two key-home buckets never share.
    fn name(&self) -> &str;

    fn versioning(&self) -> BoxFuture<'_, Result<Versioning>>;

    fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>>>;

    /// Writes `bytes` at `path`, refusing [`Error::Conflict`] where `condition` does not hold.
    fn put<'a>(&'a self, path: &'a str, bytes: Bytes, condition: Option<Precondition>) -> BoxFuture<'a, Result<Tag>>;

    /// Deletes the object at `path`, unconditionally; a missing object is deleted already.
    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { Err(Error::Unsupported(format!("{} deletes no key object, not {path}", self.name()))) })
    }
}

/// An in-memory bucket, for tests and single-process tools.
pub struct MemoryKeyBucket {
    name: String,
    versioning: Versioning,
    state: parking_lot::Mutex<(BTreeMap<String, (Bytes, u64)>, u64)>,
}

impl MemoryKeyBucket {
    pub fn new(name: impl Into<String>) -> Self { Self::with_versioning(name, Versioning::Unversioned) }

    pub fn with_versioning(name: impl Into<String>, versioning: Versioning) -> Self {
        Self { name: name.into(), versioning, state: parking_lot::Mutex::default() }
    }

    /// Every path the bucket holds.
    pub fn paths(&self) -> Vec<String> { self.state.lock().0.keys().cloned().collect() }
}

impl KeyBucket for MemoryKeyBucket {
    fn name(&self) -> &str { &self.name }

    fn versioning(&self) -> BoxFuture<'_, Result<Versioning>> { Box::pin(async move { Ok(self.versioning) }) }

    fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>>> {
        let found = self.state.lock().0.get(path).map(|(bytes, tag)| (bytes.clone(), Tag(tag.to_string())));
        Box::pin(async move { Ok(found) })
    }

    fn put<'a>(&'a self, path: &'a str, bytes: Bytes, condition: Option<Precondition>) -> BoxFuture<'a, Result<Tag>> {
        let written = {
            let mut state = self.state.lock();
            let current = state.0.get(path).map(|(_, tag)| Tag(tag.to_string()));
            let holds = match &condition {
                None => true,
                Some(Precondition::Absent) => current.is_none(),
                Some(Precondition::Matches(tag)) => current.as_ref() == Some(tag),
            };
            if holds {
                state.1 += 1;
                let tag = state.1;
                state.0.insert(path.to_owned(), (bytes, tag));
                Ok(Tag(tag.to_string()))
            } else {
                Err(Error::Conflict)
            }
        };
        Box::pin(async move { written })
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<()>> {
        self.state.lock().0.remove(path);
        Box::pin(async { Ok(()) })
    }
}
