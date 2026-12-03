use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use object_store::{Error as ProviderError, ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion, path::Path};

use crate::{Error, KeyBucket, Precondition, Result, Tag, Versioning};

/// A key-home bucket over an `object_store` client, which cannot tell whether its bucket keeps versions: the
/// deployment declares it.
pub struct ObjectStoreBucket {
    name: String,
    client: Arc<dyn ObjectStore>,
    versioning: Versioning,
}

impl ObjectStoreBucket {
    /// `versioning` is what the deployment declares; [`Versioning::Versioned`] makes [`crate::KeyHome::open`] refuse it.
    pub fn new(name: impl Into<String>, client: Arc<dyn ObjectStore>, versioning: Versioning) -> Self {
        Self { name: name.into(), client, versioning }
    }
}

fn unavailable(error: ProviderError) -> Error { Error::Unavailable(error.to_string()) }

impl KeyBucket for ObjectStoreBucket {
    fn name(&self) -> &str { &self.name }

    fn versioning(&self) -> BoxFuture<'_, Result<Versioning>> { Box::pin(async move { Ok(self.versioning) }) }

    fn get<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>>> {
        Box::pin(async move {
            let response = match self.client.get(&Path::from(path)).await {
                Err(ProviderError::NotFound { .. }) => return Ok(None),
                result => result.map_err(unavailable)?,
            };
            let tag = response.meta.e_tag.clone()
                .ok_or_else(|| Error::Unavailable(format!("{} returns no entity tag for {path}", self.name)))?;
            let bytes = response.bytes().await.map_err(unavailable)?;
            Ok(Some((bytes, Tag(tag))))
        })
    }

    fn put<'a>(&'a self, path: &'a str, bytes: Bytes, condition: Option<Precondition>) -> BoxFuture<'a, Result<Tag>> {
        Box::pin(async move {
            let mode = match condition {
                None => PutMode::Overwrite,
                Some(Precondition::Absent) => PutMode::Create,
                Some(Precondition::Matches(Tag(e_tag))) => PutMode::Update(UpdateVersion { e_tag: Some(e_tag), version: None }),
            };
            match self.client.put_opts(&Path::from(path), bytes.into(), PutOptions { mode, ..Default::default() }).await {
                Ok(written) => written.e_tag.map(Tag)
                    .ok_or_else(|| Error::Unavailable(format!("{} returns no entity tag for {path}", self.name))),
                Err(ProviderError::Precondition { .. } | ProviderError::AlreadyExists { .. }) => Err(Error::Conflict),
                Err(error) => Err(unavailable(error)),
            }
        })
    }

    fn delete<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            match self.client.delete(&Path::from(path)).await {
                Ok(()) | Err(ProviderError::NotFound { .. }) => Ok(()),
                Err(error) => Err(unavailable(error)),
            }
        })
    }
}
