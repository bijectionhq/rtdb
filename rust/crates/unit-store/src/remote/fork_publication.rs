use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{ObjectStoreExt as _, GetOptions};
use rtdb_store::{
    digest_mismatch,
    directory::registers::fork_staging::WritingForkStaging,
    error::{Error, Result},
    fork_upload::{ForkUpload, UploadFence, UploadOutcome},
    key::ObjectKey,
    sha256,
};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use uuid::Uuid;

use super::{ProviderPublication, PublicationResult, PublicationUploads, RemoteObjects, provider_error, publication_attribute};

fn unavailable(key: &ObjectKey, error: rtdb_value::error::Anomaly) -> Error {
    Error::Remote { key: key.to_string(), message: error.to_string() }
}

impl RemoteObjects {
    fn fork_provider(&self, key: &ObjectKey) -> Result<&dyn PublicationUploads> {
        self.fork_uploads.as_deref().ok_or_else(|| Error::Closed(format!("The store cannot fence fork staging at {key}")))
    }

    async fn admit_fork_upload(
        &self, key: &ObjectKey, digest: [u8; 32], length: u64, staging: &WritingForkStaging,
    ) -> Result<ForkUpload> {
        let provider = self.fork_provider(key)?;
        let path = self.path(key)?;
        let id = Uuid::new_v4();
        let reserved = provider.reserve(&path, id).await?;
        let upload = ForkUpload {
            id, key: key.clone(), length, digest,
            fence: UploadFence::Multipart(reserved.clone()),
        };
        if let Err(error) = staging.admit(&upload).await {
            // A lost admission reply and a rejected admission both leave an empty upload at most.
            provider.abort(&path, &reserved).await?;
            return Err(unavailable(key, error));
        }
        Ok(upload)
    }

    pub(super) async fn put_fork(&self, key: &ObjectKey, bytes: Bytes, staging: &WritingForkStaging) -> Result<ProviderPublication> {
        let upload = self.admit_fork_upload(key, sha256(&bytes), bytes.len() as u64, staging).await?;
        let provider = self.fork_provider(key)?;
        let path = self.path(key)?;
        let written = match provider.complete(&path, upload.multipart()?, bytes.clone()).await? {
            PublicationResult::Published { version, etag } => Ok(ProviderPublication { version, etag }),
            PublicationResult::Conflict => {
                provider.abort(&path, upload.multipart()?).await?;
                self.compare_existing(key, bytes).await
            }
        };
        staging.resolved(&upload).await.map_err(|error| unavailable(key, error))?;
        written
    }

    pub(super) async fn put_fork_file(
        &self, key: &ObjectKey, mut file: tokio::fs::File, source: &std::path::Path, staging: &WritingForkStaging,
    ) -> Result<ProviderPublication> {
        let mut digest = Sha256::new();
        let mut length = 0u64;
        let mut buffer = vec![0; 1 << 20];
        loop {
            let count = file.read(&mut buffer).await.map_err(|error| Error::io(source, error))?;
            if count == 0 { break; }
            length += count as u64;
            digest.update(&buffer[..count]);
        }
        file.rewind().await.map_err(|error| Error::io(source, error))?;
        let upload = self.admit_fork_upload(key, digest.finalize().into(), length, staging).await?;
        let provider = self.fork_provider(key)?;
        let path = self.path(key)?;
        let written = match provider.complete_file(&path, upload.multipart()?, file, length).await? {
            PublicationResult::Published { version, etag } => Ok(ProviderPublication { version, etag }),
            PublicationResult::Conflict => {
                provider.abort(&path, upload.multipart()?).await?;
                match self.read_fork_object(&upload).await? {
                    Some(written) => Ok(written),
                    None => Err(Error::ConflictingObject(key.to_string())),
                }
            }
        };
        staging.resolved(&upload).await.map_err(|error| unavailable(key, error))?;
        written
    }

    pub(super) async fn observe_fork_upload(&self, upload: &ForkUpload) -> Result<UploadOutcome> {
        let key = &upload.key;
        let path = self.path(key)?;
        self.fork_provider(key)?.abort(&path, upload.multipart()?).await?;
        Ok(match self.read_fork_object(upload).await? {
            Some(_) => UploadOutcome::Written,
            None => UploadOutcome::Abandoned,
        })
    }

    async fn read_fork_object(&self, upload: &ForkUpload) -> Result<Option<ProviderPublication>> {
        let key = &upload.key;
        let path = self.path(key)?;
        let object = match self.client.get_opts(&path, GetOptions::default()).await {
            Ok(object) => object,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(provider_error(key, error)),
        };
        let expected = upload.id.to_string();
        let own = object.attributes.get(&publication_attribute()).is_some_and(|id| id.as_ref() == expected.as_str());
        if self.is_tombstone(&object) || object.meta.size != upload.length {
            return if own { Err(digest_mismatch(key)) } else { Ok(None) };
        }
        let written = ProviderPublication { version: object.meta.version.clone(), etag: object.meta.e_tag.clone() };
        let mut bytes = object.into_stream();
        let mut digest = Sha256::new();
        let mut length = 0u64;
        while let Some(chunk) = bytes.try_next().await.map_err(|error| provider_error(key, error))? {
            length = length.saturating_add(chunk.len() as u64);
            if length > upload.length { return Err(digest_mismatch(key)); }
            digest.update(chunk);
        }
        if length == upload.length && <[u8; 32]>::from(digest.finalize()) == upload.digest {
            Ok(Some(written))
        } else if own {
            Err(digest_mismatch(key))
        } else {
            Ok(None)
        }
    }
}
