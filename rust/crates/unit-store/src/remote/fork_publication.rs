use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt;
use object_store::{Attribute, ObjectStoreExt as _, GetOptions, path::Path};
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

/// The body of a single create-only publication. Large immutable files are read in provider-sized chunks.
pub enum ForkPayload {
    Bytes(Bytes),
    File { file: tokio::fs::File, length: u64 },
}

impl ForkPayload {
    pub fn length(&self) -> u64 {
        match self {
            Self::Bytes(bytes) => bytes.len() as u64,
            Self::File { length, .. } => *length,
        }
    }

    pub async fn read_chunk(&mut self, limit: usize) -> std::io::Result<Bytes> {
        match self {
            Self::Bytes(bytes) => Ok(bytes.split_to(bytes.len().min(limit))),
            Self::File { file, length } => {
                let read = (*length).min(limit as u64) as usize;
                let mut part = vec![0; read];
                file.read_exact(&mut part).await?;
                *length -= read as u64;
                Ok(part.into())
            }
        }
    }
}

/// Grants an upload's final publication only while its staging attempt still owns admission.
pub struct ForkAttachment<'a> {
    writer: &'a WritingForkStaging,
    upload: &'a mut ForkUpload,
}

impl ForkAttachment<'_> {
    pub fn fence(&self) -> &UploadFence { &self.upload.fence }

    pub async fn arm(&mut self) -> rtdb_value::error::Result<()> {
        self.writer.arm_attachment(self.upload).await
    }
}

/// A provider's resumable create-only publication for a hidden fork.
/// Reserve returns the authority to publish before any payload can be sent.
/// Cancel must prove that authority cannot publish later, even where an already committed object exists.
#[async_trait]
pub trait ForkUploads: Send + Sync {
    async fn begin(&self, path: &Path, attempt: Uuid, length: u64) -> Result<UploadFence>;
    async fn attach(&self, path: &Path, attachment: ForkAttachment<'_>, payload: ForkPayload) -> Result<PublicationResult>;
    async fn cancel(&self, path: &Path, fence: &UploadFence) -> Result<()>;
}

#[async_trait]
impl<T: PublicationUploads + ?Sized> ForkUploads for T {
    async fn begin(&self, path: &Path, attempt: Uuid, _: u64) -> Result<UploadFence> {
        Ok(UploadFence::Multipart(PublicationUploads::reserve(self, path, attempt).await?))
    }

    async fn attach(&self, path: &Path, attachment: ForkAttachment<'_>, payload: ForkPayload) -> Result<PublicationResult> {
        let upload = multipart(path, attachment.fence())?;
        match payload {
            ForkPayload::Bytes(bytes) => self.complete(path, upload, bytes).await,
            ForkPayload::File { file, length } => self.complete_file(path, upload, file, length).await,
        }
    }

    async fn cancel(&self, path: &Path, fence: &UploadFence) -> Result<()> {
        self.abort(path, multipart(path, fence)?).await
    }
}

fn multipart<'a>(path: &Path, fence: &'a UploadFence) -> Result<&'a str> {
    match fence {
        UploadFence::Multipart(upload) => Ok(upload),
        UploadFence::Local | UploadFence::AzureStaging(_) | UploadFence::AzureAttaching(_) | UploadFence::GcsResumable(_) | UploadFence::GcsAttaching(_) => {
            Err(Error::Closed(format!("The upload for {path} names another provider")))
        }
    }
}

fn unavailable(key: &ObjectKey, error: rtdb_value::error::Anomaly) -> Error {
    Error::Remote { key: key.to_string(), message: error.to_string() }
}

impl RemoteObjects {
    fn fork_provider(&self) -> Result<&dyn ForkUploads> {
        self.fork_uploads.as_deref().ok_or_else(|| Error::Closed("The store was opened without a fork publication provider".into()))
    }

    async fn publish_fork(
        &self, key: &ObjectKey, digest: [u8; 32], payload: ForkPayload, staging: &WritingForkStaging,
    ) -> Result<ProviderPublication> {
        let provider = self.fork_provider()?;
        let path = self.path(key)?;
        let id = Uuid::new_v4();
        let length = payload.length();
        let fence = match provider.begin(&path, id, length).await {
            Ok(fence) => fence,
            Err(error @ Error::ConflictingObject(_)) => return self.read_fork_object(key, length, digest, None).await?.ok_or(error),
            Err(error) => return Err(error),
        };
        let mut upload = ForkUpload { id, key: key.clone(), length, digest, fence };
        if let Err(error) = staging.admit(&upload).await {
            provider.cancel(&path, &upload.fence).await?;
            return Err(unavailable(key, error));
        }
        let written = match provider.attach(&path, ForkAttachment { writer: staging, upload: &mut upload }, payload).await? {
            PublicationResult::Published { version, etag } => Ok(ProviderPublication { version, etag }),
            PublicationResult::Conflict => {
                provider.cancel(&path, &upload.fence).await?;
                self.read_fork_object(key, length, digest, Some(&upload)).await?.ok_or_else(|| Error::ConflictingObject(key.to_string()))
            }
        };
        staging.resolved(&upload).await.map_err(|error| unavailable(key, error))?;
        written
    }

    pub(super) async fn put_fork(&self, key: &ObjectKey, bytes: Bytes, staging: &WritingForkStaging) -> Result<ProviderPublication> {
        self.publish_fork(key, sha256(&bytes), ForkPayload::Bytes(bytes), staging).await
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
        self.publish_fork(key, digest.finalize().into(), ForkPayload::File { file, length }, staging).await
    }

    pub(super) async fn observe_fork_upload(&self, upload: &ForkUpload) -> Result<UploadOutcome> {
        let key = &upload.key;
        let path = self.path(key)?;
        self.fork_provider()?.cancel(&path, &upload.fence).await?;
        Ok(match self.read_fork_object(key, upload.length, upload.digest, Some(upload)).await? {
            Some(_) => UploadOutcome::Written,
            None => UploadOutcome::Abandoned,
        })
    }

    async fn read_fork_object(
        &self, key: &ObjectKey, expected_length: u64, expected_digest: [u8; 32], upload: Option<&ForkUpload>,
    ) -> Result<Option<ProviderPublication>> {
        let path = self.path(key)?;
        let object = match self.client.get_opts(&path, GetOptions::default()).await {
            Ok(object) => object,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(error) => return Err(provider_error(key, error)),
        };
        let own = upload.is_some_and(|upload| {
            let expected = upload.id.to_string();
            let attribute = match &upload.fence {
                UploadFence::AzureStaging(_) | UploadFence::AzureAttaching(_) => Attribute::Metadata("rtdb_publication".into()),
                UploadFence::GcsResumable(_) | UploadFence::GcsAttaching(_) | UploadFence::Multipart(_) | UploadFence::Local => publication_attribute(),
            };
            object.attributes.get(&attribute).is_some_and(|id| id.as_ref() == expected.as_str())
        });
        if self.is_tombstone(&object) || object.meta.size != expected_length {
            return if own { Err(digest_mismatch(key)) } else { Ok(None) };
        }
        let written = ProviderPublication { version: object.meta.version.clone(), etag: object.meta.e_tag.clone() };
        let mut bytes = object.into_stream();
        let mut digest = Sha256::new();
        let mut length = 0u64;
        while let Some(chunk) = bytes.try_next().await.map_err(|error| provider_error(key, error))? {
            length = length.saturating_add(chunk.len() as u64);
            if length > expected_length { return Err(digest_mismatch(key)); }
            digest.update(chunk);
        }
        if length == expected_length && <[u8; 32]>::from(digest.finalize()) == expected_digest {
            Ok(Some(written))
        } else if own {
            Err(digest_mismatch(key))
        } else {
            Ok(None)
        }
    }
}
