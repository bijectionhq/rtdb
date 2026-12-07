//! Passive deterministic fault decorator over any [`ObjectStore`], constructible only from
//! [`Consultation`] (Pass O §3.2, N10(b)).

use std::{path::Path, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_blob::{
    error::{Error, Result},
    key::ObjectKey,
};
use rtdb_effects::deterministic::{CallSite, Consultation, ProcessIdentity};
use rtdb_value::position::PhysicalObjectPublication;

use crate::{
    Condition, ObjectObservation, ObjectRead, ObjectStore, ObservedRead, PutOutcome, StoredObject,
    Tag, TaggedRead, UploadStaging,
    fork_upload::{ForkUpload, UploadOutcome},
};

/// Passive [`ObjectStore`] decorator consulting [`Consultation`] at every store boundary call.
pub struct Faulty<S> {
    inner: S,
    consultation: Consultation,
    process: ProcessIdentity,
}

impl<S> Faulty<S> {
    pub fn new(inner: S, consultation: Consultation, process: ProcessIdentity) -> Self {
        Self {
            inner,
            consultation,
            process,
        }
    }

    async fn before(&self, operation: &'static str, detail: String) -> Result<bool> {
        let site = CallSite::new("store", operation, detail.clone());
        self.consultation
            .consult_call_async(&self.process, &site)
            .await
            .map_err(|anomaly| Error::Remote {
                key: detail,
                message: format!("{}: {}", anomaly.code, anomaly.message.unwrap_or_default()),
            })
    }

    fn lost_ack(operation: &'static str, detail: String) -> Error {
        Error::Remote {
            key: detail,
            message: format!("rtdb.store/ack-lost: deterministic fault lost {operation} reply"),
        }
    }
}

#[async_trait]
impl<S: ObjectStore + Send + Sync> ObjectStore for Faulty<S> {
    async fn head(&self, key: &ObjectKey) -> Result<StoredObject> {
        let lose_ack = self.before("head", key.to_string()).await?;
        let out = self.inner.head(key).await?;
        if lose_ack {
            return Err(Self::lost_ack("head", key.to_string()));
        }
        Ok(out)
    }

    async fn head_fresh(&self, key: &ObjectKey) -> Result<StoredObject> {
        let lose_ack = self.before("head_fresh", key.to_string()).await?;
        let out = self.inner.head_fresh(key).await?;
        if lose_ack {
            return Err(Self::lost_ack("head_fresh", key.to_string()));
        }
        Ok(out)
    }

    async fn observe_head(&self, key: &ObjectKey) -> Result<ObjectObservation<StoredObject>> {
        let lose_ack = self.before("observe_head", key.to_string()).await?;
        let out = self.inner.observe_head(key).await?;
        if lose_ack {
            return Err(Self::lost_ack("observe_head", key.to_string()));
        }
        Ok(out)
    }

    async fn read_object(&self, key: &ObjectKey, read: ObjectRead<'_>) -> Result<Bytes> {
        let lose_ack = self.before("read_object", key.to_string()).await?;
        let out = self.inner.read_object(key, read).await?;
        if lose_ack {
            return Err(Self::lost_ack("read_object", key.to_string()));
        }
        Ok(out)
    }

    async fn observe_object(
        &self,
        key: &ObjectKey,
        read: ObservedRead,
    ) -> Result<ObjectObservation<Bytes>> {
        let lose_ack = self.before("observe_object", key.to_string()).await?;
        let out = self.inner.observe_object(key, read).await?;
        if lose_ack {
            return Err(Self::lost_ack("observe_object", key.to_string()));
        }
        Ok(out)
    }

    async fn get_tail(&self, key: &ObjectKey, length: u64) -> Result<(u64, Bytes)> {
        let lose_ack = self.before("get_tail", key.to_string()).await?;
        let out = self.inner.get_tail(key, length).await?;
        if lose_ack {
            return Err(Self::lost_ack("get_tail", key.to_string()));
        }
        Ok(out)
    }

    async fn get_tagged(&self, key: &ObjectKey) -> Result<Option<(Bytes, Tag)>> {
        let lose_ack = self.before("get_tagged", key.to_string()).await?;
        let out = self.inner.get_tagged(key).await?;
        if lose_ack {
            return Err(Self::lost_ack("get_tagged", key.to_string()));
        }
        Ok(out)
    }

    async fn read_tagged(&self, key: &ObjectKey, known: &Tag) -> Result<TaggedRead> {
        let lose_ack = self.before("read_tagged", key.to_string()).await?;
        let out = self.inner.read_tagged(key, known).await?;
        if lose_ack {
            return Err(Self::lost_ack("read_tagged", key.to_string()));
        }
        Ok(out)
    }

    async fn put_if(
        &self,
        key: &ObjectKey,
        bytes: Bytes,
        condition: Condition,
        staging: UploadStaging<'_>,
    ) -> Result<PutOutcome> {
        let lose_ack = self.before("put_if", key.to_string()).await?;
        let out = self.inner.put_if(key, bytes, condition, staging).await?;
        if lose_ack {
            return Err(Self::lost_ack("put_if", key.to_string()));
        }
        Ok(out)
    }

    async fn settle_fork_upload(&self, upload: &ForkUpload) -> Result<UploadOutcome> {
        let lose_ack = self.before("settle_fork_upload", "fork-upload".into()).await?;
        let out = self.inner.settle_fork_upload(upload).await?;
        if lose_ack {
            return Err(Self::lost_ack("settle_fork_upload", "fork-upload".into()));
        }
        Ok(out)
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<bool> {
        let lose_ack = self.before("delete_tagged", key.to_string()).await?;
        let out = self.inner.delete_tagged(key, tag).await?;
        if lose_ack {
            return Err(Self::lost_ack("delete_tagged", key.to_string()));
        }
        Ok(out)
    }

    async fn put_file(
        &self,
        key: &ObjectKey,
        source: &Path,
        staging: UploadStaging<'_>,
    ) -> Result<()> {
        let lose_ack = self.before("put_file", key.to_string()).await?;
        self.inner.put_file(key, source, staging).await?;
        if lose_ack {
            return Err(Self::lost_ack("put_file", key.to_string()));
        }
        Ok(())
    }

    async fn put_file_with_publication(
        &self,
        key: &ObjectKey,
        source: &Path,
        staging: UploadStaging<'_>,
    ) -> Result<Option<PhysicalObjectPublication>> {
        let lose_ack = self
            .before("put_file_with_publication", key.to_string())
            .await?;
        let out = self
            .inner
            .put_file_with_publication(key, source, staging)
            .await?;
        if lose_ack {
            return Err(Self::lost_ack("put_file_with_publication", key.to_string()));
        }
        Ok(out)
    }

    async fn list(&self, directory: Option<&ObjectKey>) -> Result<Vec<StoredObject>> {
        let detail = directory.map_or_else(|| "/".into(), ToString::to_string);
        let lose_ack = self.before("list", detail.clone()).await?;
        let out = self.inner.list(directory).await?;
        if lose_ack {
            return Err(Self::lost_ack("list", detail));
        }
        Ok(out)
    }

    async fn list_page(
        &self,
        directory: &ObjectKey,
        after: Option<&ObjectKey>,
        limit: usize,
    ) -> Result<Vec<StoredObject>> {
        let lose_ack = self.before("list_page", directory.to_string()).await?;
        let out = self.inner.list_page(directory, after, limit).await?;
        if lose_ack {
            return Err(Self::lost_ack("list_page", directory.to_string()));
        }
        Ok(out)
    }

    async fn delete(&self, key: &ObjectKey) -> Result<()> {
        let lose_ack = self.before("delete", key.to_string()).await?;
        self.inner.delete(key).await?;
        if lose_ack {
            return Err(Self::lost_ack("delete", key.to_string()));
        }
        Ok(())
    }

    async fn copy(&self, source: &ObjectKey, destination: &ObjectKey) -> Result<()> {
        let detail = format!("{source}->{destination}");
        let lose_ack = self.before("copy", detail.clone()).await?;
        self.inner.copy(source, destination).await?;
        if lose_ack {
            return Err(Self::lost_ack("copy", detail));
        }
        Ok(())
    }

    fn bind_read_context(
        &self,
        source: &rtdb_blob::ReadContextSource,
    ) -> Option<Arc<dyn ObjectStore>> {
        self.inner.bind_read_context(source).map(|bound| {
            Arc::new(Faulty::new(
                bound,
                self.consultation.clone(),
                self.process.clone(),
            )) as Arc<dyn ObjectStore>
        })
    }
}
