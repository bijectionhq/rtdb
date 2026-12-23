//! Passive deterministic fault decorator over any [`BlobStore`], constructible only from
//! [`Consultation`] (Pass O §3.2, N10(b)).

use logkeeper_proto::ForkCancellation;
use crate::{Tag, TaggedObject};
use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_effects::deterministic::{CallEffect, CallSite, Consultation, ProcessIdentity};
use rtdb_value::error::{Anomaly, Code, Kind, UnavailableKind};

const ACK_LOST: Code = Code::new("rtdb.blob/ack-lost", Kind::Unavailable(UnavailableKind::OutcomeUnknown));

use crate::{
    error::{Error, Result},
    io_region::ReadContext,
    key::ObjectKey,
    namespace::NamespaceId,
    object::{
        AbortOutcome, BlobMeta, ChildPage, ChildRequest, CreateOutcome, DeleteOutcome,
        ExpectedObject, ForkReply, ForkUploadId, ForkUploadToken, ListContinuation, ListPage,
        ReplaceOutcome, StagePayload, UploadToken,
    },
    store::BlobStore,
};

/// Passive [`BlobStore`] decorator consulting [`Consultation`] on every port call.
pub struct Faulty<B> {
    inner: B,
    consultation: Consultation,
    process: ProcessIdentity,
}

impl<B> Faulty<B> {
    pub fn new(inner: B, consultation: Consultation, process: ProcessIdentity) -> Self {
        Self {
            inner,
            consultation,
            process,
        }
    }

    async fn before(&self, operation: &'static str, detail: String) -> Result<bool> {
        let site = CallSite::new("blob", operation, detail);
        self.consultation.consult_call_async(&self.process, &site).await.map_err(Error::from)
    }

    async fn before_effect(&self, operation: &'static str, detail: String) -> Result<CallEffect> {
        let site = CallSite::new("blob", operation, detail);
        self.consultation.consult_call_effect_async(&self.process, &site).await.map_err(Error::from)
    }

    fn corrupt_payload(bytes: Bytes) -> Bytes {
        if bytes.is_empty() {
            return Bytes::from_static(&[0xFF]);
        }
        let mut buf = bytes.to_vec();
        let middle = buf.len() / 2;
        if let Some(byte) = buf.get_mut(middle) { *byte ^= 0x5A; }
        Bytes::from(buf)
    }

    fn lost_ack(operation: &'static str, detail: String) -> Error {
        Anomaly::from_code(ACK_LOST, format!("Deterministic fault lost {operation} reply for {detail}")).into()
    }
}

#[async_trait]
impl<B: BlobStore + Send + Sync> BlobStore for Faulty<B> {
    fn namespace(&self) -> &NamespaceId {
        self.inner.namespace()
    }

    fn certifies_tagged_absence(&self) -> bool {
        self.inner.certifies_tagged_absence()
    }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        let lose_ack = self.before("create", key.to_string()).await?;
        let out = self.inner.create(key, bytes).await?;
        if lose_ack {
            return Err(Self::lost_ack("create", key.to_string()));
        }
        Ok(out)
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        let lose_ack = self.before("replace", key.to_string()).await?;
        let out = self.inner.replace(key, tag, bytes).await?;
        if lose_ack {
            return Err(Self::lost_ack("replace", key.to_string()));
        }
        Ok(out)
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        let lose_ack = self.before("delete_tagged", key.to_string()).await?;
        let out = self.inner.delete_tagged(key, tag).await?;
        if lose_ack {
            return Err(Self::lost_ack("delete_tagged", key.to_string()));
        }
        Ok(out)
    }

    async fn read(&self, key: &ObjectKey, range: Option<Range<u64>>, ctx: &ReadContext) -> Result<Bytes> {
        let effect = self.before_effect("read", key.to_string()).await?;
        let out = self.inner.read(key, range, ctx).await?;
        match effect {
            CallEffect::Proceed => Ok(out),
            CallEffect::LoseAck => Err(Self::lost_ack("read", key.to_string())),
            CallEffect::CorruptBytes => Ok(Self::corrupt_payload(out)),
        }
    }

    async fn head(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<BlobMeta> {
        let lose_ack = self.before("head", key.to_string()).await?;
        let out = self.inner.head(key, ctx).await?;
        if lose_ack {
            return Err(Self::lost_ack("head", key.to_string()));
        }
        Ok(out)
    }

    async fn get_tagged(&self, key: &ObjectKey, ctx: &ReadContext) -> Result<Option<(Bytes, Tag)>> {
        let effect = self.before_effect("get_tagged", key.to_string()).await?;
        let out = self.inner.get_tagged(key, ctx).await?;
        match effect {
            CallEffect::Proceed => Ok(out),
            CallEffect::LoseAck => Err(Self::lost_ack("get_tagged", key.to_string())),
            CallEffect::CorruptBytes => Ok(out.map(|(bytes, tag)| (Self::corrupt_payload(bytes), tag))),
        }
    }

    async fn get_if_changed(&self, key: &ObjectKey, known: &Tag, ctx: &ReadContext) -> Result<TaggedObject> {
        let lose_ack = self.before("get_if_changed", key.to_string()).await?;
        let out = self.inner.get_if_changed(key, known, ctx).await?;
        if lose_ack {
            return Err(Self::lost_ack("get_if_changed", key.to_string()));
        }
        Ok(out)
    }

    async fn list_page(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        let detail = prefix.map_or_else(|| "/".into(), ToString::to_string);
        let lose_ack = self.before("list_page", detail.clone()).await?;
        let out = self.inner.list_page(prefix, continuation, limit, ctx).await?;
        if lose_ack {
            return Err(Self::lost_ack("list_page", detail));
        }
        Ok(out)
    }

    async fn list_children(
        &self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext,
    ) -> Result<ChildPage> {
        let detail = prefix.to_string();
        let lose_ack = self.before("list_children", detail.clone()).await?;
        let out = self.inner.list_children(prefix, request, ctx).await?;
        if lose_ack {
            return Err(Self::lost_ack("list_children", detail));
        }
        Ok(out)
    }

    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        let lose_ack = self.before("stage", key.to_string()).await?;
        let out = self.inner.stage(key, payload).await?;
        if lose_ack {
            return Err(Self::lost_ack("stage", key.to_string()));
        }
        Ok(out)
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        let lose_ack = self.before("complete", token.key().to_string()).await?;
        let out = self.inner.complete(token).await?;
        if lose_ack {
            return Err(Self::lost_ack("complete", token.key().to_string()));
        }
        Ok(out)
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        let lose_ack = self.before("abort", token.key().to_string()).await?;
        let out = self.inner.abort(token).await?;
        if lose_ack {
            return Err(Self::lost_ack("abort", token.key().to_string()));
        }
        Ok(out)
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        let lose_ack = self.before("completed", token.key().to_string()).await?;
        let out = self.inner.completed(token).await?;
        if lose_ack {
            return Err(Self::lost_ack("completed", token.key().to_string()));
        }
        Ok(out)
    }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
        let lose_ack = self.before("allocate_fork", key.to_string()).await?;
        let out = self.inner.allocate_fork(key, id, size).await?;
        if lose_ack {
            return Err(Self::lost_ack("allocate_fork", key.to_string()));
        }
        Ok(out)
    }

    async fn transfer_fork(
        &self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject,
    ) -> Result<ForkReply<CreateOutcome>> {
        let lose_ack = self.before("transfer_fork", token.key().to_string()).await?;
        let out = self.inner.transfer_fork(token, payload, expected).await?;
        if lose_ack {
            return Err(Self::lost_ack("transfer_fork", token.key().to_string()));
        }
        Ok(out)
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        let lose_ack = self.before("cancel_fork", token.key().to_string()).await?;
        let out = self.inner.cancel_fork(token).await?;
        if lose_ack {
            return Err(Self::lost_ack("cancel_fork", token.key().to_string()));
        }
        Ok(out)
    }

    async fn completed_fork(
        &self, token: &ForkUploadToken, expected: ExpectedObject,
    ) -> Result<ForkReply<Option<BlobMeta>>> {
        let lose_ack = self.before("completed_fork", token.key().to_string()).await?;
        let out = self.inner.completed_fork(token, expected).await?;
        if lose_ack {
            return Err(Self::lost_ack("completed_fork", token.key().to_string()));
        }
        Ok(out)
    }
}
