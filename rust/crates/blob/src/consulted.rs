//! RTDB simulation call sites, process identity, and corruption of observed payloads.
//! Byte-object fault schedules belong to bijection_object_store::Faulty.

use rtdb_value::error::public;
use crate::upload::ForkCancellation;
use crate::{Tag, TaggedObject};
use std::ops::Range;

use async_trait::async_trait;
use bytes::Bytes;
use rtdb_effects::deterministic::{CallEffect, CallSite, Consultation, ProcessIdentity};
use rtdb_value::error::{Anomaly, Code};

const ACK_LOST: Code = public::OUTCOME_UNKNOWN.named("rtdb.blob/ack-lost");

use rtdb_unit_contract::{error::{Error, Result}, key::ObjectKey};
use crate::{
    io_region::ReadContext, namespace::NamespaceId,
    object::{
        AbortOutcome, BlobMeta, ChildPage, ChildRequest, CreateOutcome, DeleteOutcome,
        ExpectedObject, ForkReply, ForkUploadId, ForkUploadToken, ListContinuation, ListPage,
        ReplaceOutcome, StagePayload, UploadToken,
    },
    store::BlobStore,
};

/// Passive [`BlobStore`] decorator consulting [`Consultation`] on every port call.
pub struct Consulted<B> {
    inner: B,
    consultation: Consultation,
    process: ProcessIdentity,
}

impl<B> Consulted<B> {
    pub fn new(inner: B, consultation: Consultation, process: ProcessIdentity) -> Self {
        Self {
            inner,
            consultation,
            process,
        }
    }

    async fn call<T>(
        &self, operation: &'static str, detail: String, work: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        let site = CallSite::new("blob", operation, detail.clone());
        let lost = self.consultation.consult_call_async(&self.process, &site).await.map_err(Error::from)?;
        let answer = work.await?;
        if lost { return Err(Self::lost_ack(operation, detail)); }
        Ok(answer)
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
impl<B: BlobStore + Send + Sync> BlobStore for Consulted<B> {
    fn namespace(&self) -> &NamespaceId {
        self.inner.namespace()
    }

    fn certifies_tagged_absence(&self) -> bool {
        self.inner.certifies_tagged_absence()
    }

    async fn create(&self, key: &ObjectKey, bytes: Bytes) -> Result<CreateOutcome> {
        self.call("create", key.to_string(), self.inner.create(key, bytes)).await
    }

    async fn replace(&self, key: &ObjectKey, tag: &Tag, bytes: Bytes) -> Result<ReplaceOutcome> {
        self.call("replace", key.to_string(), self.inner.replace(key, tag, bytes)).await
    }

    async fn delete_tagged(&self, key: &ObjectKey, tag: &Tag) -> Result<DeleteOutcome> {
        self.call("delete_tagged", key.to_string(), self.inner.delete_tagged(key, tag)).await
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
        self.call("head", key.to_string(), self.inner.head(key, ctx)).await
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
        self.call("get_if_changed", key.to_string(), self.inner.get_if_changed(key, known, ctx)).await
    }

    async fn list_page(
        &self,
        prefix: Option<&ObjectKey>,
        continuation: Option<&ListContinuation>,
        limit: usize,
        ctx: &ReadContext,
    ) -> Result<ListPage> {
        let detail = prefix.map_or_else(|| "/".into(), ToString::to_string);
        self.call("list_page", detail, self.inner.list_page(prefix, continuation, limit, ctx)).await
    }

    async fn list_children(
        &self, prefix: &ObjectKey, request: ChildRequest, ctx: &ReadContext,
    ) -> Result<ChildPage> {
        let detail = prefix.to_string();
        self.call("list_children", detail, self.inner.list_children(prefix, request, ctx)).await
    }

    async fn stage(&self, key: &ObjectKey, payload: StagePayload) -> Result<UploadToken> {
        self.call("stage", key.to_string(), self.inner.stage(key, payload)).await
    }

    async fn complete(&self, token: &UploadToken) -> Result<CreateOutcome> {
        self.call("complete", token.key().to_string(), self.inner.complete(token)).await
    }

    async fn abort(&self, token: &UploadToken) -> Result<AbortOutcome> {
        self.call("abort", token.key().to_string(), self.inner.abort(token)).await
    }

    async fn completed(&self, token: &UploadToken) -> Result<Option<BlobMeta>> {
        self.call("completed", token.key().to_string(), self.inner.completed(token)).await
    }

    async fn allocate_fork(&self, key: &ObjectKey, id: ForkUploadId, size: u64) -> Result<ForkUploadToken> {
        self.call("allocate_fork", key.to_string(), self.inner.allocate_fork(key, id, size)).await
    }

    async fn transfer_fork(
        &self, token: &ForkUploadToken, payload: StagePayload, expected: ExpectedObject,
    ) -> Result<ForkReply<CreateOutcome>> {
        self.call("transfer_fork", token.key().to_string(), self.inner.transfer_fork(token, payload, expected)).await
    }

    async fn cancel_fork(&self, token: &ForkUploadToken) -> Result<ForkReply<ForkCancellation, ()>> {
        self.call("cancel_fork", token.key().to_string(), self.inner.cancel_fork(token)).await
    }

    async fn completed_fork(
        &self, token: &ForkUploadToken, expected: ExpectedObject,
    ) -> Result<ForkReply<Option<BlobMeta>>> {
        self.call("completed_fork", token.key().to_string(), self.inner.completed_fork(token, expected)).await
    }
}
