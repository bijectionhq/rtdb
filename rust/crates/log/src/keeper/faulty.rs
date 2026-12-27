//! Passive deterministic fault decorators for Logkeeper's [`KeeperPort`] and [`Objects`],
//! constructible only from [`Consultation`] (Pass O §3.2, N10(b), N10(c)).

use std::{future::Future, sync::Arc};

use bytes::Bytes;
use {bijection_object_store::{Condition, RegisterError, Objects, Tag}, logkeeper::{KeeperPort, PortError}};
use {logkeeper_proto::BoxFuture, logkeeper_contract::{KeeperId, KeyDigest, Member, NodeId}};
use bijection_object_store::TaggedObject;
use logkeeper_proto::{SegReply, SegRequest};
use rtdb_effects::deterministic::{CallSite, Consultation, ProcessIdentity};

/// Passive [`KeeperPort`] decorator consulting [`Consultation`] on every keeper RPC.
pub struct Faulty<K> {
    inner: K,
    consultation: Consultation,
    process: ProcessIdentity,
}

impl<K: Send + Sync> Faulty<K> {
    pub fn new(inner: K, consultation: Consultation, process: ProcessIdentity) -> Self {
        Self {
            inner,
            consultation,
            process,
        }
    }

    fn call_with<'a>(
        &'a self,
        keeper: KeeperId,
        request: SegRequest,
        send: impl FnOnce(SegRequest) -> BoxFuture<'a, Result<SegReply, PortError>> + Send + 'a,
    ) -> BoxFuture<'a, Result<SegReply, PortError>> {
        Box::pin(async move {
            let operation = keeper_operation(&request);
            let site = CallSite::new("keeper", operation, format!("keeper/{}", keeper.0));
            let lose_ack = self
                .consultation
                .consult_call_async(&self.process, &site)
                .await
                .map_err(|_| PortError::Unreachable)?;
            let reply = send(request).await?;
            if lose_ack {
                return Err(PortError::Unreachable);
            }
            Ok(reply)
        })
    }
}

fn keeper_operation(request: &SegRequest) -> &'static str {
    match request {
        SegRequest::Append { .. } => "append",
        SegRequest::Genesis { .. } => "genesis",
        SegRequest::Beacon { .. } => "beacon",
        SegRequest::Fence { .. } => "fence",
        SegRequest::Witness { .. } => "witness",
        SegRequest::Read { .. } => "read",
        SegRequest::Repair { .. } => "repair",
        _ => "other",
    }
}

impl<K: KeeperPort + Send + Sync> KeeperPort for Faulty<K> {
    fn key(&self) -> KeyDigest {
        self.inner.key()
    }

    fn node(&self) -> NodeId {
        self.inner.node()
    }

    fn sign(&self, kind: logkeeper_contract::SignKind, bytes: &[u8])
        -> std::io::Result<logkeeper_contract::IdentitySignature>
    {
        self.inner.sign(kind, bytes)
    }

    fn call(
        &self,
        keeper: KeeperId,
        request: SegRequest,
    ) -> BoxFuture<'_, Result<SegReply, PortError>> {
        self.call_with(keeper, request, move |request| self.inner.call(keeper, request))
    }

    fn call_member<'a>(&'a self, member: &Member, request: SegRequest, progress: &'a logkeeper_proto::ReplyProgress) -> BoxFuture<'a, Result<SegReply, PortError>> {
        let member = member.clone();
        self.call_with(member.keeper, request, move |request| self.inner.call_member(&member, request, progress))
    }
}

/// Blanket impl allowing `Faulty<Arc<dyn KeeperPort>>`.
pub struct ArcKeeperPort(pub Arc<dyn KeeperPort>);

impl KeeperPort for ArcKeeperPort {
    fn key(&self) -> KeyDigest {
        self.0.key()
    }

    fn node(&self) -> NodeId {
        self.0.node()
    }

    fn sign(&self, kind: logkeeper_contract::SignKind, bytes: &[u8])
        -> std::io::Result<logkeeper_contract::IdentitySignature>
    {
        self.0.sign(kind, bytes)
    }

    fn call(
        &self,
        keeper: KeeperId,
        request: SegRequest,
    ) -> BoxFuture<'_, Result<SegReply, PortError>> {
        self.0.call(keeper, request)
    }

    fn call_member<'a>(&'a self, member: &Member, request: SegRequest, progress: &'a logkeeper_proto::ReplyProgress) -> BoxFuture<'a, Result<SegReply, PortError>> {
        self.0.call_member(member, request, progress)
    }
}

/// Passive [`Objects`] decorator consulting [`Consultation`] on every head/hint register call.
pub struct FaultyRegisters<R> {
    inner: R,
    consultation: Consultation,
    process: ProcessIdentity,
}

impl<R> FaultyRegisters<R> {
    pub fn new(inner: R, consultation: Consultation, process: ProcessIdentity) -> Self {
        Self {
            inner,
            consultation,
            process,
        }
    }
}

impl<R: Objects + Send + Sync> FaultyRegisters<R> {
    /// Runs `call` under the fault plan's verdict for `operation` on `key`: a refused consultation fails before the
    /// call, and a lost acknowledgement turns the call's outcome `Ambiguous` after it took effect.
    async fn faulted<T, F>(
        &self, operation: &'static str, key: &str, call: impl FnOnce() -> F,
    ) -> Result<T, RegisterError>
    where
        F: Future<Output = Result<T, RegisterError>>,
    {
        let site = CallSite::new("registers", operation, key);
        let lose_ack = self
            .consultation
            .consult_call_async(&self.process, &site)
            .await
            .map_err(|a| {
                RegisterError::Failed(format!("{}: {}", a.code, a.message.unwrap_or_default()))
            })?;
        let out = call().await?;
        if lose_ack {
            return Err(RegisterError::Ambiguous);
        }
        Ok(out)
    }
}

/// Every [`Objects`] method reaches the inner store under the same fault plan. The decorated store is a plain object
/// store: a register that judges seal inputs implements [`bijection_object_store::Objects`] over it, above this decorator.
impl<R: Objects + Send + Sync> Objects for FaultyRegisters<R> {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(self.faulted("get", key, move || self.inner.get(key)))
    }

    fn put_if<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        condition: Condition,
    ) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(self.faulted("put", key, move || self.inner.put_if(key, bytes, condition)))
    }

    fn get_if_changed<'a>(
        &'a self,
        key: &'a str,
        known: Option<&'a Tag>,
    ) -> BoxFuture<'a, Result<TaggedObject, RegisterError>> {
        Box::pin(self.faulted("get", key, move || self.inner.get_if_changed(key, known)))
    }
}

/// Wrapper enabling `FaultyRegisters<ArcObjects>` over trait objects.
pub struct ArcObjects(pub Arc<dyn Objects>);

impl Objects for ArcObjects {
    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        self.0.get(key)
    }

    fn put_if<'a>(
        &'a self,
        key: &'a str,
        bytes: Bytes,
        condition: Condition,
    ) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        self.0.put_if(key, bytes, condition)
    }

    fn get_if_changed<'a>(
        &'a self,
        key: &'a str,
        known: Option<&'a Tag>,
    ) -> BoxFuture<'a, Result<TaggedObject, RegisterError>> {
        self.0.get_if_changed(key, known)
    }
}
