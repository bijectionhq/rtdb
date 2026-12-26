//! The boundary of a process whose certificate names no pool member.
//!
//! A keeper refuses a write under a certificate that states no writer access, but the head store has no keeper (premise
//! X-23), so a read follower and an analytical reader are held to their role here. Such a process writes no database: a
//! node of its pool keeps what it serves
//! ([`crate::served::PoolClaims`]). Every keeper call and every head-register write of its Logkeeper client crosses
//! these two decorators, so no seal, append, fence, repair, trim or drop leaves the process, whichever handle asked for
//! it.

#[path = "read_only_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_only_step;

use std::sync::Arc;

use bytes::Bytes;
use logkeeper::{Condition, KeeperPort, Objects, PortError, RegisterError, Tag};
use logkeeper_contract::{BoxFuture, IdentitySignature, KeeperId, KeyDigest, Member, NodeId, ObjectOperation, SignKind};
use logkeeper_proto::{SegRefusal, SegReply, SegRequest, TaggedObject};

use super::KeeperBoundary;

struct ReadPort(Arc<dyn KeeperPort>);

impl ReadPort {
    /// The answer a keeper gives a caller outside its scope, with nothing sent.
    fn refused<'a>() -> BoxFuture<'a, Result<SegReply, PortError>> {
        Box::pin(async { Ok(SegReply::Refused(SegRefusal::NotInScope)) })
    }
}

impl KeeperPort for ReadPort {
    fn key(&self) -> KeyDigest { read_only_step::keeper_key(self.0.key()) }

    fn node(&self) -> NodeId { NodeId(read_only_step::keeper_node(self.0.node().0)) }

    fn sign(&self, kind: SignKind, bytes: &[u8]) -> std::io::Result<IdentitySignature> {
        let (kind, bytes) = read_only_step::signing_request(kind, bytes);
        self.0.sign(kind, bytes)
    }

    fn call(&self, keeper: KeeperId, request: SegRequest) -> BoxFuture<'_, Result<SegReply, PortError>> {
        if !request.is_read() { return Self::refused(); }
        self.0.call(keeper, request)
    }

    fn call_member<'a>(&'a self, member: &Member, request: SegRequest, progress: &'a logkeeper::ReplyProgress) -> BoxFuture<'a, Result<SegReply, PortError>> {
        if !request.is_read() { return Self::refused(); }
        self.0.call_member(member, request, progress)
    }
}

struct ReadHeads(Arc<dyn Objects>);

impl Objects for ReadHeads {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        let (port, key) = read_only_step::head_read(&self.0, key);
        port.get(key)
    }

    fn put_if<'a>(&'a self, key: &'a str, _: Bytes, _: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move { Err(RegisterError::Denied { operation: ObjectOperation::Put, object: key.to_owned() }) })
    }

    fn get_if_changed<'a>(
        &'a self, key: &'a str, known: Option<&'a Tag>,
    ) -> BoxFuture<'a, Result<TaggedObject, RegisterError>> {
        let (key, known) = read_only_step::changed_read(key, known);
        self.0.get_if_changed(key, known)
    }
}

/// `keepers` and `heads` for a process that writes no database.
/// The client of a [`KeeperBoundary::LocalSingleKeeper`] builds its own transport from the identity, so there only the
/// head register is held: no seal is installed and none yields a writer.
pub fn read_only(keepers: KeeperBoundary, heads: Arc<dyn Objects>) -> (KeeperBoundary, Arc<dyn Objects>) {
    let keepers = match keepers {
        KeeperBoundary::Standard { port, placement } => KeeperBoundary::Standard { port: Arc::new(ReadPort(port)), placement },
        local @ KeeperBoundary::LocalSingleKeeper { .. } => local,
    };
    (keepers, Arc::new(ReadHeads(heads)))
}
