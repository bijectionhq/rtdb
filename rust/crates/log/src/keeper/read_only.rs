//! The boundary of a process whose certificate names no pool member.
//!
//! A keeper refuses a write under a certificate that states no writer access, but the head store has no keeper (premise
//! X-23), so a read follower and an analytical reader are held to their role here. Such a process writes no database: a
//! node of its pool keeps what it serves
//! ([`crate::served::PoolClaims`]). Its tier restricts the keeper transport, head register and segment keys together.
//! The client has no maintenance owner, including through private register views.

#[path = "read_only_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_only_step;

use std::sync::Arc;

use bytes::Bytes;
use {bijection_object_store::{Condition, Objects, RegisterError, Tag}, logkeeper::{KeeperPort, PortError}};
use {logkeeper_proto::BoxFuture, logkeeper_contract::{IdentitySignature, KeeperId, KeyDigest, Member, NodeId, SignKind}, bijection_object_store::ObjectOperation};
use {logkeeper_proto::{SegRefusal, SegReply, SegRequest}, bijection_object_store::TaggedObject};

use super::{KeeperBoundary, Placement};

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

    /// Only what a writer sends carries the signature of its node.
    fn sign(&self, _: SignKind, _: &[u8]) -> std::io::Result<IdentitySignature> {
        Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "a reader signs nothing"))
    }

    fn call(&self, keeper: KeeperId, request: SegRequest) -> BoxFuture<'_, Result<SegReply, PortError>> {
        if !request.is_read() { return Self::refused(); }
        self.0.call(keeper, request)
    }

    fn call_member<'a>(&'a self, member: &Member, request: SegRequest, progress: &'a logkeeper_proto::ReplyProgress) -> BoxFuture<'a, Result<SegReply, PortError>> {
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

/// Only the read-only constructor can make these ports. A local reader retains
/// the certificate scope and verifier, never the loopback transport factory.
pub struct Reader {
    pub(super) port: Arc<dyn KeeperPort>,
    pub(super) placement: Placement,
    pub(super) local: Option<Local>,
}

pub(super) struct Local {
    pub(super) cluster: logkeeper_contract::ClusterId,
    pub(super) group: Option<logkeeper_contract::GroupId>,
    pub(super) verifier: Arc<dyn logkeeper_contract::EvidenceVerifier>,
}

/// Both hosted and local readers dispatch through the same read-only transport.
pub fn read_only(keepers: KeeperBoundary) -> KeeperBoundary {
    let reader = match keepers {
        KeeperBoundary::Standard { port, placement } => Reader { port: Arc::new(ReadPort(port)), placement, local: None },
        #[cfg(any(test, feature = "stream"))]
        KeeperBoundary::LocalSingleKeeper { identity, directory, runtime, wall } => {
            let caller = identity.caller();
            let local = Local {
                cluster: caller.cluster.clone(),
                group: caller.group().cloned(),
                verifier: Arc::new(logkeeper_proto::LocalSingleKeeperVerifier::new(Arc::new(identity.identity_verifier()))),
            };
            let transport = logkeeper_net::connect_loopback(identity.clone(), directory.discovery().clone(), runtime, wall);
            let port = Arc::new(logkeeper::TransportPort::new(transport, Arc::new(identity)));
            Reader { port: Arc::new(ReadPort(port)), placement: Placement::Hints(directory), local: Some(local) }
        }
        KeeperBoundary::Reader(reader) => reader,
    };
    KeeperBoundary::Reader(reader)
}

pub(super) fn for_reader(heads: Arc<dyn Objects>) -> Arc<dyn Objects> {
    Arc::new(ReadHeads(heads))
}

#[cfg(test)]
mod tests {
    use logkeeper_testkit::MemoryKeepers;

    use super::*;
    use crate::{log_address::{cluster, group_id}, memory::named};

    #[test]
    fn a_boundary_of_a_reader_signs_nothing() {
        let scope = named("cell", "pool");
        let keepers = MemoryKeepers::new(3, 3, 1000);
        let port: Arc<dyn KeeperPort> = keepers.port([1; 32], NodeId(1), cluster(&scope.cell), group_id(&scope.pool));
        let reader = read_only(KeeperBoundary::standard(Arc::clone(&port), Placement::Static(keepers.members()))).port();
        for kind in [SignKind::Batch, SignKind::WriterBinding] {
            assert!(port.sign(kind, b"a statement").is_ok());
            assert_eq!(reader.sign(kind, b"a statement").unwrap_err().kind(), std::io::ErrorKind::PermissionDenied);
        }
    }
}
