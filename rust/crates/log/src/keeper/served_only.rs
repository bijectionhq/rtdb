//! The boundary of a process whose certificate names no pool member.
//!
//! A keeper authenticates the key that speaks and decides no role (premise X-23), so a read follower and an analytical
//! reader are held to their role here. The one database such a process writes is its own served log
//! ([`crate::served`]). Every keeper call and every head-register write of its Logkeeper client crosses these two
//! decorators, so no seal, append, fence, repair, trim or drop leaves the process for another database, whichever handle
//! asked for it.

use std::{collections::BTreeSet, sync::Arc};

use bytes::Bytes;
use logkeeper::{Condition, KeeperPort, Objects, PortError, RegisterError, Tag, locator::{head_annex_objects, head_key}};
use logkeeper_contract::{BoxFuture, DbRef, IdentitySignature, KeeperId, KeyDigest, Member, NodeId, ObjectOperation, SegmentId, SignKind};
use logkeeper_proto::{SegRefusal, SegReply, SegRequest, TaggedObject};
use parking_lot::Mutex;

use super::KeeperBoundary;

/// The served log and its segments this process has met: a request to a keeper names a segment and no database.
struct Served {
    db: DbRef,
    head: String,
    annex: String,
    segments: Mutex<BTreeSet<SegmentId>>,
}

impl Served {
    /// The served log's own head names the segment a reopening fences and repairs.
    fn meet(&self, key: &str, bytes: &[u8]) {
        if key == self.head && let Some(segment) = crate::scoped_head::hot_segment(bytes) {
            self.segments.lock().insert(segment);
        }
    }

    fn admits_key(&self, key: &str) -> bool { key == self.head || key.starts_with(&self.annex) }

    fn admits(&self, request: &SegRequest) -> bool {
        match request {
            SegRequest::Genesis { genesis } => {
                let own = genesis.db == self.db;
                if own { self.segments.lock().insert(genesis.id()); }
                own
            }
            SegRequest::Append { segment, .. } | SegRequest::Beacon { segment, .. } | SegRequest::Fence { segment, .. }
            | SegRequest::Repair { segment, .. } | SegRequest::Trim { segment, .. } | SegRequest::Drop { segment, .. } =>
                self.segments.lock().contains(segment),
            SegRequest::Owner(request) => !matches!(request, logkeeper_proto::OwnerRequest::Apply { .. }),
            SegRequest::Query { .. } | SegRequest::Read { .. } | SegRequest::PlainBatch { .. } | SegRequest::Describe { .. }
            | SegRequest::Witness { .. } | SegRequest::Stamp { .. } => true,
        }
    }
}

struct ServedPort {
    inner: Arc<dyn KeeperPort>,
    served: Arc<Served>,
}

impl ServedPort {
    /// The answer a keeper gives a caller outside its scope, with nothing sent.
    fn refused<'a>() -> BoxFuture<'a, Result<SegReply, PortError>> {
        Box::pin(async { Ok(SegReply::Refused(SegRefusal::NotInScope)) })
    }
}

impl KeeperPort for ServedPort {
    fn key(&self) -> KeyDigest { self.inner.key() }

    fn node(&self) -> NodeId { self.inner.node() }

    fn sign(&self, kind: SignKind, bytes: &[u8]) -> std::io::Result<IdentitySignature> { self.inner.sign(kind, bytes) }

    fn call(&self, keeper: KeeperId, request: SegRequest) -> BoxFuture<'_, Result<SegReply, PortError>> {
        if !self.served.admits(&request) { return Self::refused(); }
        self.inner.call(keeper, request)
    }

    fn call_member(&self, member: &Member, request: SegRequest) -> BoxFuture<'_, Result<SegReply, PortError>> {
        if !self.served.admits(&request) { return Self::refused(); }
        self.inner.call_member(member, request)
    }
}

struct ServedHeads {
    inner: Arc<dyn Objects>,
    served: Arc<Served>,
}

impl Objects for ServedHeads {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            let held = self.inner.get(key).await?;
            if let Some((bytes, _)) = &held { self.served.meet(key, bytes); }
            Ok(held)
        })
    }

    fn put_if<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        if !self.served.admits_key(key) {
            return Box::pin(async move {
                Err(RegisterError::Denied { operation: ObjectOperation::Put, object: key.to_owned() })
            });
        }
        self.inner.put_if(key, bytes, condition)
    }

    fn get_if_changed<'a>(
        &'a self, key: &'a str, known: Option<&'a Tag>,
    ) -> BoxFuture<'a, Result<TaggedObject, RegisterError>> {
        Box::pin(async move {
            let read = self.inner.get_if_changed(key, known).await?;
            if let TaggedObject::Changed(bytes, _) = &read { self.served.meet(key, bytes); }
            Ok(read)
        })
    }
}

/// `keepers` and `heads` for a process that may write only `served`, the served log of its own node
/// ([`crate::served::node_served_log`]).
/// The client of a [`KeeperBoundary::LocalSingleKeeper`] builds its own transport from the identity, so there only the
/// head register is held: no seal of another database is installed and none yields a writer.
pub fn served_log_only(
    keepers: KeeperBoundary, heads: Arc<dyn Objects>, served: DbRef,
) -> (KeeperBoundary, Arc<dyn Objects>) {
    let served = Arc::new(Served {
        head: head_key(&served), annex: head_annex_objects(&served), db: served, segments: Mutex::default(),
    });
    let keepers = match keepers {
        KeeperBoundary::Standard { port, placement } =>
            KeeperBoundary::Standard { port: Arc::new(ServedPort { inner: port, served: Arc::clone(&served) }), placement },
        local @ KeeperBoundary::LocalSingleKeeper { .. } => local,
    };
    (keepers, Arc::new(ServedHeads { inner: heads, served }))
}
