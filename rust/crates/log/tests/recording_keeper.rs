//! Recording [`KeeperPort`] test asserting witnessing sends no append and appended records are
//! sealed ciphertext (Pass O §3.2, N10(c')).

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use {logkeeper::{KeeperPort, LogConfig, PortError}, logkeeper_testkit::MemoryRegisters};
use {logkeeper_proto::{Birth, BoxFuture, Clock, Heads, Next, Sealed}, logkeeper_contract::{KeeperId, KeyDigest, Lsn, Member, NodeId, Record, root_digest}};
use logkeeper_proto::{SegReply, SegRequest};
use logkeeper_testkit::MemorySegmentKeys;
use parking_lot::Mutex;
use rtdb_domain::placement::{PoolId, Scope};
use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
use rtdb_log::{
    keeper::LogTier,
    log_address::{group_ref, log_ref},
    memory::in_process,
};
use uuid::Uuid;

struct RecordingKeeperPort {
    inner: Arc<dyn KeeperPort>,
    requests: Mutex<Vec<SegRequest>>,
}

impl RecordingKeeperPort {
    fn new(inner: Arc<dyn KeeperPort>) -> Self {
        Self {
            inner,
            requests: Mutex::new(Vec::new()),
        }
    }

    fn take_requests(&self) -> Vec<SegRequest> {
        std::mem::take(&mut *self.requests.lock())
    }
}

impl KeeperPort for RecordingKeeperPort {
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
        self.requests.lock().push(request.clone());
        self.inner.call(keeper, request)
    }

    fn call_member<'a>(&'a self, member: &Member, request: SegRequest, progress: &'a logkeeper_proto::ReplyProgress) -> BoxFuture<'a, Result<SegReply, PortError>> {
        self.requests.lock().push(request.clone());
        self.inner.call_member(member, request, progress)
    }
}

#[test]
fn witnessing_sends_no_append_and_appends_are_sealed_ciphertext() {
    let det = DeterministicEffects::new(Seed(77), FaultPlan::empty()).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let name = str::to_owned;
        let scope = Scope {
            cell: name("cell").try_into().unwrap(),
            pool: PoolId::new(name("domain").try_into().unwrap(), name("pool").try_into().unwrap()),
        };
        let (keepers, ports) =
            in_process(&std::env::temp_dir(), scope.cell.clone(), 3, 3, 1_000, &effects).unwrap();
        let rtdb_log::keeper::KeeperBoundary::Standard { port, placement } = ports.boundary([1; 32], NodeId(1), scope.pool.clone()) else {
            panic!("expected an in-process keeper port");
        };
        let recorder = Arc::new(RecordingKeeperPort::new(port));
        let tier = LogTier::new(
            rtdb_log::keeper::KeeperBoundary::standard(Arc::clone(&recorder) as Arc<dyn KeeperPort>, placement),
            Arc::new(MemoryRegisters::new()),
            scope.cell.clone(),
            scope.pool.clone(),
            1_000,
            LogConfig::new(Duration::from_millis(1_000)),
            keepers.verifier(),
            Arc::new(MemorySegmentKeys::new()),
            rtdb_log::keeper::node_ports(&effects),
        )
        .unwrap();
        let log = tier.log().unwrap();

        // Witnessing sends only Witness RPCs, never Append.
        let _ = log.witness(&group_ref(&scope)).await.unwrap();
        let witness_requests = recorder.take_requests();
        assert!(!witness_requests.is_empty());
        assert!(
            witness_requests
                .iter()
                .all(|req| !matches!(req, SegRequest::Append { .. })),
            "witnessing must send no append requests"
        );

        // Appending a sensitive plaintext record sends ciphertext to keepers, never raw plaintext.
        let address = log_ref(&scope.db(Uuid::from_bytes([9; 16])));
        let head = log
            .birth(&address, Birth::empty(address.log, root_digest(b"birth")))
            .await
            .unwrap();
        let Sealed::Hot { writer, .. } = log
            .seal(logkeeper_proto::SealEnvelope::new(&address, head.version, Next::Open { checkpoint: None, last_allowed: None }))
            .await
            .unwrap()
        else {
            panic!("expected Hot seat");
        };
        let secret = b"TOP-SECRET-PLAINTEXT-PAYLOAD-12345";
        let _ = writer
            .send(Lsn(1), vec![Record::new(Bytes::from_static(secret), [0; 32])])
            .unwrap()
            .await
            .unwrap();
        let append_requests = recorder.take_requests();
        let mut saw_append = false;
        for req in append_requests {
            if let SegRequest::Append { records, .. } = req {
                saw_append = true;
                for rec in records {
                    assert!(
                        !rec.bytes
                            .windows(secret.len())
                            .any(|window| window == secret),
                        "keeper received unsealed plaintext bytes"
                    );
                }
            }
        }
        assert!(saw_append, "expected at least one Append RPC");
    });
}
