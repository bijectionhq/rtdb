use std::sync::{Arc, OnceLock, Weak};

use logkeeper_contract::KeyDigest;
use rtdb_identity::NodeIdentity;
use rtdb_store::register::{Db, Pool};
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_effects::WallClock};

use crate::{
    decide::Outcome, lifecycle::CellLifecycle, peer::{Answer, Dialer, NodeRef, Request}, seam::Fut,
};

use super::NodePresence;

struct LocalPool {
    lifecycle: Weak<CellLifecycle>,
    presence: Weak<NodePresence>,
}

impl LocalPool {
    fn open(&self, pool: &Pool) -> Result<(Arc<CellLifecycle>, Arc<NodePresence>)> {
        let lifecycle = self.lifecycle.upgrade().ok_or_else(no_node)?;
        let presence = self.presence.upgrade().ok_or_else(no_node)?;
        if lifecycle.pool() != pool {
            return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb.multi/control-pool", format!("This node cannot act in {pool}")));
        }
        Ok((lifecycle, presence))
    }
}

fn no_node() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/no-node", "The pool node is not serving yet")
}

/// Executes lifecycle acts and follows their writer redirects within the pool.
pub struct PoolActs {
    local: OnceLock<LocalPool>,
    dialer: Dialer,
}

impl PoolActs {
    pub fn new(identity: &NodeIdentity, wall: Arc<dyn WallClock>) -> Result<Self> {
        Ok(Self {
            local: OnceLock::new(),
            dialer: Dialer::new(identity.clone(), crate::control::ACT_TIMEOUT, wall)?,
        })
    }

    pub(super) fn install(&self, lifecycle: &Arc<CellLifecycle>, presence: &Arc<NodePresence>) {
        let _ = self.local.set(LocalPool { lifecycle: Arc::downgrade(lifecycle), presence: Arc::downgrade(presence) });
    }

    fn local(&self, pool: &Pool) -> Result<(Arc<CellLifecycle>, Arc<NodePresence>)> {
        self.local.get().ok_or_else(no_node)?.open(pool)
    }
}

impl crate::control::Acts for PoolActs {
    fn act<'a>(&'a self, pool: &'a Pool, _db: Option<Db>, act: &'a crate::wire::Act) -> Fut<'a, crate::wire::Acted> {
        Box::pin(async move {
            let (lifecycle, presence) = self.local(pool)?;
            let mut answer = crate::wire::run(&lifecycle, act.clone()).await?;
            for _ in 0..3 {
                let Outcome::Redirect { writer } = answer.outcome.outcome()? else { return Ok(answer); };
                let addr = presence.node_of(writer).await.and_then(|member| member.addr)
                    .ok_or_else(|| Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/writer-unlisted", "The writing member has no address"))?;
                let (reply, _, peer) = self.dialer.request(&addr, &Request::Act(act.clone())).await?;
                if peer.scope.pool() != pool.as_str() || peer.key != writer {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/writer-moving", "The writer address changed; retry"));
                }
                answer = match reply {
                    Answer::Acted(answer) => answer,
                    Answer::Refused(refusal) => return Err(refusal),
                    _ => return Err(Anomaly::fault("rtdb.multi/act-answer", "A node answered a lifecycle act with something else")),
                };
            }
            Ok(answer)
        })
    }

    fn writer<'a>(&'a self, pool: &'a Pool, writer: KeyDigest) -> Fut<'a, Option<NodeRef>> {
        Box::pin(async move {
            let (_lifecycle, presence) = self.local(pool)?;
            Ok(presence.node_of(writer).await)
        })
    }
}

#[cfg(test)]
#[test]
fn the_control_target_is_pool_scoped_and_expires_with_its_lifecycle() {
    use rtdb_store::{memory::MemoryStore, register::{Cell, Domain, NodeId}};

    use crate::{
        PoolLogs,
        lifecycle::{CellLifecycle, LifecycleLogs, Options, Timing},
        records::HistoryPolicy,
        registers::Registers,
    };

    struct NoPools;
    impl PoolLogs for NoPools {
        fn of(&self, pool: &Pool) -> Result<rtdb_log::PoolLog> {
            Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb.test/no-pool", pool.as_str()))
        }
    }

    let registers = Registers::new(Arc::new(MemoryStore::default()));
    let pool = Pool::new("p");
    let lifecycle = Arc::new(
        CellLifecycle::new(
            registers.clone(),
            LifecycleLogs { pools: Arc::new(NoPools), parent_roots: None },
            crate::seam::stub_lifecycle_storage(),
            Options {
                cell: Cell::new("c"),
                pool: pool.clone(),
                node: NodeId::new("n"),
                me: [1; 32],
                timing: Timing::default(),
                history_policy: HistoryPolicy::default(),
            },
            rtdb_effects::system::monotonic(),
            rtdb_effects::system::wall(),
        )
        .unwrap(),
    );
    let presence = Arc::new(NodePresence::new(
        rtdb_effects::system::wall(), pool.clone(), NodeId::new("n"), Arc::default(), registers, Domain::new("d"),
        [1; 32], "localhost:1".into(), &super::AgentOptions::default(),
    ));
    let target = LocalPool { lifecycle: Arc::downgrade(&lifecycle), presence: Arc::downgrade(&presence) };

    assert!(target.open(&pool).is_ok());
    assert_eq!(target.open(&Pool::new("other")).err().unwrap().code, "rtdb.multi/control-pool");
    drop(lifecycle);
    assert_eq!(target.open(&pool).err().unwrap().code, "rtdb.multi/no-node");
}
