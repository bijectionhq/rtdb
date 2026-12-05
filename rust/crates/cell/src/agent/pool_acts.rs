use std::sync::{Arc, OnceLock, Weak};

use logkeeper_contract::KeyDigest;
use rtdb_identity::NodeIdentity;
use rtdb_store::directory::{Db, Pool};
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_budget::runtime::HostClock};

use crate::{
    decide::Outcome, lifecycle::CellLifecycle, peer::{Answer, Dialer, NodeRef, Request}, seam::Fut,
};

use super::member::MemberPresence;

struct LocalPool {
    lifecycle: Weak<CellLifecycle>,
    presence: Weak<MemberPresence>,
}

impl LocalPool {
    fn open(&self, pool: &Pool) -> Result<(Arc<CellLifecycle>, Arc<MemberPresence>)> {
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
    pub fn new(identity: &NodeIdentity, clock: &'static dyn HostClock) -> Result<Self> {
        Ok(Self {
            local: OnceLock::new(),
            dialer: Dialer::new(identity.clone(), crate::control::ACT_TIMEOUT, Arc::new(clock))?,
        })
    }

    pub(super) fn install(&self, lifecycle: &Arc<CellLifecycle>, presence: &Arc<MemberPresence>) {
        let _ = self.local.set(LocalPool { lifecycle: Arc::downgrade(lifecycle), presence: Arc::downgrade(presence) });
    }

    fn local(&self, pool: &Pool) -> Result<(Arc<CellLifecycle>, Arc<MemberPresence>)> {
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
                    Answer::Refused { code, message } => return Err(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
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
    use rtdb_identity::SystemClock;
    use rtdb_store::directory::{Domain, NodeId};
    use rtdb_testkit::cell::{FakeStorage, SharedLog, key, node, pool, registers};

    let registers = registers();
    let pool = pool("p");
    let storage = Arc::new(FakeStorage::default());
    let node = node(&registers, &storage, vec![(pool.clone(), SharedLog::default().as_writer(key(1)))], "n", key(1));
    let presence = Arc::new(MemberPresence::new(
        &SystemClock, pool.clone(), NodeId::new("n"), Arc::default(), registers, Domain::new("d"),
        key(1), "localhost:1".into(), &super::AgentOptions::default(),
    ));
    let target = LocalPool { lifecycle: Arc::downgrade(&node.lifecycle), presence: Arc::downgrade(&presence) };

    assert!(target.open(&pool).is_ok());
    assert_eq!(target.open(&Pool::new("other")).err().unwrap().code, "rtdb.multi/control-pool");
    drop(node);
    assert_eq!(target.open(&pool).err().unwrap().code, "rtdb.multi/no-node");
}
