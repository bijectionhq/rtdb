use std::sync::{Arc, OnceLock, Weak};

use async_trait::async_trait;
use rtdb_effects::WallClock;
use rtdb_identity::NodeIdentity;
use rtdb_store::register::Pool;
use rtdb_value::error::{Anomaly, AnomalyCategory, NOT_HELD, Result};

use crate::decide::Place;
use crate::lifecycle::acts::LifecycleActs;
use crate::lifecycle::desk::{ActDispatcher, LifecycleAct, LifecycleRead, LifecycleReadAnswer};
use crate::peer::{Answer, Dialer, Request};
use crate::records::LifecycleOutcome;

use super::NodePresence;

struct LocalPool {
    acts: Weak<LifecycleActs>,
    presence: Weak<NodePresence>,
}

impl LocalPool {
    fn open(&self, pool: &Pool) -> Result<(Arc<LifecycleActs>, Arc<NodePresence>)> {
        let acts = self.acts.upgrade().ok_or_else(no_node)?;
        let presence = self.presence.upgrade().ok_or_else(no_node)?;
        if acts.pool() != pool {
            return Err(Anomaly::new(
                AnomalyCategory::Forbidden,
                "rtdb.multi/control-pool",
                format!("This node cannot act in {pool}"),
            ));
        }
        Ok((acts, presence))
    }
}

fn no_node() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/no-node", "The pool node is not serving yet")
}

/// Dispatches lifecycle acts and reads locally on this pool node and forwards writer-held requests
/// to the holding peer within the same pool.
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

    pub(super) fn install(&self, acts: &Arc<LifecycleActs>, presence: &Arc<NodePresence>) {
        let _ = self.local.set(LocalPool {
            acts: Arc::downgrade(acts),
            presence: Arc::downgrade(presence),
        });
    }

    fn local(&self, pool: &Pool) -> Result<(Arc<LifecycleActs>, Arc<NodePresence>)> {
        self.local.get().ok_or_else(no_node)?.open(pool)
    }
}

#[async_trait]
impl ActDispatcher for PoolActs {
    async fn dispatch(&self, pool: &Pool, act: LifecycleAct) -> Result<LifecycleOutcome> {
        let (acts, presence) = self.local(pool)?;
        match acts.act(act.clone()).await {
            Ok(outcome) => Ok(outcome),
            Err(error) if error.code == NOT_HELD && act.follows_pool_writer() => {
                let db = act.db();
                let mut last_error = error;
                for _ in 0..3 {
                    let Some((_, Place::Writer(writer))) = acts.locate(db).await? else {
                        return Err(last_error);
                    };
                    let Some(addr) = presence.node_of(writer).await.and_then(|member| member.addr) else {
                        return Err(Anomaly::new(
                            AnomalyCategory::Unavailable,
                            "rtdb.multi/writer-unlisted",
                            "The writing member has no address",
                        ));
                    };
                    let (reply, _, peer) = self.dialer.request(&addr, &Request::Act(act.clone())).await?;
                    if peer.scope.pool() != pool.as_str() || peer.key != writer {
                        return Err(Anomaly::new(
                            AnomalyCategory::Unavailable,
                            "rtdb.multi/writer-moving",
                            "The writer address changed; retry",
                        ));
                    }
                    match reply {
                        Answer::Acted(outcome) => return Ok(outcome),
                        Answer::Refused(refusal) if refusal.code == NOT_HELD => last_error = refusal,
                        Answer::Refused(refusal) => return Err(refusal),
                        _ => {
                            return Err(Anomaly::fault(
                                "rtdb.multi/act-answer",
                                "A node answered a lifecycle act with something else",
                            ));
                        }
                    }
                }
                Err(last_error)
            }
            Err(error) => Err(error),
        }
    }

    async fn read(&self, pool: &Pool, read: LifecycleRead) -> Result<LifecycleReadAnswer> {
        let (acts, presence) = self.local(pool)?;
        match acts.read(read.clone()).await {
            Ok(answer) => Ok(answer),
            Err(error) if error.code == NOT_HELD => {
                let Some(db) = read.db().copied() else {
                    return Err(error);
                };
                let Some((_, Place::Writer(writer))) = acts.locate(db).await? else {
                    return Err(error);
                };
                let Some(addr) = presence.node_of(writer).await.and_then(|member| member.addr) else {
                    return Err(Anomaly::new(
                        AnomalyCategory::Unavailable,
                        "rtdb.multi/writer-unlisted",
                        "The writing member has no address",
                    ));
                };
                let (reply, _, peer) = self.dialer.request(&addr, &Request::Read(read)).await?;
                if peer.scope.pool() != pool.as_str() || peer.key != writer {
                    return Err(Anomaly::new(
                        AnomalyCategory::Unavailable,
                        "rtdb.multi/writer-moving",
                        "The writer address changed; retry",
                    ));
                }
                match reply {
                    Answer::Read(answer) => Ok(answer),
                    Answer::Refused(refusal) => Err(refusal),
                    _ => Err(Anomaly::fault(
                        "rtdb.multi/read-answer",
                        "A node answered a lifecycle read with something else",
                    )),
                }
            }
            Err(error) => Err(error),
        }
    }
}
