//! The name lifecycle: create, fork, drop, in-place restore, declared-loss salvage and
//! pool moves (SPEC §5.7 to §5.9, §5.12, §5.13).
//!
//! The pure plan (which idempotent step comes next) is `rtdb_lineage`; the
//! states and their legal transitions are `rtdb_directory::names`. This
//! module runs the plan on a node of the pool ([`lifecycle::Lifecycle`]), with
//! the node's keepers for genesis and observation and the node's agent for
//! every act on an existing incarnation ([`port`]). Requests arrive on the
//! peer channel, authorized by the sender's certificate (`install.rs`). The
//! RT reconciler's lifecycle handler ([`lifecycle_handler`]) forwards a fired
//! lifecycle item to a node of the name's pool, ranked for the incarnation so
//! that it is usually the holder.
//!
//! Nothing here is on a request path for reads or writes (R4), and nothing
//! here binds a name before its log exists: an incarnation id is the stream id
//! of its genesis, and the intent is written before the genesis.

pub mod lifecycle;
pub mod port;
mod residence;

use std::{sync::Arc, time::Duration};

use rtdb_directory::{DueItem, DueKey, Obligation, Pool, Read, Table};
use rtdb_identity::NodeIdentity;
use rtdb_journal_logkeeper::Keepers;
use rtdb_types::{Anomaly, AnomalyCategory, Result};

pub use lifecycle::{FORK_DEPTH, HISTORY_WINDOW, Lifecycle, Options as LifecycleOptions, Outcome, Request, Timing};
pub use port::{Activation, Holders, Holding, ReadableFloor, RestorableRange, RestorePoints, Restored};
pub use residence::{RosterWorkers, jobs, residences, scratch_residences, worker_client_tls};

use crate::agent::Agent;
use crate::candidates::{self, now_ms};
use crate::peer::{self, Answer, Dialer, Inc};
use crate::reconcile::{Acts, LifecycleHandler};

/// `activate` is the agent's (SPEC §5.1): lifecycle steps act on an
/// incarnation only as its holder on this node.
impl Holders for Agent {
    fn activate(&self, inc: Inc) -> port::Fut<'_, Activation> {
        Box::pin(Agent::activate(self, inc))
    }

    fn declare_lost(&self, from: Inc, successor: Inc) -> port::Fut<'_, ()> {
        Box::pin(async move { self.residences().storage().declare_lost(from.0, successor.0).await })
    }
}

/// The lifecycle handler of a node of `domain`, acting through `agent`.
pub fn lifecycle(
    table: Arc<dyn Table>, keepers: Keepers, agent: Arc<Agent>, domain: rtdb_directory::Domain, options: LifecycleOptions,
) -> Arc<Lifecycle> {
    Arc::new(Lifecycle::new(table, keepers, agent, domain, options))
}

/// The RT reconciler's lifecycle handler (SPEC §5.13): its only effects are
/// requests. It never claims, ends or extends; a node of the pool does.
pub fn lifecycle_handler(identity: &NodeIdentity, table: Arc<dyn Table>) -> Result<Arc<dyn LifecycleHandler>> {
    let dialer = Dialer::new(identity.clone(), FORWARD_TIMEOUT)?;
    Ok(Arc::new(Forward { table, dialer }))
}

/// How long one forwarded lifecycle step may take on the node.
const FORWARD_TIMEOUT: Duration = Duration::from_secs(60);

/// How many pool nodes a fired item is offered to before it waits for the
/// next fire.
const CANDIDATES: usize = 3;

struct Forward {
    table: Arc<dyn Table>,
    dialer: Dialer,
}

#[async_trait::async_trait]
impl LifecycleHandler for Forward {
    async fn resume(&self, _key: &DueKey, item: &DueItem, _acts: &dyn Acts) -> Result<()> {
        let Obligation::Lifecycle { name } = &item.obligation else {
            return Err(Anomaly::incorrect("rtdb.multi/lifecycle-item", "Not a lifecycle item"));
        };
        let Some(observed) = self.table.name(name, Read::Consistent).await? else { return Ok(()) };
        let Some(subject) = observed.value.state.subject().filter(|_| observed.value.state.is_intent()) else {
            return Ok(());
        };
        let request = Request::Fire { name: name.clone(), inc: Some(subject.into()) };
        self.offer(&observed.value.pool, subject.into(), &request, 2).await
    }
}

impl Forward {
    /// Sends `request` to the ranked nodes of `pool` until one takes it,
    /// following a `Redirect` to the holder and an `Elsewhere` to its pool.
    async fn offer(&self, pool: &Pool, inc: Inc, request: &Request, mut hops: usize) -> Result<()> {
        let wire = peer::Request::Lifecycle(request.clone());
        let mut pool = pool.clone();
        'pools: loop {
            let members = candidates::members(self.table.as_ref(), &pool, Read::Eventual).await?;
            let mut failure = None;
            let mut targets: Vec<String> = candidates::rank(inc, &members, now_ms(), None)
                .into_iter().take(CANDIDATES).map(|member| member.item.addr.clone()).collect();
            targets.reverse();
            while let Some(addr) = targets.pop() {
                let answer = match self.dialer.request(&addr, &wire).await {
                    Ok((answer, ..)) => answer,
                    Err(error) => {
                        failure = Some(error);
                        continue;
                    }
                };
                match answer {
                    Answer::Lifecycle(Outcome::Done { .. } | Outcome::Pending { .. }) => return Ok(()),
                    Answer::Lifecycle(Outcome::Redirect { node: Some(node) }) if hops > 0 => {
                        hops -= 1;
                        if let Some(holder) = members.iter().find(|member| member.node.as_str() == node) {
                            targets.push(holder.item.addr.clone());
                        }
                    }
                    Answer::Lifecycle(Outcome::Elsewhere { pool: other }) if hops > 0 => {
                        hops -= 1;
                        pool = Pool::new(other);
                        continue 'pools;
                    }
                    Answer::Lifecycle(_) => {}
                    Answer::Refused { code, message } => failure = Some(Anomaly::new(AnomalyCategory::Unavailable, code, message)),
                    _ => failure = Some(unexpected()),
                }
            }
            return Err(failure.unwrap_or_else(|| {
                Anomaly::new(AnomalyCategory::Unavailable, crate::ingress::NO_NODE, format!("No node of {pool} took the lifecycle step"))
            }));
        }
    }
}

fn unexpected() -> Anomaly {
    Anomaly::fault("rtdb.multi/lifecycle-answer", "A node answered a lifecycle request with something else")
}
