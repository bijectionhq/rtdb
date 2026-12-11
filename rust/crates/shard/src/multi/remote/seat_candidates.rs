//! The seam between seat failover and the pool's membership (SHARD-v2 §7).
//!
//! A failed shard is re-seated on a node chosen from the pool's live data-plane nodes, not from the nodes placement
//! already seats shards on: that set cannot reach fresh capacity, and it shrinks as nodes die. The writer does not depend
//! on the cell, so the pool's view enters through this port, as the seat journal does through
//! [`SeatIntents`](crate::SeatIntents).

use rtdb_store::register::Pool;
use rtdb_value::error::Result;

/// A live split receiver and the pool in which it can install a writer.
pub struct SeatCandidate {
    pub pool: Pool,
    pub node: String,
}

/// The nodes eligible for seat failover and split placement.
#[async_trait::async_trait]
pub trait SeatCandidates: Send + Sync {
    /// The pool's live data-plane nodes now, by node id: members with an advertisement and an unexpired lease that are
    /// nodes, not workers or control members, and not draining. It names the failed node too while it is live; the choice
    /// ([`successor_node`](crate::successor_node)) excludes it. Empty when the view holds none, and no failover happens
    /// until a later round finds some.
    fn live(&self) -> Vec<String>;

    fn source_pool(&self) -> Pool;

    /// A split may seat its receiver in any open pool of the source class and storage domain.
    async fn split_receivers(&self) -> Result<Vec<SeatCandidate>>;
}

/// A fixed candidate set for tests.
#[cfg(test)]
pub(crate) struct Candidates(std::sync::Mutex<Vec<String>>);

#[cfg(test)]
impl Candidates {
    pub(crate) fn of(nodes: &[&str]) -> Self { Self(std::sync::Mutex::new(nodes.iter().map(|node| (*node).to_owned()).collect())) }
}

#[cfg(test)]
#[async_trait::async_trait]
impl SeatCandidates for Candidates {
    fn live(&self) -> Vec<String> { self.0.lock().unwrap().clone() }

    fn source_pool(&self) -> Pool { Pool::new("test") }

    async fn split_receivers(&self) -> Result<Vec<SeatCandidate>> {
        Ok(self.live().into_iter().map(|node| SeatCandidate { pool: Pool::new("test"), node }).collect())
    }
}
