//! The seam between seat failover and the pool's membership (SHARD-v2 §7).
//!
//! A failed shard is re-seated on a node chosen from the pool's live data-plane nodes, not from the nodes placement
//! already seats shards on: that set cannot reach fresh capacity, and it shrinks as nodes die. The writer does not depend
//! on the cell, so the pool's view enters through this port, as the seat journal does through
//! [`SeatIntents`](crate::SeatIntents).

/// The nodes a failed shard may be re-seated on. The cell implements it over the node's followed pool view.
pub trait SeatCandidates: Send + Sync {
    /// The pool's live data-plane nodes now, by node id: members with an advertisement and an unexpired lease that are
    /// nodes, not workers or control members, and not draining. It names the failed node too while it is live; the choice
    /// ([`successor_node`](crate::successor_node)) excludes it. Empty when the view holds none, and no failover happens
    /// until a later round finds some.
    fn live(&self) -> Vec<String>;
}

/// A fixed candidate set for tests.
#[cfg(test)]
pub(crate) struct Candidates(std::sync::Mutex<Vec<String>>);

#[cfg(test)]
impl Candidates {
    pub(crate) fn of(nodes: &[&str]) -> Self { Self(std::sync::Mutex::new(nodes.iter().map(|node| (*node).to_owned()).collect())) }
}

#[cfg(test)]
impl SeatCandidates for Candidates {
    fn live(&self) -> Vec<String> { self.0.lock().unwrap().clone() }
}
