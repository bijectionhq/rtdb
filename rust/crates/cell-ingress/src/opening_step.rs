//! Client protocol selection at the node and connection admission at the edge.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The selected protocol carries exactly the ingress the node offered for it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Served<P, G> {
    Pgwire(P),
    Grpc(G),
}

/// A node prefers pgwire when both sides support it, even when the offer lists gRPC first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if offers_pgwire && pgwire is Some {
        Some(Served::Pgwire(pgwire->Some_0))
    } else if offers_grpc && grpc is Some {
        Some(Served::Grpc(grpc->Some_0))
    } else {
        None
    },
))]
pub(super) fn select_ingress<P, G>(
    pgwire: Option<P>, grpc: Option<G>, offers_pgwire: bool, offers_grpc: bool,
) -> Option<Served<P, G>> {
    if let (true, Some(pgwire)) = (offers_pgwire, pgwire) {
        return Some(Served::Pgwire(pgwire));
    }
    if let (true, Some(grpc)) = (offers_grpc, grpc) {
        return Some(Served::Grpc(grpc));
    }
    None
}

/// Only the global limit is used to size a semaphore.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 0 < total <= permits && per_pool > 0 && candidates > 0,
))]
pub(super) fn admissible_limits(total: usize, per_pool: usize, candidates: usize, permits: usize) -> bool {
    total != 0 && total <= permits && per_pool != 0 && candidates != 0
}

/// The connection occupies the last slot when the new count reaches the limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> used < limit,
        out matches Some(next) ==> next == used + 1 && next <= limit,
))]
pub(super) fn reserve_connection(used: usize, limit: usize) -> Option<usize> {
    if used >= limit { None } else { Some(used + 1) }
}
