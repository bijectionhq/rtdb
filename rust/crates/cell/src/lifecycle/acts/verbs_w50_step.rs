//! Only the control desk retires a pool. A move keeps its direction, authority and optional name.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum PoolOrder<M, N> { Retire, Move(M), Refuse(M), Adopt(N), Mark(N) }
pub enum Transfer<M, N> { Move(M), Refuse(M), Adopt(N), Mark(N) }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn permitted<M, N>(order: PoolOrder<M, N>) -> bool {
    !(order is Retire)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_ok() <==> permitted(order),
        out == match order {
            PoolOrder::Retire => Err(()),
            PoolOrder::Move(m) => Ok(Transfer::Move(m)),
            PoolOrder::Refuse(m) => Ok(Transfer::Refuse(m)),
            PoolOrder::Adopt(n) => Ok(Transfer::Adopt(n)),
            PoolOrder::Mark(n) => Ok(Transfer::Mark(n)),
        },
))]
pub(crate) fn transfer<M, N>(order: PoolOrder<M, N>) -> Result<Transfer<M, N>, ()> {
    match order {
        PoolOrder::Retire => Err(()),
        PoolOrder::Move(m) => Ok(Transfer::Move(m)),
        PoolOrder::Refuse(m) => Ok(Transfer::Refuse(m)),
        PoolOrder::Adopt(n) => Ok(Transfer::Adopt(n)),
        PoolOrder::Mark(n) => Ok(Transfer::Mark(n)),
    }
}
