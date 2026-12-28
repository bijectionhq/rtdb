//! Counter shapes shared by decision and replay, and the decision-only wait bound.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: counter_sweep
pub(crate) enum Terms {
    Retire,
    Retry(u64, u32),
    Park(usize),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (0 < end && 0 < width && width <= cap),
))]
// lean-link: counter_sweep = RTDB.Read.CounterSweep.counterKey
pub(crate) fn counter_key(end: i64, width: usize, cap: usize) -> bool {
    end > 0 && width != 0 && width <= cap
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (0 < amount && 0 < end && 0 < width && width <= cap && end < close),
))]
// lean-link: counter_sweep = RTDB.Read.CounterSweep.counterAdd
pub(crate) fn counter_add(amount: u64, end: i64, width: usize, cap: usize, close: i64) -> bool {
    amount != 0 && counter_key(end, width, cap) && close > end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (0 < epoch && key && 0 < revision && match terms {
        Terms::Retire => true,
        Terms::Retry(delay, attempt) => 0 < delay && 0 < attempt,
        Terms::Park(width) => 0 < width && width <= cap,
    }),
))]
// lean-link: counter_sweep = RTDB.Read.CounterSweep.settlement
pub(crate) fn settlement(epoch: u64, key: bool, revision: u64, terms: Terms, cap: usize) -> bool {
    if epoch == 0 || !key || revision == 0 { return false; }
    match terms {
        Terms::Retire => true,
        Terms::Retry(delay, attempt) => delay != 0 && attempt != 0,
        Terms::Park(width) => width != 0 && width <= cap,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match terms {
        Terms::Retry(delay, _) => delay <= limit,
        Terms::Retire => true,
        Terms::Park(_) => true,
    }),
))]
// lean-link: counter_sweep = RTDB.Read.CounterSweep.waitAllowed
pub(crate) fn wait_allowed(terms: Terms, limit: u64) -> bool {
    match terms {
        Terms::Retry(delay, _) => delay <= limit,
        Terms::Retire | Terms::Park(_) => true,
    }
}
