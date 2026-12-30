//! Lifetime checks at the session's retry-key boundary.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_domain::retry_identity::{BoundedIdentity, RetryIdentity};
use rtdb_value::timestamp::Timestamp;

use super::{budget, client_step};

/// Preserve malformed-key diagnostics and distinguish a valid but perpetual identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match decoded {
        Err(error) => out == Err(Some(error)),
        Ok(RetryIdentity::Perpetual(_)) => out == Err(None),
        Ok(RetryIdentity::Bounded(identity)) => out == Ok(identity),
    },
))]
pub(super) fn bounded_client<E>(decoded: Result<RetryIdentity, E>) -> Result<BoundedIdentity, Option<E>> {
    let bounded = match decoded {
        Err(error) => Err(error),
        Ok(RetryIdentity::Perpetual(_)) => Ok(None),
        Ok(RetryIdentity::Bounded(identity)) => Ok(Some(identity)),
    };
    client_step::client_identity(bounded)
}

/// Bound the minting window before rounding it to whole microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 >= 0,
    ({
        let window = client_step::window(statement, usual, cap);
        let end = now.0 + window / 1000;
        out.0 == if window == 0 || end >= i64::MAX { i64::MAX as int }
            else if end < 0 { 0 } else { end }
    }),
))]
pub(super) fn mint_deadline(now: Timestamp, statement: Option<u128>, usual: u128, cap: u128) -> Timestamp {
    let window = client_step::minted_window(statement, usual, cap);
    let end = budget::start(now, Timestamp::MAX, window).end();
    Timestamp(client_step::minted_horizon(end.0))
}

/// The key bounds every submission, including a disabled statement timeout.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.deadline() == match timeout {
        Some(ns) if ns > 0 && now.0 + ns / 1000 < horizon.0 => now.0 + ns / 1000,
        _ => horizon.0 as int,
    },
    out.available() == if now.0 < out.deadline() { out.deadline() - now.0 } else { 0 },
    out.next() == 10000,
))]
pub(super) fn submission_budget(now: Timestamp, horizon: Timestamp, timeout: Option<u128>) -> budget::Budget {
    budget::start(now, horizon, client_step::statement_budget_ns(timeout))
}

/// Remember the reply even when its delay leaves no time for another send.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    *final(last) == match hint { Some((_, value)) => Some(value), None => None },
    final(limit).deadline() == old(limit).deadline(),
    final(limit).next() == old(limit).next(),
    final(limit).available() == if now.0 >= old(limit).deadline() { 0 }
        else if old(limit).deadline() - now.0 < old(limit).available() {
            old(limit).deadline() - now.0
        } else { old(limit).available() as int },
    out == match hint {
        Some((ns, value)) if ns > old(limit).next() * 1000 =>
            if ns < final(limit).available() * 1000 { Some(value) } else { None },
        _ => if old(limit).next() < final(limit).available() { Some(backoff) } else { None },
    },
))]
pub(super) fn plan_retry<T: Copy>(
    limit: &mut budget::Budget, now: Timestamp, backoff: T, last: &mut Option<T>, hint: Option<(u128, T)>,
) -> Option<T> {
    let floor = client_step::remember_hint(last, hint);
    let (allowed, wait) = limit.planned_delay(now, backoff, floor);
    client_step::retry_wait(allowed, wait)
}

/// Charge the greater of the elapsed interval, the hint and the scheduled backoff.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(limit).deadline() == old(limit).deadline(),
    final(limit).next() == if old(limit).next() * 2 < 500000 { old(limit).next() * 2 } else { 500000 },
    ({
        let floor = match hint { Some(ns) => ns, None => 0u128 };
        let spent = old(limit).spent(elapsed, floor);
        final(limit).available() == if spent < old(limit).available() { old(limit).available() - spent } else { 0 }
    }),
))]
pub(super) fn charge_wait(limit: &mut budget::Budget, elapsed: u128, hint: Option<u128>) {
    limit.complete(elapsed, client_step::wait_floor_ns(hint));
}
