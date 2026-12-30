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
