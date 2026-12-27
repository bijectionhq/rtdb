#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match cause { Some(why) => Some((entering, why)), None => None },
))]
pub(crate) fn with_cause<T, E>(entering: T, cause: Option<E>) -> Option<(T, E)> {
    match cause { Some(why) => Some((entering, why)), None => None }
}
