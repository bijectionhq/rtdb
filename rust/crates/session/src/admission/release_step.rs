#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An attachment refusal belongs to this caller and must reach it unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    check is Ok ==> out == Ok(admission),
    check matches Err(reason) ==> out == Err(reason),
))]
pub(super) fn attached_admission<A, E>(admission: A, check: Result<(), E>) -> Result<A, E> {
    match check {
        Ok(()) => Ok(admission),
        Err(reason) => Err(reason),
    }
}

/// A replica lookup conceals every refusal and preserves the exact granted authority.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    grant is Err <==> out is None,
    grant matches Ok(authority) ==> out == Some(authority),
))]
pub(super) fn replica_grant<A, E>(grant: Result<A, E>) -> Option<A> {
    match grant {
        Ok(authority) => Some(authority),
        Err(_) => None,
    }
}
