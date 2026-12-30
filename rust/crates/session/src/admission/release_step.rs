#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Check the very admission that will be released and preserve its own refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(check, (&admission,)),
    ensures match out {
        Ok(released) => released == admission && call_ensures(check, (&admission,), Ok::<(), E>(())),
        Err(reason) => call_ensures(check, (&admission,), Err::<(), E>(reason)),
    },
))]
pub(super) fn attached_admission<A, E, F: FnOnce(&A) -> Result<(), E>>(admission: A, check: F) -> Result<A, E> {
    match check(&admission) {
        Ok(_unit) => {
            #[cfg(verus_keep_ghost)]
            proof! { assert(_unit == ()); }
            Ok(admission)
        }
        Err(reason) => Err(reason),
    }
}

/// A named lookup can release only the database whose attachment passed after authorization.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires grant is Ok ==> call_requires(check, (&database,)),
    ensures match grant {
        Err(denied) => out == Err(denied),
        Ok(_) => match out {
            Ok(found) => found == database && call_ensures(check, (&database,), Ok::<(), E>(())),
            Err(lost) => call_ensures(check, (&database,), Err::<(), E>(lost)),
        },
    },
))]
pub(super) fn granted_attachment<D, A, E, F: FnOnce(&D) -> Result<(), E>>(
    database: D, grant: Result<A, E>, check: F,
) -> Result<D, E> {
    match grant {
        Err(denied) => Err(denied),
        Ok(_) => attached_admission(database, check),
    }
}

/// A replica lookup conceals every refusal and preserves the exact granted authority.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires grant is Err ==> call_requires(conceal, ()),
    ensures match grant {
        Ok(authority) => out == Ok(authority),
        Err(_) => out matches Err(hidden) && call_ensures(conceal, (), hidden),
    },
))]
pub(super) fn replica_grant<A, E, F: FnOnce() -> E>(grant: Result<A, E>, conceal: F) -> Result<A, E> {
    match grant {
        Ok(authority) => Ok(authority),
        Err(_) => Err(conceal()),
    }
}
