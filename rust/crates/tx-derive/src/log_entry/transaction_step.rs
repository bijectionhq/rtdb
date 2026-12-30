//! Application precedence and the result of opening a carried transaction.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires application is None ==> call_requires(local, ()),
    ensures
        application is Some ==> out == Ok(application),
        application is None ==> call_ensures(local, (), out),
))]
pub(super) fn select_transaction<T, E>(
    application: Option<T>, local: impl FnOnce() -> Result<Option<T>, E>,
) -> Result<Option<T>, E> {
    match application {
        Some(batch) => Ok(Some(batch)),
        None => local(),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires payload is Some ==> call_requires(opener, (payload->Some_0,)),
    ensures
        payload is None ==> out == Ok(None),
        payload is Some ==> match out {
            Ok(Some(batch)) => call_ensures(opener, (payload->Some_0,), Ok(batch)),
            Ok(None) => false,
            Err(error) => call_ensures(opener, (payload->Some_0,), Err(error)),
        },
))]
pub(super) fn open_local<P, T, E>(
    payload: Option<P>, opener: impl FnOnce(P) -> Result<T, E>,
) -> Result<Option<T>, E> {
    match payload {
        None => Ok(None),
        Some(carried) => match opener(carried) {
            Ok(batch) => Ok(Some(batch)),
            Err(error) => Err(error),
        },
    }
}
