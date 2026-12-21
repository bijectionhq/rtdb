#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only a selected-history miss with no prior uncertainty denotes an
/// empty lookup. Carry every other failure and the original answer intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires status matches Err(error) ==> call_requires(classify, (&error,)),
    ensures
        status matches Ok(answer) ==> out == Ok(Some(answer)),
        status matches Err(error) ==>
            exists|flags: (bool, bool)| #[trigger] call_ensures(classify, (&error,), flags)
                && out == if flags.0 && !flags.1 { Ok(None) } else { Err(error) },
))]
pub(super) fn optional<T, E, F: Fn(&E) -> (bool, bool)>(
    status: Result<T, E>, classify: F,
) -> Result<Option<T>, E> {
    match status {
        Ok(answer) => Ok(Some(answer)),
        Err(error) => {
            let (missing, uncertain) = classify(&error);
            if missing && !uncertain { Ok(None) } else { Err(error) }
        }
    }
}
