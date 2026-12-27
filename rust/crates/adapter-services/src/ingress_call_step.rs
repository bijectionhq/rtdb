//! How a forwarded change feed ends.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a feed ends after its last reply. A command that could not be forwarded ends it with its error, and `failed` holds
/// none where every command went through.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match failed { Ok(error) => out == Err::<(), E>(error), Err(_) => out == Ok::<(), E>(()) },
))]
pub(super) fn feed_end<E, N>(failed: Result<E, N>) -> Result<(), E> {
    match failed {
        Ok(error) => Err(error),
        Err(_) => Ok(()),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_feed_ends_with_the_error_of_the_command_that_failed() {
        assert_eq!(feed_end::<_, ()>(Ok(7)), Err(7));
        assert_eq!(feed_end::<u8, _>(Err(())), Ok(()));
    }
}
