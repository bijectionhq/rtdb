//! Keeper selection and the outcome of a hosted scenario after shutdown.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> index < members@.len(),
        out matches Some(member) ==> *member == members@[index as int],
))]
pub(super) fn member<T>(members: &[T], index: usize) -> Option<&T> {
    members.get(index)
}

/// A drain failure matters only if the scenario succeeded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match scenario {
        Err(cause) => out == Err(cause),
        Ok(value) => match drained {
            Err(cause) => out == Err(cause),
            Ok(()) => out == Ok(value),
        },
    },
))]
pub(super) fn finish<T, E>(scenario: Result<T, E>, drained: Result<(), E>) -> Result<T, E> {
    match (scenario, drained) {
        (Err(cause), _) => Err(cause),
        (Ok(_), Err(cause)) => Err(cause),
        (Ok(value), Ok(())) => Ok(value),
    }
}

#[cfg(test)]
mod tests {
    use super::{finish, member};

    #[test]
    fn keeper_indices_are_zero_based_and_bounded() {
        let members = [7, 11];
        assert_eq!(member(&members, 0), Some(&7));
        assert_eq!(member(&members, 1), Some(&11));
        assert_eq!(member(&members, members.len()), None);
        assert_eq!(member(&members, usize::MAX), None);
    }

    #[test]
    fn scenario_failure_takes_precedence_over_drain_failure() {
        let failed = Err::<u8, _>("scenario");
        assert_eq!(finish(failed, Err("drain")), failed);
        assert_eq!(finish(failed, Ok(())), failed);
        assert_eq!(finish(Ok(7), Err("drain")), Err("drain"));
        assert_eq!(finish(Ok(7), Ok::<(), &str>(())), Ok(7));
    }
}
