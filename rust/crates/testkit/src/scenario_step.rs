//! Node ports, keeper selection and the outcome of a hosted scenario after shutdown.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first node listens on port one and the last on the requested node count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> (started as int) < nodes as int,
        out matches Some(port) ==> port as int == started as int + 1,
))]
pub(super) fn next_client_port(started: usize, nodes: u16) -> Option<u16> {
    if started < nodes as usize { Some(started as u16 + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> index < members@.len(),
        out matches Some(member) ==> *member == members@[index as int],
))]
pub(super) fn member<T>(members: &[T], index: usize) -> Option<&T> {
    members.get(index)
}

#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub(super) struct UnknownKeeper;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Ok <==> index < members@.len(),
        out matches Ok(id) ==> id == members@[index as int],
))]
pub(super) fn keeper_id<T: Copy>(members: &[T], index: usize) -> Result<T, UnknownKeeper> {
    match member(members, index) {
        Some(id) => Ok(*id),
        None => Err(UnknownKeeper),
    }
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
    use super::{UnknownKeeper, finish, keeper_id, member, next_client_port};

    #[test]
    fn client_ports_start_at_one_and_stop_at_the_requested_count() {
        assert_eq!(next_client_port(0, 0), None);
        assert_eq!(next_client_port(0, 2), Some(1));
        assert_eq!(next_client_port(1, 2), Some(2));
        assert_eq!(next_client_port(2, 2), None);
        assert_eq!(next_client_port(usize::from(u16::MAX) - 1, u16::MAX), Some(u16::MAX));
        assert_eq!(next_client_port(usize::from(u16::MAX), u16::MAX), None);
        assert_eq!(next_client_port(usize::MAX, u16::MAX), None);
    }

    #[test]
    fn keeper_indices_are_zero_based_and_bounded() {
        let members = [7, 11];
        assert_eq!(member(&members, 0), Some(&7));
        assert_eq!(member(&members, 1), Some(&11));
        assert_eq!(member(&members, members.len()), None);
        assert_eq!(member(&members, usize::MAX), None);
    }

    #[test]
    fn keeper_faults_require_an_existing_id() {
        let ids = [31, 7];
        assert_eq!(keeper_id(&ids, 0), Ok(31));
        assert_eq!(keeper_id(&ids, 1), Ok(7));
        assert_eq!(keeper_id(&ids, ids.len()), Err(UnknownKeeper));
        assert_eq!(keeper_id(&ids, usize::MAX), Err(UnknownKeeper));
        assert_eq!(keeper_id::<u8>(&[], 0), Err(UnknownKeeper));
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

/// Each connected endpoint consumes exactly one process in startup order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> connected < processes@.len(),
        out matches Some(process) ==> *process == processes@[connected as int].1,
))]
pub(super) fn next_process<A, P>(processes: &[(A, P)], connected: usize) -> Option<&P> {
    match member(processes, connected) {
        Some((_, process)) => Some(process),
        None => None,
    }
}

#[cfg(test)]
#[test]
fn endpoint_order_follows_startup_even_when_addresses_are_unsorted() {
    let nodes = [(9, 3), (2, 4)];
    assert_eq!(next_process(&nodes, 0), Some(&3));
    assert_eq!(next_process(&nodes, 1), Some(&4));
    assert_eq!(next_process(&nodes, 2), None);
}
