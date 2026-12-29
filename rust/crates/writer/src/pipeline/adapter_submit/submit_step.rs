//! Which epoch, generation and frame an adapter submission may rest on.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the epoch that an exchange bound stands to the one that serves.
pub(super) enum Binding {
    InForce,
    /// Another epoch serves, or none does here.
    Superseded(Option<u64>),
}

/// Whether the generation that a decision rests on is no longer the one that serves. Each is an incarnation and its count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> serving == Some(basis),
))]
pub(super) fn generation_ended(basis: (u128, u64), serving: Option<(u128, u64)>) -> bool {
    match serving {
        Some(serving) => serving.0 != basis.0 || serving.1 != basis.1,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is InForce <==> serving == Some(bound),
        out matches Binding::Superseded(current) ==> current == serving,
))]
pub(super) fn bound_epoch(serving: Option<u64>, bound: u64) -> Binding {
    match serving {
        Some(current) if current == bound => Binding::InForce,
        _ => Binding::Superseded(serving),
    }
}

/// The epoch that a handoff names in place of the one in force, if it names another.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if asked == Some(current) { None } else { asked }),
))]
pub(super) fn other_epoch(asked: Option<u64>, current: u64) -> Option<u64> {
    match asked {
        Some(from) if from != current => asked,
        _ => None,
    }
}

/// Whether a position lies past the applied head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> at <= head))]
pub(super) fn past_head(at: u64, head: u64) -> bool {
    at > head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (decided || applied),
))]
pub(super) fn frame_expected(decided: bool, applied: bool) -> bool {
    decided || applied
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PacketCheck {
    Accept,
    MissingQuorum,
    Unproven,
}

/// A fresh answer needs the packet that proves its commit. Even a replay needs it when quorum was requested.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is MissingQuorum <==> quorum && !found,
        out is Unproven <==> !quorum && !replayed && !found,
        out is Accept <==> found || (replayed && !quorum),
))]
pub(super) fn check_packet(quorum: bool, replayed: bool, found: bool) -> PacketCheck {
    if found || (replayed && !quorum) {
        PacketCheck::Accept
    } else if quorum {
        PacketCheck::MissingQuorum
    } else {
        PacketCheck::Unproven
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (recorded == Some(claimed)),
))]
pub(super) fn frame_time_matches(recorded: Option<i64>, claimed: i64) -> bool { match recorded { Some(time) => time == claimed, None => false } }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (current > requested),
))]
pub(super) fn departed_epoch(requested: u64, current: u64) -> bool { requested < current }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_receipt_needs_the_exact_recorded_time() {
        assert!(!frame_time_matches(None, 0));
        assert!(!frame_time_matches(Some(10), 9));
        assert!(frame_time_matches(Some(-1), -1));
    }
}
