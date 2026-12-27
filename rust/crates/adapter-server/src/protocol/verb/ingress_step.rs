//! What the cell ingress decides about a call before it knows the answer of the pool.
//!
//! The Verus area `ingress_route` proves over the verb table that no failure of a call that can change state is settled
//! here, that a call goes to another pool only where the pools carry one for another, and that every read of a writer
//! port needs a keeper witness.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::ending::WriteState;

use crate::protocol::Verb;

/// A gRPC method starts just after the final slash. A path without a separator has no method.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None ==> forall|i: int| 0 <= i < path@.len() ==> #[trigger] path@[i] != 47,
        out matches Some(start) ==> 0 < start <= path@.len() && path@[start as int - 1] == 47
            && forall|i: int| start <= i < path@.len() ==> #[trigger] path@[i] != 47,
))]
#[allow(clippy::indexing_slicing, reason = "The index is decremented within the unexamined prefix.")]
pub(super) fn method_start(path: &[u8]) -> Option<usize> {
    let mut at = path.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= path@.len(),
            forall|i: int| at <= i < path@.len() ==> #[trigger] path@[i] != 47,
        decreases at,
    ))]
    while at > 0 {
        at -= 1;
        if path[at] == b'/' {
            return Some(at + 1);
        }
    }
    None
}

/// Only watch sessions skip the request for a witness.
/// A caller sees the witness only when it sent the forwarding marker.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct WitnessHeaders {
    pub(crate) ask_pool: bool,
    pub(crate) report_deadline: bool,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.ask_pool <==> !watch,
        out.report_deadline <==> marker == Some(true),
))]
pub(crate) fn witness_headers(watch: bool, marker: Option<bool>) -> WitnessHeaders {
    WitnessHeaders { ask_pool: !watch, report_deadline: matches!(marker, Some(true)) }
}

/// Expiry of the local wait is not a refusal from the remote pool.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Loss<C, E> {
    Deadline(C),
    Channel(C, E),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Deadline <==> expired,
        out is Channel <==> !expired,
        out matches Loss::Deadline(c) ==> c == claim,
        out matches Loss::Channel(c, e) ==> c == claim && e == error,
))]
pub(crate) fn loss<C, E>(expired: bool, claim: C, error: E) -> Loss<C, E> {
    if expired { Loss::Deadline(claim) } else { Loss::Channel(claim, error) }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Forward {
    Changes,
    Direct,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Changes <==> changes,
        out is Direct <==> !changes,
))]
pub(crate) fn forward(changes: bool) -> Forward {
    if changes { Forward::Changes } else { Forward::Direct }
}

/// The pool whose trust the certificate of the client must carry. `crosses`: pools carry the path for one another. There is
/// none when the path does not cross pools and the call still names a home pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(pool) => match home {
            Some(home) => crosses && *pool == *home,
            None => *pool == *target,
        },
        None => home is Some && !crosses,
    },
))]
pub(crate) fn authorizing_pool<'a, P>(crosses: bool, target: &'a P, home: Option<&'a P>) -> Option<&'a P> {
    match home {
        Some(home) => if crosses { Some(home) } else { None },
        None => Some(target),
    }
}

/// The serving pool must understand the home pool's feature only when the two differ.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if different { feature } else { None },
))]
pub(crate) fn relay_requirement<F>(different: bool, feature: Option<F>) -> Option<F> {
    if different { feature } else { None }
}

/// The state of the write of a call that was handed on and has no answer. `changes` is `None` for a path with no verb.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Reads == (changes == Some(false)),
        out is MaybeHeld == (changes != Some(false)),
))]
pub(crate) fn handed_on(changes: Option<bool>) -> WriteState {
    match changes {
        Some(false) => WriteState::Reads,
        Some(true) | None => WriteState::MaybeHeld,
    }
}

/// What a refusal of the ingress says of the retry key of the call. The ingress never compares the receipt of a key.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum KeyClaim {
    Unkeyed,
    Unsettled,
    /// The key is unsettled, and this exchange appended nothing.
    Unappended,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: write_told = RTDB.Core.WriteTold.unappendedHere
pub(crate) open spec fn key_claim_spec(keyed: bool, sent: bool) -> bool {
    keyed && !sent
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unkeyed <==> !keyed,
        out is Unappended <==> key_claim_spec(keyed, sent),
        out is Unsettled <==> keyed && sent,
))]
pub(crate) fn key_claim(keyed: bool, sent: bool) -> KeyClaim {
    if !keyed {
        KeyClaim::Unkeyed
    } else if sent {
        KeyClaim::Unsettled
    } else {
        KeyClaim::Unappended
    }
}

/// A unary read that the port of a writer serves.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WriterRead {
    ReadRecoveryCertificate,
}

#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns writer_read_verb(read)))]
pub(crate) fn writer_read_verb(read: WriterRead) -> Verb {
    match read {
        WriterRead::ReadRecoveryCertificate => Verb::ReadRecoveryCertificate,
    }
}

/// Whether the ingress gives an answer of `verb` to a client only under the keeper witness that the pool sent with it.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns needs_witness(verb)))]
pub(crate) fn needs_witness(verb: Verb) -> bool {
    match verb {
        Verb::Read | Verb::PlaceCensus | Verb::ReadRecoveryCertificate => true,
        Verb::ReadIndex | Verb::DescendantBindingProbe | Verb::Place | Verb::Submit | Verb::Changes
        | Verb::PendingRowDues | Verb::PinFeed | Verb::ReleaseFeedPin | Verb::ReadPinRegister
        | Verb::EraseStatus | Verb::RetainedFootprint | Verb::RestorableFloors | Verb::RetainedFloor
        | Verb::RaiseFloor | Verb::TableStorageTotals | Verb::Capabilities
        | Verb::WatchSession | Verb::Heads | Verb::SealsAfter | Verb::RestoreChain
        | Verb::ForkFilterOpening | Verb::GrantRoots | Verb::RotateGrantRoot | Verb::FeedPosition | Verb::PoolWatch
        | Verb::ArmedDeadlines | Verb::FiredDeadlines
        | Verb::ServingScope | Verb::WriterContinuation | Verb::Route | Verb::DatabaseEnd | Verb::RetirePool | Verb::RouteChanges
        | Verb::RouteSnapshot | Verb::PoolEnvelope | Verb::ConfirmScopes | Verb::Create | Verb::Drop | Verb::Fork
        | Verb::DiscardFork | Verb::Attach | Verb::Restore | Verb::SealTerminal | Verb::Suspend
        | Verb::ReadSuspension | Verb::ListForks | Verb::Resume
        | Verb::ApplyAssignment | Verb::CreateDatabase | Verb::DeleteDatabase | Verb::ForkDatabase | Verb::RestoreDatabase
        | Verb::SuspendDatabase | Verb::ResumeDatabase | Verb::ReadGrantRoots | Verb::RegisterGrantRoot
        | Verb::RemoveGrantRoot | Verb::WidenGrantRoot | Verb::RevokePrincipal => false,
    }
}

/// Only a single header can proceed to peer and deadline validation.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Answer<T> {
    Check(T),
    Plain,
    StatusOnly,
    Refuse,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Check <==> first is Some && !extra,
        out matches Answer::Check(value) ==> first == Some(value),
        out is Plain <==> first is None && !extra && !bounded,
        out is StatusOnly <==> first is None && !extra && bounded && terminal,
        out is Refuse <==> extra || (first is None && bounded && !terminal),
))]
pub(crate) fn answer<T>(first: Option<T>, extra: bool, bounded: bool, terminal: bool) -> Answer<T> {
    if extra {
        return Answer::Refuse;
    }
    match first {
        Some(value) => Answer::Check(value),
        None => {
            if !bounded {
                Answer::Plain
            } else if terminal {
                Answer::StatusOnly
            } else {
                Answer::Refuse
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_forwarding_marker_controls_disclosure_independently_of_the_pool_request() {
        let direct = witness_headers(false, None);
        assert!(direct.ask_pool && !direct.report_deadline);
        let relayed = witness_headers(false, Some(true));
        assert!(relayed.ask_pool && relayed.report_deadline);
        let watch = witness_headers(true, Some(false));
        assert!(!watch.ask_pool && !watch.report_deadline);
    }

    #[test]
    fn a_deadline_drops_the_transport_error_and_keeps_the_claim() {
        assert!(matches!(loss(true, 7, 9), Loss::Deadline(7)));
        assert!(matches!(loss(false, 7, 9), Loss::Channel(7, 9)));
    }

    #[test]
    fn only_the_change_feed_leaves_the_direct_path() {
        assert_eq!(forward(true), Forward::Changes);
        assert_eq!(forward(false), Forward::Direct);
    }

    #[test]
    fn a_home_pool_authorizes_only_a_path_that_crosses_pools() {
        assert_eq!(authorizing_pool(true, &1, Some(&2)), Some(&2));
        assert_eq!(authorizing_pool(false, &1, Some(&2)), None);
        assert_eq!(authorizing_pool(true, &1, None), Some(&1));
        assert_eq!(authorizing_pool(false, &1, None), Some(&1));
    }

    #[test]
    fn a_terminal_status_excuses_only_an_absent_witness_and_releases_no_bounded_body() {
        assert_eq!(answer(None::<u8>, false, true, true), Answer::StatusOnly);
        assert_eq!(answer(None::<u8>, false, true, false), Answer::Refuse);
        assert_eq!(answer(None::<u8>, false, false, false), Answer::Plain);
        for bounded in [false, true] {
            for terminal in [false, true] {
                assert_eq!(answer(Some(7), false, bounded, terminal), Answer::Check(7));
                assert_eq!(answer(Some(7), true, bounded, terminal), Answer::Refuse);
            }
        }
    }

    #[test]
    fn a_writer_read_has_the_verb_of_its_name() {
        for read in [
            WriterRead::ReadRecoveryCertificate,
        ] {
            assert_eq!(format!("{read:?}"), format!("{:?}", writer_read_verb(read)));
        }
    }
}
