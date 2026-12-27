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

/// A pending dial is shared just like a live channel. A closed connection cannot lend its handshake to a new dial.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Slot<T> {
    Reuse(T),
    Install,
    EvictOldest,
}

/// The inner option is the close sample, absent while the slot is still being initialized.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Reuse <==> (existing matches Some(pair) && pair.1 != Some(true)),
        out matches Slot::Reuse(entry) ==> (existing matches Some(pair) && pair.0 == entry),
        out is Install <==> !(out is Reuse) && used < limit,
        out is EvictOldest <==> !(out is Reuse) && used >= limit,
))]
pub(crate) fn slot_action<T>(existing: Option<(T, Option<bool>)>, used: usize, limit: usize) -> Slot<T> {
    match existing {
        Some((entry, None | Some(false))) => Slot::Reuse(entry),
        None | Some((_, Some(true))) => if used < limit { Slot::Install } else { Slot::EvictOldest },
    }
}

/// Neither half of a finished family scan can be released without the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> reply is Some && witness is Some,
        out matches Some(pair) ==> reply == Some(pair.0) && witness == Some(pair.1),
))]
pub(crate) fn finished_scan<R, W>(reply: Option<R>, witness: Option<W>) -> Option<(R, W)> {
    match (reply, witness) {
        (Some(reply), Some(witness)) => Some((reply, witness)),
        (None, _) | (_, None) => None,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RouteRefusal {
    /// Only an ingress drives the path.
    Private,
    /// The path does not cross pools, so the call may not name a home pool.
    NoHome,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Forward {
    Family,
    Member,
    Changes,
    Globals,
    Direct,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Family <==> read_hits == Some(true),
        out is Member <==> read_hits != Some(true) && member,
        out is Changes <==> read_hits != Some(true) && !member && changes,
        out is Globals <==> read_hits != Some(true) && !member && !changes && globals,
        out is Direct <==> read_hits != Some(true) && !member && !changes && !globals,
))]
pub(crate) fn forward(read_hits: Option<bool>, member: bool, changes: bool, globals: bool) -> Forward {
    if matches!(read_hits, Some(true)) {
        Forward::Family
    } else if member {
        Forward::Member
    } else if changes {
        Forward::Changes
    } else if globals {
        Forward::Globals
    } else {
        Forward::Direct
    }
}

/// A capability probe can be refused by the path router before dispatch.
/// On a live exchange a typed refusal must reach the caller intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (if probe { denied || unimplemented } else { unimplemented && details == 0 }),
))]
pub(crate) fn relay_absent(probe: bool, denied: bool, unimplemented: bool, details: usize) -> bool {
    (probe && denied) || (unimplemented && (probe || details == 0))
}

/// A client member exchange must carry routing evidence and cannot borrow a pool delegation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (valid_route && !delegated),
))]
pub(crate) fn client_member(delegated: bool, valid_route: bool) -> bool {
    !delegated && valid_route
}

/// A scan may forward a member only outside its home and under the authority of that home.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!same_pool && !delegated && route_authorizes_home == Some(true)),
))]
pub(crate) fn remote_member(same_pool: bool, delegated: bool, route_authorizes_home: Option<bool>) -> bool {
    !same_pool && client_member(delegated, matches!(route_authorizes_home, Some(true)))
}

/// The pool whose trust the certificate of the client must carry. `crosses`: pools carry the path for one another.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(pool) => !private && match home {
            Some(home) => crosses && *pool == *home,
            None => *pool == *target,
        },
        Err(RouteRefusal::Private) => private,
        Err(RouteRefusal::NoHome) => !private && home is Some && !crosses,
    },
))]
pub(crate) fn authorizing_pool<'a, P>(
    private: bool, crosses: bool, target: &'a P, home: Option<&'a P>,
) -> Result<&'a P, RouteRefusal> {
    if private {
        return Err(RouteRefusal::Private);
    }
    match home {
        Some(home) => if crosses { Ok(home) } else { Err(RouteRefusal::NoHome) },
        None => Ok(target),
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
    ReadFences,
    OwnerCounterPage,
    ObserveTransitions,
    ReadGlobalGenerations,
    WatchIndexCoverage,
    LookupReactionLane,
    LookupReactionLayout,
    ReadRecoveryCertificate,
}

#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns writer_read_verb(read)))]
pub(crate) fn writer_read_verb(read: WriterRead) -> Verb {
    match read {
        WriterRead::ReadFences => Verb::ReadFences,
        WriterRead::OwnerCounterPage => Verb::OwnerCounterPage,
        WriterRead::ObserveTransitions => Verb::ObserveTransitions,
        WriterRead::ReadGlobalGenerations => Verb::ReadGlobalGenerations,
        WriterRead::WatchIndexCoverage => Verb::WatchIndexCoverage,
        WriterRead::LookupReactionLane => Verb::LookupReactionLane,
        WriterRead::LookupReactionLayout => Verb::LookupReactionLayout,
        WriterRead::ReadRecoveryCertificate => Verb::ReadRecoveryCertificate,
    }
}

/// Whether the ingress gives an answer of `verb` to a client only under the keeper witness that the pool sent with it.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns needs_witness(verb)))]
pub(crate) fn needs_witness(verb: Verb) -> bool {
    match verb {
        Verb::Read | Verb::PlaceCensus | Verb::PlanJoinOrder | Verb::ReadFences | Verb::OwnerCounterPage
        | Verb::ReadGlobalGenerations | Verb::ObserveTransitions | Verb::WatchIndexCoverage | Verb::LookupReactionLane
        | Verb::LookupReactionLayout | Verb::ReadRecoveryCertificate => true,
        Verb::SubscribeGlobalChanges | Verb::ListFenceEnrollments | Verb::SwapFenceLineage | Verb::ReadFenceActor
        | Verb::ReadIndex | Verb::FamilyRelayCapabilities | Verb::FamilyScan | Verb::FamilyMemberPage
        | Verb::DescendantBindingProbe | Verb::Place | Verb::Submit | Verb::AdmitPublicationPart | Verb::Publish
        | Verb::PublishPages | Verb::Abandon | Verb::Changes | Verb::SealedChanges | Verb::SealedRead
        | Verb::PendingRowDues | Verb::ReactionDebt | Verb::PinFeed | Verb::ReleaseFeedPin | Verb::ReadPinRegister
        | Verb::Handoff | Verb::EraseStatus | Verb::RetainedFootprint | Verb::RestorableFloors | Verb::RetainedFloor
        | Verb::RaiseFloor | Verb::LogicalCensus | Verb::Capabilities | Verb::ReadCellRecovery
        | Verb::ReadSurvivingRecoveryCertificate | Verb::FenceRegionLoss | Verb::ImportRegionLoss
        | Verb::RecordDestroyedRegion | Verb::ReleaseRegionImport | Verb::SetCellAccount | Verb::GetCellAccount | Verb::ListCellAccounts
        | Verb::ResolveFenceActor | Verb::RebuildFenceRegisters | Verb::ReadFenceRebuild
        | Verb::DisposeFenceRebuildMember | Verb::WatchSession | Verb::Heads | Verb::SealsAfter | Verb::RestoreChain
        | Verb::ForkFilterOpening | Verb::GrantRoots | Verb::RotateGrantRoot | Verb::FeedPosition | Verb::PoolWatch
        | Verb::PoolHeadReplay | Verb::ArmedDeadlines | Verb::PendingOwnerCounterWakes | Verb::FiredDeadlines
        | Verb::ServingScope | Verb::WriterContinuation | Verb::Route | Verb::DatabaseEnd | Verb::ForkAttachable | Verb::RetirePool | Verb::RouteChanges
        | Verb::RouteSnapshot | Verb::PoolEnvelope | Verb::ConfirmScopes | Verb::Create | Verb::Drop | Verb::Fork
        | Verb::DiscardFork | Verb::Attach | Verb::Restore | Verb::SealTerminal | Verb::Suspend
        | Verb::ReadSuspension | Verb::ListForks | Verb::Resume | Verb::ReadLossHolds | Verb::DecideLossHolds
        | Verb::CreateInstallation | Verb::DeleteInstallation | Verb::ReadGrantRoots | Verb::RegisterGrantRoot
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
    fn a_full_cache_shares_pending_dials_but_drops_closed_connections() {
        assert_eq!(slot_action(Some((5, None)), 1, 1), Slot::Reuse(5));
        assert_eq!(slot_action(Some((5, Some(false))), 1, 1), Slot::Reuse(5));
        assert_eq!(slot_action(Some((5, Some(true))), 1, 1), Slot::EvictOldest);
        assert_eq!(slot_action::<u8>(None, 0, 1), Slot::Install);
        assert_eq!(slot_action::<u8>(None, 1, 1), Slot::EvictOldest);
    }

    #[test]
    fn a_family_finish_needs_both_original_fields() {
        assert_eq!(finished_scan(Some(7), Some(3)), Some((7, 3)));
        assert_eq!(finished_scan(Some(7), None::<u8>), None);
        assert_eq!(finished_scan(None::<u8>, Some(3)), None);
    }

    #[test]
    fn family_headers_do_not_redirect_other_methods() {
        assert_eq!(forward(Some(true), false, false, false), Forward::Family);
        assert_eq!(forward(Some(false), false, false, false), Forward::Direct);
        assert_eq!(forward(None, true, false, false), Forward::Member);
        assert_eq!(forward(None, false, true, false), Forward::Changes);
        assert_eq!(forward(None, false, false, true), Forward::Globals);
        assert_eq!(forward(None, false, false, false), Forward::Direct);
    }

    #[test]
    fn only_a_client_route_from_home_can_leave_the_pool() {
        assert!(remote_member(false, false, Some(true)));
        assert!(!remote_member(false, false, Some(false)));
        assert!(!remote_member(false, false, None));
        assert!(!remote_member(false, true, Some(true)));
        assert!(!remote_member(true, false, Some(true)));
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
            WriterRead::ReadFences, WriterRead::OwnerCounterPage, WriterRead::ReadGlobalGenerations, WriterRead::ObserveTransitions, WriterRead::WatchIndexCoverage,
            WriterRead::LookupReactionLane, WriterRead::LookupReactionLayout, WriterRead::ReadRecoveryCertificate,
        ] {
            assert_eq!(format!("{read:?}"), format!("{:?}", writer_read_verb(read)));
        }
    }
}
