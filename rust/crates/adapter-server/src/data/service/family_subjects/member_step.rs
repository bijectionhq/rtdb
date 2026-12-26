//! Who reads a member of a family, what it is asked for, and which reply answers. Verus area `family_member`.
//!
//! A member page has one of two authorities: a delegation that the pool of the root signed, or the chain of the client that
//! the cell ingress routed. A request with both, or with none, is refused.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The context binds the phase as well as the payload of a continuation.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Phase {
    Discover,
    Read,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(Phase::Discover) <==> same_context && tag == 0,
    out == Some(Phase::Read) <==> same_context && tag == 1,
    out is None <==> !same_context || tag > 1,
))]
pub(super) fn phase(same_context: bool, tag: u8) -> Option<Phase> {
    if !same_context {
        return None;
    }
    match tag {
        0 => Some(Phase::Discover),
        1 => Some(Phase::Read),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == 0 <==> phase is Discover,
    out == 1 <==> phase is Read,
))]
pub(super) fn phase_tag(phase: Phase) -> u8 {
    match phase {
        Phase::Discover => 0,
        Phase::Read => 1,
    }
}

/// Which authority a request to a member stands on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stands {
    Delegated,
    Client,
    Nowhere,
}

/// `delegation` and `routed` say what the request names, and `client` that its caller was admitted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Delegated <==> delegation && !routed && !client,
    out is Client <==> !delegation && routed && client,
))]
pub(super) fn stands(delegation: bool, routed: bool, client: bool) -> Stands {
    match (delegation, routed, client) {
        (true, false, false) => Stands::Delegated,
        (false, true, true) => Stands::Client,
        _ => Stands::Nowhere,
    }
}

/// What the chain of a routed client proves here.
#[derive(Clone, Copy)]
pub(super) struct ClientClaim {
    /// The operator of the cell issued its root.
    pub(super) of_operator: bool,
    /// It names the pool of this node.
    pub(super) of_pool: bool,
    /// Its ceiling admits the pool of the root database.
    pub(super) admits_home: bool,
    pub(super) holds_right: bool,
    /// The connection proved the key that the chain names.
    pub(super) proves_key: bool,
    pub(super) through_peer: bool,
    /// The ingress admitted the call for the pool of the root database.
    pub(super) home_admitted: bool,
    /// The query names no other root database than the route.
    pub(super) one_root: bool,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (claim.of_operator && claim.of_pool && claim.admits_home && claim.holds_right && claim.proves_key
        && (claim.through_peer || claim.home_admitted) && claim.one_root),
))]
pub(super) fn admits_client(claim: ClientClaim) -> bool {
    claim.of_operator && claim.of_pool && claim.admits_home && claim.holds_right && claim.proves_key
        && (claim.through_peer || claim.home_admitted) && claim.one_root
}

/// The key that the actor of a delegation is named by, against the key of the chain that it carries.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ActorKey {
    /// The actor is an account, and no key.
    Unnamed,
    OfChain,
    Another,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (of_pool && holds_right && !(key is Another))))]
pub(super) fn admits_delegate(of_pool: bool, holds_right: bool, key: ActorKey) -> bool {
    of_pool && holds_right && match key {
        ActorKey::Unnamed | ActorKey::OfChain => true,
        ActorKey::Another => false,
    }
}

/// Where a member is open.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Seat {
    Here,
    /// A peer of the pool serves the writer.
    AtPeer,
    /// No writer is open, and this node reads the stored head.
    Dormant,
}

/// Whether the member may be read from the seat. A call that a peer sent goes no further, and it reads no stored head: the
/// peer sent it to the writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (seat is Here || !through_peer),
))]
pub(super) fn reads_at(seat: Seat, through_peer: bool) -> bool {
    match seat {
        Seat::Here => true,
        Seat::AtPeer | Seat::Dormant => !through_peer,
    }
}

/// What a page asks of a member.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Work {
    /// The cut that the scan of the member then keeps to.
    Intake,
    Scan { ceiling: u64 },
    Unformed,
}

/// `rows` is the budget of the page and `most` the one of the scan. `resumes` says that a position is named.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Intake <==> ceiling is None && rows == 0 && !resumes,
    out is Scan <==> ceiling is Some && 0 < rows <= most,
    out matches Work::Scan { ceiling: c } ==> ceiling == Some(c),
))]
pub(super) fn work(ceiling: Option<u64>, rows: u32, resumes: bool, most: u32) -> Work {
    match ceiling {
        None => if rows == 0 && !resumes { Work::Intake } else { Work::Unformed },
        Some(ceiling) => if 0 < rows && rows <= most { Work::Scan { ceiling } } else { Work::Unformed },
    }
}

/// Where the reply says that the scan of the member goes on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Next {
    /// The member is read to its end.
    End,
    Further,
    /// The position that the page was asked from, or none that can be read.
    Stuck,
}

/// The reply of a member, as far as the scan judges it.
#[derive(Clone, Copy)]
pub(super) struct Reply {
    pub(super) of_member: bool,
    pub(super) ceiling: u64,
    pub(super) rows: u32,
    pub(super) hits: usize,
    pub(super) next: Next,
    /// Each hit is of the member and lies in the routes that were asked for.
    pub(super) hits_fit: bool,
}

/// Whether the reply answers the page of `rows` rows and at most `limit` hits under `ceiling`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (reply.of_member && (ceiling is None || ceiling->0 == reply.ceiling) && reply.rows <= rows
        && reply.hits <= reply.rows && reply.hits <= limit && !(reply.next is Stuck)
        && (rows == 0 ==> reply.next is End) && reply.hits_fit),
))]
pub(super) fn answers(reply: Reply, ceiling: Option<u64>, rows: u32, limit: usize) -> bool {
    let at_ceiling = match ceiling {
        None => true,
        Some(ceiling) => reply.ceiling == ceiling,
    };
    let goes_on = match reply.next {
        Next::End => true,
        Next::Further => rows != 0,
        Next::Stuck => false,
    };
    reply.of_member && at_ceiling && reply.rows <= rows && reply.hits as u64 <= reply.rows as u64
        && reply.hits <= limit && goes_on && reply.hits_fit
}

/// Whether the counts of a cursor fit: the members are taken in before the first of them is scanned, and a position belongs
/// to a member that is being scanned.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (intaken <= members <= most && current <= members && (current > 0 ==> intaken == members)
        && (positioned ==> intaken == members && current < members)),
))]
pub(super) fn cursor_fits(members: usize, most: usize, intaken: usize, current: usize, positioned: bool) -> bool {
    members <= most && intaken <= members && current <= members && (intaken == members || current == 0)
        && (!positioned || (intaken == members && current < members))
}

/// Whether a position in a member is formed: it lies in one of the two tables, and a suffix comes with its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (table <= 1 && place <= most_key && suffix <= 4 * most_key && (suffix > 0 ==> place > 0)),
))]
pub(super) fn position_fits(table: u32, suffix: usize, place: usize, most_key: usize) -> bool {
    table <= 1 && place <= most_key && suffix / 4 <= most_key && (suffix / 4 < most_key || suffix % 4 == 0)
        && (suffix == 0 || place != 0)
}

/// Whether a page may say that it is the last one: every member was read, and no budget ended first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (current == members && visits > 0 && rows > 0)))]
pub(super) fn completes(current: usize, members: usize, visits: u32, rows: u32) -> bool {
    current == members && visits > 0 && rows > 0
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_request_with_two_authorities_stands_on_neither() {
        assert_eq!(stands(true, true, true), Stands::Nowhere);
        assert_eq!(stands(true, false, true), Stands::Nowhere);
        assert_eq!(stands(false, true, false), Stands::Nowhere);
    }

    #[test]
    fn a_suffix_has_four_times_the_bytes_of_a_key() {
        assert!(position_fits(1, 40, 1, 10));
        assert!(!position_fits(1, 41, 1, 10));
        assert!(!position_fits(1, 1, 0, 10));
    }
}
