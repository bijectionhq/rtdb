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
    out == Some(Phase::Discover) <==> stated == context && tag == 0,
    out == Some(Phase::Read) <==> stated == context && tag == 1,
    out is None <==> stated != context || tag > 1,
))]
pub(super) fn phase(stated: [u8; 32], context: [u8; 32], tag: u8) -> Option<Phase> {
    let same_context = stated == context;
    #[cfg(verus_keep_ghost)]
    proof! {
        if same_context { assert(stated =~= context); }
    }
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

/// The continuation always starts with the complete query context and a single phase byte.
#[allow(clippy::indexing_slicing, reason = "The context is 32 bytes and the prefix has one more byte for the phase.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@.subrange(0, 32) == context@,
    out@[32] == if value is Discover { 0u8 } else { 1u8 },
))]
pub(super) fn write_phase(context: &[u8; 32], value: Phase) -> [u8; 33] {
    let mut prefix = [0u8; 33];
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= 32,
            forall|i: int| 0 <= i < next ==> #[trigger] prefix@[i] == context@[i],
        decreases 32 - next,
    ))]
    while next < 32 {
        prefix[next] = context[next];
        next += 1;
    }
    prefix[32] = phase_tag(value);
    #[cfg(verus_keep_ghost)]
    proof! { assert(prefix@.subrange(0, 32) =~= context@); }
    prefix
}

/// Return exactly the suffix after the phase, including an empty suffix.
#[allow(clippy::indexing_slicing, reason = "The full 33-byte prefix was checked before reading the tag.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> wire@.len() >= 33 && wire@.subrange(0, 32) == context@ && wire@[32] <= 1,
    out matches Some((value, payload)) ==> payload@ == wire@.subrange(33, wire@.len() as int)
        && (value is Discover <==> wire@[32] == 0),
))]
pub(super) fn read_phase(wire: &[u8], context: [u8; 32]) -> Option<(Phase, &[u8])> {
    if wire.len() < 33 { return None; }
    let (source, rest) = wire.split_at(32);
    let mut stated = [0u8; 32];
    stated.copy_from_slice(source);
    #[cfg(verus_keep_ghost)]
    proof! {
        if source@ == context@ { assert(stated =~= context); }
    }
    let (tag, payload) = rest.split_at(1);
    #[cfg(verus_keep_ghost)]
    proof! { assert(payload@ =~= wire@.subrange(33, wire@.len() as int)); }
    Some((phase(stated, context, tag[0])?, payload))
}

/// Check the address before consulting the place index or decoding the binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_member && 0 < bytes <= limit && label_matches,
))]
pub(super) fn hit_address(same_member: bool, bytes: usize, limit: usize, label_matches: bool) -> bool {
    same_member && bytes != 0 && bytes <= limit && label_matches
}

/// A selected place still needs a dated binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> selected && unit is Some))]
pub(super) fn selected_unit<T>(selected: bool, unit: Option<T>) -> bool {
    selected && unit.is_some()
}

/// A returned position must decode and differ from the position that was sent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !repeated && formed))]
pub(super) fn resumes_member(repeated: bool, formed: bool) -> bool {
    !repeated && formed
}

/// A descendant probe is tied to a parent request and names at least one binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> digest == 32 && bindings > 0,
))]
pub(super) fn probe_shape(digest: usize, bindings: usize) -> bool {
    digest == 32 && bindings != 0
}

/// Keep every result in the order received, or refuse before pairing any result with a request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> results@.len() == asked,
    out matches Some(batch) ==> batch@ == results@,
))]
pub(super) fn probe_results<T>(results: Vec<T>, asked: usize) -> Option<Vec<T>> {
    if results.len() == asked { Some(results) } else { None }
}

/// The first live binding sets the basis. Every subsequent live binding must agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if prior_agrees == Some(false) { None } else { Some(observed) },
))]
pub(super) fn probe_basis<B>(prior_agrees: Option<bool>, observed: B) -> Option<B> {
    match prior_agrees {
        Some(false) => None,
        None | Some(true) => Some(observed),
    }
}

/// A live unit carries its issue version and an issuer carries its observed version, including zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (identity, Some(version))))]
pub(super) fn write_probe_point<T>(identity: T, version: u64) -> (T, Option<u64>) {
    (identity, Some(version))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> identity is Some && version is Some,
    out matches Some(point) ==> identity == Some(point.0) && version == Some(point.1),
))]
pub(super) fn read_probe_point<T>(identity: Option<T>, version: Option<u64>) -> Option<(T, u64)> {
    match (identity, version) {
        (Some(id), Some(at)) => Some((id, at)),
        (None, _) | (_, None) => None,
    }
}

/// A successful RPC cannot release its reply without a live delivery cutoff.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if live == Some(true) { Some(reply) } else { None },
))]
pub(super) fn release_probe<T>(live: Option<bool>, reply: T) -> Option<T> {
    match live {
        Some(true) => Some(reply),
        None | Some(false) => None,
    }
}

/// Keep the unit decoded from the reply only if it names the requested incarnation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (unit matches Some((_, true))) && issued is Some,
    out matches Some(point) ==> unit == Some((point.0, true)) && issued == Some(point.1),
))]
pub(super) fn read_live_point<T>(unit: Option<(T, bool)>, issued: Option<u64>) -> Option<(T, u64)> {
    match unit {
        Some((identity, true)) => read_probe_point(Some(identity), issued),
        Some((_, false)) | None => None,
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

/// Whom a delegation reads for. The pool signature vouches for an account. Without one it is the holder of the chain.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum DelegateActor {
    Account,
    OfChain,
    /// The delegation names no account, and its chain has no holder.
    Nobody,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (of_pool && holds_right && !(actor is Nobody))))]
pub(super) fn admits_delegate(of_pool: bool, holds_right: bool, actor: DelegateActor) -> bool {
    of_pool && holds_right && match actor {
        DelegateActor::Account | DelegateActor::OfChain => true,
        DelegateActor::Nobody => false,
    }
}

/// A member outside the signed pool ceiling cannot receive either form of authority.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PoolRoute {
    Denied,
    Relay,
    Delegate,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Denied <==> !covered,
    out is Relay <==> covered && !same_pool,
    out is Delegate <==> covered && same_pool,
))]
pub(super) fn pool_route(covered: bool, same_pool: bool) -> PoolRoute {
    if !covered { return PoolRoute::Denied; }
    if same_pool { PoolRoute::Delegate } else { PoolRoute::Relay }
}

/// One visit takes in the next ceiling or reads the current member after intake finishes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Visit {
    Intake { slot: usize, next: usize, left: u32 },
    Scan { slot: usize, left: u32 },
    Stop,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Intake <==> visits > 0 && intaken < members,
    out matches Visit::Intake { slot, next, left } ==>
        slot == intaken && next == intaken + 1 && next <= members && left + 1 == visits,
    out is Scan <==> visits > 0 && intaken == members && current < members && rows > 0,
    out matches Visit::Scan { slot, left } ==> slot == current && left + 1 == visits,
    out is Stop <==> visits == 0 || intaken > members || (intaken == members && (current >= members || rows == 0)),
))]
pub(super) fn visit(members: usize, intaken: usize, current: usize, visits: u32, rows: u32) -> Visit {
    if visits == 0 { return Visit::Stop; }
    if intaken < members {
        return Visit::Intake { slot: intaken, next: intaken + 1, left: visits - 1 };
    }
    if intaken == members && current < members && rows > 0 {
        return Visit::Scan { slot: current, left: visits - 1 };
    }
    Visit::Stop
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

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn progress(members: usize, most: usize, intaken: usize, current: usize, positioned: bool) -> bool {
    intaken <= members <= most && current <= members && (current > 0 ==> intaken == members)
        && (positioned ==> intaken == members && current < members)
}

}

/// All members are taken in before the first scan, and a position belongs to the member being scanned.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == progress(members, most, intaken, current, positioned)))]
pub(super) fn cursor_fits(members: usize, most: usize, intaken: usize, current: usize, positioned: bool) -> bool {
    members <= most && intaken <= members && current <= members && (intaken == members || current == 0)
        && (!positioned || (intaken == members && current < members))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const COORDINATE_BYTES: usize = 24;

/// The bytes remaining after the last complete coordinate are exactly the optional position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 24 * members <= bytes && progress(members, most, intaken, current, 24 * members < bytes),
    out matches Some(span) ==> span == 24 * members && span <= bytes,
))]
pub(super) fn coordinate_span(members: usize, most: usize, intaken: usize, current: usize, bytes: usize) -> Option<usize> {
    let span = members.checked_mul(COORDINATE_BYTES)?;
    if span > bytes || !cursor_fits(members, most, intaken, current, span < bytes) {
        return None;
    }
    Some(span)
}

/// No coordinate can be truncated when the cursor is written.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> members as int <= u32::MAX as int && progress(members, most, intaken, current, positioned),
    out matches Some(fields) ==> fields.0 as int == members as int && fields.1 as int == intaken as int && fields.2 as int == current as int,
))]
pub(super) fn write_header(
    members: usize, most: usize, intaken: usize, current: usize, positioned: bool,
) -> Option<(u32, u32, u32)> {
    if members > u32::MAX as usize || !cursor_fits(members, most, intaken, current, positioned) {
        return None;
    }
    Some((members as u32, intaken as u32, current as u32))
}

/// Recover the exact byte split, intake count and active slot together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 24 * count as int <= bytes as int &&
        progress(count as usize, most, intaken as usize, current as usize, 24 * (count as int) < bytes as int),
    out matches Some(fields) ==> fields.0 as int == 24 * count as int && fields.1 as int == intaken as int && fields.2 as int == current as int,
))]
pub(super) fn read_header(
    count: u32, most: usize, intaken: u32, current: u32, bytes: usize,
) -> Option<(usize, usize, usize)> {
    let span = coordinate_span(count as usize, most, intaken as usize, current as usize, bytes)?;
    Some((span, intaken as usize, current as usize))
}

/// Keep an exclusive position on this member, or advance exactly once when it is drained.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> current < members,
    out matches Some(next) ==> next.1 == position && next.0 <= members
        && (position is None ==> next.0 == current + 1)
        && (position is Some ==> next.0 == current),
))]
pub(super) fn advance_member<P>(members: usize, current: usize, position: Option<P>) -> Option<(usize, Option<P>)> {
    if current >= members { return None; }
    match position {
        Some(p) => Some((current, Some(p))),
        None => Some((current + 1, None)),
    }
}

/// Whether a position in a member is formed: it lies in one of the two tables, and a suffix comes with its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (table <= 1 && place <= most_key && suffix <= 4 * most_key && (suffix > 0 ==> place > 0)),
))]
pub(super) fn position_fits(table: u32, suffix: usize, place: usize, most_key: usize) -> bool {
    table <= 1 && place <= most_key && suffix / 4 <= most_key && (suffix / 4 < most_key || suffix % 4 == 0)
        && (suffix == 0 || place != 0)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_last_visit_can_take_in_a_ceiling_but_cannot_also_read_it() {
        assert_eq!(visit(2, 1, 0, 1, 3), Visit::Intake { slot: 1, next: 2, left: 0 });
        assert_eq!(visit(2, 2, 0, 0, 3), Visit::Stop);
        assert_eq!(visit(2, 2, 1, 1, 0), Visit::Stop);
        assert_eq!(visit(2, 2, 1, 1, 3), Visit::Scan { slot: 1, left: 0 });
        assert_eq!(visit(2, 2, 2, 1, 3), Visit::Stop);
        assert_eq!(pool_route(false, true), PoolRoute::Denied);
        assert_eq!(pool_route(true, true), PoolRoute::Delegate);
        assert_eq!(pool_route(true, false), PoolRoute::Relay);
    }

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
