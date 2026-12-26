//! What the data service decides about a call before and after its port ran. Verus area `data_call_step`.
//!
//! A peer sends the certificate of the writer with a read. A client may send no such certificate, because the receiver believes
//! it. A page leaves only under a grant for its delivery.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many values a header has.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Values {
    None,
    One,
    More,
}

/// What a read carries of the certificate of the writer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Carried {
    Nothing,
    /// One certificate, and the signed cut with it if `signed`.
    Certificate { signed: bool },
    /// A signed cut without the certificate that it belongs to.
    CoverAlone,
    /// The call does not come from a peer of the pool.
    NotAPeer,
    /// More than one certificate, or one for a read that takes none.
    NoneFits,
    /// More than one signed cut, or one that the read did not ask for.
    CoverUnasked,
}

/// `takes` says that the read may run under a certificate, and `asks_cover` that it asks for a signed cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Nothing <==> certificates is None && covers is None,
    out is CoverAlone <==> certificates is None && !(covers is None),
    out is NotAPeer <==> !(certificates is None) && !relayed,
    out is Certificate <==> relayed && certificates is One && takes && (covers is None || covers is One && asks_cover),
    out matches Carried::Certificate { signed } ==> signed == (covers is One),
    out is NoneFits <==> relayed && !(certificates is None) && (certificates is More || !takes),
))]
pub(super) fn carried(relayed: bool, certificates: Values, covers: Values, takes: bool, asks_cover: bool) -> Carried {
    match certificates {
        Values::None => match covers {
            Values::None => Carried::Nothing,
            Values::One | Values::More => Carried::CoverAlone,
        },
        Values::One | Values::More => {
            if !relayed { return Carried::NotAPeer; }
            if !takes || matches!(certificates, Values::More) { return Carried::NoneFits; }
            match covers {
                Values::None => Carried::Certificate { signed: false },
                Values::One => if asks_cover { Carried::Certificate { signed: true } } else { Carried::CoverUnasked },
                Values::More => Carried::CoverUnasked,
            }
        }
    }
}

/// What a reply to a read is.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ReplyKind {
    Page,
    Refusal,
    /// The reply says nothing that this server knows.
    Unnamed,
}

/// How a reply leaves.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Leaves {
    /// Under the grant that was taken for it.
    Granted,
    /// A refusal, which carries no answer.
    Plain,
    /// Not at all. It is an error of this server.
    Fault,
}

/// `granted` says that a grant or a witness for the delivery is there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Granted <==> granted && !(kind is Unnamed),
    out is Plain <==> !granted && kind is Refusal,
    out is Fault <==> kind is Unnamed || !granted && kind is Page,
))]
pub(super) fn leaves(granted: bool, kind: ReplyKind) -> Leaves {
    match kind {
        ReplyKind::Unnamed => Leaves::Fault,
        ReplyKind::Page => if granted { Leaves::Granted } else { Leaves::Fault },
        ReplyKind::Refusal => if granted { Leaves::Granted } else { Leaves::Plain },
    }
}

/// A checked delivery carries its own view all the way to the grant request.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Handoff<V> {
    Grant(V),
    Refusal,
    Fault,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Grant <==> view is Some && !(kind is Unnamed),
    out matches Handoff::Grant(held) ==> view == Some(held),
    out is Refusal <==> view is None && kind is Refusal,
    out is Fault <==> kind is Unnamed || view is None && kind is Page,
))]
pub(super) fn read_handoff<V>(view: Option<V>, kind: ReplyKind) -> Handoff<V> {
    match (leaves(view.is_some(), kind), view) {
        (Leaves::Granted, Some(held)) => Handoff::Grant(held),
        (Leaves::Plain, _) => Handoff::Refusal,
        (Leaves::Granted, None) | (Leaves::Fault, _) => Handoff::Fault,
    }
}

/// Only an opening page can arm a closure. A relayed opening keeps the advertised origin round.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Ceiling {
    Skip,
    Sample,
    Announced(i64),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Skip <==> !opening,
    out is Sample <==> opening && announced is None,
    out is Announced <==> opening && announced is Some,
    out matches Ceiling::Announced(hi) ==> announced == Some(hi),
))]
pub(super) fn opening_ceiling(opening: bool, announced: Option<i64>) -> Ceiling {
    if !opening { return Ceiling::Skip; }
    match announced {
        None => Ceiling::Sample,
        Some(hi) => Ceiling::Announced(hi),
    }
}

/// What a feature needs of the listener that serves it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Needed {
    /// Every data listener serves it.
    Nothing,
    OwnerFeeds,
    FamilySubjects,
    OwnerCounters,
}

/// What a listener has beside the common features.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Listener {
    pub(super) owner_feeds: bool,
    pub(super) family_subjects: bool,
    pub(super) owner_counters: bool,
}

/// Whether the listener serves the feature. It advertises the same ones that it lets a request require.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (needed is Nothing || needed is OwnerFeeds && listener.owner_feeds
        || needed is FamilySubjects && listener.family_subjects || needed is OwnerCounters && listener.owner_counters),
))]
pub(super) fn has(listener: Listener, needed: Needed) -> bool {
    match needed {
        Needed::Nothing => true,
        Needed::OwnerFeeds => listener.owner_feeds,
        Needed::FamilySubjects => listener.family_subjects,
        Needed::OwnerCounters => listener.owner_counters,
    }
}

/// Whether a refused read is answered from the parked head: the database is suspended, and the read asks for the head without
/// a certificate of its own and without naming a writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (suspended && head && certified && !at_epoch)))]
pub(super) fn reads_parked(suspended: bool, head: bool, certified: bool, at_epoch: bool) -> bool {
    suspended && head && certified && !at_epoch
}

/// Whether a request that arrives through another pool names the scope of the owner that lets it in.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cross_pool ==> has_owner)))]
// lean-link: data_call_step = RTDB.Read.DataAdmission.ownerScope
pub(super) fn enters_scoped(cross_pool: bool, has_owner: bool) -> bool { !cross_pool || has_owner }

/// Whether a page of `limit` entries may be asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 < limit <= most)))]
pub(super) fn page_fits(limit: usize, most: usize) -> bool { 0 < limit && limit <= most }

/// A read expands its query thirty-two times but retains only four copies of the continuation.
/// Neither a malformed split nor a machine-word overflow can turn into a smaller reservation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> resumed <= whole && 32 * (whole - resumed) + 4 * resumed <= usize::MAX,
    out matches Some(bytes) ==> bytes == 32 * (whole - resumed) + 4 * resumed,
))]
pub(super) fn read_charge(whole: usize, resumed: usize) -> Option<usize> {
    let queries = whole.checked_sub(resumed)?.checked_mul(32)?;
    let cursors = resumed.checked_mul(4)?;
    queries.checked_add(cursors)
}

/// A family service without a member router cannot take a scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (service matches Some((_, true))),
    out matches Some(selected) ==> service == Some((selected, true)),
))]
pub(super) fn family_service<T>(service: Option<(T, bool)>) -> Option<T> {
    match service {
        Some((selected, true)) => Some(selected),
        Some((_, false)) | None => None,
    }
}

/// Which field fails first, in wire admission order.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RecoveryRequest {
    Database,
    Name,
    Epoch,
    Challenge,
    Accept,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: data_call_step = RTDB.Read.DataAdmission.recovery
pub(super) open spec fn recovery_request_spec(database: bool, named: bool, epoch: u64, challenge: usize) -> bool {
    database && named && epoch > 0 && challenge == 32
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Accept) == recovery_request_spec(database, named, epoch, challenge),
    out is Database <==> !database,
    out is Name <==> database && !named,
    out is Epoch <==> database && named && epoch == 0,
    out is Challenge <==> database && named && epoch > 0 && challenge != 32,
))]
pub(super) fn recovery_request(database: bool, named: bool, epoch: u64, challenge: usize) -> RecoveryRequest {
    if !database { return RecoveryRequest::Database; }
    if !named { return RecoveryRequest::Name; }
    if epoch == 0 { return RecoveryRequest::Epoch; }
    if challenge != 32 { return RecoveryRequest::Challenge; }
    RecoveryRequest::Accept
}

/// The lease owner is a diagnostic label, which may be empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (declared && identity == 32 && owner <= bound),
))]
// lean-link: data_call_step = RTDB.Read.DataAdmission.selector
pub(super) fn coverage_selector(declared: bool, identity: usize, owner: usize, bound: usize) -> bool {
    declared && identity == 32 && owner <= bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_scope && revision == 32),
))]
// lean-link: data_call_step = RTDB.Read.DataAdmission.resume
pub(super) fn coverage_resume(same_scope: bool, revision: usize) -> bool {
    same_scope && revision == 32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (epoch > 0 && cursor <= bound),
))]
// lean-link: data_call_step = RTDB.Read.DataAdmission.sweepScope
pub(super) fn sweep_scope(epoch: u64, cursor: usize, bound: usize) -> bool {
    epoch != 0 && cursor <= bound
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SweepRequest {
    InvalidWake,
    InvalidScope,
    Due(i64),
}

/// Check the wake first, even when the writer or continuation is invalid.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is InvalidWake <==> (wake is None || wake->0 < 0),
    out is InvalidScope <==> wake is Some && wake->0 >= 0 && (epoch == 0 || cursor > bound),
    out is Due <==> wake is Some && wake->0 >= 0 && epoch > 0 && cursor <= bound,
    out matches SweepRequest::Due(at) ==> wake == Some(at),
))]
pub(super) fn sweep_request(wake: Option<i64>, epoch: u64, cursor: usize, bound: usize) -> SweepRequest {
    let Some(at) = wake else { return SweepRequest::InvalidWake; };
    if at < 0 { return SweepRequest::InvalidWake; }
    if !sweep_scope(epoch, cursor, bound) { return SweepRequest::InvalidScope; }
    SweepRequest::Due(at)
}

/// What a cursor of a counter sweep was sealed for, against the sweep that presents it.
#[derive(Clone, Copy)]
pub(super) struct Sweep {
    pub(super) writer_epoch: u64,
    pub(super) owner: u32,
    pub(super) owner_epoch: u64,
    pub(super) due_through: i64,
}

/// OwnerCounterCursor fields in wire order. The incarnation and exclusive address are opaque.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (Some(after), incarnation, sweep.writer_epoch, sweep.owner, sweep.owner_epoch, sweep.due_through),
))]
pub(super) fn write_sweep<I, A>(sweep: Sweep, incarnation: I, after: A) -> (Option<A>, I, u64, u32, u64, i64) {
    (Some(after), incarnation, sweep.writer_epoch, sweep.owner, sweep.owner_epoch, sweep.due_through)
}

/// Only an absent cursor starts a sweep. A cursor without its address cannot do so.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> after is Some,
    out matches Some((sweep, life, at)) ==> after == Some(at) && life == incarnation
        && sweep.writer_epoch == writer_epoch && sweep.owner == owner
        && sweep.owner_epoch == owner_epoch && sweep.due_through == due_through,
))]
pub(super) fn read_sweep<I, A>(
    after: Option<A>, incarnation: I, writer_epoch: u64, owner: u32, owner_epoch: u64, due_through: i64,
) -> Option<(Sweep, I, A)> {
    let after = after?;
    Some((Sweep { writer_epoch, owner, owner_epoch, due_through }, incarnation, after))
}

/// Whether a cursor goes on in this sweep. `same_life` says that both name one incarnation of the database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_life && sealed == now)))]
pub(super) fn sweeps_on(same_life: bool, sealed: Sweep, now: Sweep) -> bool {
    same_life && sealed.writer_epoch == now.writer_epoch && sealed.owner == now.owner
        && sealed.owner_epoch == now.owner_epoch && sealed.due_through == now.due_through
}

/// A release window can only tighten an existing cutoff on the same clock.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Window<C> {
    Foreign,
    First,
    Intersect(C),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Foreign <==> !same_clock,
    out is First <==> same_clock && prior is None,
    out is Intersect <==> same_clock && prior is Some,
    out matches Window::Intersect(c) ==> prior == Some(c),
))]
pub(super) fn window<C>(same_clock: bool, prior: Option<C>) -> Window<C> {
    if !same_clock { return Window::Foreign; }
    match prior {
        None => Window::First,
        Some(c) => Window::Intersect(c),
    }
}

/// A direct reader keeps its cutoff without a relay header.
/// A routed reader must have a cutoff for the keeper round.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PageRoute<C> {
    Direct(Option<C>),
    Routed(C),
    Missing,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Direct <==> !routed,
    out matches PageRoute::Direct(held) ==> held == cutoff,
    out is Routed <==> routed && cutoff is Some,
    out matches PageRoute::Routed(c) ==> cutoff == Some(c),
    out is Missing <==> routed && cutoff is None,
))]
pub(super) fn page_route<C>(routed: bool, cutoff: Option<C>) -> PageRoute<C> {
    if !routed { return PageRoute::Direct(cutoff); }
    match cutoff {
        Some(c) => PageRoute::Routed(c),
        None => PageRoute::Missing,
    }
}

/// The keeper witness that a page of a subscription leaves with.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PageWitness {
    /// The page goes to its reader, so it carries none.
    Nothing,
    /// One of a round that this node takes, since the page was read here and another hop judges it.
    Fresh,
    /// The one that came with the page, unchanged.
    Arrived,
    /// The page came from a peer without one, so nothing bounds how long it may be given on. It does not leave.
    Missing,
}

/// `from_peer` says that another node read the page, and `arrived` that it came with a witness. `routed` says that the caller
/// is another hop.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Missing <==> from_peer && !arrived,
    out is Arrived <==> from_peer && arrived && routed,
    out is Fresh <==> !from_peer && routed,
))]
pub(super) fn page_witness(from_peer: bool, arrived: bool, routed: bool) -> PageWitness {
    if from_peer && !arrived { return PageWitness::Missing; }
    if !routed { return PageWitness::Nothing; }
    if from_peer { PageWitness::Arrived } else { PageWitness::Fresh }
}

/// A routed family answer uses the member's delivery when it carries one.
/// Only an answer without that delivery takes a round from the root.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FamilyWitness<C, D> {
    Omit,
    Root(C),
    Member(C, D),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Omit <==> !routed || cutoff is None,
    out is Root <==> routed && cutoff is Some && delivery is None,
    out is Member <==> routed && cutoff is Some && delivery is Some,
    out matches FamilyWitness::Root(c) ==> cutoff == Some(c),
    out matches FamilyWitness::Member(c, d) ==> cutoff == Some(c) && delivery == Some(d),
))]
pub(super) fn family_witness<C, D>(routed: bool, cutoff: Option<C>, delivery: Option<D>) -> FamilyWitness<C, D> {
    match (routed, cutoff, delivery) {
        (true, Some(c), Some(d)) => FamilyWitness::Member(c, d),
        (true, Some(c), None) => FamilyWitness::Root(c),
        (false, _, _) | (true, None, _) => FamilyWitness::Omit,
    }
}

/// Whether time is left to work in. `left` holds the nanoseconds to the deadline of a call, and is absent once that is past.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left is Some && left->0 > 0)))]
pub(super) fn time_left(left: Option<u128>) -> bool {
    match left {
        Some(left) => left > 0,
        None => false,
    }
}

/// How a call goes on that may have ended before its work began.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Opening {
    Runs,
    Cancelled,
    Over,
}

/// Work starts for no caller that has gone and at no time past the deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Runs <==> !cancelled && in_time,
    out is Cancelled <==> cancelled,
))]
pub(super) fn opening(cancelled: bool, in_time: bool) -> Opening {
    if cancelled { return Opening::Cancelled; }
    if in_time { Opening::Runs } else { Opening::Over }
}

/// Which lane a call runs in.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LaneNamed {
    /// It names none.
    Interactive,
    Named,
    Refused,
}

/// `known` says that the first value of the header is a lane. Two lanes, or one that nobody knows, are refused and never read
/// as the interactive one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Interactive <==> values is None,
    out is Named <==> values is One && known,
))]
pub(super) fn lane_named(values: Values, known: bool) -> LaneNamed {
    match values {
        Values::None => LaneNamed::Interactive,
        Values::One => if known { LaneNamed::Named } else { LaneNamed::Refused },
        Values::More => LaneNamed::Refused,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_page_requires_its_own_view_and_an_opening_keeps_the_origin_round() {
        assert_eq!(read_handoff(Some(3), ReplyKind::Page), Handoff::Grant(3));
        assert_eq!(read_handoff(None::<u8>, ReplyKind::Page), Handoff::Fault);
        assert_eq!(read_handoff(Some(4), ReplyKind::Unnamed), Handoff::Fault);
        assert_eq!(read_handoff(Some(5), ReplyKind::Refusal), Handoff::Grant(5));
        assert_eq!(read_handoff(None::<u8>, ReplyKind::Refusal), Handoff::Refusal);
        assert_eq!(opening_ceiling(false, Some(7)), Ceiling::Skip);
        assert_eq!(opening_ceiling(true, Some(i64::MIN)), Ceiling::Announced(i64::MIN));
        assert_eq!(opening_ceiling(true, None), Ceiling::Sample);
    }

    #[test]
    fn a_sweep_cursor_keeps_the_address_and_both_epochs() {
        let sweep = Sweep { writer_epoch: 7, owner: 0, owner_epoch: u64::MAX, due_through: 0 };
        let (after, life, writer, owner, epoch, due) = write_sweep(sweep, [3, 5], 13);
        assert_eq!((after, life, writer, owner, epoch, due), (Some(13), [3, 5], 7, 0, u64::MAX, 0));
        let (sealed, prior, address) = read_sweep(after, life, writer, owner, epoch, due).unwrap();
        assert_eq!((prior, address), (life, 13));
        assert!(sweeps_on(true, sealed, sweep));
        assert!(!sweeps_on(false, sealed, sweep));
        assert!(!sweeps_on(true, sealed, Sweep { writer_epoch: 8, ..sweep }));
        assert!(!sweeps_on(true, sealed, Sweep { owner_epoch: 7, ..sweep }));
        assert!(read_sweep(None::<u8>, life, writer, owner, epoch, due).is_none());
    }

    #[test]
    fn a_sweep_requires_a_due_wake_before_the_writer_and_cursor_are_checked() {
        use SweepRequest::*;
        assert_eq!(sweep_request(None, 0, 9, 8), InvalidWake);
        assert_eq!(sweep_request(Some(-1), 0, 9, 8), InvalidWake);
        assert_eq!(sweep_request(Some(i64::MIN), 1, 0, 8), InvalidWake);
        assert_eq!(sweep_request(Some(0), 0, 8, 8), InvalidScope);
        assert_eq!(sweep_request(Some(0), 1, 9, 8), InvalidScope);
        assert_eq!(sweep_request(Some(0), 1, 8, 8), Due(0));
        assert_eq!(sweep_request(Some(i64::MAX), u64::MAX, 0, 0), Due(i64::MAX));
    }

    #[test]
    fn query_and_continuation_charges_never_wrap() {
        assert_eq!(read_charge(11, 3), Some(268));
        assert_eq!(read_charge(11, 11), Some(44));
        assert_eq!(read_charge(0, 0), Some(0));
        assert_eq!(read_charge(10, 11), None);
        assert_eq!(read_charge(usize::MAX, 0), None);
        assert_eq!(read_charge(usize::MAX, usize::MAX), None);
        assert_eq!(read_charge(usize::MAX / 32 + 8, 8), None);
    }

    #[test]
    fn only_a_configured_router_serves_a_family() {
        assert_eq!(family_service::<u8>(None), None);
        assert_eq!(family_service(Some((7, false))), None);
        assert_eq!(family_service(Some((7, true))), Some(7));
    }

    #[test]
    fn a_release_keeps_earlier_obligations_and_a_relay_needs_a_bound() {
        assert_eq!(window(false, Some(2)), Window::Foreign);
        assert_eq!(window(true, None::<u8>), Window::First);
        assert_eq!(window(true, Some(2)), Window::Intersect(2));
        assert_eq!(page_route(false, Some(2)), PageRoute::Direct(Some(2)));
        assert_eq!(page_route(false, None::<u8>), PageRoute::Direct(None));
        assert_eq!(page_route(true, Some(2)), PageRoute::Routed(2));
        assert_eq!(page_route(true, None::<u8>), PageRoute::Missing);
    }

    #[test]
    fn recovery_refuses_the_first_bad_field_and_requires_a_full_challenge() {
        assert_eq!(recovery_request(false, false, 0, 0), RecoveryRequest::Database);
        assert_eq!(recovery_request(true, false, 0, 0), RecoveryRequest::Name);
        assert_eq!(recovery_request(true, true, 0, 0), RecoveryRequest::Epoch);
        for bytes in [0, 31, 33] {
            assert_eq!(recovery_request(true, true, 1, bytes), RecoveryRequest::Challenge);
        }
        assert_eq!(recovery_request(true, true, 1, 32), RecoveryRequest::Accept);
    }

    #[test]
    fn only_a_routed_page_with_a_cutoff_names_a_witness_source() {
        assert_eq!(family_witness(true, Some(7), Some(3)), FamilyWitness::Member(7, 3));
        assert_eq!(family_witness(true, Some(7), None::<u8>), FamilyWitness::Root(7));
        assert_eq!(family_witness(false, Some(7), Some(3)), FamilyWitness::Omit);
        assert_eq!(family_witness(true, None::<u64>, Some(3)), FamilyWitness::Omit);
    }

    #[test]
    fn no_work_starts_after_its_caller_or_its_deadline() {
        assert!(time_left(Some(1)) && !time_left(Some(0)) && !time_left(None));
        assert_eq!(opening(false, true), Opening::Runs);
        assert_eq!(opening(false, false), Opening::Over);
        assert_eq!(opening(true, false), Opening::Cancelled);
    }

    #[test]
    fn a_lane_that_nobody_knows_is_refused() {
        assert_eq!(lane_named(Values::None, false), LaneNamed::Interactive);
        assert_eq!(lane_named(Values::One, true), LaneNamed::Named);
        assert_eq!(lane_named(Values::One, false), LaneNamed::Refused);
        assert_eq!(lane_named(Values::More, true), LaneNamed::Refused);
    }

    #[test]
    fn a_relayed_page_without_a_witness_does_not_leave() {
        for routed in [false, true] {
            assert_eq!(page_witness(true, false, routed), PageWitness::Missing);
        }
        assert_eq!(page_witness(true, true, false), PageWitness::Nothing);
        assert_eq!(page_witness(false, false, true), PageWitness::Fresh);
    }

    #[test]
    fn a_client_supplies_no_certificate() {
        assert_eq!(carried(false, Values::One, Values::None, true, true), Carried::NotAPeer);
        assert_eq!(carried(false, Values::None, Values::None, true, true), Carried::Nothing);
        assert_eq!(carried(true, Values::One, Values::One, true, false), Carried::CoverUnasked);
        assert_eq!(carried(true, Values::More, Values::None, true, false), Carried::NoneFits);
    }

    #[test]
    fn a_page_without_a_grant_does_not_leave() {
        assert_eq!(leaves(false, ReplyKind::Page), Leaves::Fault);
        assert_eq!(leaves(true, ReplyKind::Unnamed), Leaves::Fault);
        assert_eq!(leaves(false, ReplyKind::Refusal), Leaves::Plain);
    }
}
